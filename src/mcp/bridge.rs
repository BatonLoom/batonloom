use crate::coordination::{MAX_INFLIGHT_PER_BRIDGE, MAX_REPLIES_PER_CONN, ParticipantRole};
use crate::ipc::framing::{FrameError, FrameReader, write_frame};
use crate::ipc::{LocalStream, read_invite_file_verified};
use crate::mcp::protocol::{
    ERR_INVALID_REQUEST, McpDecision, McpSessionState, id_key, rpc_error, rpc_ok, tool_error,
    tool_success,
};
use anyhow::{Context, Result, bail};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{self, Write};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
struct ActiveLease {
    attempt_id: String,
    epoch: u64,
    in_flight: bool,
    next_due: Instant,
    retry_delay_ms: u64,
}

#[derive(Debug, Default)]
struct LeaseTracker {
    active: BTreeMap<String, ActiveLease>,
    retired_epochs: BTreeMap<String, u64>,
}

impl LeaseTracker {
    fn initial_retry_ms(heartbeat_interval_ms: u64) -> u64 {
        (heartbeat_interval_ms / 4)
            .clamp(50, 500)
            .min(heartbeat_interval_ms)
    }

    /// Records a claimed attempt unless it is older than an already active or retired epoch.
    /// Replaying the current active attempt preserves its ongoing renewal schedule/in-flight state.
    fn record_claim(
        &mut self,
        task_id: &str,
        attempt_id: &str,
        epoch: u64,
        now: Instant,
        heartbeat_interval_ms: u64,
    ) -> bool {
        if self
            .retired_epochs
            .get(task_id)
            .is_some_and(|&retired| epoch <= retired)
        {
            return false;
        }
        if let Some(cur) = self.active.get(task_id) {
            if epoch < cur.epoch {
                return false;
            }
            if epoch == cur.epoch && cur.attempt_id == attempt_id {
                return false;
            }
        }
        self.active.insert(
            task_id.to_owned(),
            ActiveLease {
                attempt_id: attempt_id.to_owned(),
                epoch,
                in_flight: false,
                next_due: now + Duration::from_millis(heartbeat_interval_ms),
                retry_delay_ms: Self::initial_retry_ms(heartbeat_interval_ms),
            },
        );
        true
    }

    fn record_submit(&mut self, task_id: &str, attempt_id: Option<&str>, epoch: Option<u64>) {
        if let Some(ep) = epoch {
            let entry = self.retired_epochs.entry(task_id.to_owned()).or_insert(0);
            *entry = (*entry).max(ep);
        }
        let remove = self.active.get(task_id).is_some_and(|cur| {
            attempt_id.is_some_and(|aid| cur.attempt_id == aid)
                || epoch.is_some_and(|ep| cur.epoch <= ep)
                || (attempt_id.is_none() && epoch.is_none())
        });
        if remove {
            self.active.remove(task_id);
        }
    }

    fn record_terminal_event(&mut self, task_id: &str, event_epoch: Option<u64>) {
        if let Some(ep) = event_epoch {
            let entry = self.retired_epochs.entry(task_id.to_owned()).or_insert(0);
            *entry = (*entry).max(ep);
        }
        let remove = self
            .active
            .get(task_id)
            .is_some_and(|cur| event_epoch.is_none_or(|ep| ep >= cur.epoch));
        if remove {
            self.active.remove(task_id);
        }
    }

    /// Selects due leases that do not already have an in-flight renewal, marking them in-flight.
    /// Enforces at most one in-flight renewal per attempt.
    fn take_due_renews(&mut self, now: Instant) -> Vec<(String, String, u64)> {
        let mut due = Vec::new();
        for (tid, lease) in &mut self.active {
            if !lease.in_flight && lease.next_due <= now {
                lease.in_flight = true;
                due.push((tid.clone(), lease.attempt_id.clone(), lease.epoch));
            }
        }
        due
    }

    fn next_wait_duration(&self, now: Instant, fallback: Duration) -> Duration {
        self.active
            .values()
            .filter(|l| !l.in_flight)
            .map(|l| l.next_due.saturating_duration_since(now))
            .min()
            .unwrap_or(fallback)
    }

    fn reschedule_on_send_failure(
        &mut self,
        task_id: &str,
        attempt_id: &str,
        epoch: u64,
        now: Instant,
        heartbeat_interval_ms: u64,
    ) {
        if let Some(lease) = self.active.get_mut(task_id)
            && lease.attempt_id == attempt_id
            && lease.epoch == epoch
        {
            lease.in_flight = false;
            let delay = lease.retry_delay_ms.min(heartbeat_interval_ms);
            lease.next_due = now + Duration::from_millis(delay);
            lease.retry_delay_ms = lease
                .retry_delay_ms
                .saturating_mul(2)
                .min(heartbeat_interval_ms);
        }
    }

    /// Handles a daemon reply to an internal `task_renew` request for `(task_id, attempt_id, epoch)`.
    /// Returns true if the tracker schedule changed and the renewer thread should wake.
    fn handle_renew_reply(
        &mut self,
        task_id: &str,
        attempt_id: &str,
        epoch: u64,
        frame: &Value,
        now: Instant,
        heartbeat_interval_ms: u64,
    ) -> bool {
        let matches = self
            .active
            .get(task_id)
            .is_some_and(|l| l.attempt_id == attempt_id && l.epoch == epoch);
        if !matches {
            return false;
        }
        if frame.get("ok").and_then(Value::as_bool) == Some(true) {
            if let Some(lease) = self.active.get_mut(task_id) {
                lease.in_flight = false;
                lease.next_due = now + Duration::from_millis(heartbeat_interval_ms);
                lease.retry_delay_ms = Self::initial_retry_ms(heartbeat_interval_ms);
            }
            return true;
        }
        let err = frame.get("error");
        let code = err.and_then(|e| e.get("code")).and_then(Value::as_str);
        let retryable = err
            .and_then(|e| e.get("retryable"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let permanent = matches!(
            code,
            Some("STALE_OWNER" | "LEASE_EXPIRED" | "POLICY_DENIED" | "NOT_FOUND" | "UNAUTHORIZED")
        ) || (!retryable
            && !matches!(code, Some("STORAGE_UNAVAILABLE" | "BACKPRESSURE")));
        if permanent {
            self.active.remove(task_id);
            let entry = self.retired_epochs.entry(task_id.to_owned()).or_insert(0);
            *entry = (*entry).max(epoch);
        } else if let Some(lease) = self.active.get_mut(task_id) {
            lease.in_flight = false;
            let delay = lease.retry_delay_ms.min(heartbeat_interval_ms);
            lease.next_due = now + Duration::from_millis(delay);
            lease.retry_delay_ms = lease
                .retry_delay_ms
                .saturating_mul(2)
                .min(heartbeat_interval_ms);
        }
        true
    }
}

type SharedLeases = Arc<(Mutex<LeaseTracker>, Condvar)>;
type PendingRenews = Arc<Mutex<BTreeMap<String, (String, String, u64)>>>;

enum OutMsg {
    Frame(Value),
    Shutdown,
}

#[derive(Debug)]
struct PendingCall {
    mcp_id: Value,
    mcp_key: String,
    op: &'static str,
    is_wait: bool,
    cancelled: bool,
}

#[derive(Debug)]
enum StopReason {
    StdinEof,
    StdoutBroken,
    IpcLost(String),
}

fn scrub(input: &str) -> String {
    let mut s = input.replace(['\r', '\n'], " ");
    if s.len() > 200 {
        s.truncate(200);
    }
    s
}

fn parse_role(s: &str) -> Result<ParticipantRole> {
    match s {
        "leader" => Ok(ParticipantRole::Leader),
        "worker" => Ok(ParticipantRole::Worker),
        other => bail!("unexpected role from daemon join reply: {other}"),
    }
}

pub fn run_mcp_bridge(state_dir: &Path, invite_file: &Path) -> Result<()> {
    let invite = read_invite_file_verified(invite_file)
        .context("failed to read verified single-use invite file")?;
    let (stream, _meta) = LocalStream::connect(state_dir)
        .context("failed to connect to local coordination daemon")?;
    let (reader, mut ipc_writer_raw, ipc_shutdown) = stream.split();
    let mut ipc_reader = FrameReader::new(reader);

    // Send join request with invite secret ONLY after peer owner verification succeeded.
    write_frame(
        &mut ipc_writer_raw,
        &json!({
            "v": 1,
            "id": "join-0",
            "op": "join",
            "args": {
                "invite_id": invite.invite_id,
                "daemon_generation": invite.daemon_generation,
                "mode": invite.mode,
                "secret": invite.secret,
            }
        }),
    )
    .context("failed to send join frame to daemon")?;
    // Drop invite payload secret from local scope promptly.
    drop(invite);

    let join_resp = ipc_reader
        .read_json()
        .map_err(|e| anyhow::anyhow!("invalid join reply from daemon: {e}"))?
        .context("daemon closed connection during join")?;
    if join_resp.get("ok").and_then(Value::as_bool) != Some(true) {
        let code = join_resp
            .get("error")
            .and_then(|e| e.get("code"))
            .and_then(Value::as_str)
            .unwrap_or("UNAUTHORIZED");
        bail!("daemon rejected join: {code}");
    }
    let role_str = join_resp
        .get("result")
        .and_then(|r| r.get("role"))
        .and_then(Value::as_str)
        .context("daemon join reply missing role")?;
    let role = parse_role(role_str)?;
    let heartbeat_interval_ms = join_resp
        .get("result")
        .and_then(|r| r.get("lease_policy"))
        .and_then(|lp| lp.get("heartbeat_interval_ms"))
        .and_then(Value::as_u64)
        .unwrap_or(crate::coordination::DEFAULT_HEARTBEAT_INTERVAL_MS)
        .max(20);

    let (stop_tx, stop_rx) = mpsc::channel::<StopReason>();
    let (stdout_tx, stdout_rx) = mpsc::sync_channel::<OutMsg>(MAX_REPLIES_PER_CONN);
    let (ipc_tx, ipc_rx) = mpsc::sync_channel::<OutMsg>(MAX_REPLIES_PER_CONN);
    let shutting_down = Arc::new(AtomicBool::new(false));
    let next_wire = Arc::new(AtomicU64::new(1));
    let pending: Arc<Mutex<BTreeMap<String, PendingCall>>> = Arc::new(Mutex::new(BTreeMap::new()));
    let active_mcp_keys: Arc<Mutex<BTreeMap<String, String>>> =
        Arc::new(Mutex::new(BTreeMap::new()));
    // Active worker leases renewed by the bridge process in the background (never by the model).
    let active_leases: SharedLeases =
        Arc::new((Mutex::new(LeaseTracker::default()), Condvar::new()));
    let pending_renews: PendingRenews = Arc::new(Mutex::new(BTreeMap::new()));

    // Dedicated stdout writer thread (stdout carries JSON-RPC 2.0 only).
    let stop_out = stop_tx.clone();
    let sd_out = Arc::clone(&shutting_down);
    let leases_out = Arc::clone(&active_leases);
    let stdout_handle = thread::Builder::new()
        .name("batonloom-mcp-stdout".to_owned())
        .spawn(move || {
            let stdout = io::stdout();
            let mut out = stdout.lock();
            loop {
                if sd_out.load(Ordering::SeqCst) {
                    break;
                }
                match stdout_rx.recv_timeout(Duration::from_millis(25)) {
                    Ok(OutMsg::Frame(msg)) => {
                        if write_frame(&mut out, &msg).is_err() {
                            sd_out.store(true, Ordering::SeqCst);
                            leases_out.1.notify_all();
                            let _ = stop_out.send(StopReason::StdoutBroken);
                            break;
                        }
                    }
                    Ok(OutMsg::Shutdown) | Err(mpsc::RecvTimeoutError::Disconnected) => break,
                    Err(mpsc::RecvTimeoutError::Timeout) => {}
                }
            }
        })
        .context("failed to spawn stdout writer thread")?;

    // Dedicated IPC writer thread.
    let stop_iw = stop_tx.clone();
    let sd_iw = Arc::clone(&shutting_down);
    let ipc_sd_w = ipc_shutdown.clone();
    let leases_iw = Arc::clone(&active_leases);
    let ipc_write_handle = thread::Builder::new()
        .name("batonloom-mcp-ipc-w".to_owned())
        .spawn(move || {
            loop {
                if sd_iw.load(Ordering::SeqCst) {
                    break;
                }
                match ipc_rx.recv_timeout(Duration::from_millis(25)) {
                    Ok(OutMsg::Frame(msg)) => {
                        if write_frame(&mut ipc_writer_raw, &msg).is_err() {
                            if !sd_iw.load(Ordering::SeqCst) {
                                sd_iw.store(true, Ordering::SeqCst);
                                leases_iw.1.notify_all();
                                ipc_sd_w.trigger();
                                let _ = stop_iw
                                    .send(StopReason::IpcLost("IPC write failed".to_owned()));
                            }
                            break;
                        }
                    }
                    Ok(OutMsg::Shutdown) | Err(mpsc::RecvTimeoutError::Disconnected) => break,
                    Err(mpsc::RecvTimeoutError::Timeout) => {}
                }
            }
        })
        .context("failed to spawn IPC writer thread")?;

    // Background lease renewer thread for workers (runs independently of inbox_wait and model turns).
    let renew_handle = if role == ParticipantRole::Worker {
        let sd_rn = Arc::clone(&shutting_down);
        let ipc_rn = ipc_tx.clone();
        let leases_rn = Arc::clone(&active_leases);
        let pr_rn = Arc::clone(&pending_renews);
        let nw_rn = Arc::clone(&next_wire);
        let fallback_interval = Duration::from_millis(heartbeat_interval_ms);
        Some(
            thread::Builder::new()
                .name("batonloom-mcp-renew".to_owned())
                .spawn(move || {
                    let (lock, cv) = &*leases_rn;
                    loop {
                        let due = {
                            let mut tracker = lock.lock().expect("active leases lock");
                            loop {
                                if sd_rn.load(Ordering::SeqCst) {
                                    return;
                                }
                                let now = Instant::now();
                                let ready = tracker.take_due_renews(now);
                                if !ready.is_empty() {
                                    break ready;
                                }
                                let wait_dur = tracker.next_wait_duration(now, fallback_interval);
                                let (guard, _) = cv
                                    .wait_timeout(tracker, wait_dur)
                                    .expect("active leases condvar");
                                tracker = guard;
                            }
                        };
                        for (task_id, attempt_id, epoch) in due {
                            if sd_rn.load(Ordering::SeqCst) {
                                return;
                            }
                            let wid = format!("rn-{}", nw_rn.fetch_add(1, Ordering::SeqCst));
                            pr_rn
                                .lock()
                                .expect("pending renews lock")
                                .insert(wid.clone(), (task_id.clone(), attempt_id.clone(), epoch));
                            let msg = json!({
                                "v": 1,
                                "id": wid,
                                "op": "task_renew",
                                "args": {
                                    "task_id": task_id,
                                    "attempt_id": attempt_id,
                                    "epoch": epoch,
                                }
                            });
                            if ipc_rn.try_send(OutMsg::Frame(msg)).is_err() {
                                pr_rn.lock().expect("pending renews lock").remove(&wid);
                                if sd_rn.load(Ordering::SeqCst) {
                                    return;
                                }
                                let mut tracker = lock.lock().expect("active leases lock");
                                tracker.reschedule_on_send_failure(
                                    &task_id,
                                    &attempt_id,
                                    epoch,
                                    Instant::now(),
                                    heartbeat_interval_ms,
                                );
                            }
                        }
                    }
                })
                .context("failed to spawn background lease renew thread")?,
        )
    } else {
        None
    };

    // Dedicated IPC reader thread.
    let stop_ir = stop_tx.clone();
    let sd_ir = Arc::clone(&shutting_down);
    let pending_ir = Arc::clone(&pending);
    let keys_ir = Arc::clone(&active_mcp_keys);
    let leases_ir = Arc::clone(&active_leases);
    let pr_ir = Arc::clone(&pending_renews);
    let out_ir = stdout_tx.clone();
    let ipc_read_handle = thread::Builder::new()
        .name("batonloom-mcp-ipc-r".to_owned())
        .spawn(move || {
            loop {
                if sd_ir.load(Ordering::SeqCst) {
                    break;
                }
                let frame = match ipc_reader.read_json() {
                    Ok(Some(v)) => v,
                    Ok(None) => {
                        if !sd_ir.load(Ordering::SeqCst) {
                            sd_ir.store(true, Ordering::SeqCst);
                            leases_ir.1.notify_all();
                            let _ =
                                stop_ir.send(StopReason::IpcLost("daemon closed IPC".to_owned()));
                        }
                        break;
                    }
                    Err(e) => {
                        if !sd_ir.load(Ordering::SeqCst) {
                            sd_ir.store(true, Ordering::SeqCst);
                            leases_ir.1.notify_all();
                            let _ = stop_ir.send(StopReason::IpcLost(scrub(&e.to_string())));
                        }
                        break;
                    }
                };
                let wire_id = frame
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned();
                // Internal background lease renewal replies are never written to stdout.
                if let Some((rn_tid, rn_aid, rn_ep)) =
                    pr_ir.lock().expect("pending renews lock").remove(&wire_id)
                {
                    let (lock, cv) = &*leases_ir;
                    let changed = lock.lock().expect("active leases lock").handle_renew_reply(
                        &rn_tid,
                        &rn_aid,
                        rn_ep,
                        &frame,
                        Instant::now(),
                        heartbeat_interval_ms,
                    );
                    if changed {
                        cv.notify_all();
                    }
                    continue;
                }
                // Internal cancel_wait acks have no entry in `pending`.
                let entry = pending_ir.lock().expect("pending lock").remove(&wire_id);
                let Some(call) = entry else {
                    continue;
                };
                keys_ir.lock().expect("keys lock").remove(&call.mcp_key);
                // Model tool errors (e.g., checkpoint/submit with wrong epoch or attempt_id)
                // never mutate or clear active leases. Only authoritative claim/submit/terminal
                // events or permanent task_renew rejections update lease state.
                if frame.get("ok").and_then(Value::as_bool) == Some(true) {
                    let result = frame.get("result").unwrap_or(&Value::Null);
                    if call.op == "task_claim"
                        && let (Some(tid), Some(aid), Some(ep)) = (
                            result.get("task_id").and_then(Value::as_str),
                            result.get("attempt_id").and_then(Value::as_str),
                            result.get("epoch").and_then(Value::as_u64),
                        )
                    {
                        let (lock, cv) = &*leases_ir;
                        if lock.lock().expect("active leases lock").record_claim(
                            tid,
                            aid,
                            ep,
                            Instant::now(),
                            heartbeat_interval_ms,
                        ) {
                            cv.notify_all();
                        }
                    } else if call.op == "task_submit"
                        && let Some(tid) = result.get("task_id").and_then(Value::as_str)
                    {
                        let aid = result.get("attempt_id").and_then(Value::as_str);
                        let ep = result.get("epoch").and_then(Value::as_u64);
                        let (lock, cv) = &*leases_ir;
                        lock.lock()
                            .expect("active leases lock")
                            .record_submit(tid, aid, ep);
                        cv.notify_all();
                    } else if call.op == "inbox_wait"
                        && matches!(
                            result.get("event_type").and_then(Value::as_str),
                            Some("task_cancelled" | "lease_recovered")
                        )
                        && let Some(tid) = result.get("task_id").and_then(Value::as_str)
                    {
                        let ev_ep = result.get("epoch").and_then(Value::as_u64);
                        let (lock, cv) = &*leases_ir;
                        lock.lock()
                            .expect("active leases lock")
                            .record_terminal_event(tid, ev_ep);
                        cv.notify_all();
                    }
                }
                if call.cancelled {
                    continue;
                }
                let reply = if frame.get("ok").and_then(Value::as_bool) == Some(true) {
                    let result = frame.get("result").cloned().unwrap_or(Value::Null);
                    rpc_ok(call.mcp_id, tool_success(result))
                } else {
                    let err = frame.get("error").cloned().unwrap_or_else(|| {
                    json!({ "code": "INTERNAL", "retryable": false, "message": "daemon error" })
                });
                    rpc_ok(call.mcp_id, tool_error(&err))
                };
                if out_ir.try_send(OutMsg::Frame(reply)).is_err() {
                    sd_ir.store(true, Ordering::SeqCst);
                    leases_ir.1.notify_all();
                    let _ = stop_ir.send(StopReason::StdoutBroken);
                    break;
                }
            }
        })
        .context("failed to spawn IPC reader thread")?;

    // Responsive stdin reader thread (detached on forced bounded exit if OS ReadFile blocks).
    let stop_in = stop_tx.clone();
    let sd_in = Arc::clone(&shutting_down);
    let out_in = stdout_tx.clone();
    let ipc_in = ipc_tx.clone();
    let pending_in = Arc::clone(&pending);
    let keys_in = Arc::clone(&active_mcp_keys);
    let nw_in = Arc::clone(&next_wire);
    let leases_in = Arc::clone(&active_leases);
    let _stdin_thread = thread::Builder::new()
        .name("batonloom-mcp-stdin".to_owned())
        .spawn(move || {
            let mut session = McpSessionState::new(role);
            let mut fr = FrameReader::new(io::stdin());
            loop {
                if sd_in.load(Ordering::SeqCst) {
                    break;
                }
                let frame = match fr.read_json() {
                    Ok(Some(v)) => v,
                    Ok(None) => {
                        sd_in.store(true, Ordering::SeqCst);
                        leases_in.1.notify_all();
                        let _ = stop_in.send(StopReason::StdinEof);
                        break;
                    }
                    Err(FrameError::Io(_)) => {
                        sd_in.store(true, Ordering::SeqCst);
                        leases_in.1.notify_all();
                        let _ = stop_in.send(StopReason::StdinEof);
                        break;
                    }
                    Err(e) => {
                        let _ = out_in.try_send(OutMsg::Frame(rpc_error(
                            Value::Null,
                            -32700,
                            &scrub(&e.to_string()),
                            None,
                        )));
                        if matches!(e, FrameError::TooLarge { .. }) {
                            sd_in.store(true, Ordering::SeqCst);
                            leases_in.1.notify_all();
                            let _ = stop_in.send(StopReason::StdinEof);
                            break;
                        }
                        continue;
                    }
                };

                match session.handle_frame(frame) {
                    McpDecision::Ignore => {}
                    McpDecision::Reply(val) => {
                        if out_in.try_send(OutMsg::Frame(val)).is_err() {
                            sd_in.store(true, Ordering::SeqCst);
                            leases_in.1.notify_all();
                            let _ = stop_in.send(StopReason::StdoutBroken);
                            break;
                        }
                    }
                    McpDecision::Cancel { mcp_request_id } => {
                        let target_wire = {
                            let keys = keys_in.lock().expect("keys lock");
                            keys.get(&mcp_request_id).cloned()
                        };
                        if let Some(tw) = target_wire {
                            let mut should_cancel_wait = false;
                            if let Some(call) =
                                pending_in.lock().expect("pending lock").get_mut(&tw)
                            {
                                call.cancelled = true;
                                should_cancel_wait = call.is_wait;
                            }
                            if should_cancel_wait {
                                let cid = format!("cw-{}", nw_in.fetch_add(1, Ordering::SeqCst));
                                let _ = ipc_in.try_send(OutMsg::Frame(json!({
                                    "v": 1,
                                    "id": cid,
                                    "op": "cancel_wait",
                                    "args": { "target_wire_id": tw },
                                })));
                            }
                        }
                    }
                    McpDecision::Forward {
                        mcp_id,
                        op,
                        request_id,
                        ipc_args,
                        is_wait,
                    } => {
                        let mkey = id_key(&mcp_id);
                        {
                            let keys = keys_in.lock().expect("keys lock");
                            if keys.contains_key(&mkey) {
                                let _ = out_in.try_send(OutMsg::Frame(rpc_error(
                                    mcp_id,
                                    ERR_INVALID_REQUEST,
                                    "duplicate active request id",
                                    None,
                                )));
                                continue;
                            }
                            if keys.len() >= MAX_INFLIGHT_PER_BRIDGE {
                                let _ = out_in.try_send(OutMsg::Frame(rpc_error(
                                    mcp_id,
                                    -32000,
                                    "too many concurrent requests",
                                    None,
                                )));
                                continue;
                            }
                        }
                        let wire_id = format!("w-{}", nw_in.fetch_add(1, Ordering::SeqCst));
                        keys_in
                            .lock()
                            .expect("keys lock")
                            .insert(mkey.clone(), wire_id.clone());
                        pending_in.lock().expect("pending lock").insert(
                            wire_id.clone(),
                            PendingCall {
                                mcp_id: mcp_id.clone(),
                                mcp_key: mkey.clone(),
                                op,
                                is_wait,
                                cancelled: false,
                            },
                        );

                        let mut msg = json!({
                            "v": 1,
                            "id": wire_id,
                            "op": op,
                            "args": ipc_args,
                        });
                        if let Some(rid) = request_id {
                            msg["protocol"] = Value::String("0.1".to_owned());
                            msg["request_id"] = Value::String(rid);
                        }

                        if ipc_in.try_send(OutMsg::Frame(msg)).is_err() {
                            pending_in.lock().expect("pending lock").remove(&wire_id);
                            keys_in.lock().expect("keys lock").remove(&mkey);
                            sd_in.store(true, Ordering::SeqCst);
                            leases_in.1.notify_all();
                            let _ = stop_in
                                .send(StopReason::IpcLost("IPC send queue closed".to_owned()));
                            break;
                        }
                    }
                }
            }
        })
        .context("failed to spawn stdin reader thread")?;

    let reason = stop_rx.recv().unwrap_or(StopReason::StdinEof);
    shutting_down.store(true, Ordering::SeqCst);
    {
        let (lock, cv) = &*active_leases;
        lock.lock().expect("active leases lock").active.clear();
        cv.notify_all();
    }
    ipc_shutdown.trigger();
    // Explicitly wake writer threads even while `_stdin_thread` still holds cloned senders.
    let _ = ipc_tx.try_send(OutMsg::Shutdown);
    let _ = stdout_tx.try_send(OutMsg::Shutdown);
    drop(ipc_tx);
    drop(stdout_tx);
    drop(stop_tx);

    // Share one bounded total deadline across all bridge worker threads (never 4 x 500 ms).
    let stop_deadline = Instant::now() + Duration::from_millis(300);
    if let Some(rh) = renew_handle {
        let _ = wait_thread_until(rh, stop_deadline);
    }
    let _ = wait_thread_until(ipc_write_handle, stop_deadline);
    let _ = wait_thread_until(ipc_read_handle, stop_deadline);
    let _ = wait_thread_until(stdout_handle, stop_deadline);

    match reason {
        StopReason::StdinEof => Ok(()),
        StopReason::StdoutBroken => {
            let _ = writeln!(io::stderr(), "mcp bridge stopped: stdout closed");
            std::process::exit(1);
        }
        StopReason::IpcLost(msg) => {
            let _ = writeln!(io::stderr(), "mcp bridge stopped: {}", scrub(&msg));
            std::process::exit(1);
        }
    }
}

fn wait_thread_until(handle: thread::JoinHandle<()>, deadline: Instant) -> bool {
    while !handle.is_finished() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(5));
    }
    if handle.is_finished() {
        let _ = handle.join();
        true
    } else {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lease_tracker_transient_retry_single_inflight_and_permanent_stop() {
        let mut t = LeaseTracker::default();
        let t0 = Instant::now();
        assert!(t.record_claim("t-1", "att-1", 1, t0, 2000));
        assert!(
            t.take_due_renews(t0 + Duration::from_millis(1999))
                .is_empty()
        );

        // First renewal fires at t0 + 2000ms and marks in_flight = true.
        let due1 = t.take_due_renews(t0 + Duration::from_millis(2000));
        assert_eq!(due1, vec![("t-1".to_owned(), "att-1".to_owned(), 1)]);
        // While in_flight, no duplicate renewal is scheduled for the same attempt.
        assert!(
            t.take_due_renews(t0 + Duration::from_millis(5000))
                .is_empty()
        );

        // Transient STORAGE_UNAVAILABLE (retryable=true) keeps lease active and schedules bounded retry.
        let transient = json!({
            "ok": false,
            "error": { "code": "STORAGE_UNAVAILABLE", "retryable": true, "message": "busy" }
        });
        assert!(t.handle_renew_reply(
            "t-1",
            "att-1",
            1,
            &transient,
            t0 + Duration::from_millis(7000),
            2000
        ));
        assert!(t.active.contains_key("t-1"));
        assert!(!t.active["t-1"].in_flight);
        // Retry due after bounded backoff (500ms).
        let due2 = t.take_due_renews(t0 + Duration::from_millis(7500));
        assert_eq!(due2, vec![("t-1".to_owned(), "att-1".to_owned(), 1)]);

        // Permanent LEASE_EXPIRED stops renewing ONLY that attempt.
        assert!(t.record_claim("t-2", "att-2", 1, t0, 2000));
        let permanent = json!({
            "ok": false,
            "error": { "code": "LEASE_EXPIRED", "retryable": false, "message": "expired" }
        });
        assert!(t.handle_renew_reply(
            "t-1",
            "att-1",
            1,
            &permanent,
            t0 + Duration::from_millis(8000),
            2000
        ));
        assert!(!t.active.contains_key("t-1"));
        assert!(t.active.contains_key("t-2"));
    }

    #[test]
    fn lease_tracker_older_claim_replay_never_replaces_newer_epoch() {
        let mut t = LeaseTracker::default();
        let t0 = Instant::now();
        assert!(t.record_claim("t-1", "att-1", 1, t0, 2000));
        t.record_submit("t-1", Some("att-1"), Some(1));
        assert!(!t.active.contains_key("t-1"));

        // Replaying already-submitted att-1 (epoch 1) is ignored.
        assert!(!t.record_claim("t-1", "att-1", 1, t0, 2000));
        assert!(!t.active.contains_key("t-1"));

        // Claiming newer att-2 (epoch 2) activates renewal.
        assert!(t.record_claim("t-1", "att-2", 2, t0, 2000));
        assert_eq!(t.active["t-1"].attempt_id, "att-2");

        // Replaying old att-1 (epoch 1) MUST NOT replace att-2 (epoch 2).
        assert!(!t.record_claim("t-1", "att-1", 1, t0, 2000));
        assert_eq!(t.active["t-1"].attempt_id, "att-2");

        // Replaying current att-2 (epoch 2) preserves ongoing renewal state.
        let due = t.take_due_renews(t0 + Duration::from_millis(2000));
        assert_eq!(due.len(), 1);
        assert!(t.active["t-1"].in_flight);
        assert!(!t.record_claim("t-1", "att-2", 2, t0 + Duration::from_millis(2100), 2000));
        assert!(t.active["t-1"].in_flight);
    }
}
