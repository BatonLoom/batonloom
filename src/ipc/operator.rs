use crate::coordination::{
    CoordError, CoordErrorCode, CoordinationService, MAX_WIRE_FRAME_BYTES, OperatorRunSpec,
    ParticipantRole,
};
use crate::ipc::crypto::{ct_eq, hex_encode, random_bytes};
use crate::ipc::framing::{FrameError, FrameReader, write_frame};
use crate::ipc::invite::InviteManager;
use crate::ipc::transport::{
    IoShutdown, LocalListener, LocalReader, LocalStream, LocalWriter, OPERATOR_ENDPOINT_FILE_NAME,
    read_verified_owner_only_file, remove_endpoint_metadata_named, write_owner_only_file,
};
use crate::sessions::{
    EVENT_TYPE_EVENT, EVENT_TYPE_RESYNC_REQUIRED, PermissionScope, SessionManager,
};
use anyhow::{Context, Result, bail};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread::{self, JoinHandle};
use std::time::Duration;

pub const OPERATOR_SECRET_FILE_NAME: &str = "operator.secret";
pub const OPERATOR_UNIX_SOCKET_NAME: &str = "operator.sock";
pub const OPERATOR_PROTOCOL_VERSION: &str = "0.1";
const MAX_OPERATOR_REPLY_QUEUE: usize = 32;

enum SendOutcome {
    Sent,
    Timeout,
    Disconnected,
}

fn send_with_timeout(
    tx: &mpsc::SyncSender<Value>,
    mut val: Value,
    timeout: Duration,
) -> SendOutcome {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        match tx.try_send(val) {
            Ok(()) => return SendOutcome::Sent,
            Err(mpsc::TrySendError::Disconnected(_)) => return SendOutcome::Disconnected,
            Err(mpsc::TrySendError::Full(v)) => {
                if std::time::Instant::now() >= deadline {
                    return SendOutcome::Timeout;
                }
                val = v;
                thread::sleep(Duration::from_millis(5));
            }
        }
    }
}

pub struct OperatorIpcServer {
    listener: Arc<LocalListener>,
    accept_handle: Option<JoinHandle<()>>,
    shutting_down: Arc<AtomicBool>,
    state_dir: PathBuf,
    daemon_generation: u64,
    secret_path: PathBuf,
}

struct OperatorShared {
    service: CoordinationService,
    sessions: SessionManager,
    invites: Arc<Mutex<InviteManager>>,
    credential: Vec<u8>,
    shutting_down: Arc<AtomicBool>,
    trigger_daemon_shutdown: Arc<dyn Fn() + Send + Sync>,
    daemon_generation: u64,
    state_dir: PathBuf,
    io_timeout: Duration,
    handshake_timeout: Duration,
    active_streams: Mutex<Vec<IoShutdown>>,
}

impl OperatorIpcServer {
    #[allow(clippy::too_many_arguments)]
    pub fn start(
        state_dir: &Path,
        daemon_generation: u64,
        service: CoordinationService,
        sessions: SessionManager,
        invites: Arc<Mutex<InviteManager>>,
        handshake_timeout: Duration,
        io_timeout: Duration,
        shutting_down: Arc<AtomicBool>,
        trigger_daemon_shutdown: Arc<dyn Fn() + Send + Sync>,
    ) -> Result<Self> {
        let secret_bytes = random_bytes::<32>().context("failed to generate operator secret")?;
        let secret_hex = hex_encode(&secret_bytes);
        let secret_path = state_dir.join(OPERATOR_SECRET_FILE_NAME);
        write_owner_only_file(&secret_path, secret_hex.as_bytes(), true)
            .context("failed to write owner-only operator.secret")?;

        let listener = match LocalListener::bind_named(
            state_dir,
            OPERATOR_ENDPOINT_FILE_NAME,
            OPERATOR_UNIX_SOCKET_NAME,
            daemon_generation,
        ) {
            Ok(l) => Arc::new(l),
            Err(err) => {
                let _ = fs::remove_file(&secret_path);
                return Err(err);
            }
        };

        let shared = Arc::new(OperatorShared {
            service,
            sessions,
            invites,
            credential: secret_hex.into_bytes(),
            shutting_down: Arc::clone(&shutting_down),
            trigger_daemon_shutdown,
            daemon_generation,
            state_dir: state_dir.to_path_buf(),
            io_timeout,
            handshake_timeout,
            active_streams: Mutex::new(Vec::new()),
        });

        let accept_listener = Arc::clone(&listener);
        let accept_shared = Arc::clone(&shared);
        let handle = thread::Builder::new()
            .name("batonloom-op-ipc-accept".to_owned())
            .spawn(move || {
                while !accept_shared.shutting_down.load(Ordering::SeqCst) {
                    match accept_listener.accept() {
                        Ok(Some(stream)) => {
                            let s = Arc::clone(&accept_shared);
                            let _ = thread::Builder::new()
                                .name("batonloom-op-conn".to_owned())
                                .spawn(move || handle_operator_conn(s, stream));
                        }
                        Ok(None) => break,
                        Err(_) => {
                            if accept_shared.shutting_down.load(Ordering::SeqCst) {
                                break;
                            }
                            thread::sleep(Duration::from_millis(15));
                        }
                    }
                }
                let streams =
                    std::mem::take(&mut *accept_shared.active_streams.lock().expect("op streams"));
                for sh in streams {
                    sh.trigger();
                }
            })
            .context("failed to spawn operator IPC accept thread")?;

        Ok(Self {
            listener,
            accept_handle: Some(handle),
            shutting_down,
            state_dir: state_dir.to_path_buf(),
            daemon_generation,
            secret_path,
        })
    }

    pub fn shutdown(&mut self) {
        self.shutting_down.store(true, Ordering::SeqCst);
        self.listener.signal_shutdown();
        if let Some(h) = self.accept_handle.take() {
            let _ = h.join();
        }
        let _ = fs::remove_file(&self.secret_path);
        remove_endpoint_metadata_named(
            &self.state_dir,
            OPERATOR_ENDPOINT_FILE_NAME,
            self.daemon_generation,
        );
    }
}

impl Drop for OperatorIpcServer {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn ok_frame(id: Option<&str>, result: Value) -> Value {
    json!({
        "v": 1,
        "id": id,
        "ok": true,
        "result": result,
    })
}

fn err_frame(id: Option<&str>, err: &CoordError) -> Value {
    json!({
        "v": 1,
        "id": id,
        "ok": false,
        "error": {
            "code": err.code,
            "retryable": err.retryable,
            "message": err.message,
        }
    })
}

fn req_str<'a>(val: &'a Value, field: &str) -> Result<&'a str, CoordError> {
    val.get(field)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            CoordError::invalid_input(format!("missing or empty string field '{field}'"))
        })
}

fn req_str_map(val: &Value, field: &str) -> Result<BTreeMap<String, String>, CoordError> {
    let mut out = BTreeMap::new();
    let Some(obj) = val.get(field).and_then(Value::as_object) else {
        return Ok(out);
    };
    for (k, v) in obj {
        let Some(s) = v.as_str() else {
            return Err(CoordError::invalid_input(format!(
                "option '{k}' must be a string"
            )));
        };
        out.insert(k.clone(), s.to_owned());
    }
    Ok(out)
}

fn handle_operator_conn(shared: Arc<OperatorShared>, stream: LocalStream) {
    let (mut reader, mut writer, shutdown) = stream.split();
    shared
        .active_streams
        .lock()
        .expect("op streams")
        .push(shutdown.clone());
    let _ = reader.set_read_timeout(Some(shared.handshake_timeout));
    let _ = writer.set_write_timeout(Some(shared.io_timeout));
    let mut fr = FrameReader::new(reader);

    // First frame MUST be operator_auth with matching secret.
    let auth_frame =
        match fr.read_json_with_deadlines(Some(shared.handshake_timeout), shared.io_timeout) {
            Ok(Some(v)) => v,
            _ => return,
        };
    let auth_id = auth_frame
        .get("id")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let op = auth_frame.get("op").and_then(Value::as_str).unwrap_or("");
    let proto = auth_frame
        .get("protocol")
        .and_then(Value::as_str)
        .unwrap_or("");
    let cred = auth_frame
        .get("credential")
        .and_then(Value::as_str)
        .unwrap_or("");
    if op != "operator_auth"
        || proto != OPERATOR_PROTOCOL_VERSION
        || !ct_eq(cred.as_bytes(), &shared.credential)
    {
        let _ = write_frame(
            &mut writer,
            &err_frame(
                auth_id.as_deref(),
                &CoordError::policy_denied("operator authentication failed"),
            ),
        );
        return;
    }
    let _ = write_frame(
        &mut writer,
        &ok_frame(
            auth_id.as_deref(),
            json!({
                "authenticated": true,
                "protocol": OPERATOR_PROTOCOL_VERSION,
                "daemon_generation": shared.daemon_generation,
            }),
        ),
    );

    let (reply_tx, reply_rx) = mpsc::sync_channel::<Value>(MAX_OPERATOR_REPLY_QUEUE);
    let writer_handle = thread::spawn(move || {
        while let Ok(frame) = reply_rx.recv() {
            if write_frame(&mut writer, &frame).is_err() {
                break;
            }
        }
    });

    let mut sub_stop: Option<Arc<AtomicBool>> = None;
    let mut sub_thread: Option<JoinHandle<()>> = None;

    while !shared.shutting_down.load(Ordering::SeqCst) {
        let frame = match fr.read_json_with_deadlines(None, shared.io_timeout) {
            Ok(Some(v)) => v,
            Ok(None) | Err(FrameError::Io(_)) => break,
            Err(err) => {
                let _ = reply_tx.try_send(err_frame(
                    None,
                    &CoordError::invalid_input(format!("invalid frame: {err}")),
                ));
                break;
            }
        };
        let id = frame.get("id").and_then(Value::as_str).map(str::to_owned);
        let op = frame.get("op").and_then(Value::as_str).unwrap_or("");
        if op == "subscribe" {
            let after_seq = frame.get("after_seq").and_then(Value::as_u64).unwrap_or(0);
            if let Some(prev) = sub_stop.take() {
                prev.store(true, Ordering::SeqCst);
            }
            if let Some(h) = sub_thread.take() {
                let _ = h.join();
            }
            let stop_flag = Arc::new(AtomicBool::new(false));
            let stop_bg = Arc::clone(&stop_flag);
            // Register live subscription BEFORE reading backlog so no event falls in the seam.
            let sub = shared.sessions.subscribe();
            let _ = send_with_timeout(
                &reply_tx,
                ok_frame(
                    id.as_deref(),
                    json!({ "subscribed": true, "after_seq": after_seq }),
                ),
                Duration::from_millis(500),
            );
            let tx_bg = reply_tx.clone();
            let sh_bg = Arc::clone(&shared);
            sub_stop = Some(stop_flag);
            sub_thread = Some(thread::spawn(move || {
                let mut last_sent_seq = after_seq;
                let mut need_resync = false;
                // Stream backlog in bounded pages of 50 with backpressure timeout.
                const BACKLOG_PAGE: usize = 50;
                loop {
                    if stop_bg.load(Ordering::SeqCst) || sh_bg.shutting_down.load(Ordering::SeqCst)
                    {
                        return;
                    }
                    let page = match sh_bg.sessions.events_since(last_sent_seq, BACKLOG_PAGE) {
                        Ok(p) => p,
                        Err(_) => {
                            need_resync = true;
                            break;
                        }
                    };
                    if page.is_empty() {
                        break;
                    }
                    let page_len = page.len();
                    for ev in page {
                        let frame = json!({
                            "type": EVENT_TYPE_EVENT,
                            "event_seq": ev.event_seq,
                            "session_id": ev.session_id,
                            "turn_id": ev.turn_id,
                            "kind": ev.kind,
                            "payload": ev.payload,
                            "created_at_utc_ms": ev.created_at_utc_ms,
                        });
                        match send_with_timeout(&tx_bg, frame, Duration::from_millis(500)) {
                            SendOutcome::Sent => {
                                last_sent_seq = last_sent_seq.max(ev.event_seq);
                            }
                            SendOutcome::Timeout => {
                                need_resync = true;
                                break;
                            }
                            SendOutcome::Disconnected => return,
                        }
                    }
                    if need_resync || page_len < BACKLOG_PAGE {
                        break;
                    }
                }
                if need_resync {
                    let _ = send_with_timeout(
                        &tx_bg,
                        json!({
                            "type": EVENT_TYPE_RESYNC_REQUIRED,
                            "after_seq": last_sent_seq,
                            "reason": "observer backlog delivery timed out; fetch snapshot"
                        }),
                        Duration::from_millis(500),
                    );
                }
                while !stop_bg.load(Ordering::SeqCst) && !sh_bg.shutting_down.load(Ordering::SeqCst)
                {
                    if sub.overflowed.swap(false, Ordering::SeqCst)
                        && matches!(
                            send_with_timeout(
                                &tx_bg,
                                json!({
                                    "type": EVENT_TYPE_RESYNC_REQUIRED,
                                    "after_seq": last_sent_seq,
                                    "reason": "observer queue overflowed; fetch snapshot"
                                }),
                                Duration::from_millis(500),
                            ),
                            SendOutcome::Disconnected
                        )
                    {
                        break;
                    }
                    match sub.rx.recv_timeout(Duration::from_millis(100)) {
                        Ok(ev) => {
                            // Deduplicate events already delivered in the backlog seam.
                            if let Some(seq) = ev.get("event_seq").and_then(Value::as_u64) {
                                if seq <= last_sent_seq {
                                    continue;
                                }
                                last_sent_seq = seq;
                            }
                            match send_with_timeout(&tx_bg, ev, Duration::from_millis(250)) {
                                SendOutcome::Sent => {}
                                SendOutcome::Timeout => {
                                    if matches!(
                                        send_with_timeout(
                                            &tx_bg,
                                            json!({
                                                "type": EVENT_TYPE_RESYNC_REQUIRED,
                                                "after_seq": last_sent_seq,
                                                "reason": "observer channel saturated; fetch snapshot"
                                            }),
                                            Duration::from_millis(250),
                                        ),
                                        SendOutcome::Disconnected
                                    ) {
                                        break;
                                    }
                                }
                                SendOutcome::Disconnected => break,
                            }
                        }
                        Err(mpsc::RecvTimeoutError::Timeout) => {}
                        Err(mpsc::RecvTimeoutError::Disconnected) => break,
                    }
                }
            }));
            continue;
        }
        let resp = dispatch_operator_op(&shared, op, &frame);
        let mut out_frame = match resp {
            Ok(v) => ok_frame(id.as_deref(), v),
            Err(e) => err_frame(id.as_deref(), &e),
        };
        let encoded_len = serde_json::to_vec(&out_frame).map(|b| b.len()).unwrap_or(0);
        if encoded_len > MAX_WIRE_FRAME_BYTES {
            out_frame = err_frame(
                id.as_deref(),
                &CoordError::response_too_large(format!(
                    "response of {encoded_len} bytes exceeds frame limit of {MAX_WIRE_FRAME_BYTES} bytes"
                )),
            );
        }
        if !matches!(
            send_with_timeout(&reply_tx, out_frame, Duration::from_millis(500)),
            SendOutcome::Sent
        ) {
            break;
        }
        if op == "shutdown" {
            break;
        }
    }

    if let Some(prev) = sub_stop.take() {
        prev.store(true, Ordering::SeqCst);
    }
    if let Some(h) = sub_thread.take() {
        let _ = h.join();
    }
    drop(reply_tx);
    let _ = writer_handle.join();
}
fn dispatch_operator_op(
    shared: &OperatorShared,
    op: &str,
    frame: &Value,
) -> Result<Value, CoordError> {
    match op {
        "status" => {
            let stats = shared.service.queue_stats();
            Ok(json!({
                "ready": !shared.shutting_down.load(Ordering::SeqCst),
                "version": env!("CARGO_PKG_VERSION"),
                "daemon_generation": shared.daemon_generation,
                "queue_depth": stats.pending_commands,
                "active_waits": stats.active_waits,
                "active_turns": shared.sessions.active_turn_count(),
                "queued_turns": shared.sessions.queued_turn_count(),
                "spawn_count": shared.sessions.spawn_count(),
                "degraded": stats.degraded,
            }))
        }
        "import_adapter" => {
            let manifest_json = req_str(frame, "manifest_json")?.to_owned();
            let source_label = frame
                .get("source_label")
                .and_then(Value::as_str)
                .unwrap_or("imported")
                .to_owned();
            let rec = shared
                .sessions
                .import_adapter(manifest_json, source_label)?;
            serde_json::to_value(rec).map_err(|e| CoordError::storage_unavailable(e.to_string()))
        }
        "import_adapter_from_path" => {
            let manifest_path = PathBuf::from(req_str(frame, "manifest_path")?);
            let source_label = frame
                .get("source_label")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let rec = shared
                .sessions
                .import_adapter_from_path(manifest_path, source_label)?;
            serde_json::to_value(rec).map_err(|e| CoordError::storage_unavailable(e.to_string()))
        }
        "inspect_trust_target" => {
            let adapter_id = req_str(frame, "adapter_id")?.to_owned();
            let executable_path = PathBuf::from(req_str(frame, "executable_path")?);
            let working_dir = PathBuf::from(req_str(frame, "working_dir")?);
            let scope = PermissionScope::parse(
                frame
                    .get("permission_scope")
                    .and_then(Value::as_str)
                    .unwrap_or("read_only"),
            )?;
            let insp = shared.sessions.inspect_trust_target(
                adapter_id,
                executable_path,
                working_dir,
                scope,
            )?;
            serde_json::to_value(insp).map_err(|e| CoordError::storage_unavailable(e.to_string()))
        }
        "list_adapters" => {
            let offset = frame.get("offset").and_then(Value::as_u64).unwrap_or(0) as usize;
            let limit = frame.get("limit").and_then(Value::as_u64).unwrap_or(100) as usize;
            let list = shared.sessions.list_adapters()?;
            let mut out = Vec::new();
            let mut bytes = 0usize;
            for item in list.into_iter().skip(offset).take(limit.clamp(1, 200)) {
                let v = serde_json::to_value(&item)
                    .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
                let sz = serde_json::to_vec(&v).map(|b| b.len()).unwrap_or(128);
                if bytes + sz > 128 * 1024 && !out.is_empty() {
                    break;
                }
                bytes += sz;
                out.push(v);
            }
            Ok(Value::Array(out))
        }
        "grant_trust" => {
            let adapter_id = req_str(frame, "adapter_id")?.to_owned();
            let manifest_digest = req_str(frame, "manifest_digest")?.to_owned();
            let executable_path = PathBuf::from(req_str(frame, "executable_path")?);
            let working_dir = PathBuf::from(req_str(frame, "working_dir")?);
            let scope = PermissionScope::parse(
                frame
                    .get("permission_scope")
                    .and_then(Value::as_str)
                    .unwrap_or("read_only"),
            )?;
            let rec = shared.sessions.grant_trust(
                adapter_id,
                manifest_digest,
                executable_path,
                working_dir,
                scope,
            )?;
            serde_json::to_value(rec).map_err(|e| CoordError::storage_unavailable(e.to_string()))
        }
        "session_settings" => shared
            .sessions
            .session_settings(req_str(frame, "session_id")?.to_owned()),
        "set_session_model" => {
            let option = |k: &str| match frame.get(k) {
                Some(Value::Null) => Ok(None),
                Some(Value::String(v)) if !v.trim().is_empty() => Ok(Some(v.clone())),
                _ => Err(CoordError::invalid_input(format!(
                    "expected string or null for {k}"
                ))),
            };
            shared.sessions.set_session_model(
                req_str(frame, "session_id")?.to_owned(),
                req_str(frame, "profile_id")?.to_owned(),
                frame["version"]
                    .as_u64()
                    .ok_or_else(|| CoordError::invalid_input("missing version"))?,
                option("model")?,
                option("effort")?,
            )
        }
        "agent_info" => {
            let scope = PermissionScope::parse(
                frame
                    .get("permission_scope")
                    .and_then(Value::as_str)
                    .unwrap_or("read_only"),
            )?;
            shared.sessions.agent_info(
                req_str(frame, "adapter_id")?.to_owned(),
                req_str(frame, "trust_grant_id")?.to_owned(),
                PathBuf::from(req_str(frame, "working_dir")?),
                scope,
            )
        }
        "list_trust_grants" => {
            let offset = frame.get("offset").and_then(Value::as_u64).unwrap_or(0) as usize;
            let limit = frame.get("limit").and_then(Value::as_u64).unwrap_or(100) as usize;
            let list = shared.sessions.list_trust_grants()?;
            let mut out = Vec::new();
            let mut bytes = 0usize;
            for item in list.into_iter().skip(offset).take(limit.clamp(1, 200)) {
                let v = serde_json::to_value(&item)
                    .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
                let sz = serde_json::to_vec(&v).map(|b| b.len()).unwrap_or(128);
                if bytes + sz > 128 * 1024 && !out.is_empty() {
                    break;
                }
                bytes += sz;
                out.push(v);
            }
            Ok(Value::Array(out))
        }
        "create_profile" => {
            let profile_id = req_str(frame, "profile_id")?.to_owned();
            let adapter_id = req_str(frame, "adapter_id")?.to_owned();
            let label = frame
                .get("label")
                .and_then(Value::as_str)
                .unwrap_or(&profile_id)
                .to_owned();
            let options = req_str_map(frame, "options")?;
            let turn_timeout_secs = match frame.get("turn_timeout_secs") {
                None | Some(Value::Null) => None,
                Some(v) => Some(v.as_u64().ok_or_else(|| {
                    CoordError::invalid_input("turn_timeout_secs must be a positive integer")
                })?),
            };
            let rec = shared.sessions.create_profile_with_timeout(
                profile_id,
                adapter_id,
                label,
                options,
                turn_timeout_secs,
            )?;
            serde_json::to_value(rec).map_err(|e| CoordError::storage_unavailable(e.to_string()))
        }
        "update_profile" => {
            let profile_id = req_str(frame, "profile_id")?.to_owned();
            let adapter_id = req_str(frame, "adapter_id")?.to_owned();
            let label = frame
                .get("label")
                .and_then(Value::as_str)
                .unwrap_or(&profile_id)
                .to_owned();
            let options = req_str_map(frame, "options")?;
            let turn_timeout_secs = match frame.get("turn_timeout_secs") {
                None | Some(Value::Null) => None,
                Some(v) => Some(v.as_u64().ok_or_else(|| {
                    CoordError::invalid_input("turn_timeout_secs must be a positive integer")
                })?),
            };
            let rec = shared.sessions.update_profile_with_timeout(
                profile_id,
                adapter_id,
                label,
                options,
                turn_timeout_secs,
            )?;
            serde_json::to_value(rec).map_err(|e| CoordError::storage_unavailable(e.to_string()))
        }
        "list_profiles" => {
            let offset = frame.get("offset").and_then(Value::as_u64).unwrap_or(0) as usize;
            let limit = frame.get("limit").and_then(Value::as_u64).unwrap_or(100) as usize;
            let list = shared.sessions.list_profiles()?;
            let mut out = Vec::new();
            let mut bytes = 0usize;
            for item in list.into_iter().skip(offset).take(limit.clamp(1, 200)) {
                let v = serde_json::to_value(&item)
                    .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
                let sz = serde_json::to_vec(&v).map(|b| b.len()).unwrap_or(128);
                if bytes + sz > 128 * 1024 && !out.is_empty() {
                    break;
                }
                bytes += sz;
                out.push(v);
            }
            Ok(Value::Array(out))
        }
        "preview_plan" => {
            let adapter_id = req_str(frame, "adapter_id")?.to_owned();
            let options = req_str_map(frame, "options")?;
            let working_dir = frame
                .get("working_dir")
                .and_then(Value::as_str)
                .map(PathBuf::from);
            let scope = PermissionScope::parse(
                frame
                    .get("permission_scope")
                    .and_then(Value::as_str)
                    .unwrap_or("read_only"),
            )?;
            let trust_grant_id = frame
                .get("trust_grant_id")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let prev = shared.sessions.preview_plan(
                adapter_id,
                options,
                working_dir,
                scope,
                trust_grant_id,
            )?;
            serde_json::to_value(prev).map_err(|e| CoordError::storage_unavailable(e.to_string()))
        }
        "create_session" => {
            let project_id = req_str(frame, "project_id")?.to_owned();
            let label = frame
                .get("label")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let adapter_id = req_str(frame, "adapter_id")?.to_owned();
            let profile_id = req_str(frame, "profile_id")?.to_owned();
            let profile_version = frame
                .get("profile_version")
                .and_then(Value::as_u64)
                .unwrap_or(1);
            let trust_grant_id = req_str(frame, "trust_grant_id")?.to_owned();
            let working_dir = PathBuf::from(req_str(frame, "working_dir")?);
            let scope = PermissionScope::parse(
                frame
                    .get("permission_scope")
                    .and_then(Value::as_str)
                    .unwrap_or("read_only"),
            )?;
            let use_git_worktree = frame
                .get("use_git_worktree")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let rec = shared.sessions.create_managed_session_with_isolation(
                project_id,
                label,
                adapter_id,
                profile_id,
                profile_version,
                trust_grant_id,
                working_dir,
                scope,
                use_git_worktree,
            )?;
            serde_json::to_value(rec).map_err(|e| CoordError::storage_unavailable(e.to_string()))
        }
        "inspect_git_isolation" => {
            let working_dir = PathBuf::from(req_str(frame, "working_dir")?);
            shared.sessions.inspect_git_isolation(working_dir)
        }
        "capture_worktree_snapshot" => {
            let session_id = req_str(frame, "session_id")?;
            let trigger = frame
                .get("trigger")
                .and_then(Value::as_str)
                .unwrap_or("operator");
            if trigger == "turn_end" {
                return Err(CoordError::invalid_input(
                    "turn_end is reserved for daemon-created post-turn snapshots",
                ));
            }
            shared
                .sessions
                .capture_worktree_snapshot(session_id, trigger)
        }
        "cancel_worktree_snapshot" => {
            let session_id = req_str(frame, "session_id")?;
            Ok(shared.sessions.cancel_worktree_snapshot(session_id))
        }
        "list_worktree_snapshots" => {
            let session_id = req_str(frame, "session_id")?;
            let offset = frame.get("offset").and_then(Value::as_u64).unwrap_or(0) as usize;
            let limit = frame.get("limit").and_then(Value::as_u64).unwrap_or(50) as usize;
            let newest_first = frame
                .get("order")
                .and_then(Value::as_str)
                .is_some_and(|o| o == "desc");
            shared
                .sessions
                .list_worktree_snapshots(session_id, offset, limit, newest_first)
        }
        "worktree_status" => {
            let session_id = req_str(frame, "session_id")?;
            shared.sessions.worktree_status(session_id)
        }
        "diff_worktree" => {
            let session_id = req_str(frame, "session_id")?;
            let from = req_str(frame, "from")?;
            let to = req_str(frame, "to")?;
            let file_offset = frame
                .get("file_offset")
                .and_then(Value::as_u64)
                .unwrap_or(0) as usize;
            let file_limit = frame
                .get("file_limit")
                .and_then(Value::as_u64)
                .unwrap_or(100) as usize;
            let include_patch = frame
                .get("include_patch")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let diff_offset_bytes = frame
                .get("diff_offset_bytes")
                .and_then(Value::as_u64)
                .unwrap_or(0) as usize;
            let diff_max_bytes = frame
                .get("diff_max_bytes")
                .and_then(Value::as_u64)
                .unwrap_or(crate::gitwork::DIFF_DEFAULT_BYTES as u64)
                as usize;
            shared.sessions.diff_worktree(
                session_id,
                from,
                to,
                file_offset,
                file_limit,
                include_patch,
                diff_offset_bytes,
                diff_max_bytes,
            )
        }
        "remove_worktree" => {
            let session_id = req_str(frame, "session_id")?;
            shared.sessions.remove_worktree(session_id)
        }
        "list_sessions" => {
            let offset = frame.get("offset").and_then(Value::as_u64).unwrap_or(0) as usize;
            let limit = frame.get("limit").and_then(Value::as_u64).unwrap_or(100) as usize;
            let list = shared.sessions.list_sessions()?;
            let mut out = Vec::new();
            let mut bytes: usize = 0;
            const SESS_BUDGET: usize = 128 * 1024;
            for s in list.into_iter().skip(offset).take(limit.clamp(1, 200)) {
                let mut v = serde_json::to_value(&s)
                    .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
                if let Some(obj) = v.as_object_mut() {
                    obj.insert(
                        "queue_paused".to_owned(),
                        json!(shared.sessions.is_session_paused(&s.session_id)),
                    );
                }
                let sz = serde_json::to_vec(&v).map(|b| b.len()).unwrap_or(128);
                if bytes + sz > SESS_BUDGET && !out.is_empty() {
                    break;
                }
                bytes += sz;
                out.push(v);
            }
            Ok(Value::Array(out))
        }
        "list_turns" => {
            let session_id = req_str(frame, "session_id")?;
            let after_turn_seq = frame
                .get("after_turn_seq")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let limit = frame.get("limit").and_then(Value::as_u64).unwrap_or(100) as usize;
            let preview_bytes = frame
                .get("preview_bytes")
                .and_then(Value::as_u64)
                .unwrap_or(4_096) as usize;
            let before_turn_seq = frame.get("before_turn_seq").and_then(Value::as_u64);
            let list = shared.sessions.list_turns_bounded(
                session_id,
                after_turn_seq,
                before_turn_seq,
                limit,
                preview_bytes,
            )?;
            Ok(Value::Array(list))
        }
        "get_turn_text" => {
            let turn_id = req_str(frame, "turn_id")?;
            let field = frame
                .get("field")
                .and_then(Value::as_str)
                .unwrap_or("final");
            let offset_bytes = frame
                .get("offset_bytes")
                .and_then(Value::as_u64)
                .unwrap_or(0) as usize;
            let max_bytes = frame
                .get("max_bytes")
                .and_then(Value::as_u64)
                .unwrap_or(32_768) as usize;
            shared
                .sessions
                .get_turn_text(turn_id, field, offset_bytes, max_bytes)
        }
        "resume_queue" => {
            let session_id = req_str(frame, "session_id")?;
            shared.sessions.resume_queue(session_id)
        }
        "send_message" => {
            let session_id = req_str(frame, "session_id")?.to_owned();
            let client_msg_id = req_str(frame, "client_msg_id")?.to_owned();
            let prompt_text = req_str(frame, "prompt_text")?.to_owned();
            let (turn, replayed) =
                shared
                    .sessions
                    .send_message(session_id, client_msg_id, prompt_text)?;
            let mut v = crate::sessions::manager::summarize_turn_json(&turn, 4_096);
            if let Some(obj) = v.as_object_mut() {
                obj.insert("replayed".to_owned(), Value::Bool(replayed));
            }
            Ok(v)
        }
        "cancel_turn" => {
            let turn_id = req_str(frame, "turn_id")?;
            let session_id = frame
                .get("session_id")
                .and_then(Value::as_str)
                .unwrap_or("");
            shared
                .sessions
                .cancel_turn(session_id, turn_id, Duration::from_millis(3_000))
        }
        "answer_approval" => shared.sessions.answer_approval(
            req_str(frame, "approval_id")?,
            req_str(frame, "session_id")?,
            req_str(frame, "turn_id")?,
            req_str(frame, "decision")?,
        ),
        "bind_team_participant" => shared.sessions.bind_team_participant(
            req_str(frame, "session_id")?,
            req_str(frame, "run_id")?,
            req_str(frame, "participant_id")?,
        ),
        "unbind_team_participant" => shared
            .sessions
            .unbind_team_participant(req_str(frame, "session_id")?),
        "list_task_turns" => {
            let text = |key: &str| frame.get(key).and_then(Value::as_str).map(str::to_owned);
            let session_id = text("session_id");
            let run_task = text("run_id").zip(text("task_id"));
            if session_id.is_none() && run_task.is_none() {
                return Err(CoordError::invalid_input(
                    "session_id or both run_id and task_id are required",
                ));
            }
            let offset = frame.get("offset").and_then(Value::as_u64).unwrap_or(0) as usize;
            let limit = frame.get("limit").and_then(Value::as_u64).unwrap_or(50) as usize;
            shared
                .sessions
                .list_task_turns(session_id, run_task, offset, limit)
                .map(Value::Array)
        }
        "start_team_run" => {
            let sessions: Vec<String> = frame
                .get("session_ids")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect();
            let handles = frame
                .get("handles")
                .map(|v| serde_json::from_value(v.clone()))
                .transpose()
                .map_err(|_| CoordError::invalid_input("invalid team handles"))?;
            shared.sessions.start_team_run_named(
                req_str(frame, "goal")?,
                &sessions,
                req_str(frame, "leader_session_id")?,
                frame.get("start").and_then(Value::as_bool).unwrap_or(false),
                handles,
            )
        }
        "start_team_work" => shared
            .sessions
            .start_team_work(req_str(frame, "project_id")?, req_str(frame, "run_id")?),
        "handoff_task" => {
            let text = |key: &str| frame.get(key).and_then(Value::as_str);
            shared.sessions.handoff_task(crate::sessions::HandoffOrder {
                source_session_id: req_str(frame, "source_session_id")?,
                target_session_id: req_str(frame, "target_session_id")?,
                task_id: req_str(frame, "task_id")?,
                reason: text("reason").unwrap_or(""),
                unverified: text("unverified"),
                start: frame.get("start").and_then(Value::as_bool).unwrap_or(false),
            })
        }
        "stop_session" => {
            let session_id = req_str(frame, "session_id")?;
            shared
                .sessions
                .stop_session(session_id, Duration::from_millis(3_000))
        }
        "create_run" => {
            let request_id = req_str(frame, "request_id")?.to_owned();
            let project_id = req_str(frame, "project_id")?.to_owned();
            let goal = req_str(frame, "goal")?.to_owned();
            let leader = req_str(frame, "leader")?.to_owned();
            let participants: Vec<String> = frame
                .get("participants")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(Value::as_str)
                        .map(str::to_owned)
                        .collect()
                })
                .unwrap_or_default();
            let edges: Vec<(String, String)> = frame
                .get("edges")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|e| {
                            let from = e.get(0)?.as_str()?.to_owned();
                            let to = e.get(1)?.as_str()?.to_owned();
                            Some((from, to))
                        })
                        .collect()
                })
                .unwrap_or_default();
            let info = shared.service.create_run(
                request_id,
                OperatorRunSpec {
                    project_id,
                    goal,
                    participants,
                    leader,
                    edges,
                },
            )?;
            serde_json::to_value(info).map_err(|e| CoordError::storage_unavailable(e.to_string()))
        }
        "list_runs" => {
            let offset = frame.get("offset").and_then(Value::as_u64).unwrap_or(0) as usize;
            let limit = frame.get("limit").and_then(Value::as_u64).unwrap_or(50) as usize;
            Ok(Value::Array(shared.sessions.list_runs_page(offset, limit)?))
        }
        "inspect_run" => {
            let project_id = req_str(frame, "project_id")?.to_owned();
            let run_id = req_str(frame, "run_id")?.to_owned();
            let insp = shared.service.inspect_run(project_id, run_id)?;
            serde_json::to_value(insp).map_err(|e| CoordError::storage_unavailable(e.to_string()))
        }
        "issue_attach_invite" => {
            let project_id = req_str(frame, "project_id")?;
            let run_id = req_str(frame, "run_id")?;
            let session_id = req_str(frame, "session_id")?;
            let mode = frame
                .get("mode")
                .and_then(Value::as_str)
                .unwrap_or("worker")
                .to_owned();
            let allow_replace = frame
                .get("allow_replace")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let member = shared.service.validate_member_for_invite(
                project_id.to_owned(),
                run_id.to_owned(),
                session_id.to_owned(),
            )?;
            let role = if member.role == ParticipantRole::Leader {
                ParticipantRole::Leader
            } else {
                ParticipantRole::Worker
            };
            let req_id = frame
                .get("request_id")
                .and_then(Value::as_str)
                .map(str::to_owned)
                .unwrap_or_else(|| {
                    format!(
                        "attach-{}",
                        hex_encode(&random_bytes::<6>().unwrap_or([0u8; 6]))
                    )
                });
            let issued = shared
                .invites
                .lock()
                .expect("invites")
                .issue_invite(
                    req_id,
                    batonloom_core::ProjectId::new(project_id),
                    batonloom_core::RunId::new(run_id),
                    batonloom_core::SessionId::new(session_id),
                    mode,
                    allow_replace,
                )
                .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
            let cmd = format!(
                "batonloom mcp --state-dir \"{}\" --invite-file \"{}\"",
                shared.state_dir.display(),
                issued.invite_file
            );
            Ok(json!({
                "invite_id": issued.invite_id,
                "invite_file": issued.invite_file,
                "expires_in_ms": issued.expires_in_ms,
                "role": role.as_str(),
                "mcp_command": cmd,
                "model": "unknown",
                "capabilities": "unknown",
                "managed": false,
                "note": "Attached session runs externally; BatonLoom does not manage or stop that process.",
            }))
        }
        "snapshot" => shared.sessions.snapshot(),
        "events_since" => {
            let after_seq = frame.get("after_seq").and_then(Value::as_u64).unwrap_or(0);
            let limit = frame.get("limit").and_then(Value::as_u64).unwrap_or(200) as usize;
            let events = shared.sessions.events_since(after_seq, limit)?;
            let mut out = Vec::new();
            let mut bytes: usize = 0;
            const EV_BUDGET: usize = 128 * 1024;
            for ev in events {
                let v = serde_json::to_value(&ev)
                    .map_err(|e| CoordError::storage_unavailable(e.to_string()))?;
                let sz = serde_json::to_vec(&v).map(|b| b.len()).unwrap_or(128);
                if bytes + sz > EV_BUDGET && !out.is_empty() {
                    break;
                }
                bytes += sz;
                out.push(v);
            }
            Ok(Value::Array(out))
        }
        "shutdown" => {
            let sess_summary = shared.sessions.shutdown_bounded(Duration::from_secs(3));
            (shared.trigger_daemon_shutdown)();
            Ok(json!({
                "shutting_down": true,
                "sessions": sess_summary,
            }))
        }
        other => Err(CoordError::new(
            CoordErrorCode::InvalidInput,
            false,
            format!("unknown operator op '{other}'"),
        )),
    }
}

/// Client for the private operator IPC endpoint (used by `batonloom work` TUI and tests).
pub struct OperatorClient {
    reader: FrameReader<LocalReader>,
    writer: LocalWriter,
    next_id: u64,
}

impl OperatorClient {
    pub fn connect(state_dir: &Path) -> Result<Self> {
        let secret_path = state_dir.join(OPERATOR_SECRET_FILE_NAME);
        let secret_bytes = read_verified_owner_only_file(&secret_path)
            .context("operator credential file missing or unsafe")?;
        let cred = String::from_utf8(secret_bytes)
            .context("invalid operator credential encoding")?
            .trim()
            .to_owned();
        let (stream, _meta) = LocalStream::connect_named(state_dir, OPERATOR_ENDPOINT_FILE_NAME)
            .context("cannot connect to operator IPC endpoint")?;
        let (mut reader, mut writer, _sh) = stream.split();
        let _ = reader.set_read_timeout(Some(Duration::from_secs(10)));
        let _ = writer.set_write_timeout(Some(Duration::from_secs(5)));
        let mut fr = FrameReader::new(reader);
        write_frame(
            &mut writer,
            &json!({
                "v": 1,
                "id": "auth-1",
                "op": "operator_auth",
                "protocol": OPERATOR_PROTOCOL_VERSION,
                "credential": cred,
            }),
        )?;
        let resp = fr
            .read_json()
            .map_err(|e| anyhow::anyhow!("operator auth read failed: {e}"))?
            .ok_or_else(|| anyhow::anyhow!("operator IPC closed during auth"))?;
        if resp.get("ok").and_then(Value::as_bool) != Some(true) {
            bail!(
                "operator authentication rejected: {}",
                resp.get("error")
                    .and_then(|e| e.get("message"))
                    .and_then(Value::as_str)
                    .unwrap_or("denied")
            );
        }
        Ok(Self {
            reader: fr,
            writer,
            next_id: 2,
        })
    }

    pub fn call(&mut self, op: &str, mut params: Value) -> Result<Value> {
        let id = format!("op-{}", self.next_id);
        self.next_id += 1;
        let Some(obj) = params.as_object_mut() else {
            bail!("operator params must be a JSON object");
        };
        obj.insert("v".to_owned(), json!(1));
        obj.insert("id".to_owned(), json!(id));
        obj.insert("op".to_owned(), json!(op));
        write_frame(&mut self.writer, &params)?;
        // These operations run Git or hash large programs, which can be slow on an old disk.
        let wait = match op {
            "create_session"
            | "remove_worktree"
            | "handoff_task"
            | "start_team_run"
            | "start_team_work"
            | "inspect_git_isolation"
            | "worktree_status"
            | "diff_worktree"
            | "inspect_trust_target"
            | "grant_trust"
            | "session_settings"
            | "agent_info"
            | "preview_plan" => 120,
            _ => 10,
        };
        let resp = self
            .reader
            .read_json_with_deadlines(Some(Duration::from_secs(wait)), Duration::from_secs(10))
            .map_err(|e| anyhow::anyhow!("operator read error: {e}"))?
            .ok_or_else(|| anyhow::anyhow!("operator IPC closed"))?;
        if resp.get("ok").and_then(Value::as_bool) == Some(true) {
            Ok(resp.get("result").cloned().unwrap_or(Value::Null))
        } else {
            let code = resp
                .get("error")
                .and_then(|e| e.get("code"))
                .and_then(Value::as_str)
                .unwrap_or("error");
            let msg = resp
                .get("error")
                .and_then(|e| e.get("message"))
                .and_then(Value::as_str)
                .unwrap_or("operator error");
            bail!("{code}: {msg}");
        }
    }

    pub fn subscribe(&mut self, after_seq: u64) -> Result<()> {
        let _ = self.call("subscribe", json!({ "after_seq": after_seq }))?;
        Ok(())
    }

    pub fn read_event(&mut self, timeout: Duration) -> Result<Option<Value>> {
        match self.reader.read_json_with_deadlines(Some(timeout), timeout) {
            Ok(Some(v)) => Ok(Some(v)),
            Ok(None) => bail!("operator IPC closed"),
            Err(FrameError::TimedOut) => Ok(None),
            Err(FrameError::Io(e))
                if e.kind() == std::io::ErrorKind::TimedOut
                    || e.kind() == std::io::ErrorKind::WouldBlock =>
            {
                Ok(None)
            }
            Err(e) => bail!("observer read error: {e}"),
        }
    }
}
