use crate::coordination::{
    CallerContext, CoordError, CoordErrorCode, CoordinationService, DEFAULT_LEASE_TTL_MS,
    DEFAULT_OFFER_TTL_MS, MAX_CONNECTIONS, MAX_INFLIGHT_PER_BRIDGE, MAX_REPLIES_PER_CONN,
    MAX_WAIT_TIMEOUT_MS, OperatorRunSpec, ParticipantRole, ServiceConfig, WaitResult,
};
use crate::ipc::framing::{FrameError, FrameReader, write_frame};
use crate::ipc::invite::{DEFAULT_INVITE_TTL_MS, InviteManager};
use crate::ipc::transport::{
    IoShutdown, LocalListener, LocalStream, current_owner_id, remove_endpoint_metadata,
    validate_private_state_dir,
};
use anyhow::{Context, Result, bail};
use batonloom_core::{Clock, ProjectId, RunId, SessionId, SystemClock};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::Duration;

pub const DEFAULT_IPC_HANDSHAKE_TIMEOUT_MS: u64 = 3_000;
pub const DEFAULT_IPC_IO_TIMEOUT_MS: u64 = 2_000;
pub const APP_PROTOCOL_VERSION: &str = "0.1";

#[derive(Debug, Clone)]
pub struct DaemonConfig {
    pub state_dir: PathBuf,
    pub offer_ttl_ms: u64,
    pub lease_ttl_ms: u64,
    pub heartbeat_interval_ms: Option<u64>,
    pub invite_ttl_ms: u64,
    pub ipc_handshake_timeout_ms: u64,
    pub ipc_io_timeout_ms: u64,
    pub control_stdio: bool,
    pub operator_ipc: bool,
}

impl DaemonConfig {
    pub fn new(state_dir: PathBuf) -> Self {
        Self {
            state_dir,
            offer_ttl_ms: DEFAULT_OFFER_TTL_MS,
            lease_ttl_ms: DEFAULT_LEASE_TTL_MS,
            heartbeat_interval_ms: None,
            invite_ttl_ms: DEFAULT_INVITE_TTL_MS,
            ipc_handshake_timeout_ms: DEFAULT_IPC_HANDSHAKE_TIMEOUT_MS,
            ipc_io_timeout_ms: DEFAULT_IPC_IO_TIMEOUT_MS,
            control_stdio: true,
            operator_ipc: false,
        }
    }
}

type SessionKey = (ProjectId, RunId, SessionId);

struct LiveConnection {
    instance_id: String,
    generation: u64,
    shutdown: IoShutdown,
}

struct DaemonState {
    service: CoordinationService,
    invites: Arc<Mutex<InviteManager>>,
    sessions: crate::sessions::SessionManager,
    connections: Mutex<BTreeMap<SessionKey, LiveConnection>>,
    active_conn_count: AtomicUsize,
    shutting_down: Arc<AtomicBool>,
    owner_id: String,
    daemon_generation: u64,
    ipc_handshake_timeout: Duration,
    ipc_io_timeout: Duration,
    listener: Arc<LocalListener>,
    state_dir: PathBuf,
}

impl DaemonState {
    fn register_connection(&self, ctx: &CallerContext, shutdown: IoShutdown) {
        let key = (
            ctx.project_id.clone(),
            ctx.run_id.clone(),
            ctx.session_id.clone(),
        );
        let prev = {
            let mut map = self.connections.lock().expect("conn map");
            map.insert(
                key,
                LiveConnection {
                    instance_id: ctx.instance_id.clone(),
                    generation: ctx.generation,
                    shutdown,
                },
            )
        };
        if let Some(old) = prev {
            // Fence previous generation transport immediately.
            old.shutdown.trigger();
        }
    }

    fn unregister_connection(&self, ctx: &CallerContext) {
        let key = (
            ctx.project_id.clone(),
            ctx.run_id.clone(),
            ctx.session_id.clone(),
        );
        let mut map = self.connections.lock().expect("conn map");
        let matches = map
            .get(&key)
            .is_some_and(|c| c.instance_id == ctx.instance_id && c.generation == ctx.generation);
        if matches {
            map.remove(&key);
        }
    }

    fn fence_session_connection(&self, project_id: &str, run_id: &str, session_id: &str) {
        let key = (
            ProjectId::new(project_id),
            RunId::new(run_id),
            SessionId::new(session_id),
        );
        let removed = self.connections.lock().expect("conn map").remove(&key);
        if let Some(conn) = removed {
            conn.shutdown.trigger();
        }
    }

    fn trigger_shutdown(&self) {
        self.shutting_down.store(true, Ordering::SeqCst);
        self.listener.signal_shutdown();
        let conns: Vec<LiveConnection> = {
            let mut map = self.connections.lock().expect("conn map");
            std::mem::take(&mut *map).into_values().collect()
        };
        for c in conns {
            c.shutdown.trigger();
        }
    }

    fn status_payload(&self) -> Value {
        let stats = self.service.queue_stats();
        json!({
            "ready": !self.shutting_down.load(Ordering::SeqCst),
            "version": env!("CARGO_PKG_VERSION"),
            "daemon_generation": self.daemon_generation,
            "queue_depth": stats.pending_commands,
            "active_waits": stats.active_waits,
            "active_connections": self.active_conn_count.load(Ordering::SeqCst).saturating_sub(1),
            "degraded": stats.degraded,
            "daemon_model_dispatches": self.service.daemon_model_dispatches(),
        })
    }
}

pub fn run_daemon_serve(config: DaemonConfig) -> Result<()> {
    if !config.control_stdio && !config.operator_ipc {
        bail!("--control-stdio or --operator-ipc is required for foreground operator control");
    }
    if config.offer_ttl_ms < 50
        || config.lease_ttl_ms < 50
        || config.invite_ttl_ms < 50
        || config.ipc_handshake_timeout_ms < 50
        || config.ipc_io_timeout_ms < 50
    {
        bail!("TTL and IPC timeout values must be at least 50 ms");
    }
    if let Some(hb) = config.heartbeat_interval_ms {
        if hb < 20 {
            bail!("heartbeat_interval_ms must be at least 20 ms");
        }
        if hb > config.lease_ttl_ms / 2 {
            bail!(
                "heartbeat_interval_ms ({hb} ms) must not exceed half of lease_ttl_ms ({} ms, max {} ms)",
                config.lease_ttl_ms,
                config.lease_ttl_ms / 2
            );
        }
    }
    let state_dir = validate_private_state_dir(&config.state_dir)
        .context("invalid private daemon state directory")?;
    let db_path = state_dir.join("live.db");
    let clock: Arc<dyn Clock> = Arc::new(SystemClock::new());
    let svc_cfg = ServiceConfig {
        offer_ttl_ms: config.offer_ttl_ms,
        lease_ttl_ms: config.lease_ttl_ms,
        heartbeat_interval_ms: config.heartbeat_interval_ms,
        busy_timeout_ms: 5_000,
        ..ServiceConfig::default()
    };

    let service = match CoordinationService::open_live(&db_path, Arc::clone(&clock), svc_cfg) {
        Ok(svc) => svc,
        Err(err) => {
            let msg = format!("{err:#}");
            if msg.contains("already in use")
                || msg.contains("already locked")
                || msg.contains("another process")
                || msg.contains("lock")
            {
                bail!(
                    "daemon already running for {} (run `batonloom daemon status --state-dir {}`): {msg}",
                    state_dir.display(),
                    state_dir.display()
                );
            }
            return Err(err);
        }
    };

    let daemon_generation = service.daemon_generation();
    let owner_id = current_owner_id()?;
    let invites = InviteManager::new(
        &state_dir,
        daemon_generation,
        config.invite_ttl_ms,
        Arc::clone(&clock),
    )?;
    let listener = Arc::new(LocalListener::bind(&state_dir, daemon_generation)?);
    let transport_name = listener.metadata.transport.clone();
    let sessions = crate::sessions::SessionManager::new(service.clone(), state_dir.clone())
        .map_err(|e| anyhow::anyhow!("failed to initialize session manager: {}", e.message))?;
    let invites_arc = Arc::new(Mutex::new(invites));
    sessions.set_invite_manager(Arc::clone(&invites_arc));
    let shutting_down = Arc::new(AtomicBool::new(false));

    let state = Arc::new(DaemonState {
        service,
        invites: Arc::clone(&invites_arc),
        sessions: sessions.clone(),
        connections: Mutex::new(BTreeMap::new()),
        active_conn_count: AtomicUsize::new(0),
        shutting_down: Arc::clone(&shutting_down),
        owner_id,
        daemon_generation,
        ipc_handshake_timeout: Duration::from_millis(config.ipc_handshake_timeout_ms),
        ipc_io_timeout: Duration::from_millis(config.ipc_io_timeout_ms),
        listener: Arc::clone(&listener),
        state_dir: state_dir.clone(),
    });

    let mut operator_server = if config.operator_ipc {
        let trigger_state = Arc::clone(&state);
        Some(crate::ipc::operator::OperatorIpcServer::start(
            &state_dir,
            daemon_generation,
            state.service.clone(),
            sessions.clone(),
            Arc::clone(&invites_arc),
            Duration::from_millis(config.ipc_handshake_timeout_ms),
            Duration::from_millis(config.ipc_io_timeout_ms),
            Arc::clone(&shutting_down),
            Arc::new(move || trigger_state.trigger_shutdown()),
        )?)
    } else {
        None
    };

    // Spawn IPC accept loop.
    let accept_state = Arc::clone(&state);
    let accept_handle = thread::Builder::new()
        .name("batonloom-ipc-accept".to_owned())
        .spawn(move || accept_loop(accept_state))
        .context("failed to spawn IPC accept thread")?;

    // Emit explicit ready frame when --control-stdio is active.
    if config.control_stdio {
        let stdout = io::stdout();
        let mut out = stdout.lock();
        write_frame(
            &mut out,
            &json!({
                "v": 1,
                "event": "ready",
                "daemon_generation": daemon_generation,
                "pid": std::process::id(),
                "state_dir": state_dir.to_string_lossy(),
                "transport": transport_name,
                "operator_ipc": config.operator_ipc,
            }),
        )?;
    }

    // Run operator control loop on private stdin/stdout, or wait for operator IPC shutdown.
    let control_res = if config.control_stdio {
        operator_control_loop(&state)
    } else {
        while !state.shutting_down.load(Ordering::SeqCst) {
            thread::sleep(Duration::from_millis(50));
        }
        Ok(())
    };

    // Bounded shutdown sequence: stop managed sessions, operator IPC, agent IPC, purge invites, confirm writer exit.
    let _ = sessions.shutdown_bounded(Duration::from_secs(3));
    if let Some(ref mut op_srv) = operator_server {
        op_srv.shutdown();
    }
    state.trigger_shutdown();
    let summary = state.service.shutdown_bounded(Duration::from_secs(3));
    let _ = accept_handle.join();
    state.invites.lock().expect("invites").purge_all_files();
    remove_endpoint_metadata(&state.state_dir, state.daemon_generation);
    if summary.timed_out {
        let _ = writeln!(
            io::stderr(),
            "daemon shutdown timed out: unconfirmed_commands={} degraded={}",
            summary.unconfirmed_commands,
            summary.degraded
        );
    }
    control_res
}

/// Passive same-user status check. Never starts a daemon or opens SQLite.
pub fn run_daemon_status(state_dir: &Path) -> Result<Value> {
    let (stream, _meta) = LocalStream::connect(state_dir)
        .context("failed to connect to local daemon for status check")?;
    let (reader, mut writer, _shutdown) = stream.split();
    write_frame(
        &mut writer,
        &json!({
            "v": 1,
            "id": "status-1",
            "op": "status",
        }),
    )?;
    let mut fr = FrameReader::new(reader);
    let resp = fr
        .read_json()
        .map_err(|e| anyhow::anyhow!("invalid status response frame: {e}"))?
        .context("daemon closed connection before sending status reply")?;
    if resp.get("ok").and_then(Value::as_bool) != Some(true) {
        bail!("daemon status returned error: {resp}");
    }
    resp.get("result")
        .cloned()
        .context("daemon status response missing result")
}
fn accept_loop(state: Arc<DaemonState>) {
    while !state.shutting_down.load(Ordering::SeqCst) {
        match state.listener.accept() {
            Ok(Some(stream)) => {
                let prev = state.active_conn_count.fetch_add(1, Ordering::SeqCst);
                if prev >= MAX_CONNECTIONS {
                    state.active_conn_count.fetch_sub(1, Ordering::SeqCst);
                    let (_r, mut w, _s) = stream.split();
                    let _ = write_frame(
                        &mut w,
                        &err_frame(
                            None,
                            CoordErrorCode::Backpressure,
                            true,
                            "max connections reached",
                        ),
                    );
                    continue;
                }
                let conn_state = Arc::clone(&state);
                let spawned = thread::Builder::new()
                    .name("batonloom-ipc-conn".to_owned())
                    .spawn(move || {
                        handle_ipc_connection(conn_state.clone(), stream);
                        conn_state.active_conn_count.fetch_sub(1, Ordering::SeqCst);
                    });
                if spawned.is_err() {
                    state.active_conn_count.fetch_sub(1, Ordering::SeqCst);
                }
            }
            Ok(None) => break,
            Err(err) => {
                if !state.shutting_down.load(Ordering::SeqCst) {
                    let _ = writeln!(
                        io::stderr(),
                        "ipc accept rejected connection: {}",
                        scrub(&err.to_string())
                    );
                }
            }
        }
    }
}

fn scrub(input: &str) -> String {
    let mut s = input.replace(['\r', '\n'], " ");
    if s.len() > 240 {
        s.truncate(240);
    }
    s
}

fn ok_frame(id: Option<&str>, result: Value) -> Value {
    json!({
        "v": 1,
        "id": id.unwrap_or(""),
        "ok": true,
        "result": result,
    })
}

fn err_frame(id: Option<&str>, code: CoordErrorCode, retryable: bool, message: &str) -> Value {
    json!({
        "v": 1,
        "id": id.unwrap_or(""),
        "ok": false,
        "error": {
            "code": code,
            "retryable": retryable,
            "message": scrub(message),
        }
    })
}

fn coord_err_frame(id: Option<&str>, err: &CoordError) -> Value {
    err_frame(id, err.code, err.retryable, &err.message)
}

fn permitted_actions(role: ParticipantRole) -> Vec<&'static str> {
    match role {
        ParticipantRole::Leader => vec![
            "session_list",
            "task_create",
            "task_assign",
            "task_get",
            "task_review",
            "inbox_wait",
            "event_ack",
            "task_cancel",
            "cancel_wait",
        ],
        ParticipantRole::Worker => vec![
            "task_get",
            "inbox_wait",
            "event_ack",
            "offer_decline",
            "task_claim",
            "task_renew",
            "task_checkpoint",
            "task_submit",
            "cancel_wait",
        ],
    }
}

fn operator_control_loop(state: &Arc<DaemonState>) -> Result<()> {
    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut reader = FrameReader::new(stdin.lock());
    let mut out = stdout.lock();

    loop {
        if state.shutting_down.load(Ordering::SeqCst) {
            break;
        }
        let frame = match reader.read_json() {
            Ok(Some(v)) => v,
            Ok(None) => break,
            Err(e) => {
                let _ = write_frame(
                    &mut out,
                    &err_frame(None, CoordErrorCode::InvalidInput, false, &e.to_string()),
                );
                continue;
            }
        };

        let Some(obj) = frame.as_object() else {
            let _ = write_frame(
                &mut out,
                &err_frame(
                    None,
                    CoordErrorCode::InvalidInput,
                    false,
                    "control frame must be an object",
                ),
            );
            continue;
        };
        let id = obj.get("id").and_then(Value::as_str);
        if obj.get("v").and_then(Value::as_u64) != Some(1) {
            let _ = write_frame(
                &mut out,
                &err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "control frame requires v=1",
                ),
            );
            continue;
        }
        let Some(op) = obj.get("op").and_then(Value::as_str) else {
            let _ = write_frame(
                &mut out,
                &err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "control frame missing op",
                ),
            );
            continue;
        };
        let args = obj.get("args").and_then(Value::as_object);

        let (reply, should_exit) = match op {
            "create_run" => (handle_ctl_create_run(state, id, obj, args), false),
            "issue_invite" => (handle_ctl_issue_invite(state, id, obj, args), false),
            "inspect_run" => (handle_ctl_inspect_run(state, id, args), false),
            "revoke_connection" => (handle_ctl_revoke_connection(state, id, obj, args), false),
            "shutdown" => {
                // Trigger bounded shutdown BEFORE replying so caller receives truthful summary (B-R4).
                state.trigger_shutdown();
                let summary = state.service.shutdown_bounded(Duration::from_secs(3));
                let payload = json!({
                    "shutting_down": true,
                    "daemon_generation": state.daemon_generation,
                    "writer_exited": summary.writer_exited,
                    "timed_out": summary.timed_out,
                    "cancelled_waits": summary.cancelled_waits,
                    "unconfirmed_commands": summary.unconfirmed_commands,
                    "degraded": summary.degraded,
                    "last_error": summary.last_error,
                });
                let frame = if summary.timed_out {
                    err_frame(
                        id,
                        CoordErrorCode::ShuttingDown,
                        true,
                        "shutdown timed out waiting for writer exit",
                    )
                } else {
                    ok_frame(id, payload)
                };
                (frame, true)
            }
            _ => (
                err_frame(
                    id,
                    CoordErrorCode::PolicyDenied,
                    false,
                    "unknown operator control operation",
                ),
                false,
            ),
        };

        let _ = write_frame(&mut out, &reply);
        if should_exit {
            break;
        }
    }
    Ok(())
}

/// Enforce application protocol `"0.1"` and a valid `request_id` on every versioned mutation (B-R3).
fn require_mutation_envelope(
    envelope: &serde_json::Map<String, Value>,
) -> Result<String, CoordError> {
    match envelope.get("protocol") {
        Some(Value::String(ver)) if ver == APP_PROTOCOL_VERSION => {}
        Some(Value::String(_)) => {
            return Err(CoordError::invalid_input(format!(
                "unsupported application protocol version; expected {APP_PROTOCOL_VERSION}"
            )));
        }
        Some(_) => {
            return Err(CoordError::invalid_input("protocol field must be a string"));
        }
        None => {
            return Err(CoordError::invalid_input(format!(
                "mutating request requires protocol \"{APP_PROTOCOL_VERSION}\""
            )));
        }
    }
    let req_id = require_str(envelope, "request_id")?;
    if req_id.len() > 256 || req_id.chars().any(|c| c.is_control()) {
        return Err(CoordError::invalid_input("invalid request_id"));
    }
    Ok(req_id.to_owned())
}

fn require_str<'a>(
    map: &'a serde_json::Map<String, Value>,
    key: &str,
) -> Result<&'a str, CoordError> {
    let val = map
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| CoordError::invalid_input(format!("missing or non-string field '{key}'")))?;
    if val.trim().is_empty() {
        return Err(CoordError::invalid_input(format!(
            "field '{key}' must not be empty"
        )));
    }
    Ok(val)
}

fn require_str_vec(
    map: &serde_json::Map<String, Value>,
    key: &str,
) -> Result<Vec<String>, CoordError> {
    let arr = map
        .get(key)
        .and_then(Value::as_array)
        .ok_or_else(|| CoordError::invalid_input(format!("missing or non-array field '{key}'")))?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let s = item.as_str().ok_or_else(|| {
            CoordError::invalid_input(format!("field '{key}' must contain strings"))
        })?;
        out.push(s.to_owned());
    }
    Ok(out)
}

fn handle_ctl_create_run(
    state: &Arc<DaemonState>,
    id: Option<&str>,
    envelope: &serde_json::Map<String, Value>,
    args: Option<&serde_json::Map<String, Value>>,
) -> Value {
    let req_id = match require_mutation_envelope(envelope) {
        Ok(s) => s,
        Err(e) => return coord_err_frame(id, &e),
    };
    let Some(args) = args else {
        return err_frame(
            id,
            CoordErrorCode::InvalidInput,
            false,
            "create_run requires args object",
        );
    };
    let project_id = match require_str(args, "project_id") {
        Ok(s) => s.to_owned(),
        Err(e) => return coord_err_frame(id, &e),
    };
    let goal = match require_str(args, "goal") {
        Ok(s) => s.to_owned(),
        Err(e) => return coord_err_frame(id, &e),
    };
    let participants = match require_str_vec(args, "participants") {
        Ok(v) => v,
        Err(e) => return coord_err_frame(id, &e),
    };
    let leader = match require_str(args, "leader") {
        Ok(s) => s.to_owned(),
        Err(e) => return coord_err_frame(id, &e),
    };
    let mut edges = Vec::new();
    if let Some(raw_edges) = args.get("edges") {
        let Some(arr) = raw_edges.as_array() else {
            return err_frame(
                id,
                CoordErrorCode::InvalidInput,
                false,
                "edges must be an array of [from, to] pairs",
            );
        };
        for pair in arr {
            let Some(p) = pair.as_array() else {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "edge must be a 2-element array",
                );
            };
            if p.len() != 2 {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "edge must have length 2",
                );
            }
            let (Some(a), Some(b)) = (p[0].as_str(), p[1].as_str()) else {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "edge endpoints must be strings",
                );
            };
            edges.push((a.to_owned(), b.to_owned()));
        }
    }
    let spec = OperatorRunSpec {
        project_id,
        goal,
        participants,
        leader,
        edges,
    };
    match state.service.create_run(req_id, spec) {
        Ok(info) => match serde_json::to_value(info) {
            Ok(v) => ok_frame(id, v),
            Err(e) => err_frame(id, CoordErrorCode::StorageUnavailable, true, &e.to_string()),
        },
        Err(e) => coord_err_frame(id, &e),
    }
}

fn handle_ctl_issue_invite(
    state: &Arc<DaemonState>,
    id: Option<&str>,
    envelope: &serde_json::Map<String, Value>,
    args: Option<&serde_json::Map<String, Value>>,
) -> Value {
    let req_id = match require_mutation_envelope(envelope) {
        Ok(s) => s,
        Err(e) => return coord_err_frame(id, &e),
    };
    let Some(args) = args else {
        return err_frame(
            id,
            CoordErrorCode::InvalidInput,
            false,
            "issue_invite requires args object",
        );
    };
    let project_id = match require_str(args, "project_id") {
        Ok(s) => s.to_owned(),
        Err(e) => return coord_err_frame(id, &e),
    };
    let run_id = match require_str(args, "run_id") {
        Ok(s) => s.to_owned(),
        Err(e) => return coord_err_frame(id, &e),
    };
    let session_id = match require_str(args, "session_id") {
        Ok(s) => s.to_owned(),
        Err(e) => return coord_err_frame(id, &e),
    };
    let mode = args
        .get("mode")
        .and_then(Value::as_str)
        .unwrap_or("agent")
        .to_owned();
    if mode != "agent" {
        return err_frame(
            id,
            CoordErrorCode::InvalidInput,
            false,
            "unsupported invite mode",
        );
    }
    let allow_replace = args
        .get("allow_replace")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if let Err(e) = state.service.validate_member_for_invite(
        project_id.clone(),
        run_id.clone(),
        session_id.clone(),
    ) {
        return coord_err_frame(id, &e);
    }
    match state.invites.lock().expect("invites").issue_invite(
        req_id,
        ProjectId::new(project_id),
        RunId::new(run_id),
        SessionId::new(session_id),
        mode,
        allow_replace,
    ) {
        Ok(issued) => ok_frame(id, serde_json::to_value(issued).unwrap_or(Value::Null)),
        Err(err) => {
            let msg = err.to_string();
            let code = if msg.starts_with("ID_REUSE") {
                CoordErrorCode::IdReuse
            } else {
                CoordErrorCode::Conflict
            };
            err_frame(id, code, false, &msg)
        }
    }
}

fn handle_ctl_inspect_run(
    state: &Arc<DaemonState>,
    id: Option<&str>,
    args: Option<&serde_json::Map<String, Value>>,
) -> Value {
    let Some(args) = args else {
        return err_frame(
            id,
            CoordErrorCode::InvalidInput,
            false,
            "inspect_run requires args object",
        );
    };
    let project_id = match require_str(args, "project_id") {
        Ok(s) => s.to_owned(),
        Err(e) => return coord_err_frame(id, &e),
    };
    let run_id = match require_str(args, "run_id") {
        Ok(s) => s.to_owned(),
        Err(e) => return coord_err_frame(id, &e),
    };
    match state.service.inspect_run(project_id, run_id) {
        Ok(info) => ok_frame(id, serde_json::to_value(info).unwrap_or(Value::Null)),
        Err(e) => coord_err_frame(id, &e),
    }
}

fn handle_ctl_revoke_connection(
    state: &Arc<DaemonState>,
    id: Option<&str>,
    envelope: &serde_json::Map<String, Value>,
    args: Option<&serde_json::Map<String, Value>>,
) -> Value {
    let _req_id = match require_mutation_envelope(envelope) {
        Ok(s) => s,
        Err(e) => return coord_err_frame(id, &e),
    };
    let Some(args) = args else {
        return err_frame(
            id,
            CoordErrorCode::InvalidInput,
            false,
            "revoke_connection requires args object",
        );
    };
    let project_id = match require_str(args, "project_id") {
        Ok(s) => s.to_owned(),
        Err(e) => return coord_err_frame(id, &e),
    };
    let run_id = match require_str(args, "run_id") {
        Ok(s) => s.to_owned(),
        Err(e) => return coord_err_frame(id, &e),
    };
    let session_id = match require_str(args, "session_id") {
        Ok(s) => s.to_owned(),
        Err(e) => return coord_err_frame(id, &e),
    };
    let res =
        state
            .service
            .revoke_connection(project_id.clone(), run_id.clone(), session_id.clone());
    // Fence live transport immediately even if write returned an error? Only after commit succeeded.
    match res {
        Ok(val) => {
            state.fence_session_connection(&project_id, &run_id, &session_id);
            ok_frame(id, val)
        }
        Err(e) => coord_err_frame(id, &e),
    }
}
fn handle_ipc_connection(state: Arc<DaemonState>, stream: LocalStream) {
    let (reader, mut writer, io_shutdown) = stream.split();
    let _ = writer.set_write_timeout(Some(state.ipc_io_timeout));
    let mut fr = FrameReader::new(reader);

    // First frame must arrive within handshake deadline (B-R4).
    let first = match fr
        .read_json_with_deadlines(Some(state.ipc_handshake_timeout), state.ipc_io_timeout)
    {
        Ok(Some(v)) => v,
        Ok(None) => return,
        Err(FrameError::TimedOut) => return,
        Err(e) => {
            let mut w = writer;
            let _ = write_frame(
                &mut w,
                &err_frame(None, CoordErrorCode::InvalidInput, false, &e.to_string()),
            );
            return;
        }
    };

    let Some(obj) = first.as_object() else {
        let mut w = writer;
        let _ = write_frame(
            &mut w,
            &err_frame(
                None,
                CoordErrorCode::InvalidInput,
                false,
                "frame must be a JSON object",
            ),
        );
        return;
    };
    let id = obj.get("id").and_then(Value::as_str);
    if obj.get("v").and_then(Value::as_u64) != Some(1) {
        let mut w = writer;
        let _ = write_frame(
            &mut w,
            &err_frame(
                id,
                CoordErrorCode::InvalidInput,
                false,
                "frame requires v=1",
            ),
        );
        return;
    }
    let Some(op) = obj.get("op").and_then(Value::as_str) else {
        let mut w = writer;
        let _ = write_frame(
            &mut w,
            &err_frame(id, CoordErrorCode::InvalidInput, false, "frame missing op"),
        );
        return;
    };

    if op == "status" {
        let mut w = writer;
        let _ = write_frame(&mut w, &ok_frame(id, state.status_payload()));
        return;
    }

    if op != "join" {
        let mut w = writer;
        let _ = write_frame(
            &mut w,
            &err_frame(
                id,
                CoordErrorCode::Unauthorized,
                false,
                "must join with a valid invite first",
            ),
        );
        return;
    }

    let Some(args) = obj.get("args").and_then(Value::as_object) else {
        let mut w = writer;
        let _ = write_frame(
            &mut w,
            &err_frame(
                id,
                CoordErrorCode::InvalidInput,
                false,
                "join requires args object",
            ),
        );
        return;
    };
    let (Ok(invite_id), Ok(secret), Ok(mode)) = (
        require_str(args, "invite_id"),
        require_str(args, "secret"),
        require_str(args, "mode"),
    ) else {
        let mut w = writer;
        let _ = write_frame(
            &mut w,
            &err_frame(
                id,
                CoordErrorCode::Unauthorized,
                false,
                "invalid join credentials",
            ),
        );
        return;
    };
    if let Some(proto) = obj.get("protocol")
        && proto.as_str() != Some(APP_PROTOCOL_VERSION)
    {
        let mut w = writer;
        let _ = write_frame(
            &mut w,
            &err_frame(
                id,
                CoordErrorCode::InvalidInput,
                false,
                "unsupported application protocol version on join",
            ),
        );
        return;
    }
    let Some(presented_gen) = args.get("daemon_generation").and_then(Value::as_u64) else {
        let mut w = writer;
        let _ = write_frame(
            &mut w,
            &err_frame(
                id,
                CoordErrorCode::Unauthorized,
                false,
                "invalid join generation",
            ),
        );
        return;
    };

    let consumed = match state.invites.lock().expect("invites").consume_invite(
        invite_id,
        secret,
        presented_gen,
        &state.owner_id,
        mode,
    ) {
        Ok(c) => c,
        Err(_) => {
            let mut w = writer;
            let _ = write_frame(
                &mut w,
                &err_frame(
                    id,
                    CoordErrorCode::Unauthorized,
                    false,
                    "invalid or expired invitation",
                ),
            );
            return;
        }
    };

    let ctx = match state.service.join_session(
        consumed.project_id,
        consumed.run_id,
        consumed.session_id,
        consumed.allow_replace,
    ) {
        Ok(c) => c,
        Err(e) => {
            let mut w = writer;
            let _ = write_frame(&mut w, &coord_err_frame(id, &e));
            return;
        }
    };

    if let Some(turn_id) = consumed.turn_id
        && let Err(e) = state.sessions.record_team_join(&turn_id, &ctx)
    {
        let _ = state.service.disconnect_instance(ctx);
        let mut w = writer;
        let _ = write_frame(&mut w, &coord_err_frame(id, &e));
        return;
    }

    // Register live connection (fencing any previous generation transport).
    state.register_connection(&ctx, io_shutdown.clone());

    let frontier = state.service.stream_frontier(ctx.clone()).ok();

    // Dedicated bounded writer thread so slow readers never stall other sessions or shutdown.
    let (tx, rx) = mpsc::sync_channel::<Value>(MAX_REPLIES_PER_CONN);
    let writer_shutdown = io_shutdown.clone();
    let writer_handle = match thread::Builder::new()
        .name("batonloom-ipc-writer".to_owned())
        .spawn(move || {
            let mut w = writer;
            while let Ok(msg) = rx.recv() {
                if write_frame(&mut w, &msg).is_err() {
                    writer_shutdown.trigger();
                    break;
                }
            }
        }) {
        Ok(h) => h,
        Err(_) => {
            state.unregister_connection(&ctx);
            let _ = state.service.disconnect_instance(ctx);
            return;
        }
    };

    let send_reply = |msg: Value| {
        if tx.try_send(msg).is_err() {
            io_shutdown.trigger();
        }
    };

    let policy = state.service.lease_policy();
    let join_result = json!({
        "instance_id": ctx.instance_id,
        "generation": ctx.generation,
        "role": ctx.role.as_str(),
        "project_id": ctx.project_id.as_str(),
        "run_id": ctx.run_id.as_str(),
        "session_id": ctx.session_id.as_str(),
        "permitted_actions": permitted_actions(ctx.role),
        "lease_policy": {
            "heartbeat_interval_ms": policy.heartbeat_interval_ms,
            "lease_ttl_ms": policy.lease_ttl_ms,
            "offer_ttl_ms": policy.offer_ttl_ms,
        },
        "stream_frontier": frontier.map(|f| json!({
            "next_seq": f.next_seq,
            "acked_through": f.acked_through,
        })).unwrap_or_else(|| json!({ "next_seq": 1, "acked_through": 0 })),
    });
    send_reply(ok_frame(id, join_result));

    let inflight = Arc::new(AtomicUsize::new(0));
    // Track ONLY live in-flight waits; never store unmatched cancel IDs (B-R4).
    let active_waits: Arc<Mutex<BTreeMap<String, Arc<AtomicBool>>>> =
        Arc::new(Mutex::new(BTreeMap::new()));
    let mut wait_handles: Vec<thread::JoinHandle<()>> = Vec::new();

    loop {
        if state.shutting_down.load(Ordering::SeqCst) {
            break;
        }
        wait_handles.retain(|h| !h.is_finished());

        // Healthy idle connections wait with `None`; stalled incomplete frames time out (B-R4).
        let frame = match fr.read_json_with_deadlines(None, state.ipc_io_timeout) {
            Ok(Some(v)) => v,
            Ok(None) => break,
            Err(FrameError::Io(_) | FrameError::TimedOut) => break,
            Err(e) => {
                send_reply(err_frame(
                    None,
                    CoordErrorCode::InvalidInput,
                    false,
                    &e.to_string(),
                ));
                if matches!(e, FrameError::TooLarge { .. }) {
                    break;
                }
                continue;
            }
        };

        let Some(obj) = frame.as_object() else {
            send_reply(err_frame(
                None,
                CoordErrorCode::InvalidInput,
                false,
                "frame must be an object",
            ));
            continue;
        };
        let req_wire_id = match obj.get("id").and_then(Value::as_str) {
            Some(s) if !s.is_empty() => s.to_owned(),
            _ => {
                send_reply(err_frame(
                    None,
                    CoordErrorCode::InvalidInput,
                    false,
                    "frame requires string id",
                ));
                continue;
            }
        };
        if obj.get("v").and_then(Value::as_u64) != Some(1) {
            send_reply(err_frame(
                Some(&req_wire_id),
                CoordErrorCode::InvalidInput,
                false,
                "frame requires v=1",
            ));
            continue;
        }
        let Some(op) = obj.get("op").and_then(Value::as_str) else {
            send_reply(err_frame(
                Some(&req_wire_id),
                CoordErrorCode::InvalidInput,
                false,
                "frame missing op",
            ));
            continue;
        };
        let args = obj.get("args").and_then(Value::as_object);

        // Reject forbidden caller-supplied identity/scope fields or raw core envelopes.
        if obj.contains_key("command")
            || obj.contains_key("sender")
            || obj.contains_key("role")
            || args.is_some_and(has_forbidden_agent_fields)
        {
            send_reply(err_frame(
                Some(&req_wire_id),
                CoordErrorCode::PolicyDenied,
                false,
                "caller-supplied scope or identity fields are not allowed",
            ));
            continue;
        }

        if op == "cancel_wait" {
            let target_id = args
                .and_then(|a| a.get("target_wire_id").or_else(|| a.get("wire_id")))
                .and_then(Value::as_str)
                .unwrap_or("");
            if target_id.is_empty() {
                send_reply(err_frame(
                    Some(&req_wire_id),
                    CoordErrorCode::InvalidInput,
                    false,
                    "cancel_wait requires target_wire_id",
                ));
                continue;
            }
            let flag_opt = active_waits
                .lock()
                .expect("active waits lock")
                .get(target_id)
                .cloned();
            let cancelled = if let Some(flag) = flag_opt {
                flag.store(true, Ordering::SeqCst);
                state
                    .service
                    .cancel_wait(ctx.clone(), target_id.to_owned())
                    .unwrap_or(true)
            } else {
                false
            };
            send_reply(ok_frame(
                Some(&req_wire_id),
                json!({ "cancelled": cancelled, "target_wire_id": target_id }),
            ));
            continue;
        }

        if op == "inbox_wait" {
            let cur = inflight.fetch_add(1, Ordering::SeqCst);
            if cur >= MAX_INFLIGHT_PER_BRIDGE {
                inflight.fetch_sub(1, Ordering::SeqCst);
                send_reply(err_frame(
                    Some(&req_wire_id),
                    CoordErrorCode::Backpressure,
                    true,
                    "too many in-flight requests on connection",
                ));
                continue;
            }
            let Some(args) = args else {
                inflight.fetch_sub(1, Ordering::SeqCst);
                send_reply(err_frame(
                    Some(&req_wire_id),
                    CoordErrorCode::InvalidInput,
                    false,
                    "inbox_wait requires args",
                ));
                continue;
            };
            let after_seq = args.get("after_seq").and_then(Value::as_u64).unwrap_or(0);
            let timeout_ms = args
                .get("timeout_ms")
                .and_then(Value::as_u64)
                .unwrap_or(5_000)
                .min(MAX_WAIT_TIMEOUT_MS);

            let wait_rx = match state.service.start_inbox_wait(
                ctx.clone(),
                req_wire_id.clone(),
                after_seq,
                timeout_ms,
            ) {
                Ok(r) => r,
                Err(e) => {
                    inflight.fetch_sub(1, Ordering::SeqCst);
                    send_reply(coord_err_frame(Some(&req_wire_id), &e));
                    continue;
                }
            };

            let cancel_flag = Arc::new(AtomicBool::new(false));
            active_waits
                .lock()
                .expect("active waits lock")
                .insert(req_wire_id.clone(), Arc::clone(&cancel_flag));

            let tx_w = tx.clone();
            let sd_w = io_shutdown.clone();
            let inf_w = Arc::clone(&inflight);
            let aw_w = Arc::clone(&active_waits);
            let wid = req_wire_id.clone();
            if let Ok(h) = thread::Builder::new()
                .name("batonloom-ipc-wait".to_owned())
                .spawn(move || {
                    let res = wait_rx.recv().unwrap_or_else(|_| {
                        Err(CoordError::new(
                            CoordErrorCode::ShuttingDown,
                            false,
                            "wait channel closed",
                        ))
                    });
                    aw_w.lock().expect("active waits lock").remove(&wid);
                    let was_cancelled = cancel_flag.load(Ordering::SeqCst);
                    inf_w.fetch_sub(1, Ordering::SeqCst);
                    let reply = if was_cancelled {
                        ok_frame(Some(&wid), json!({ "kind": "cancelled" }))
                    } else {
                        match res {
                            Ok(wait_res) => ok_frame(Some(&wid), format_wait_result(wait_res)),
                            Err(e) => coord_err_frame(Some(&wid), &e),
                        }
                    };
                    if tx_w.try_send(reply).is_err() {
                        sd_w.trigger();
                    }
                })
            {
                wait_handles.push(h);
            } else {
                active_waits
                    .lock()
                    .expect("active waits lock")
                    .remove(&req_wire_id);
                inflight.fetch_sub(1, Ordering::SeqCst);
                send_reply(err_frame(
                    Some(&req_wire_id),
                    CoordErrorCode::Backpressure,
                    true,
                    "failed to spawn wait handler",
                ));
            }
            continue;
        }

        let reply = dispatch_agent_op(&state.service, &ctx, op, &req_wire_id, obj, args);
        send_reply(reply);
    }

    active_waits.lock().expect("active waits lock").clear();
    state.unregister_connection(&ctx);
    let _ = state.service.disconnect_instance(ctx);
    io_shutdown.trigger();
    for h in wait_handles {
        let _ = h.join();
    }
    drop(tx);
    let _ = writer_handle.join();
}

fn has_forbidden_agent_fields(args: &serde_json::Map<String, Value>) -> bool {
    const FORBIDDEN: &[&str] = &[
        "sender",
        "sender_id",
        "role",
        "instance_id",
        "generation",
        "project_id",
        "run_id",
        "session_id",
        "command",
        "command_envelope",
        "invite_file",
        "secret",
    ];
    FORBIDDEN.iter().any(|k| args.contains_key(*k))
}

fn format_wait_result(res: WaitResult) -> Value {
    serde_json::to_value(res).unwrap_or_else(|_| json!({ "kind": "timeout" }))
}

fn dispatch_agent_op(
    service: &CoordinationService,
    ctx: &CallerContext,
    op: &str,
    wire_id: &str,
    envelope: &serde_json::Map<String, Value>,
    args: Option<&serde_json::Map<String, Value>>,
) -> Value {
    let id = Some(wire_id);
    match op {
        "session_list" => match service.session_list(ctx.clone()) {
            Ok(v) => ok_frame(id, v),
            Err(e) => coord_err_frame(id, &e),
        },
        "task_get" => {
            let Some(args) = args else {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "task_get requires args",
                );
            };
            let task_id = match require_str(args, "task_id") {
                Ok(s) => s.to_owned(),
                Err(e) => return coord_err_frame(id, &e),
            };
            match service.task_get(ctx.clone(), task_id) {
                Ok(v) => ok_frame(id, v),
                Err(e) => coord_err_frame(id, &e),
            }
        }
        "task_create" => {
            let req_id = match require_mutation_envelope(envelope) {
                Ok(s) => s,
                Err(e) => return coord_err_frame(id, &e),
            };
            let Some(args) = args else {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "task_create requires args",
                );
            };
            let Some(leader_epoch) = args.get("leader_epoch").and_then(Value::as_u64) else {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "missing leader_epoch",
                );
            };
            let goal = match require_str(args, "goal") {
                Ok(s) => s.to_owned(),
                Err(e) => return coord_err_frame(id, &e),
            };
            let acceptance = args
                .get("acceptance")
                .map(|_| require_str_vec(args, "acceptance"))
                .transpose()
                .map(|o| o.unwrap_or_default());
            let scope = args
                .get("scope")
                .map(|_| require_str_vec(args, "scope"))
                .transpose()
                .map(|o| o.unwrap_or_default());
            let dependencies = args
                .get("dependencies")
                .map(|_| require_str_vec(args, "dependencies"))
                .transpose()
                .map(|o| o.unwrap_or_default());
            let (Ok(acceptance), Ok(scope), Ok(dependencies)) = (acceptance, scope, dependencies)
            else {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "invalid string array field",
                );
            };
            match service.task_create(
                ctx.clone(),
                req_id,
                leader_epoch,
                goal,
                acceptance,
                scope,
                dependencies,
            ) {
                Ok(v) => ok_frame(id, v),
                Err(e) => coord_err_frame(id, &e),
            }
        }
        "task_assign" => {
            let req_id = match require_mutation_envelope(envelope) {
                Ok(s) => s,
                Err(e) => return coord_err_frame(id, &e),
            };
            let Some(args) = args else {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "task_assign requires args",
                );
            };
            let Some(leader_epoch) = args.get("leader_epoch").and_then(Value::as_u64) else {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "missing leader_epoch",
                );
            };
            let Some(expected_revision) = args.get("expected_revision").and_then(Value::as_u64)
            else {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "missing expected_revision",
                );
            };
            let (Ok(task_id), Ok(target)) =
                (require_str(args, "task_id"), require_str(args, "target"))
            else {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "missing task_id or target",
                );
            };
            let reason = args
                .get("reason")
                .and_then(Value::as_str)
                .map(str::to_owned);
            match service.task_assign(
                ctx.clone(),
                req_id,
                leader_epoch,
                task_id.to_owned(),
                expected_revision,
                target.to_owned(),
                reason,
            ) {
                Ok(v) => ok_frame(id, v),
                Err(e) => coord_err_frame(id, &e),
            }
        }
        "event_ack" => {
            let req_id = match require_mutation_envelope(envelope) {
                Ok(s) => s,
                Err(e) => return coord_err_frame(id, &e),
            };
            let Some(args) = args else {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "event_ack requires args",
                );
            };
            let event_id = match require_str(args, "event_id") {
                Ok(s) => s.to_owned(),
                Err(e) => return coord_err_frame(id, &e),
            };
            let Some(delivery_seq) = args.get("delivery_seq").and_then(Value::as_u64) else {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "missing delivery_seq",
                );
            };
            match service.event_ack(ctx.clone(), req_id, event_id, delivery_seq) {
                Ok(v) => ok_frame(id, v),
                Err(e) => coord_err_frame(id, &e),
            }
        }
        "offer_decline" => {
            let req_id = match require_mutation_envelope(envelope) {
                Ok(s) => s,
                Err(e) => return coord_err_frame(id, &e),
            };
            let Some(args) = args else {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "offer_decline requires args",
                );
            };
            let (Ok(event_id), Ok(task_id), Ok(offer_id)) = (
                require_str(args, "event_id"),
                require_str(args, "task_id"),
                require_str(args, "offer_id"),
            ) else {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "missing event_id, task_id, or offer_id",
                );
            };
            let (Some(delivery_seq), Some(expected_revision)) = (
                args.get("delivery_seq").and_then(Value::as_u64),
                args.get("expected_revision").and_then(Value::as_u64),
            ) else {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "missing delivery_seq or expected_revision",
                );
            };
            let reason = args
                .get("reason")
                .and_then(Value::as_str)
                .map(str::to_owned);
            match service.offer_decline(
                ctx.clone(),
                req_id,
                event_id.to_owned(),
                delivery_seq,
                task_id.to_owned(),
                offer_id.to_owned(),
                expected_revision,
                reason,
            ) {
                Ok(v) => ok_frame(id, v),
                Err(e) => coord_err_frame(id, &e),
            }
        }
        "task_claim" => {
            let req_id = match require_mutation_envelope(envelope) {
                Ok(s) => s,
                Err(e) => return coord_err_frame(id, &e),
            };
            let Some(args) = args else {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "task_claim requires args",
                );
            };
            let (Ok(event_id), Ok(task_id), Ok(offer_id)) = (
                require_str(args, "event_id"),
                require_str(args, "task_id"),
                require_str(args, "offer_id"),
            ) else {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "missing event_id, task_id, or offer_id",
                );
            };
            let (Some(delivery_seq), Some(expected_revision)) = (
                args.get("delivery_seq").and_then(Value::as_u64),
                args.get("expected_revision").and_then(Value::as_u64),
            ) else {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "missing delivery_seq or expected_revision",
                );
            };
            match service.task_claim(
                ctx.clone(),
                req_id,
                event_id.to_owned(),
                delivery_seq,
                task_id.to_owned(),
                offer_id.to_owned(),
                expected_revision,
            ) {
                Ok(v) => ok_frame(id, v),
                Err(e) => coord_err_frame(id, &e),
            }
        }
        "task_renew" => {
            let Some(args) = args else {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "task_renew requires args",
                );
            };
            if let Err(e) = check_exact_keys(args, &["task_id", "attempt_id", "epoch"]) {
                return coord_err_frame(id, &e);
            }
            let (Ok(task_id), Ok(attempt_id)) = (
                require_str(args, "task_id"),
                require_str(args, "attempt_id"),
            ) else {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "missing task_id or attempt_id",
                );
            };
            let Some(epoch) = args.get("epoch").and_then(Value::as_u64) else {
                return err_frame(id, CoordErrorCode::InvalidInput, false, "missing epoch");
            };
            match service.task_renew(
                ctx.clone(),
                task_id.to_owned(),
                attempt_id.to_owned(),
                epoch,
            ) {
                Ok(v) => ok_frame(id, v),
                Err(e) => coord_err_frame(id, &e),
            }
        }
        "task_checkpoint" => {
            let req_id = match require_mutation_envelope(envelope) {
                Ok(s) => s,
                Err(e) => return coord_err_frame(id, &e),
            };
            let Some(args) = args else {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "task_checkpoint requires args",
                );
            };
            if let Err(e) = check_exact_keys(
                args,
                &[
                    "task_id",
                    "attempt_id",
                    "epoch",
                    "expected_revision",
                    "summary",
                    "done",
                    "pending",
                    "decisions",
                    "next",
                    "checks",
                    "risks",
                ],
            ) {
                return coord_err_frame(id, &e);
            }
            let (Ok(task_id), Ok(attempt_id)) = (
                require_str(args, "task_id"),
                require_str(args, "attempt_id"),
            ) else {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "missing task_id or attempt_id",
                );
            };
            let (Some(epoch), Some(expected_revision)) = (
                args.get("epoch").and_then(Value::as_u64),
                args.get("expected_revision").and_then(Value::as_u64),
            ) else {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "missing epoch or expected_revision",
                );
            };
            let cp_obj = json!({
                "summary": args.get("summary").cloned().unwrap_or(Value::Null),
                "done": args.get("done").cloned().unwrap_or_else(|| json!([])),
                "pending": args.get("pending").cloned().unwrap_or_else(|| json!([])),
                "decisions": args.get("decisions").cloned().unwrap_or_else(|| json!([])),
                "next": args.get("next").cloned().unwrap_or_else(|| json!("")),
                "checks": args.get("checks").cloned().unwrap_or_else(|| json!([])),
                "risks": args.get("risks").cloned().unwrap_or_else(|| json!([])),
            });
            let input: crate::coordination::CheckpointInput = match serde_json::from_value(cp_obj) {
                Ok(v) => v,
                Err(_) => {
                    return err_frame(
                        id,
                        CoordErrorCode::InvalidInput,
                        false,
                        "invalid checkpoint fields or unknown check field",
                    );
                }
            };
            match service.task_checkpoint(
                ctx.clone(),
                req_id,
                task_id.to_owned(),
                attempt_id.to_owned(),
                epoch,
                expected_revision,
                input,
            ) {
                Ok(v) => ok_frame(id, v),
                Err(e) => coord_err_frame(id, &e),
            }
        }
        "task_submit" => {
            let req_id = match require_mutation_envelope(envelope) {
                Ok(s) => s,
                Err(e) => return coord_err_frame(id, &e),
            };
            let Some(args) = args else {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "task_submit requires args",
                );
            };
            if let Err(e) = check_exact_keys(
                args,
                &[
                    "task_id",
                    "attempt_id",
                    "epoch",
                    "expected_revision",
                    "checkpoint_id",
                    "result",
                ],
            ) {
                return coord_err_frame(id, &e);
            }
            let (Ok(task_id), Ok(attempt_id), Ok(checkpoint_id), Ok(result)) = (
                require_str(args, "task_id"),
                require_str(args, "attempt_id"),
                require_str(args, "checkpoint_id"),
                require_str(args, "result"),
            ) else {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "missing task_id, attempt_id, checkpoint_id, or result",
                );
            };
            let (Some(epoch), Some(expected_revision)) = (
                args.get("epoch").and_then(Value::as_u64),
                args.get("expected_revision").and_then(Value::as_u64),
            ) else {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "missing epoch or expected_revision",
                );
            };
            match service.task_submit(
                ctx.clone(),
                req_id,
                task_id.to_owned(),
                attempt_id.to_owned(),
                epoch,
                expected_revision,
                checkpoint_id.to_owned(),
                result.to_owned(),
            ) {
                Ok(v) => ok_frame(id, v),
                Err(e) => coord_err_frame(id, &e),
            }
        }
        "task_review" => {
            let req_id = match require_mutation_envelope(envelope) {
                Ok(s) => s,
                Err(e) => return coord_err_frame(id, &e),
            };
            let Some(args) = args else {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "task_review requires args",
                );
            };
            if let Err(e) = check_exact_keys(
                args,
                &[
                    "leader_epoch",
                    "task_id",
                    "expected_revision",
                    "submission_id",
                    "snapshot_id",
                    "verdict",
                    "notes",
                ],
            ) {
                return coord_err_frame(id, &e);
            }
            let (Some(leader_epoch), Some(expected_revision)) = (
                args.get("leader_epoch").and_then(Value::as_u64),
                args.get("expected_revision").and_then(Value::as_u64),
            ) else {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "missing leader_epoch or expected_revision",
                );
            };
            let (Ok(task_id), Ok(verdict_str)) =
                (require_str(args, "task_id"), require_str(args, "verdict"))
            else {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "missing task_id or verdict",
                );
            };
            let verdict = match verdict_str {
                "approve" => batonloom_core::ReviewVerdict::Approve,
                "reject" => batonloom_core::ReviewVerdict::Reject,
                _ => {
                    return err_frame(
                        id,
                        CoordErrorCode::InvalidInput,
                        false,
                        "verdict must be approve or reject",
                    );
                }
            };
            let submission_id = match args.get("submission_id") {
                None => None,
                Some(Value::String(s)) if !s.trim().is_empty() => Some(s.clone()),
                _ => {
                    return err_frame(
                        id,
                        CoordErrorCode::InvalidInput,
                        false,
                        "submission_id must be a non-empty string",
                    );
                }
            };
            let snapshot_id = match args.get("snapshot_id") {
                None => None,
                Some(Value::String(s)) if !s.trim().is_empty() => Some(s.clone()),
                _ => {
                    return err_frame(
                        id,
                        CoordErrorCode::InvalidInput,
                        false,
                        "snapshot_id must be a non-empty string",
                    );
                }
            };
            let notes = match args.get("notes") {
                None => None,
                Some(Value::String(s)) => Some(s.clone()),
                _ => {
                    return err_frame(
                        id,
                        CoordErrorCode::InvalidInput,
                        false,
                        "notes must be a string",
                    );
                }
            };
            match service.task_review(
                ctx.clone(),
                req_id,
                leader_epoch,
                task_id.to_owned(),
                expected_revision,
                submission_id,
                snapshot_id,
                verdict,
                notes,
            ) {
                Ok(v) => ok_frame(id, v),
                Err(e) => coord_err_frame(id, &e),
            }
        }
        "task_cancel" => {
            let req_id = match require_mutation_envelope(envelope) {
                Ok(s) => s,
                Err(e) => return coord_err_frame(id, &e),
            };
            let Some(args) = args else {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "task_cancel requires args",
                );
            };
            let (Some(leader_epoch), Some(expected_revision)) = (
                args.get("leader_epoch").and_then(Value::as_u64),
                args.get("expected_revision").and_then(Value::as_u64),
            ) else {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "missing leader_epoch or expected_revision",
                );
            };
            let (Ok(task_id), Ok(reason)) =
                (require_str(args, "task_id"), require_str(args, "reason"))
            else {
                return err_frame(
                    id,
                    CoordErrorCode::InvalidInput,
                    false,
                    "missing task_id or reason",
                );
            };
            match service.task_cancel(
                ctx.clone(),
                req_id,
                leader_epoch,
                task_id.to_owned(),
                expected_revision,
                reason.to_owned(),
            ) {
                Ok(v) => ok_frame(id, v),
                Err(e) => coord_err_frame(id, &e),
            }
        }
        _ => err_frame(
            id,
            CoordErrorCode::PolicyDenied,
            false,
            "unknown or unauthorized operation",
        ),
    }
}

fn check_exact_keys(
    map: &serde_json::Map<String, Value>,
    allowed: &[&str],
) -> Result<(), CoordError> {
    for k in map.keys() {
        if !allowed.contains(&k.as_str()) {
            return Err(CoordError::invalid_input(format!("unexpected field '{k}'")));
        }
    }
    Ok(())
}
