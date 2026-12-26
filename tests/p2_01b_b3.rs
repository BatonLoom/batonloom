use batonloom::coordination::ParticipantRole;
use batonloom::ipc::write_frame;
use batonloom::mcp::{McpDecision, McpSessionState};
use serde_json::{Value, json};
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let id = TEMP_COUNTER.fetch_add(1, Ordering::SeqCst);
        Self(std::env::temp_dir().join(format!("batonloom-{prefix}-{nanos}-{id}")))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct ChildGuard {
    child: Child,
    stdin: Option<ChildStdin>,
    stdout: BufReader<ChildStdout>,
}

impl ChildGuard {
    fn spawn_daemon(state_dir: &Path) -> (Self, Value) {
        let mut child = Command::new(env!("CARGO_BIN_EXE_batonloom"))
            .args([
                "daemon",
                "serve",
                "--state-dir",
                &state_dir.to_string_lossy(),
                "--control-stdio",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn daemon");
        let stdin = child.stdin.take().unwrap();
        let mut stdout = BufReader::new(child.stdout.take().unwrap());
        let mut line = String::new();
        stdout.read_line(&mut line).unwrap();
        let ready: Value = serde_json::from_str(&line).unwrap();
        (
            Self {
                child,
                stdin: Some(stdin),
                stdout,
            },
            ready,
        )
    }

    fn spawn_mcp(state_dir: &Path, invite_file: &str) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_batonloom"))
            .args([
                "mcp",
                "--state-dir",
                &state_dir.to_string_lossy(),
                "--invite-file",
                invite_file,
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn mcp");
        let stdin = child.stdin.take().unwrap();
        let stdout = BufReader::new(child.stdout.take().unwrap());
        Self {
            child,
            stdin: Some(stdin),
            stdout,
        }
    }

    fn send_raw(&mut self, line: &str) {
        let w = self.stdin.as_mut().expect("child stdin");
        w.write_all(line.as_bytes()).unwrap();
        w.flush().unwrap();
    }

    fn send_json(&mut self, val: Value) {
        let mut w = self.stdin.take().expect("child stdin");
        write_frame(&mut w, &val).unwrap();
        self.stdin = Some(w);
    }

    fn recv_json(&mut self) -> Value {
        let mut line = String::new();
        let n = self.stdout.read_line(&mut line).unwrap();
        assert!(n > 0, "unexpected EOF reading from child stdout");
        serde_json::from_str(&line).expect("child stdout must be valid JSON")
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.stdin.take();
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn participant_sid(created: &Value, alias: &str) -> String {
    created["result"]["participants"]
        .as_array()
        .expect("participants array")
        .iter()
        .find(|e| e[0].as_str() == Some(alias))
        .expect("participant alias")[1]
        .as_str()
        .expect("session_id string")
        .to_owned()
}
#[test]
fn b11_golden_wire_legacy_and_modern_profiles_unit() {
    // Legacy 2025-11-25 requires initialize -> notifications/initialized -> tools/list.
    let mut legacy = McpSessionState::new(ParticipantRole::Leader);
    let init = serde_json::from_str(
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"raw-legacy","version":"1.0"}}}"#,
    )
    .unwrap();
    let McpDecision::Reply(init_resp) = legacy.handle_frame(init) else {
        panic!("expected Reply");
    };
    assert_eq!(init_resp["result"]["protocolVersion"], "2025-11-25");

    // Calling tools/list before notifications/initialized fails closed.
    let early = serde_json::from_str(r#"{"jsonrpc":"2.0","id":2,"method":"tools/list"}"#).unwrap();
    let McpDecision::Reply(early_resp) = legacy.handle_frame(early) else {
        panic!("expected Reply");
    };
    assert_eq!(early_resp["error"]["code"], -32002);

    // notifications/initialized yields no response.
    let notif =
        serde_json::from_str(r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#).unwrap();
    assert!(matches!(legacy.handle_frame(notif), McpDecision::Ignore));

    // Mixed modern call inside legacy session rejected.
    let mixed = serde_json::from_str(
        r#"{"jsonrpc":"2.0","id":3,"method":"server/discover","params":{"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{}}}}"#,
    )
    .unwrap();
    let McpDecision::Reply(mixed_resp) = legacy.handle_frame(mixed) else {
        panic!("expected Reply");
    };
    assert_eq!(mixed_resp["error"]["code"], -32600);

    // Modern 2026-07-28 allows direct first tools/list without clientInfo or handshake.
    let mut modern = McpSessionState::new(ParticipantRole::Worker);
    let direct = serde_json::from_str(
        r#"{"jsonrpc":"2.0","id":"m-1","method":"tools/list","params":{"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{}}}}"#,
    )
    .unwrap();
    let McpDecision::Reply(direct_resp) = modern.handle_frame(direct) else {
        panic!("expected Reply");
    };
    let tools = direct_resp["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0]["name"], "task");

    // Unsupported modern version returns -32022 with requested and supported revisions.
    let mut bad_ver = McpSessionState::new(ParticipantRole::Worker);
    let unsup = serde_json::from_str(
        r#"{"jsonrpc":"2.0","id":"m-2","method":"server/discover","params":{"_meta":{"io.modelcontextprotocol/protocolVersion":"2099-01-01","io.modelcontextprotocol/clientCapabilities":{}}}}"#,
    )
    .unwrap();
    let McpDecision::Reply(unsup_resp) = bad_ver.handle_frame(unsup) else {
        panic!("expected Reply");
    };
    assert_eq!(unsup_resp["error"]["code"], -32022);
    assert_eq!(unsup_resp["error"]["data"]["requested"], "2099-01-01");
    assert_eq!(unsup_resp["error"]["data"]["supported"][0], "2026-07-28");

    // Missing required modern _meta returns -32602.
    let mut missing = McpSessionState::new(ParticipantRole::Worker);
    let no_meta =
        serde_json::from_str(r#"{"jsonrpc":"2.0","id":"m-3","method":"tools/list"}"#).unwrap();
    let McpDecision::Reply(no_meta_resp) = missing.handle_frame(no_meta) else {
        panic!("expected Reply");
    };
    assert_eq!(no_meta_resp["error"]["code"], -32602);
}

#[test]
fn b11_b12_mcp_stdio_bridge_cancellation_and_ipc_loss() {
    let dir = TempDir::new("b3-mcp");
    let (mut daemon, ready) = ChildGuard::spawn_daemon(dir.path());
    assert_eq!(ready["event"], "ready");

    daemon.send_json(json!({
        "v": 1, "id": "c1", "protocol": "0.1", "request_id": "cr-1",
        "op": "create_run",
        "args": {
            "project_id": "p1",
            "goal": "B3 bridge test",
            "participants": ["lead", "work"],
            "leader": "lead",
            "edges": [["lead", "work"]]
        }
    }));
    let created = daemon.recv_json();
    let run_id = created["result"]["run_id"].as_str().unwrap().to_owned();
    let work_sid = participant_sid(&created, "work");

    daemon.send_json(json!({
        "v": 1, "id": "c2", "protocol": "0.1", "request_id": "inv-w",
        "op": "issue_invite",
        "args": { "project_id": "p1", "run_id": run_id, "session_id": work_sid }
    }));
    let inv = daemon.recv_json();
    let inv_file = inv["result"]["invite_file"].as_str().unwrap();

    // Standalone modern MCP bridge for worker.
    let mut worker = ChildGuard::spawn_mcp(dir.path(), inv_file);

    // Direct modern discover (no clientInfo).
    worker.send_raw("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"server/discover\",\"params\":{\"_meta\":{\"io.modelcontextprotocol/protocolVersion\":\"2026-07-28\",\"io.modelcontextprotocol/clientCapabilities\":{}}}}\r\n");
    let disc = worker.recv_json();
    assert_eq!(disc["result"]["supportedVersions"][0], "2026-07-28");

    // Batch request rejected.
    worker.send_raw("[{\"jsonrpc\":\"2.0\",\"id\":9,\"method\":\"ping\"}]\n");
    let batch_err = worker.recv_json();
    assert_eq!(batch_err["error"]["code"], -32600);

    // Start a long wait, cancel it explicitly, and keep the bridge alive for a subsequent call.
    worker.send_raw("{\"jsonrpc\":\"2.0\",\"id\":10,\"method\":\"tools/call\",\"params\":{\"_meta\":{\"io.modelcontextprotocol/protocolVersion\":\"2026-07-28\",\"io.modelcontextprotocol/clientCapabilities\":{}},\"name\":\"task\",\"arguments\":{\"action\":\"wait\",\"after_seq\":0,\"timeout_ms\":10000}}}\n");
    std::thread::sleep(Duration::from_millis(80));
    worker.send_raw("{\"jsonrpc\":\"2.0\",\"method\":\"notifications/cancelled\",\"params\":{\"requestId\":10,\"reason\":\"user stopped\"}}\n");
    std::thread::sleep(Duration::from_millis(80));

    // Bridge stays alive and answers ping; cancelled wait reply MUST be suppressed.
    worker.send_raw("{\"jsonrpc\":\"2.0\",\"id\":11,\"method\":\"ping\",\"params\":{\"_meta\":{\"io.modelcontextprotocol/protocolVersion\":\"2026-07-28\",\"io.modelcontextprotocol/clientCapabilities\":{}}}}\n");
    let ping_resp = worker.recv_json();
    assert_eq!(ping_resp["id"], 11);

    // Unauthorized tool call returns protocol error, not daemon dispatch.
    worker.send_raw("{\"jsonrpc\":\"2.0\",\"id\":12,\"method\":\"tools/call\",\"params\":{\"_meta\":{\"io.modelcontextprotocol/protocolVersion\":\"2026-07-28\",\"io.modelcontextprotocol/clientCapabilities\":{}},\"name\":\"dispatch\",\"arguments\":{\"action\":\"create\",\"request_id\":\"r1\",\"leader_epoch\":1,\"goal\":\"x\"}}}\n");
    let denied = worker.recv_json();
    assert_eq!(denied["error"]["code"], -32602);

    // Kill daemon while bridge stdin is still open and blocked -> bridge exits boundedly!
    let start = Instant::now();
    let _ = daemon.child.kill();
    let _ = daemon.child.wait();
    let mut exited = false;
    while start.elapsed() < Duration::from_secs(3) {
        if let Some(status) = worker.child.try_wait().unwrap() {
            assert!(!status.success(), "IPC loss should exit non-zero");
            exited = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(
        exited,
        "bridge did not exit within bounded interval after IPC loss"
    );
}
