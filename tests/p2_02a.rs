use batonloom::coordination::{
    CallerContext, CheckStatus, CheckpointCheckInput, CheckpointInput, CoordErrorCode,
    CoordinationService, MAX_CHECKPOINT_BYTES, MAX_REVIEW_NOTES_BYTES, MAX_SUBMIT_RESULT_BYTES,
    MAX_TASK_PACKET_BYTES, OperatorRunSpec, ServiceConfig, WaitResult,
};
use batonloom::ipc::{FrameReader, LocalStream, read_invite_file_verified, write_frame};
use batonloom::storage::{DbMode, SCHEMA_VERSION, SqliteStore};
use batonloom_core::{ManualClock, ProjectId, ReviewVerdict, SessionId, TaskId, TaskState};
use serde_json::{Value, json};
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

static TEMP_SEQ: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let seq = TEMP_SEQ.fetch_add(1, Ordering::SeqCst);
        let p = std::env::temp_dir().join(format!("batonloom-p202a-{prefix}-{nanos}-{seq}"));
        let _ = fs::create_dir_all(&p);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(&p, fs::Permissions::from_mode(0o700));
        }
        Self(p)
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

struct DaemonChild {
    child: Child,
    stdin: Option<ChildStdin>,
    stdout: BufReader<ChildStdout>,
}

impl DaemonChild {
    fn spawn(state_dir: &Path, extra_args: &[&str]) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_batonloom"))
            .args([
                "daemon",
                "serve",
                "--state-dir",
                &state_dir.to_string_lossy(),
                "--control-stdio",
            ])
            .args(extra_args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn daemon serve");
        let stdin = child.stdin.take().expect("daemon stdin");
        let mut stdout = BufReader::new(child.stdout.take().expect("daemon stdout"));
        let mut line = String::new();
        stdout.read_line(&mut line).expect("read daemon ready");
        let ready: Value = serde_json::from_str(&line).expect("parse ready JSON");
        assert_eq!(ready["event"], "ready", "unexpected ready: {ready}");
        Self {
            child,
            stdin: Some(stdin),
            stdout,
        }
    }

    fn ctl(&mut self, frame: Value) -> Value {
        let mut w = self.stdin.take().expect("daemon stdin");
        write_frame(&mut w, &frame).expect("write control frame");
        self.stdin = Some(w);
        let mut line = String::new();
        let n = self
            .stdout
            .read_line(&mut line)
            .expect("read control reply");
        assert!(n > 0, "daemon control stdout closed unexpectedly");
        serde_json::from_str(&line).expect("parse control reply")
    }

    fn create_run(
        &mut self,
        req_id: &str,
        project_id: &str,
        lead: &str,
        workers: &[&str],
    ) -> (String, String, Vec<String>) {
        let mut participants = vec![lead];
        participants.extend_from_slice(workers);
        let edges: Vec<Vec<&str>> = workers.iter().map(|w| vec![lead, *w]).collect();
        let resp = self.ctl(json!({
            "v": 1, "id": format!("cr-{req_id}"), "protocol": "0.1", "request_id": req_id,
            "op": "create_run",
            "args": {
                "project_id": project_id,
                "goal": "P2-02A lifecycle test run",
                "participants": participants,
                "leader": lead,
                "edges": edges
            }
        }));
        assert_eq!(resp["ok"], true, "create_run failed: {resp}");
        let run_id = resp["result"]["run_id"].as_str().unwrap().to_owned();
        let parts = resp["result"]["participants"].as_array().unwrap();
        let lead_sid = parts.iter().find(|p| p[0] == lead).unwrap()[1]
            .as_str()
            .unwrap()
            .to_owned();
        let w_sids = workers
            .iter()
            .map(|w| {
                parts.iter().find(|p| p[0] == *w).unwrap()[1]
                    .as_str()
                    .unwrap()
                    .to_owned()
            })
            .collect();
        (run_id, lead_sid, w_sids)
    }

    fn issue_invite(
        &mut self,
        req_id: &str,
        project_id: &str,
        run_id: &str,
        session_id: &str,
        allow_replace: bool,
    ) -> PathBuf {
        let resp = self.ctl(json!({
            "v": 1, "id": format!("inv-{req_id}"), "protocol": "0.1", "request_id": req_id,
            "op": "issue_invite",
            "args": {
                "project_id": project_id,
                "run_id": run_id,
                "session_id": session_id,
                "allow_replace": allow_replace,
            }
        }));
        assert_eq!(resp["ok"], true, "issue_invite failed: {resp}");
        PathBuf::from(resp["result"]["invite_file"].as_str().unwrap())
    }

    fn inspect_run(&mut self, project_id: &str, run_id: &str) -> Value {
        let resp = self.ctl(json!({
            "v": 1, "id": "ins", "op": "inspect_run",
            "args": { "project_id": project_id, "run_id": run_id }
        }));
        assert_eq!(resp["ok"], true, "inspect_run failed: {resp}");
        resp["result"].clone()
    }

    fn shutdown(&mut self) {
        if self.stdin.is_some() {
            let _ = self.ctl(json!({ "v": 1, "id": "sd", "op": "shutdown" }));
            let _ = self.stdin.take();
        }
        let _ = self.child.wait();
    }

    fn shutdown_with_stderr(&mut self) -> String {
        let mut stderr_handle = self.child.stderr.take();
        self.shutdown();
        let mut stderr_text = String::new();
        if let Some(ref mut err) = stderr_handle {
            let _ = err.read_to_string(&mut stderr_text);
        }
        stderr_text
    }
}

impl Drop for DaemonChild {
    fn drop(&mut self) {
        let _ = self.stdin.take();
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct RawMcpClient {
    child: Child,
    stdin: Option<ChildStdin>,
    stdout: BufReader<ChildStdout>,
    next_id: u64,
    modern: bool,
}

impl RawMcpClient {
    fn spawn(state_dir: &Path, invite_file: &Path, modern: bool) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_batonloom"))
            .args([
                "mcp",
                "--state-dir",
                &state_dir.to_string_lossy(),
                "--invite-file",
                &invite_file.to_string_lossy(),
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn batonloom mcp");
        let stdin = child.stdin.take().expect("mcp stdin");
        let stdout = BufReader::new(child.stdout.take().expect("mcp stdout"));
        Self {
            child,
            stdin: Some(stdin),
            stdout,
            next_id: 1,
            modern,
        }
    }

    fn send_raw(&mut self, line: &str) {
        let w = self.stdin.as_mut().expect("mcp stdin open");
        w.write_all(line.as_bytes()).expect("write mcp stdin");
        w.flush().expect("flush mcp stdin");
    }

    fn recv_json(&mut self) -> Value {
        let mut line = String::new();
        let n = self.stdout.read_line(&mut line).expect("read mcp stdout");
        assert!(n > 0, "mcp bridge stdout closed unexpectedly");
        serde_json::from_str(&line).expect("parse mcp JSON")
    }

    fn handshake(&mut self) {
        if self.modern {
            let id = self.next_id;
            self.next_id += 1;
            self.send_raw(&format!(
                r#"{{"jsonrpc":"2.0","id":{id},"method":"server/discover","params":{{"_meta":{{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{{}}}}}}}}"#
            ));
            self.send_raw("\n");
            let r = self.recv_json();
            assert!(r.get("result").is_some(), "modern discover failed: {r}");
        } else {
            let id = self.next_id;
            self.next_id += 1;
            self.send_raw(&format!(
                r#"{{"jsonrpc":"2.0","id":{id},"method":"initialize","params":{{"protocolVersion":"2025-11-25","capabilities":{{}},"clientInfo":{{"name":"test-client","version":"1"}}}}}}"#
            ));
            self.send_raw("\n");
            let r = self.recv_json();
            assert!(r.get("result").is_some(), "legacy init failed: {r}");
            self.send_raw(r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#);
            self.send_raw("\n");
        }
    }

    fn tools_list_full(&mut self) -> Value {
        let id = self.next_id;
        self.next_id += 1;
        let line = if self.modern {
            format!(
                r#"{{"jsonrpc":"2.0","id":{id},"method":"tools/list","params":{{"_meta":{{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{{}}}}}}}}"#
            )
        } else {
            format!(r#"{{"jsonrpc":"2.0","id":{id},"method":"tools/list"}}"#)
        };
        self.send_raw(&line);
        self.send_raw("\n");
        let r = self.recv_json();
        assert_eq!(r["id"], id);
        r["result"]["tools"].clone()
    }

    fn send_tool_call(&mut self, name: &str, args: Value) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        let mut params = json!({ "name": name, "arguments": args });
        if self.modern {
            params["_meta"] = json!({
                "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                "io.modelcontextprotocol/clientCapabilities": {}
            });
        }
        let msg = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "tools/call",
            "params": params,
        });
        let mut s = serde_json::to_string(&msg).unwrap();
        s.push('\n');
        self.send_raw(&s);
        id
    }

    fn call_tool(&mut self, name: &str, args: Value) -> Value {
        let id = self.send_tool_call(name, args);
        let r = self.recv_json();
        assert_eq!(r["id"], id, "mismatched RPC response id: {r}");
        assert!(r.get("result").is_some(), "expected tool result, got {r}");
        r["result"].clone()
    }

    fn call_tool_ok(&mut self, name: &str, args: Value) -> Value {
        let res = self.call_tool(name, args);
        assert_eq!(res["isError"], false, "unexpected tool error: {res}");
        res["structuredContent"].clone()
    }

    fn close_eof(mut self) {
        let _ = self.stdin.take();
        let _ = self.child.wait();
    }
}

impl Drop for RawMcpClient {
    fn drop(&mut self) {
        let _ = self.stdin.take();
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn ipc_open_and_join(
    state_dir: &Path,
    invite_file: &Path,
) -> (FrameReader<impl Read>, impl Write, Value) {
    let invite = read_invite_file_verified(invite_file).expect("read invite");
    let (stream, _) = LocalStream::connect(state_dir).expect("connect ipc");
    let (r, mut w, _s) = stream.split();
    let mut fr = FrameReader::new(r);
    write_frame(
        &mut w,
        &json!({
            "v": 1,
            "id": "j0",
            "op": "join",
            "args": {
                "invite_id": invite.invite_id,
                "daemon_generation": invite.daemon_generation,
                "mode": invite.mode,
                "secret": invite.secret,
            }
        }),
    )
    .expect("send join");
    let reply = fr.read_json().expect("read join").expect("join eof");
    assert_eq!(reply["ok"], true, "join failed: {reply}");
    (fr, w, reply["result"].clone())
}

fn ipc_rpc(fr: &mut FrameReader<impl Read>, w: &mut impl Write, frame: Value) -> Value {
    write_frame(w, &frame).expect("write ipc");
    fr.read_json().expect("read ipc").expect("ipc reply")
}

fn sample_checkpoint(summary: &str) -> CheckpointInput {
    CheckpointInput {
        summary: summary.to_owned(),
        done: vec!["parsed args".to_owned()],
        pending: vec!["finish tests".to_owned()],
        decisions: vec!["keep record_only".to_owned()],
        next: "run integration tests".to_owned(),
        checks: vec![CheckpointCheckInput {
            name: "unit-tests".to_owned(),
            status: CheckStatus::Passed,
            note: "local check".to_owned(),
        }],
        risks: vec!["no files captured yet".to_owned()],
    }
}

fn setup_service(
    clock: Arc<ManualClock>,
    cfg: ServiceConfig,
) -> (
    CoordinationService,
    String,
    String,
    CallerContext,
    CallerContext,
    CallerContext,
) {
    let svc = CoordinationService::open_live_in_memory(clock, cfg).unwrap();
    let run = svc
        .create_run(
            "cr-1".to_owned(),
            OperatorRunSpec {
                project_id: "proj-1".to_owned(),
                goal: "P2-02A".to_owned(),
                participants: vec!["lead".to_owned(), "w1".to_owned(), "w2".to_owned()],
                leader: "lead".to_owned(),
                edges: vec![
                    ("lead".to_owned(), "w1".to_owned()),
                    ("lead".to_owned(), "w2".to_owned()),
                ],
            },
        )
        .unwrap();
    let w1_sid = run
        .participants
        .iter()
        .find(|p| p.0 == "w1")
        .unwrap()
        .1
        .clone();
    let w2_sid = run
        .participants
        .iter()
        .find(|p| p.0 == "w2")
        .unwrap()
        .1
        .clone();
    let lead = svc
        .join_session(
            ProjectId::new("proj-1"),
            run.run_id.clone(),
            run.leader_session_id,
            false,
        )
        .unwrap();
    let w1 = svc
        .join_session(ProjectId::new("proj-1"), run.run_id.clone(), w1_sid, false)
        .unwrap();
    let w2 = svc
        .join_session(ProjectId::new("proj-1"), run.run_id.clone(), w2_sid, false)
        .unwrap();
    (
        svc,
        "proj-1".to_owned(),
        run.run_id.as_str().to_owned(),
        lead,
        w1,
        w2,
    )
}

fn claim_one(
    svc: &CoordinationService,
    lead: &CallerContext,
    worker: &CallerContext,
    req_prefix: &str,
    goal: &str,
) -> (String, String, u64, u64) {
    let created = svc
        .task_create(
            lead.clone(),
            format!("{req_prefix}-create"),
            1,
            goal.to_owned(),
            vec!["acc-1".to_owned()],
            vec!["src/lib.rs".to_owned()],
            vec![],
        )
        .unwrap();
    let task_id = created["task_id"].as_str().unwrap().to_owned();
    let rev = created["revision"].as_u64().unwrap();
    svc.task_assign(
        lead.clone(),
        format!("{req_prefix}-assign"),
        1,
        task_id.clone(),
        rev,
        worker.session_id.as_str().to_owned(),
        None,
    )
    .unwrap();
    let WaitResult::Event {
        event_id,
        delivery_seq,
        offer_id,
        revision,
        ..
    } = svc
        .inbox_wait(worker.clone(), format!("{req_prefix}-wait"), 0, 0)
        .unwrap()
    else {
        panic!("expected offer event");
    };
    let claimed = svc
        .task_claim(
            worker.clone(),
            format!("{req_prefix}-claim"),
            event_id.as_str().to_owned(),
            delivery_seq,
            task_id.clone(),
            offer_id.unwrap().as_str().to_owned(),
            revision,
        )
        .unwrap();
    (
        task_id,
        claimed["attempt_id"].as_str().unwrap().to_owned(),
        claimed["epoch"].as_u64().unwrap(),
        claimed["revision"].as_u64().unwrap(),
    )
}

#[test]
fn p202a_01_full_lifecycle_real_mcp_approve_and_reject_then_next_worker_approve() {
    let dir = TempDir::new("life");
    let mut daemon = DaemonChild::spawn(dir.path(), &[]);
    let (run_id, lead_sid, w_sids) = daemon.create_run("cr", "p1", "lead", &["w1", "w2"]);

    let inv_l = daemon.issue_invite("il", "p1", &run_id, &lead_sid, false);
    let inv_w1 = daemon.issue_invite("iw1", "p1", &run_id, &w_sids[0], false);
    let inv_w2 = daemon.issue_invite("iw2", "p1", &run_id, &w_sids[1], false);

    let mut lead = RawMcpClient::spawn(dir.path(), &inv_l, false);
    let mut w1 = RawMcpClient::spawn(dir.path(), &inv_w1, true);
    let mut w2 = RawMcpClient::spawn(dir.path(), &inv_w2, true);
    lead.handshake();
    w1.handshake();
    w2.handshake();

    // Verify tools/list exposes only role-permitted actions and NO renew tool.
    let w_tools = w1.tools_list_full();
    let w_actions: Vec<&str> = w_tools[0]["inputSchema"]["properties"]["action"]["enum"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert!(w_actions.contains(&"checkpoint"));
    assert!(w_actions.contains(&"submit"));
    assert!(!w_actions.contains(&"renew"));
    assert!(!w_actions.contains(&"review"));

    let l_tools = lead.tools_list_full();
    let l_dispatch = l_tools
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "dispatch")
        .unwrap();
    let l_actions: Vec<&str> = l_dispatch["inputSchema"]["properties"]["action"]["enum"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert!(l_actions.contains(&"review"));
    assert!(!l_actions.contains(&"checkpoint"));
    assert!(!l_actions.contains(&"submit"));

    // --- Path A: approve ---
    let t1 = lead.call_tool_ok(
        "dispatch",
        json!({
            "action": "create", "request_id": "lc-c1", "leader_epoch": 1,
            "goal": "Implement parser", "acceptance": ["passes unit tests"], "scope": ["src/parser.rs"]
        }),
    );
    let t1_id = t1["task_id"].as_str().unwrap().to_owned();
    let t1_rev = t1["revision"].as_u64().unwrap();
    lead.call_tool_ok(
        "dispatch",
        json!({
            "action": "assign", "request_id": "lc-a1", "leader_epoch": 1,
            "task_id": t1_id, "expected_revision": t1_rev, "target": w_sids[0]
        }),
    );
    let ev1 = w1.call_tool_ok(
        "task",
        json!({ "action": "wait", "after_seq": 0, "timeout_ms": 2000 }),
    );
    assert_eq!(ev1["event_type"], "task_offer");
    let cl1 = w1.call_tool_ok(
        "task",
        json!({
            "action": "claim", "request_id": "w1-cl1",
            "event_id": ev1["event_id"], "delivery_seq": ev1["delivery_seq"],
            "task_id": t1_id, "offer_id": ev1["offer_id"], "expected_revision": ev1["revision"]
        }),
    );
    assert_eq!(cl1["files_captured"], false);
    assert_eq!(cl1["packet"]["files_captured"], false);
    let cp1 = w1.call_tool_ok(
        "task",
        json!({
            "action": "checkpoint", "request_id": "w1-cp1",
            "task_id": t1_id, "attempt_id": cl1["attempt_id"], "epoch": cl1["epoch"],
            "expected_revision": cl1["revision"],
            "summary": "parser complete",
            "done": ["lexer", "ast"], "pending": [], "decisions": ["no regex"],
            "next": "submit",
            "checks": [{ "name": "cargo test", "status": "passed", "note": "all green" }],
            "risks": []
        }),
    );
    assert_eq!(cp1["snapshot_kind"], "record_only");
    assert_eq!(cp1["files_captured"], false);
    assert_eq!(cp1["checks_self_reported"], true);
    let sub1 = w1.call_tool_ok(
        "task",
        json!({
            "action": "submit", "request_id": "w1-sub1",
            "task_id": t1_id, "attempt_id": cl1["attempt_id"], "epoch": cl1["epoch"],
            "expected_revision": cp1["revision"],
            "checkpoint_id": cp1["checkpoint_id"],
            "result": "ready for review"
        }),
    );
    assert_eq!(sub1["state"], "review");
    assert_eq!(sub1["files_captured"], false);

    // Leader drains claim + submit events.
    let lev1 = lead.call_tool_ok(
        "task",
        json!({ "action": "wait", "after_seq": 0, "timeout_ms": 2000 }),
    );
    assert_eq!(lev1["event_type"], "task_claimed");
    lead.call_tool_ok("task", json!({ "action": "ack", "request_id": "l-ack1", "event_id": lev1["event_id"], "delivery_seq": lev1["delivery_seq"] }));
    let lev2 = lead.call_tool_ok(
        "task",
        json!({ "action": "wait", "after_seq": 0, "timeout_ms": 2000 }),
    );
    assert_eq!(lev2["event_type"], "task_submitted");
    assert_eq!(lev2["submission_id"], sub1["submission_id"]);
    assert_eq!(lev2["snapshot_id"], sub1["snapshot_id"]);
    assert_eq!(lev2["files_captured"], false);
    lead.call_tool_ok("task", json!({ "action": "ack", "request_id": "l-ack2", "event_id": lev2["event_id"], "delivery_seq": lev2["delivery_seq"] }));

    // Before review, leader sees goal, acceptance, checkpoint, and result via task get.
    let lget = lead.call_tool_ok("task", json!({ "action": "get", "task_id": t1_id }));
    assert_eq!(lget["goal"], "Implement parser");
    assert_eq!(
        lget["latest_checkpoint"]["checkpoint_id"],
        cp1["checkpoint_id"]
    );
    assert_eq!(
        lget["latest_checkpoint"]["checks"][0]["self_reported"],
        true
    );
    assert_eq!(lget["submission"]["result"], "ready for review");

    let rev1 = lead.call_tool_ok(
        "dispatch",
        json!({
            "action": "review", "request_id": "l-rev1", "leader_epoch": 1,
            "task_id": t1_id, "expected_revision": sub1["revision"],
            "submission_id": sub1["submission_id"], "verdict": "approve", "notes": "looks good"
        }),
    );
    assert_eq!(rev1["state"], "done");
    assert_eq!(rev1["files_captured"], false);

    // Worker gets acceptance event and can read only its own attempt via task get.
    let wev_acc = w1.call_tool_ok(
        "task",
        json!({ "action": "wait", "after_seq": 0, "timeout_ms": 2000 }),
    );
    assert_eq!(wev_acc["event_type"], "task_accepted");
    w1.call_tool_ok("task", json!({ "action": "ack", "request_id": "w1-ack-acc", "event_id": wev_acc["event_id"], "delivery_seq": wev_acc["delivery_seq"] }));
    let wget_after = w1.call_tool_ok("task", json!({ "action": "get", "task_id": t1_id }));
    assert!(wget_after.get("my_attempt").is_some());
    assert!(wget_after.get("packet").is_none());
    assert_eq!(wget_after["my_attempt"]["verdict"], "approve");
    assert_eq!(wget_after["my_attempt"]["review_notes"], "looks good");

    // --- Path B: reject -> next worker (w2) claims continuation packet -> approve ---
    let t2 = lead.call_tool_ok(
        "dispatch",
        json!({
            "action": "create", "request_id": "lc-c2", "leader_epoch": 1,
            "goal": "Fix edge case", "acceptance": ["empty input ok"], "scope": ["src/edge.rs"]
        }),
    );
    let t2_id = t2["task_id"].as_str().unwrap().to_owned();
    lead.call_tool_ok(
        "dispatch",
        json!({
            "action": "assign", "request_id": "lc-a2", "leader_epoch": 1,
            "task_id": t2_id, "expected_revision": t2["revision"], "target": w_sids[0]
        }),
    );
    let ev2 = w1.call_tool_ok(
        "task",
        json!({ "action": "wait", "after_seq": 0, "timeout_ms": 2000 }),
    );
    let cl2 = w1.call_tool_ok(
        "task",
        json!({
            "action": "claim", "request_id": "w1-cl2",
            "event_id": ev2["event_id"], "delivery_seq": ev2["delivery_seq"],
            "task_id": t2_id, "offer_id": ev2["offer_id"], "expected_revision": ev2["revision"]
        }),
    );
    let cp2 = w1.call_tool_ok(
        "task",
        json!({
            "action": "checkpoint", "request_id": "w1-cp2",
            "task_id": t2_id, "attempt_id": cl2["attempt_id"], "epoch": cl2["epoch"],
            "expected_revision": cl2["revision"],
            "summary": "first attempt draft",
            "done": ["guard added"], "pending": ["add empty-string test"], "decisions": [],
            "next": "test empty input", "checks": [], "risks": ["untested empty case"]
        }),
    );
    let sub2 = w1.call_tool_ok(
        "task",
        json!({
            "action": "submit", "request_id": "w1-sub2",
            "task_id": t2_id, "attempt_id": cl2["attempt_id"], "epoch": cl2["epoch"],
            "expected_revision": cp2["revision"],
            "checkpoint_id": cp2["checkpoint_id"],
            "result": "draft done"
        }),
    );
    let rej = lead.call_tool_ok(
        "dispatch",
        json!({
            "action": "review", "request_id": "l-rej2", "leader_epoch": 1,
            "task_id": t2_id, "expected_revision": sub2["revision"],
            "snapshot_id": sub2["snapshot_id"], "verdict": "reject", "notes": "add empty input test please"
        }),
    );
    assert_eq!(rej["state"], "queued");

    // w1 receives rejection event.
    let wev_rej = w1.call_tool_ok(
        "task",
        json!({ "action": "wait", "after_seq": 0, "timeout_ms": 2000 }),
    );
    assert_eq!(wev_rej["event_type"], "task_rejected");
    assert_eq!(wev_rej["verdict"], "reject");

    // Assign rejected task to w2; continuation packet carries goal, acceptance, scope, latest checkpoint, and review_notes (no chat history).
    lead.call_tool_ok(
        "dispatch",
        json!({
            "action": "assign", "request_id": "lc-a3", "leader_epoch": 1,
            "task_id": t2_id, "expected_revision": rej["revision"], "target": w_sids[1]
        }),
    );
    let ev3 = w2.call_tool_ok(
        "task",
        json!({ "action": "wait", "after_seq": 0, "timeout_ms": 2000 }),
    );
    let cl3 = w2.call_tool_ok(
        "task",
        json!({
            "action": "claim", "request_id": "w2-cl3",
            "event_id": ev3["event_id"], "delivery_seq": ev3["delivery_seq"],
            "task_id": t2_id, "offer_id": ev3["offer_id"], "expected_revision": ev3["revision"]
        }),
    );
    assert_eq!(cl3["packet"]["goal"], "Fix edge case");
    assert_eq!(cl3["packet"]["acceptance"][0], "empty input ok");
    assert_eq!(cl3["packet"]["scope"][0], "src/edge.rs");
    assert_eq!(cl3["packet"]["files_captured"], false);
    assert_eq!(
        cl3["packet"]["latest_checkpoint"]["checkpoint_id"],
        cp2["checkpoint_id"]
    );
    assert_eq!(
        cl3["packet"]["latest_checkpoint"]["summary"],
        "first attempt draft"
    );
    assert_eq!(cl3["packet"]["review_notes"], "add empty input test please");
    assert!(cl3["packet"].get("chat_history").is_none());

    let cp3 = w2.call_tool_ok(
        "task",
        json!({
            "action": "checkpoint", "request_id": "w2-cp3",
            "task_id": t2_id, "attempt_id": cl3["attempt_id"], "epoch": cl3["epoch"],
            "expected_revision": cl3["revision"],
            "summary": "added empty input test",
            "done": ["empty input test"], "pending": [], "decisions": [], "next": "done",
            "checks": [{ "name": "edge_empty", "status": "passed", "note": "ok" }], "risks": []
        }),
    );
    let sub3 = w2.call_tool_ok(
        "task",
        json!({
            "action": "submit", "request_id": "w2-sub3",
            "task_id": t2_id, "attempt_id": cl3["attempt_id"], "epoch": cl3["epoch"],
            "expected_revision": cp3["revision"],
            "checkpoint_id": cp3["checkpoint_id"],
            "result": "edge case fixed and tested"
        }),
    );
    let rev3 = lead.call_tool_ok(
        "dispatch",
        json!({
            "action": "review", "request_id": "l-acc3", "leader_epoch": 1,
            "task_id": t2_id, "expected_revision": sub3["revision"],
            "submission_id": sub3["submission_id"], "verdict": "approve"
        }),
    );
    assert_eq!(rev3["state"], "done");
    assert_eq!(rev3["files_captured"], false);

    lead.close_eof();
    w1.close_eof();
    w2.close_eof();
    daemon.shutdown();
}

#[test]
fn p202a_02_background_lease_renewal_survives_three_ttls_and_bridge_close_recovers() {
    let dir = TempDir::new("renew");
    let mut daemon = DaemonChild::spawn(
        dir.path(),
        &["--lease-ttl-ms", "1000", "--heartbeat-interval-ms", "200"],
    );
    let (run_id, lead_sid, w_sids) = daemon.create_run("cr", "p1", "lead", &["w1"]);
    let inv_l = daemon.issue_invite("il", "p1", &run_id, &lead_sid, false);
    let inv_w = daemon.issue_invite("iw", "p1", &run_id, &w_sids[0], false);

    let mut lead = RawMcpClient::spawn(dir.path(), &inv_l, false);
    let mut w = RawMcpClient::spawn(dir.path(), &inv_w, true);
    lead.handshake();
    w.handshake();

    let t = lead.call_tool_ok(
        "dispatch",
        json!({ "action": "create", "request_id": "r-c", "leader_epoch": 1, "goal": "long work" }),
    );
    let tid = t["task_id"].as_str().unwrap().to_owned();
    lead.call_tool_ok(
        "dispatch",
        json!({
            "action": "assign", "request_id": "r-a", "leader_epoch": 1,
            "task_id": tid, "expected_revision": t["revision"], "target": w_sids[0]
        }),
    );
    let ev = w.call_tool_ok(
        "task",
        json!({ "action": "wait", "after_seq": 0, "timeout_ms": 2000 }),
    );
    let cl = w.call_tool_ok(
        "task",
        json!({
            "action": "claim", "request_id": "r-cl",
            "event_id": ev["event_id"], "delivery_seq": ev["delivery_seq"],
            "task_id": tid, "offer_id": ev["offer_id"], "expected_revision": ev["revision"]
        }),
    );
    let claimed_rev = cl["revision"].as_u64().unwrap();

    // Sleep > 3 TTLs (3 * 1000ms = 3000ms) while worker sits idle on inbox_wait (zero model calls).
    let wait_res = w.call_tool_ok(
        "task",
        json!({ "action": "wait", "after_seq": 0, "timeout_ms": 3200 }),
    );
    assert_eq!(wait_res["kind"], "timeout");

    // Task must still be Running with UNCHANGED revision and zero daemon model dispatches.
    let insp = daemon.inspect_run("p1", &run_id);
    assert_eq!(insp["daemon_model_dispatches"], 0);
    let t_view = insp["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["task_id"] == tid)
        .unwrap();
    assert_eq!(t_view["state"], "running");
    assert_eq!(t_view["revision"], claimed_rev);

    // Close bridge -> renewal stops -> lease expires -> recovering.
    w.close_eof();
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut recovered = false;
    while Instant::now() < deadline {
        let insp2 = daemon.inspect_run("p1", &run_id);
        let tv = insp2["tasks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|x| x["task_id"] == tid)
            .unwrap();
        if tv["state"] == "recovering" {
            recovered = true;
            break;
        }
        thread::sleep(Duration::from_millis(40));
    }
    assert!(
        recovered,
        "task must transition to recovering after bridge closes"
    );

    // AssignTask from recovering must remain forbidden; only cancel is allowed.
    let assign_rec = lead.call_tool(
        "dispatch",
        json!({
            "action": "assign", "request_id": "r-a-rec", "leader_epoch": 1,
            "task_id": tid, "expected_revision": claimed_rev + 1, "target": w_sids[0]
        }),
    );
    assert_eq!(assign_rec["isError"], true);
    let cancel_rec = lead.call_tool_ok(
        "dispatch",
        json!({
            "action": "cancel", "request_id": "r-can-rec", "leader_epoch": 1,
            "task_id": tid, "expected_revision": claimed_rev + 1, "reason": "operator cancelled"
        }),
    );
    assert_eq!(cancel_rec["state"], "cancelled");

    lead.close_eof();
    daemon.shutdown();
}

#[test]
fn p202a_03_second_connection_and_stale_attempt_epoch_revision_rejected() {
    let clock = Arc::new(ManualClock::new(100_000));
    let (svc, proj, run_id, lead, w1, _w2) = setup_service(clock, ServiceConfig::default());
    let (tid, att_id, epoch, rev) = claim_one(&svc, &lead, &w1, "s3", "binding test");

    // Reconnect same worker session with allow_replace=true (new instance_id & generation).
    let w1_new = svc
        .join_session(
            ProjectId::new(&proj),
            batonloom_core::RunId::new(&run_id),
            w1.session_id.clone(),
            true,
        )
        .unwrap();

    // New connection of same session cannot renew, checkpoint, or submit the old attempt.
    assert_eq!(
        svc.task_renew(w1_new.clone(), tid.clone(), att_id.clone(), epoch)
            .unwrap_err()
            .code,
        CoordErrorCode::StaleOwner
    );
    assert_eq!(
        svc.task_checkpoint(
            w1_new.clone(),
            "cp-new".to_owned(),
            tid.clone(),
            att_id.clone(),
            epoch,
            rev,
            sample_checkpoint("hijack")
        )
        .unwrap_err()
        .code,
        CoordErrorCode::StaleOwner
    );
    assert_eq!(
        svc.task_submit(
            w1_new,
            "sub-new".to_owned(),
            tid.clone(),
            att_id.clone(),
            epoch,
            rev,
            "chk-1".to_owned(),
            "hijack".to_owned()
        )
        .unwrap_err()
        .code,
        CoordErrorCode::StaleOwner
    );

    // Fresh attempt: test stale attempt_id, epoch, revision.
    let (_svc2, _, _, lead2, w1b, _) = setup_service(
        Arc::new(ManualClock::new(200_000)),
        ServiceConfig::default(),
    );
    let (tid2, att2, ep2, rev2) = claim_one(&_svc2, &lead2, &w1b, "s3b", "stale fields");
    assert_eq!(
        _svc2
            .task_checkpoint(
                w1b.clone(),
                "bad-att".to_owned(),
                tid2.clone(),
                "att-wrong".to_owned(),
                ep2,
                rev2,
                sample_checkpoint("x")
            )
            .unwrap_err()
            .code,
        CoordErrorCode::StaleOwner
    );
    assert_eq!(
        _svc2
            .task_checkpoint(
                w1b.clone(),
                "bad-ep".to_owned(),
                tid2.clone(),
                att2.clone(),
                ep2 + 1,
                rev2,
                sample_checkpoint("x")
            )
            .unwrap_err()
            .code,
        CoordErrorCode::StaleOwner
    );
    assert_eq!(
        _svc2
            .task_checkpoint(
                w1b,
                "bad-rev".to_owned(),
                tid2,
                att2,
                ep2,
                rev2 + 1,
                sample_checkpoint("x")
            )
            .unwrap_err()
            .code,
        CoordErrorCode::VersionConflict
    );
}

#[test]
fn p202a_04_lease_expiry_before_checkpoint_submit_and_renew_commits_recovering_and_notifies_leader()
{
    for op in ["checkpoint", "submit", "renew"] {
        let clock = Arc::new(ManualClock::new(100_000));
        let cfg = ServiceConfig {
            lease_ttl_ms: 500,
            ..ServiceConfig::default()
        };
        let (svc, proj, run_id, lead, w1, _w2) = setup_service(Arc::clone(&clock), cfg);
        let (tid, att_id, epoch, mut rev) = claim_one(&svc, &lead, &w1, op, "expiry check");

        // Drain claim event so we clearly observe LeaseRecovered.
        let WaitResult::Event {
            event_id,
            delivery_seq,
            ..
        } = svc
            .inbox_wait(lead.clone(), "lw-0".to_owned(), 0, 0)
            .unwrap()
        else {
            panic!("expected task_claimed");
        };
        svc.event_ack(
            lead.clone(),
            "la-0".to_owned(),
            event_id.as_str().to_owned(),
            delivery_seq,
        )
        .unwrap();

        let cp_id = if op == "submit" {
            let cp = svc
                .task_checkpoint(
                    w1.clone(),
                    "cp-pre".to_owned(),
                    tid.clone(),
                    att_id.clone(),
                    epoch,
                    rev,
                    sample_checkpoint("pre-expiry"),
                )
                .unwrap();
            rev = cp["revision"].as_u64().unwrap();
            cp["checkpoint_id"].as_str().unwrap().to_owned()
        } else {
            String::new()
        };

        // Deterministically advance past lease deadline inside dispatch (zero sweep race).
        let clock_hook = Arc::clone(&clock);
        let target_hook = format!("before_task_{op}");
        svc.set_test_hook(Some(Arc::new(move |name| {
            if name == target_hook {
                clock_hook.advance_ms(600);
            }
        })));
        let err = match op {
            "checkpoint" => svc
                .task_checkpoint(
                    w1.clone(),
                    "cp-late".to_owned(),
                    tid.clone(),
                    att_id.clone(),
                    epoch,
                    rev,
                    sample_checkpoint("too late"),
                )
                .unwrap_err(),
            "submit" => svc
                .task_submit(
                    w1.clone(),
                    "sub-late".to_owned(),
                    tid.clone(),
                    att_id.clone(),
                    epoch,
                    rev,
                    cp_id.clone(),
                    "too late".to_owned(),
                )
                .unwrap_err(),
            "renew" => svc
                .task_renew(w1.clone(), tid.clone(), att_id.clone(), epoch)
                .unwrap_err(),
            _ => unreachable!(),
        };
        svc.set_test_hook(None);
        assert_eq!(err.code, CoordErrorCode::LeaseExpired, "op={op}");

        // Recovering transition MUST be persisted and leader MUST be notified.
        let insp = svc.inspect_run(proj, run_id).unwrap();
        let tv = insp
            .tasks
            .iter()
            .find(|t| t.task_id.as_str() == tid)
            .unwrap();
        assert_eq!(tv.state, TaskState::Recovering, "op={op}");
        let WaitResult::Event { event_type, .. } = svc
            .inbox_wait(lead.clone(), "lw-1".to_owned(), 0, 0)
            .unwrap()
        else {
            panic!("leader must receive LeaseRecovered for op={op}");
        };
        assert_eq!(
            event_type,
            batonloom::coordination::DeliveryEventKind::LeaseRecovered
        );

        // Old expired attempt can neither checkpoint nor submit.
        assert_eq!(
            svc.task_checkpoint(
                w1.clone(),
                "cp-after-exp".to_owned(),
                tid.clone(),
                att_id.clone(),
                epoch,
                tv.revision,
                sample_checkpoint("after expiry"),
            )
            .unwrap_err()
            .code,
            CoordErrorCode::StaleOwner
        );
        if !cp_id.is_empty() {
            assert_eq!(
                svc.task_submit(
                    w1,
                    "sub-after-exp".to_owned(),
                    tid,
                    att_id,
                    epoch,
                    tv.revision,
                    cp_id,
                    "after expiry".to_owned(),
                )
                .unwrap_err()
                .code,
                CoordErrorCode::StaleOwner
            );
        }
    }

    // Old cancelled attempt can neither checkpoint nor submit.
    let clock = Arc::new(ManualClock::new(100_000));
    let (svc, _, _, lead, w1, _) = setup_service(clock, ServiceConfig::default());
    let (tid, att_id, epoch, rev) = claim_one(&svc, &lead, &w1, "can-old", "cancel fence");
    let cp = svc
        .task_checkpoint(
            w1.clone(),
            "can-cp".to_owned(),
            tid.clone(),
            att_id.clone(),
            epoch,
            rev,
            sample_checkpoint("before cancel"),
        )
        .unwrap();
    let can = svc
        .task_cancel(
            lead,
            "can-1".to_owned(),
            1,
            tid.clone(),
            cp["revision"].as_u64().unwrap(),
            "stop".to_owned(),
        )
        .unwrap();
    let can_rev = can["revision"].as_u64().unwrap();
    assert_eq!(
        svc.task_checkpoint(
            w1.clone(),
            "can-cp-after".to_owned(),
            tid.clone(),
            att_id.clone(),
            epoch,
            can_rev,
            sample_checkpoint("after cancel"),
        )
        .unwrap_err()
        .code,
        CoordErrorCode::StaleOwner
    );
    assert_eq!(
        svc.task_submit(
            w1,
            "can-sub-after".to_owned(),
            tid,
            att_id,
            epoch,
            can_rev,
            cp["checkpoint_id"].as_str().unwrap().to_owned(),
            "after cancel".to_owned(),
        )
        .unwrap_err()
        .code,
        CoordErrorCode::StaleOwner
    );
}

#[test]
fn p202a_05_deterministic_races_submit_cancel_expiry_double_review_checkpoint_submit() {
    let wait_pending = |svc: &CoordinationService, expected: usize| {
        let deadline = Instant::now() + Duration::from_secs(2);
        while svc.queue_stats().pending_commands < expected {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {expected} pending commands"
            );
            thread::sleep(Duration::from_millis(5));
        }
    };

    // Race 1: submit vs cancel (deterministically queued while writer is paused).
    {
        let clock = Arc::new(ManualClock::new(100_000));
        let (svc, proj, run_id, lead, w1, _) =
            setup_service(Arc::clone(&clock), ServiceConfig::default());
        let (tid, att_id, epoch, rev) = claim_one(&svc, &lead, &w1, "rc1", "submit vs cancel");
        let cp = svc
            .task_checkpoint(
                w1.clone(),
                "rc1-cp".to_owned(),
                tid.clone(),
                att_id.clone(),
                epoch,
                rev,
                sample_checkpoint("ready"),
            )
            .unwrap();
        let cp_id = cp["checkpoint_id"].as_str().unwrap().to_owned();
        let cp_rev = cp["revision"].as_u64().unwrap();

        svc.set_writer_paused(true);
        let svc_s = svc.clone();
        let svc_c = svc.clone();
        let tid_s = tid.clone();
        let tid_c = tid.clone();
        let hs = thread::spawn(move || {
            svc_s.task_submit(
                w1,
                "rc1-sub".to_owned(),
                tid_s,
                att_id,
                epoch,
                cp_rev,
                cp_id,
                "result".to_owned(),
            )
        });
        let hc = thread::spawn(move || {
            svc_c.task_cancel(
                lead,
                "rc1-can".to_owned(),
                1,
                tid_c,
                cp_rev,
                "cancel race".to_owned(),
            )
        });
        wait_pending(&svc, 2);
        svc.set_writer_paused(false);

        let sub_res = hs.join().unwrap();
        let can_res = hc.join().unwrap();
        assert!(sub_res.is_ok() ^ can_res.is_ok());
        let insp = svc.inspect_run(proj, run_id).unwrap();
        let st = insp
            .tasks
            .iter()
            .find(|t| t.task_id.as_str() == tid)
            .unwrap()
            .state;
        assert!(matches!(st, TaskState::Review | TaskState::Cancelled));
    }

    // Race 2: submit vs expiry (deterministic before_task_submit hook advances clock past TTL).
    {
        let clock = Arc::new(ManualClock::new(150_000));
        let cfg = ServiceConfig {
            lease_ttl_ms: 500,
            ..ServiceConfig::default()
        };
        let (svc, proj, run_id, lead, w1, _) = setup_service(Arc::clone(&clock), cfg);
        let (tid, att_id, epoch, rev) = claim_one(&svc, &lead, &w1, "rce", "submit vs expiry");
        let cp = svc
            .task_checkpoint(
                w1.clone(),
                "rce-cp".to_owned(),
                tid.clone(),
                att_id.clone(),
                epoch,
                rev,
                sample_checkpoint("before expiry"),
            )
            .unwrap();
        let WaitResult::Event {
            event_id,
            delivery_seq,
            ..
        } = svc
            .inbox_wait(lead.clone(), "rce-lw0".to_owned(), 0, 0)
            .unwrap()
        else {
            panic!("expected task_claimed");
        };
        svc.event_ack(
            lead.clone(),
            "rce-la0".to_owned(),
            event_id.as_str().to_owned(),
            delivery_seq,
        )
        .unwrap();

        let clock_hook = Arc::clone(&clock);
        svc.set_test_hook(Some(Arc::new(move |name| {
            if name == "before_task_submit" {
                clock_hook.advance_ms(600);
            }
        })));
        let err = svc
            .task_submit(
                w1,
                "rce-sub".to_owned(),
                tid.clone(),
                att_id,
                epoch,
                cp["revision"].as_u64().unwrap(),
                cp["checkpoint_id"].as_str().unwrap().to_owned(),
                "too late".to_owned(),
            )
            .unwrap_err();
        svc.set_test_hook(None);
        assert_eq!(err.code, CoordErrorCode::LeaseExpired);
        let insp = svc.inspect_run(proj, run_id).unwrap();
        assert_eq!(
            insp.tasks
                .iter()
                .find(|t| t.task_id.as_str() == tid)
                .unwrap()
                .state,
            TaskState::Recovering
        );
        let WaitResult::Event { event_type, .. } =
            svc.inbox_wait(lead, "rce-lw1".to_owned(), 0, 0).unwrap()
        else {
            panic!("expected LeaseRecovered event");
        };
        assert_eq!(
            event_type,
            batonloom::coordination::DeliveryEventKind::LeaseRecovered
        );
    }

    // Race 3: double review (approve + reject deterministically queued while writer is paused).
    {
        let clock = Arc::new(ManualClock::new(200_000));
        let (svc, _, _, lead, w1, _) = setup_service(Arc::clone(&clock), ServiceConfig::default());
        let (tid, att_id, epoch, rev) = claim_one(&svc, &lead, &w1, "rc2", "double review");
        let cp = svc
            .task_checkpoint(
                w1.clone(),
                "rc2-cp".to_owned(),
                tid.clone(),
                att_id.clone(),
                epoch,
                rev,
                sample_checkpoint("cp"),
            )
            .unwrap();
        let sub = svc
            .task_submit(
                w1,
                "rc2-sub".to_owned(),
                tid.clone(),
                att_id,
                epoch,
                cp["revision"].as_u64().unwrap(),
                cp["checkpoint_id"].as_str().unwrap().to_owned(),
                "done".to_owned(),
            )
            .unwrap();
        let sub_id = sub["submission_id"].as_str().unwrap().to_owned();
        let sub_rev = sub["revision"].as_u64().unwrap();

        svc.set_writer_paused(true);
        let svc1 = svc.clone();
        let svc2 = svc.clone();
        let l1 = lead.clone();
        let l2 = lead.clone();
        let t1 = tid.clone();
        let t2 = tid;
        let s1 = sub_id.clone();
        let s2 = sub_id;
        let h1 = thread::spawn(move || {
            svc1.task_review(
                l1,
                "r-1".to_owned(),
                1,
                t1,
                sub_rev,
                Some(s1),
                None,
                ReviewVerdict::Approve,
                None,
            )
        });
        let h2 = thread::spawn(move || {
            svc2.task_review(
                l2,
                "r-2".to_owned(),
                1,
                t2,
                sub_rev,
                Some(s2),
                None,
                ReviewVerdict::Reject,
                Some("no".to_owned()),
            )
        });
        wait_pending(&svc, 2);
        svc.set_writer_paused(false);

        let r1 = h1.join().unwrap();
        let r2 = h2.join().unwrap();
        assert!(
            r1.is_ok() ^ r2.is_ok(),
            "exactly one review must win: {r1:?} vs {r2:?}"
        );
        let err = if let Err(e) = r1 { e } else { r2.unwrap_err() };
        assert!(matches!(
            err.code,
            CoordErrorCode::AlreadyAccepted | CoordErrorCode::VersionConflict
        ));
    }

    // Race 4: checkpoint vs submit (submit with older checkpoint when newer exists is rejected).
    {
        let clock = Arc::new(ManualClock::new(300_000));
        let (svc, _, _, lead, w1, _) = setup_service(Arc::clone(&clock), ServiceConfig::default());
        let (tid, att_id, epoch, rev) = claim_one(&svc, &lead, &w1, "rc3", "cp order");
        let cp1 = svc
            .task_checkpoint(
                w1.clone(),
                "rc3-cp1".to_owned(),
                tid.clone(),
                att_id.clone(),
                epoch,
                rev,
                sample_checkpoint("old"),
            )
            .unwrap();
        let cp2 = svc
            .task_checkpoint(
                w1.clone(),
                "rc3-cp2".to_owned(),
                tid.clone(),
                att_id.clone(),
                epoch,
                cp1["revision"].as_u64().unwrap(),
                sample_checkpoint("new"),
            )
            .unwrap();
        let err = svc
            .task_submit(
                w1,
                "rc3-sub-old".to_owned(),
                tid,
                att_id,
                epoch,
                cp2["revision"].as_u64().unwrap(),
                cp1["checkpoint_id"].as_str().unwrap().to_owned(),
                "stale cp".to_owned(),
            )
            .unwrap_err();
        assert_eq!(err.code, CoordErrorCode::SnapshotMissing);
    }
}

#[test]
fn p202a_06_drop_before_and_after_commit_and_request_id_replay_and_id_reuse() {
    let clock = Arc::new(ManualClock::new(100_000));
    let (svc, _, _, lead, w1, _) = setup_service(Arc::clone(&clock), ServiceConfig::default());
    let (tid, att_id, epoch, rev) = claim_one(&svc, &lead, &w1, "rp", "replay test");

    // Abort checkpoint commit -> no state change; retry succeeds once.
    svc.set_abort_next_commit(true);
    let err = svc
        .task_checkpoint(
            w1.clone(),
            "rp-cp".to_owned(),
            tid.clone(),
            att_id.clone(),
            epoch,
            rev,
            sample_checkpoint("cp-1"),
        )
        .unwrap_err();
    assert_eq!(err.code, CoordErrorCode::StorageUnavailable);

    let cp = svc
        .task_checkpoint(
            w1.clone(),
            "rp-cp".to_owned(),
            tid.clone(),
            att_id.clone(),
            epoch,
            rev,
            sample_checkpoint("cp-1"),
        )
        .unwrap();
    assert_eq!(cp["replayed"], false);

    // Advance clock and replay same checkpoint request_id -> replayed=true, NO lease extension.
    let lease_before = svc.task_get(w1.clone(), tid.clone()).unwrap()["lease_expires_at_utc_ms"]
        .as_i64()
        .expect("lease_expires_at_utc_ms");
    clock.advance_ms(30_000);
    let cp_rep = svc
        .task_checkpoint(
            w1.clone(),
            "rp-cp".to_owned(),
            tid.clone(),
            att_id.clone(),
            epoch,
            rev,
            sample_checkpoint("cp-1"),
        )
        .unwrap();
    assert_eq!(cp_rep["replayed"], true);
    assert_eq!(cp_rep["checkpoint_id"], cp["checkpoint_id"]);
    let lease_after = svc.task_get(w1.clone(), tid.clone()).unwrap()["lease_expires_at_utc_ms"]
        .as_i64()
        .expect("lease_expires_at_utc_ms");
    assert_eq!(
        lease_after, lease_before,
        "replaying a checkpoint must NOT extend the lease"
    );

    // Changed payload under same request_id -> ID_REUSE.
    assert_eq!(
        svc.task_checkpoint(
            w1.clone(),
            "rp-cp".to_owned(),
            tid.clone(),
            att_id.clone(),
            epoch,
            rev,
            sample_checkpoint("changed")
        )
        .unwrap_err()
        .code,
        CoordErrorCode::IdReuse
    );

    // Abort submit commit -> retry succeeds -> replay succeeds -> changed payload gives ID_REUSE.
    let cp_id = cp["checkpoint_id"].as_str().unwrap().to_owned();
    let cp_rev = cp["revision"].as_u64().unwrap();
    svc.set_abort_next_commit(true);
    assert_eq!(
        svc.task_submit(
            w1.clone(),
            "rp-sub".to_owned(),
            tid.clone(),
            att_id.clone(),
            epoch,
            cp_rev,
            cp_id.clone(),
            "res".to_owned()
        )
        .unwrap_err()
        .code,
        CoordErrorCode::StorageUnavailable
    );
    let sub = svc
        .task_submit(
            w1.clone(),
            "rp-sub".to_owned(),
            tid.clone(),
            att_id.clone(),
            epoch,
            cp_rev,
            cp_id.clone(),
            "res".to_owned(),
        )
        .unwrap();
    let sub_rep = svc
        .task_submit(
            w1.clone(),
            "rp-sub".to_owned(),
            tid.clone(),
            att_id.clone(),
            epoch,
            cp_rev,
            cp_id.clone(),
            "res".to_owned(),
        )
        .unwrap();
    assert_eq!(sub_rep["replayed"], true);
    assert_eq!(
        svc.task_submit(
            w1,
            "rp-sub".to_owned(),
            tid.clone(),
            att_id,
            epoch,
            cp_rev,
            cp_id,
            "different".to_owned()
        )
        .unwrap_err()
        .code,
        CoordErrorCode::IdReuse
    );

    // Abort review commit -> retry succeeds -> replay succeeds -> ID_REUSE.
    let sub_id = sub["submission_id"].as_str().unwrap().to_owned();
    let sub_rev = sub["revision"].as_u64().unwrap();
    svc.set_abort_next_commit(true);
    assert_eq!(
        svc.task_review(
            lead.clone(),
            "rp-rev".to_owned(),
            1,
            tid.clone(),
            sub_rev,
            Some(sub_id.clone()),
            None,
            ReviewVerdict::Approve,
            Some("ok".to_owned())
        )
        .unwrap_err()
        .code,
        CoordErrorCode::StorageUnavailable
    );
    let rv = svc
        .task_review(
            lead.clone(),
            "rp-rev".to_owned(),
            1,
            tid.clone(),
            sub_rev,
            Some(sub_id.clone()),
            None,
            ReviewVerdict::Approve,
            Some("ok".to_owned()),
        )
        .unwrap();
    assert_eq!(rv["state"], "done");
    let rv_rep = svc
        .task_review(
            lead.clone(),
            "rp-rev".to_owned(),
            1,
            tid.clone(),
            sub_rev,
            Some(sub_id.clone()),
            None,
            ReviewVerdict::Approve,
            Some("ok".to_owned()),
        )
        .unwrap();
    assert_eq!(rv_rep["replayed"], true);
    assert_eq!(
        svc.task_review(
            lead,
            "rp-rev".to_owned(),
            1,
            tid,
            sub_rev,
            Some(sub_id),
            None,
            ReviewVerdict::Reject,
            Some("changed".to_owned())
        )
        .unwrap_err()
        .code,
        CoordErrorCode::IdReuse
    );
}

#[test]
fn p202a_07_restart_in_running_review_and_queued_after_reject() {
    let dir = TempDir::new("restart");
    let db = dir.path().join("live.db");
    let clock = Arc::new(ManualClock::new(500_000));

    let (proj, run_id, t_run, t_rev, t_rej, cp_rej_id);
    {
        let svc =
            CoordinationService::open_live(&db, clock.clone(), ServiceConfig::default()).unwrap();
        let run = svc
            .create_run(
                "cr".to_owned(),
                OperatorRunSpec {
                    project_id: "p1".to_owned(),
                    goal: "restart test".to_owned(),
                    participants: vec!["lead".to_owned(), "w1".to_owned()],
                    leader: "lead".to_owned(),
                    edges: vec![("lead".to_owned(), "w1".to_owned())],
                },
            )
            .unwrap();
        proj = "p1".to_owned();
        run_id = run.run_id.as_str().to_owned();
        let w1_sid = run
            .participants
            .iter()
            .find(|p| p.0 == "w1")
            .unwrap()
            .1
            .clone();
        let lead = svc
            .join_session(
                ProjectId::new("p1"),
                run.run_id.clone(),
                run.leader_session_id,
                false,
            )
            .unwrap();
        let w1 = svc
            .join_session(ProjectId::new("p1"), run.run_id.clone(), w1_sid, false)
            .unwrap();

        // t_run stays Running with a checkpoint.
        let (tr, ar, er, rr) = claim_one(&svc, &lead, &w1, "tr", "running task");
        t_run = tr;
        svc.task_checkpoint(
            w1.clone(),
            "tr-cp".to_owned(),
            t_run.clone(),
            ar,
            er,
            rr,
            sample_checkpoint("in progress"),
        )
        .unwrap();

        // t_rev stays Review.
        let (tv, av, ev, rv) = claim_one(&svc, &lead, &w1, "tv", "review task");
        t_rev = tv;
        let cpv = svc
            .task_checkpoint(
                w1.clone(),
                "tv-cp".to_owned(),
                t_rev.clone(),
                av.clone(),
                ev,
                rv,
                sample_checkpoint("for review"),
            )
            .unwrap();
        svc.task_submit(
            w1.clone(),
            "tv-sub".to_owned(),
            t_rev.clone(),
            av,
            ev,
            cpv["revision"].as_u64().unwrap(),
            cpv["checkpoint_id"].as_str().unwrap().to_owned(),
            "done".to_owned(),
        )
        .unwrap();

        // t_rej is Queued after Reject with checkpoint + review notes preserved.
        let (tj, aj, ej, rj) = claim_one(&svc, &lead, &w1, "tj", "rejected task");
        t_rej = tj;
        let cpj = svc
            .task_checkpoint(
                w1.clone(),
                "tj-cp".to_owned(),
                t_rej.clone(),
                aj.clone(),
                ej,
                rj,
                sample_checkpoint("rejected draft"),
            )
            .unwrap();
        cp_rej_id = cpj["checkpoint_id"].as_str().unwrap().to_owned();
        let subj = svc
            .task_submit(
                w1.clone(),
                "tj-sub".to_owned(),
                t_rej.clone(),
                aj,
                ej,
                cpj["revision"].as_u64().unwrap(),
                cp_rej_id.clone(),
                "draft".to_owned(),
            )
            .unwrap();
        svc.task_review(
            lead,
            "tj-rev".to_owned(),
            1,
            t_rej.clone(),
            subj["revision"].as_u64().unwrap(),
            Some(subj["submission_id"].as_str().unwrap().to_owned()),
            None,
            ReviewVerdict::Reject,
            Some("fix typo".to_owned()),
        )
        .unwrap();
        assert!(svc.shutdown_bounded(Duration::from_secs(3)).writer_exited);
    }

    // Reopen same DB -> Running becomes Recovering, Review stays Review, Queued stays Queued.
    let svc2 = CoordinationService::open_live(&db, clock, ServiceConfig::default()).unwrap();
    let insp = svc2.inspect_run(proj.clone(), run_id.clone()).unwrap();
    assert_eq!(
        insp.tasks
            .iter()
            .find(|t| t.task_id.as_str() == t_run)
            .unwrap()
            .state,
        TaskState::Recovering
    );
    assert_eq!(
        insp.tasks
            .iter()
            .find(|t| t.task_id.as_str() == t_rev)
            .unwrap()
            .state,
        TaskState::Review
    );
    assert_eq!(
        insp.tasks
            .iter()
            .find(|t| t.task_id.as_str() == t_rej)
            .unwrap()
            .state,
        TaskState::Queued
    );

    let lead2_sid = insp.leader_session_id.unwrap();
    let lead2 = svc2
        .join_session(
            ProjectId::new(&proj),
            batonloom_core::RunId::new(&run_id),
            lead2_sid,
            true,
        )
        .unwrap();
    let g_rev = svc2.task_get(lead2.clone(), t_rev).unwrap();
    assert_eq!(g_rev["submission"]["result"], "done");
    let g_rej = svc2.task_get(lead2, t_rej).unwrap();
    assert_eq!(g_rej["latest_checkpoint"]["checkpoint_id"], cp_rej_id);
    assert_eq!(g_rej["submission"]["review_notes"], "fix typo");
    assert!(svc2.shutdown_bounded(Duration::from_secs(3)).writer_exited);
}

fn seed_full_v4_live_db(path: &Path) {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute_batch(
        "
        CREATE TABLE schema_meta (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            version INTEGER NOT NULL,
            db_mode TEXT NOT NULL DEFAULT 'demo'
        );
        INSERT INTO schema_meta (id, version, db_mode) VALUES (1, 4, 'live');
        CREATE TABLE runs (run_id TEXT PRIMARY KEY, json TEXT NOT NULL);
        CREATE TABLE sessions (session_id TEXT PRIMARY KEY, json TEXT NOT NULL);
        CREATE TABLE tasks (
            task_id TEXT PRIMARY KEY,
            run_id TEXT NOT NULL,
            state TEXT NOT NULL,
            revision INTEGER NOT NULL,
            epoch INTEGER NOT NULL,
            json TEXT NOT NULL
        );
        CREATE TABLE attempts (
            attempt_id TEXT PRIMARY KEY,
            task_id TEXT NOT NULL,
            epoch INTEGER NOT NULL,
            status TEXT NOT NULL,
            json TEXT NOT NULL,
            UNIQUE(task_id, epoch)
        );
        CREATE UNIQUE INDEX idx_attempts_one_accepted ON attempts(task_id) WHERE status = 'accepted';
        CREATE TABLE synthetic_snapshots (
            snapshot_id TEXT PRIMARY KEY,
            task_id TEXT NOT NULL,
            attempt_id TEXT NOT NULL,
            json TEXT NOT NULL
        );
        CREATE TABLE events (
            event_id TEXT PRIMARY KEY,
            run_id TEXT NOT NULL,
            seq INTEGER NOT NULL,
            json TEXT NOT NULL,
            UNIQUE(run_id, seq)
        );
        CREATE TABLE idempotency_keys (
            project_id TEXT NOT NULL,
            run_id TEXT NOT NULL,
            sender_session_id TEXT NOT NULL,
            request_id TEXT NOT NULL,
            json TEXT NOT NULL,
            PRIMARY KEY (project_id, run_id, sender_session_id, request_id)
        );
        CREATE TABLE chat_messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            session_id TEXT NOT NULL,
            author TEXT NOT NULL,
            is_user INTEGER NOT NULL,
            text TEXT NOT NULL,
            created_at_utc_ms INTEGER NOT NULL,
            chat_seq INTEGER,
            client_msg_id TEXT
        );
        CREATE TABLE run_memberships (
            project_id TEXT NOT NULL,
            run_id TEXT NOT NULL,
            session_id TEXT NOT NULL,
            role TEXT NOT NULL,
            edges_json TEXT NOT NULL,
            policy_version INTEGER NOT NULL,
            json TEXT NOT NULL,
            PRIMARY KEY (project_id, run_id, session_id)
        );
        CREATE TABLE pinned_intents (
            intent_id TEXT PRIMARY KEY,
            project_id TEXT NOT NULL,
            run_id TEXT NOT NULL,
            task_id TEXT NOT NULL,
            target_session_id TEXT NOT NULL,
            expected_revision INTEGER NOT NULL,
            leader_epoch INTEGER NOT NULL,
            state TEXT NOT NULL,
            offer_id TEXT,
            json TEXT NOT NULL
        );
        CREATE TABLE directed_deliveries (
            project_id TEXT NOT NULL,
            run_id TEXT NOT NULL,
            recipient_session_id TEXT NOT NULL,
            delivery_seq INTEGER NOT NULL,
            event_id TEXT NOT NULL UNIQUE,
            state TEXT NOT NULL,
            json TEXT NOT NULL,
            PRIMARY KEY (project_id, run_id, recipient_session_id, delivery_seq)
        );
        CREATE TABLE stream_frontiers (
            project_id TEXT NOT NULL,
            run_id TEXT NOT NULL,
            recipient_session_id TEXT NOT NULL,
            next_seq INTEGER NOT NULL,
            acked_through INTEGER NOT NULL,
            json TEXT NOT NULL,
            PRIMARY KEY (project_id, run_id, recipient_session_id)
        );
        CREATE TABLE coordination_receipts (
            namespace TEXT NOT NULL,
            project_id TEXT NOT NULL,
            run_id TEXT NOT NULL,
            sender_id TEXT NOT NULL,
            request_id TEXT NOT NULL,
            payload_digest TEXT NOT NULL,
            response_json TEXT NOT NULL,
            recorded_at_utc_ms INTEGER NOT NULL,
            PRIMARY KEY (namespace, project_id, run_id, sender_id, request_id)
        );
        CREATE TABLE coordination_meta (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            json TEXT NOT NULL
        );
        CREATE TABLE imported_adapters (
            adapter_id TEXT PRIMARY KEY,
            manifest_digest TEXT NOT NULL,
            source_label TEXT NOT NULL,
            manifest_copy_path TEXT NOT NULL,
            manifest_json TEXT NOT NULL,
            imported_at_utc_ms INTEGER NOT NULL
        );
        CREATE TABLE adapter_trust_grants (
            grant_id TEXT PRIMARY KEY,
            adapter_id TEXT NOT NULL,
            manifest_digest TEXT NOT NULL,
            executable_path TEXT NOT NULL,
            executable_sha256 TEXT NOT NULL,
            working_dir TEXT NOT NULL,
            permission_scope TEXT NOT NULL,
            granted_at_utc_ms INTEGER NOT NULL,
            revoked INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE adapter_profiles (
            profile_id TEXT NOT NULL,
            version INTEGER NOT NULL,
            adapter_id TEXT NOT NULL,
            label TEXT NOT NULL,
            options_json TEXT NOT NULL,
            created_at_utc_ms INTEGER NOT NULL,
            PRIMARY KEY (profile_id, version)
        );
        CREATE TABLE managed_sessions (
            session_id TEXT PRIMARY KEY,
            project_id TEXT NOT NULL,
            label TEXT NOT NULL,
            kind TEXT NOT NULL,
            adapter_id TEXT,
            profile_id TEXT,
            profile_version INTEGER,
            trust_grant_id TEXT,
            working_dir TEXT,
            requested_model TEXT,
            confirmed_model TEXT,
            native_session_id TEXT,
            status TEXT NOT NULL,
            json TEXT NOT NULL,
            created_at_utc_ms INTEGER NOT NULL,
            updated_at_utc_ms INTEGER NOT NULL
        );
        CREATE TABLE managed_turns (
            turn_id TEXT PRIMARY KEY,
            session_id TEXT NOT NULL,
            turn_seq INTEGER NOT NULL,
            instance_id TEXT NOT NULL,
            client_msg_id TEXT NOT NULL,
            payload_digest TEXT NOT NULL,
            prompt_text TEXT NOT NULL,
            state TEXT NOT NULL,
            final_text TEXT,
            native_session_id TEXT,
            error_json TEXT,
            exit_code INTEGER,
            process_tree_confirmed INTEGER NOT NULL DEFAULT 1,
            created_at_utc_ms INTEGER NOT NULL,
            updated_at_utc_ms INTEGER NOT NULL,
            UNIQUE(session_id, client_msg_id),
            UNIQUE(session_id, turn_seq)
        );
        CREATE TABLE managed_events (
            event_seq INTEGER PRIMARY KEY AUTOINCREMENT,
            session_id TEXT,
            turn_id TEXT,
            kind TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            created_at_utc_ms INTEGER NOT NULL
        );

        INSERT INTO runs VALUES ('run-v4', '{\"id\":\"run-v4\",\"ok\":true}');
        INSERT INTO sessions VALUES ('sess-v4', '{\"id\":\"sess-v4\"}');
        INSERT INTO tasks VALUES ('t-v4', 'run-v4', '\"running\"', 3, 1, '{\"id\":\"t-v4\",\"goal\":\"preserve\"}');
        INSERT INTO attempts VALUES ('att-v4', 't-v4', 1, 'active', '{\"id\":\"att-v4\"}');
        INSERT INTO directed_deliveries VALUES ('p1', 'run-v4', 'sess-v4', 1, 'ev-dir-1', 'delivered', '{\"event_id\":\"ev-dir-1\"}');
        INSERT INTO stream_frontiers VALUES ('p1', 'run-v4', 'sess-v4', 2, 0, '{\"next_seq\":2}');
        INSERT INTO coordination_receipts VALUES ('agent', 'p1', 'run-v4', 'sess-v4', 'req-v4', 'dig-v4', '{\"ok\":true}', 1000);
        INSERT INTO coordination_meta VALUES (1, '{\"next_run_num\":2,\"next_session_num\":2,\"next_task_num\":2,\"next_intent_num\":2,\"next_offer_num\":2,\"next_attempt_num\":2,\"next_event_num\":2,\"next_instance_num\":2,\"daemon_generation\":1}');
        INSERT INTO imported_adapters VALUES ('ad-v4', 'digest-1', 'local', '/tmp/m.json', '{}', 1000);
        INSERT INTO adapter_trust_grants VALUES ('gr-v4', 'ad-v4', 'digest-1', '/bin/cli', 'sha-1', '/work', 'workspace', 1000, 0);
        INSERT INTO adapter_profiles VALUES ('prof-v4', 1, 'ad-v4', 'Default', '{}', 1000);
        INSERT INTO managed_sessions VALUES ('ms-v4', 'p1', 'Managed 1', 'managed', 'ad-v4', 'prof-v4', 1, 'gr-v4', '/work', 'small', NULL, NULL, 'idle', '{}', 1000, 1000);
        INSERT INTO managed_turns VALUES ('mt-v4', 'ms-v4', 1, 'inst-v4', 'cm-v4', 'pd-v4', 'hello v4', 'completed', 'world v4', NULL, NULL, 0, 1, 1000, 1001);
        INSERT INTO managed_events (session_id, turn_id, kind, payload_json, created_at_utc_ms) VALUES ('ms-v4', 'mt-v4', 'turn_completed', '{\"ok\":true}', 1001);
        ",
    )
    .unwrap();
}

fn assert_full_v4_rows_intact(conn: &rusqlite::Connection) {
    let run_j: String = conn
        .query_row("SELECT json FROM runs WHERE run_id='run-v4'", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert!(run_j.contains("\"run-v4\""));
    let task_rev: i64 = conn
        .query_row("SELECT revision FROM tasks WHERE task_id='t-v4'", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(task_rev, 3);
    let att_status: String = conn
        .query_row(
            "SELECT status FROM attempts WHERE attempt_id='att-v4'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(att_status, "active");
    let deliv_ev: String = conn
        .query_row(
            "SELECT event_id FROM directed_deliveries WHERE project_id='p1' AND run_id='run-v4' AND recipient_session_id='sess-v4' AND delivery_seq=1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(deliv_ev, "ev-dir-1");
    let rcpt_dig: String = conn
        .query_row(
            "SELECT payload_digest FROM coordination_receipts WHERE request_id='req-v4'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(rcpt_dig, "dig-v4");
    let ms_label: String = conn
        .query_row(
            "SELECT label FROM managed_sessions WHERE session_id='ms-v4'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(ms_label, "Managed 1");
    let mt_final: String = conn
        .query_row(
            "SELECT final_text FROM managed_turns WHERE turn_id='mt-v4'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(mt_final, "world v4");
    let me_kind: String = conn
        .query_row(
            "SELECT kind FROM managed_events WHERE turn_id='mt-v4'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(me_kind, "turn_completed");
}

#[test]
fn p202a_08_sqlite_v4_to_v5_migration_with_data_and_mid_migration_failure() {
    const { assert!(SCHEMA_VERSION >= 5) };
    let dir = TempDir::new("mig-v5");
    let p_ok = dir.path().join("v4-ok.db");
    seed_full_v4_live_db(&p_ok);
    // Demo cross-open rejected.
    assert!(SqliteStore::open_with_mode(&p_ok, 5_000, DbMode::Demo).is_err());
    {
        let s = SqliteStore::open_live(&p_ok).unwrap();
        assert_eq!(s.schema_version().unwrap(), SCHEMA_VERSION);
        assert_full_v4_rows_intact(s.conn());
        for tbl in ["attempt_bindings", "task_checkpoints", "task_submissions"] {
            let exists: bool = s
                .conn()
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
                    [tbl],
                    |r| r.get(0),
                )
                .unwrap();
            assert!(exists, "missing v5 table {tbl}");
        }
    }

    // Mid-migration failure rolls back completely, leaving DB at v4 with all v4 rows intact.
    let p_fail = dir.path().join("v4-fail.db");
    seed_full_v4_live_db(&p_fail);
    {
        let conn = rusqlite::Connection::open(&p_fail).unwrap();
        conn.execute_batch(
            "CREATE TRIGGER fail_v5_bump BEFORE UPDATE ON schema_meta BEGIN SELECT RAISE(ABORT, 'simulated failure'); END;",
        )
        .unwrap();
    }
    assert!(SqliteStore::open_live(&p_fail).is_err());
    {
        let conn = rusqlite::Connection::open(&p_fail).unwrap();
        let ver: i64 = conn
            .query_row("SELECT version FROM schema_meta WHERE id = 1", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(ver, 4, "failed migration must leave schema at v4");
        assert_full_v4_rows_intact(&conn);
        for tbl in ["attempt_bindings", "task_checkpoints", "task_submissions"] {
            let tbl_exists: bool = conn
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
                    [tbl],
                    |r| r.get(0),
                )
                .unwrap();
            assert!(
                !tbl_exists,
                "failed migration must roll back new v5 table {tbl}"
            );
        }
    }
}

#[test]
fn p202a_09_size_limits_extra_byte_multibyte_utf8_unknown_fields_and_max_continuation_claim() {
    let clock = Arc::new(ManualClock::new(100_000));
    let (svc, _, _, lead, w1, w2) = setup_service(Arc::clone(&clock), ServiceConfig::default());

    // Build max-size task packet (<= MAX_TASK_PACKET_BYTES = 4096).
    let base_goal = "G".repeat(MAX_TASK_PACKET_BYTES - 128);
    let created = svc
        .task_create(
            lead.clone(),
            "sz-c".to_owned(),
            1,
            base_goal,
            vec![],
            vec![],
            vec![],
        )
        .unwrap();
    let tid = created["task_id"].as_str().unwrap().to_owned();
    svc.task_assign(
        lead.clone(),
        "sz-a".to_owned(),
        1,
        tid.clone(),
        created["revision"].as_u64().unwrap(),
        w1.session_id.as_str().to_owned(),
        None,
    )
    .unwrap();
    let WaitResult::Event {
        event_id,
        delivery_seq,
        offer_id,
        revision,
        ..
    } = svc.inbox_wait(w1.clone(), "sz-w".to_owned(), 0, 0).unwrap()
    else {
        panic!("expected offer");
    };
    let cl = svc
        .task_claim(
            w1.clone(),
            "sz-cl".to_owned(),
            event_id.as_str().to_owned(),
            delivery_seq,
            tid.clone(),
            offer_id.unwrap().as_str().to_owned(),
            revision,
        )
        .unwrap();
    let att_id = cl["attempt_id"].as_str().unwrap().to_owned();
    let ep = cl["epoch"].as_u64().unwrap();
    let rev = cl["revision"].as_u64().unwrap();

    // Exact MAX_CHECKPOINT_BYTES (4096) passes; +1 byte (4097) fails with InvalidInput.
    let mut cp = sample_checkpoint("a");
    let empty_len = serde_json::to_vec(&cp).unwrap().len();
    cp.summary = "a".repeat(1 + MAX_CHECKPOINT_BYTES - empty_len);
    assert_eq!(serde_json::to_vec(&cp).unwrap().len(), MAX_CHECKPOINT_BYTES);
    let mut cp_plus = cp.clone();
    cp_plus.summary.push('x');
    assert_eq!(
        serde_json::to_vec(&cp_plus).unwrap().len(),
        MAX_CHECKPOINT_BYTES + 1
    );
    assert_eq!(
        svc.task_checkpoint(
            w1.clone(),
            "sz-cp-bad".to_owned(),
            tid.clone(),
            att_id.clone(),
            ep,
            rev,
            cp_plus
        )
        .unwrap_err()
        .code,
        CoordErrorCode::InvalidInput
    );
    let cp_ok = svc
        .task_checkpoint(
            w1.clone(),
            "sz-cp-ok".to_owned(),
            tid.clone(),
            att_id.clone(),
            ep,
            rev,
            cp,
        )
        .unwrap();
    let cp_id = cp_ok["checkpoint_id"].as_str().unwrap().to_owned();

    // Multi-byte UTF-8 result: 2048 bytes OK, 2050 bytes rejected (not truncated).
    let ok_res = "é".repeat(MAX_SUBMIT_RESULT_BYTES / 2); // 2048 bytes
    let too_big_res = "é".repeat(MAX_SUBMIT_RESULT_BYTES / 2 + 1); // 2050 bytes
    assert_eq!(
        svc.task_submit(
            w1.clone(),
            "sz-sub-bad".to_owned(),
            tid.clone(),
            att_id.clone(),
            ep,
            cp_ok["revision"].as_u64().unwrap(),
            cp_id.clone(),
            too_big_res
        )
        .unwrap_err()
        .code,
        CoordErrorCode::InvalidInput
    );
    let sub_ok = svc
        .task_submit(
            w1,
            "sz-sub-ok".to_owned(),
            tid.clone(),
            att_id,
            ep,
            cp_ok["revision"].as_u64().unwrap(),
            cp_id,
            ok_res,
        )
        .unwrap();

    // Reject notes: 2048 bytes OK, 2049 bytes rejected.
    let sub_id = sub_ok["submission_id"].as_str().unwrap().to_owned();
    let sub_rev = sub_ok["revision"].as_u64().unwrap();
    assert_eq!(
        svc.task_review(
            lead.clone(),
            "sz-rev-bad".to_owned(),
            1,
            tid.clone(),
            sub_rev,
            Some(sub_id.clone()),
            None,
            ReviewVerdict::Reject,
            Some("n".repeat(MAX_REVIEW_NOTES_BYTES + 1))
        )
        .unwrap_err()
        .code,
        CoordErrorCode::InvalidInput
    );
    let rej_ok = svc
        .task_review(
            lead.clone(),
            "sz-rev-ok".to_owned(),
            1,
            tid.clone(),
            sub_rev,
            Some(sub_id),
            None,
            ReviewVerdict::Reject,
            Some("n".repeat(MAX_REVIEW_NOTES_BYTES)),
        )
        .unwrap();

    // Continuation claim with max goal + max checkpoint + max notes MUST succeed!
    svc.task_assign(
        lead,
        "sz-a2".to_owned(),
        1,
        tid.clone(),
        rej_ok["revision"].as_u64().unwrap(),
        w2.session_id.as_str().to_owned(),
        None,
    )
    .unwrap();
    let WaitResult::Event {
        event_id,
        delivery_seq,
        offer_id,
        revision,
        ..
    } = svc
        .inbox_wait(w2.clone(), "sz-w2".to_owned(), 0, 0)
        .unwrap()
    else {
        panic!("expected offer 2");
    };
    let cl2 = svc
        .task_claim(
            w2,
            "sz-cl2".to_owned(),
            event_id.as_str().to_owned(),
            delivery_seq,
            tid,
            offer_id.unwrap().as_str().to_owned(),
            revision,
        )
        .unwrap();
    assert_eq!(
        cl2["packet"]["review_notes"].as_str().unwrap().len(),
        MAX_REVIEW_NOTES_BYTES
    );

    // Unknown field rejected by CheckpointInput serde(deny_unknown_fields).
    let bad_json = json!({ "summary": "ok", "extra_field": 123 });
    assert!(serde_json::from_value::<CheckpointInput>(bad_json).is_err());

    // Multi-byte UTF-8 checkpoint boundary: exact MAX_CHECKPOINT_BYTES passes, +1 char fails.
    let (svc_mb, _, _, lead_mb, w1_mb, _) = setup_service(
        Arc::new(ManualClock::new(200_000)),
        ServiceConfig::default(),
    );
    let (tid_mb, att_mb, ep_mb, rev_mb) = claim_one(&svc_mb, &lead_mb, &w1_mb, "mb", "utf8 cp");
    let mut cp_mb = sample_checkpoint("");
    let overhead = serde_json::to_vec(&cp_mb).unwrap().len();
    let rem = MAX_CHECKPOINT_BYTES - overhead;
    let euros = rem / 3; // "€" is 3 UTF-8 bytes
    let pad = rem % 3;
    cp_mb.summary = format!("{}{}", "€".repeat(euros), "a".repeat(pad));
    assert_eq!(
        serde_json::to_vec(&cp_mb).unwrap().len(),
        MAX_CHECKPOINT_BYTES
    );
    let mut cp_mb_over = cp_mb.clone();
    cp_mb_over.summary.push('🦀');
    assert_eq!(
        svc_mb
            .task_checkpoint(
                w1_mb.clone(),
                "mb-bad".to_owned(),
                tid_mb.clone(),
                att_mb.clone(),
                ep_mb,
                rev_mb,
                cp_mb_over,
            )
            .unwrap_err()
            .code,
        CoordErrorCode::InvalidInput
    );
    assert!(
        svc_mb
            .task_checkpoint(
                w1_mb,
                "mb-ok".to_owned(),
                tid_mb,
                att_mb,
                ep_mb,
                rev_mb,
                cp_mb,
            )
            .is_ok()
    );

    // Real DaemonChild + RawMcpClient: max continuation packet (max goal + max checkpoint + max notes)
    // transfers cleanly over batonloom mcp stdio without exceeding MAX_WIRE_FRAME_BYTES.
    let dir = TempDir::new("max-mcp");
    let mut daemon = DaemonChild::spawn(dir.path(), &[]);
    let (run_id, l_sid, w_sids) = daemon.create_run("cr", "p1", "lead", &["w1", "w2"]);
    let inv_l = daemon.issue_invite("il", "p1", &run_id, &l_sid, false);
    let inv_w1 = daemon.issue_invite("iw1", "p1", &run_id, &w_sids[0], false);
    let inv_w2 = daemon.issue_invite("iw2", "p1", &run_id, &w_sids[1], false);
    let mut ml = RawMcpClient::spawn(dir.path(), &inv_l, false);
    let mut mw1 = RawMcpClient::spawn(dir.path(), &inv_w1, true);
    let mut mw2 = RawMcpClient::spawn(dir.path(), &inv_w2, true);
    ml.handshake();
    mw1.handshake();
    mw2.handshake();

    let mt = ml.call_tool_ok(
        "dispatch",
        json!({ "action": "create", "request_id": "mc1", "leader_epoch": 1, "goal": "M".repeat(MAX_TASK_PACKET_BYTES - 128) }),
    );
    let mt_id = mt["task_id"].as_str().unwrap().to_owned();
    ml.call_tool_ok(
        "dispatch",
        json!({ "action": "assign", "request_id": "ma1", "leader_epoch": 1, "task_id": mt_id, "expected_revision": mt["revision"], "target": w_sids[0] }),
    );
    let mev1 = mw1.call_tool_ok(
        "task",
        json!({ "action": "wait", "after_seq": 0, "timeout_ms": 2000 }),
    );
    let mcl1 = mw1.call_tool_ok(
        "task",
        json!({ "action": "claim", "request_id": "mcl1", "event_id": mev1["event_id"], "delivery_seq": mev1["delivery_seq"], "task_id": mt_id, "offer_id": mev1["offer_id"], "expected_revision": mev1["revision"] }),
    );
    let mut mcp_cp = sample_checkpoint("a");
    let mcp_base = serde_json::to_vec(&mcp_cp).unwrap().len();
    mcp_cp.summary = "a".repeat(1 + MAX_CHECKPOINT_BYTES - mcp_base);
    let mcp_cp_ok = mw1.call_tool_ok(
        "task",
        json!({
            "action": "checkpoint", "request_id": "mcp1",
            "task_id": mt_id, "attempt_id": mcl1["attempt_id"], "epoch": mcl1["epoch"], "expected_revision": mcl1["revision"],
            "summary": mcp_cp.summary, "done": mcp_cp.done, "pending": mcp_cp.pending,
            "decisions": mcp_cp.decisions, "next": mcp_cp.next, "checks": mcp_cp.checks, "risks": mcp_cp.risks
        }),
    );
    let msub = mw1.call_tool_ok(
        "task",
        json!({
            "action": "submit", "request_id": "msub1",
            "task_id": mt_id, "attempt_id": mcl1["attempt_id"], "epoch": mcl1["epoch"], "expected_revision": mcp_cp_ok["revision"],
            "checkpoint_id": mcp_cp_ok["checkpoint_id"], "result": "R".repeat(MAX_SUBMIT_RESULT_BYTES)
        }),
    );
    let mrej = ml.call_tool_ok(
        "dispatch",
        json!({
            "action": "review", "request_id": "mrev1", "leader_epoch": 1,
            "task_id": mt_id, "expected_revision": msub["revision"],
            "submission_id": msub["submission_id"], "verdict": "reject", "notes": "N".repeat(MAX_REVIEW_NOTES_BYTES)
        }),
    );
    ml.call_tool_ok(
        "dispatch",
        json!({ "action": "assign", "request_id": "ma2", "leader_epoch": 1, "task_id": mt_id, "expected_revision": mrej["revision"], "target": w_sids[1] }),
    );
    let mev2 = mw2.call_tool_ok(
        "task",
        json!({ "action": "wait", "after_seq": 0, "timeout_ms": 2000 }),
    );
    let mcl2 = mw2.call_tool_ok(
        "task",
        json!({ "action": "claim", "request_id": "mcl2", "event_id": mev2["event_id"], "delivery_seq": mev2["delivery_seq"], "task_id": mt_id, "offer_id": mev2["offer_id"], "expected_revision": mev2["revision"] }),
    );
    assert_eq!(
        mcl2["packet"]["review_notes"].as_str().unwrap().len(),
        MAX_REVIEW_NOTES_BYTES
    );
    assert_eq!(
        mcl2["packet"]["latest_checkpoint"]["checkpoint_id"],
        mcp_cp_ok["checkpoint_id"]
    );
    ml.close_eof();
    mw1.close_eof();
    mw2.close_eof();
    daemon.shutdown();
}

#[test]
fn p202a_10_full_delivery_queue_on_submit_and_review() {
    let clock = Arc::new(ManualClock::new(100_000));
    let cfg = ServiceConfig {
        max_unacked_deliveries: 2,
        terminal_delivery_reserve: 1,
        ..ServiceConfig::default()
    };
    let svc = CoordinationService::open_live_in_memory(clock.clone(), cfg).unwrap();
    let run = svc
        .create_run(
            "fq-cr".to_owned(),
            OperatorRunSpec {
                project_id: "p1".to_owned(),
                goal: "full queue".to_owned(),
                participants: vec!["lead".to_owned(), "w1".to_owned()],
                leader: "lead".to_owned(),
                edges: vec![("lead".to_owned(), "w1".to_owned())],
            },
        )
        .unwrap();
    let w1_sid = run
        .participants
        .iter()
        .find(|p| p.0 == "w1")
        .unwrap()
        .1
        .clone();
    let lead = svc
        .join_session(
            ProjectId::new("p1"),
            run.run_id.clone(),
            run.leader_session_id,
            false,
        )
        .unwrap();
    let w1 = svc
        .join_session(ProjectId::new("p1"), run.run_id.clone(), w1_sid, false)
        .unwrap();

    // Leader has 0 unacked -> assign 1 task (assign_cap = 2-1 = 1), worker claims -> leader has 1 unacked (task_claimed).
    let (tid, att_id, ep, rev) = claim_one(&svc, &lead, &w1, "fq", "reserve check");
    let cp = svc
        .task_checkpoint(
            w1.clone(),
            "fq-cp".to_owned(),
            tid.clone(),
            att_id.clone(),
            ep,
            rev,
            sample_checkpoint("ok"),
        )
        .unwrap();
    let cp_id = cp["checkpoint_id"].as_str().unwrap().to_owned();
    let cp_rev = cp["revision"].as_u64().unwrap();

    // Submit MUST succeed using terminal_delivery_reserve (leader goes 1 -> 2 = max_unacked_deliveries).
    let sub = svc
        .task_submit(
            w1.clone(),
            "fq-sub".to_owned(),
            tid.clone(),
            att_id,
            ep,
            cp_rev,
            cp_id,
            "submitted".to_owned(),
        )
        .unwrap();
    assert_eq!(sub["state"], "review");
    let insp = svc
        .inspect_run("p1".to_owned(), run.run_id.as_str().to_owned())
        .unwrap();
    let ls = insp
        .sessions
        .iter()
        .find(|s| s.session_id == lead.session_id)
        .unwrap();
    assert_eq!(ls.undelivered_events, 2);

    // Review succeeds while worker queue has room (< 2).
    let rv = svc
        .task_review(
            lead,
            "fq-rev".to_owned(),
            1,
            tid,
            sub["revision"].as_u64().unwrap(),
            Some(sub["submission_id"].as_str().unwrap().to_owned()),
            None,
            ReviewVerdict::Approve,
            None,
        )
        .unwrap();
    assert_eq!(rv["state"], "done");
    let WaitResult::Event { event_type, .. } = svc.inbox_wait(w1, "fq-w".to_owned(), 0, 0).unwrap()
    else {
        panic!("expected task_accepted event");
    };
    assert_eq!(
        event_type,
        batonloom::coordination::DeliveryEventKind::TaskAccepted
    );

    // Case B: With max_unacked_deliveries=2 and terminal_delivery_reserve=1, once t1 is running
    // (leader has 1 unacked), assigning t2 is rejected with BACKPRESSURE to preserve the terminal
    // slot, while submitting t1 still succeeds using that reserved slot.
    let cfg_b = ServiceConfig {
        max_unacked_deliveries: 2,
        terminal_delivery_reserve: 1,
        ..ServiceConfig::default()
    };
    let svc_b =
        CoordinationService::open_live_in_memory(Arc::new(ManualClock::new(200_000)), cfg_b)
            .unwrap();
    let run_b = svc_b
        .create_run(
            "fqb-cr".to_owned(),
            OperatorRunSpec {
                project_id: "p1".to_owned(),
                goal: "reserve protection".to_owned(),
                participants: vec!["lead".to_owned(), "w1".to_owned()],
                leader: "lead".to_owned(),
                edges: vec![("lead".to_owned(), "w1".to_owned())],
            },
        )
        .unwrap();
    let w1b_sid = run_b
        .participants
        .iter()
        .find(|p| p.0 == "w1")
        .unwrap()
        .1
        .clone();
    let lead_b = svc_b
        .join_session(
            ProjectId::new("p1"),
            run_b.run_id.clone(),
            run_b.leader_session_id,
            false,
        )
        .unwrap();
    let w1_b = svc_b
        .join_session(ProjectId::new("p1"), run_b.run_id.clone(), w1b_sid, false)
        .unwrap();
    let (tid_b, att_b, ep_b, rev_b) = claim_one(&svc_b, &lead_b, &w1_b, "fqb", "reserve task 1");
    let t2_b = svc_b
        .task_create(
            lead_b.clone(),
            "fqb-c2".to_owned(),
            1,
            "blocked task 2".to_owned(),
            vec![],
            vec![],
            vec![],
        )
        .unwrap();
    assert_eq!(
        svc_b
            .task_assign(
                lead_b.clone(),
                "fqb-a2".to_owned(),
                1,
                t2_b["task_id"].as_str().unwrap().to_owned(),
                t2_b["revision"].as_u64().unwrap(),
                w1_b.session_id.as_str().to_owned(),
                None,
            )
            .unwrap_err()
            .code,
        CoordErrorCode::Backpressure
    );
    let cp_b = svc_b
        .task_checkpoint(
            w1_b.clone(),
            "fqb-cp".to_owned(),
            tid_b.clone(),
            att_b.clone(),
            ep_b,
            rev_b,
            sample_checkpoint("cp"),
        )
        .unwrap();
    let sub_b = svc_b
        .task_submit(
            w1_b.clone(),
            "fqb-sub".to_owned(),
            tid_b.clone(),
            att_b,
            ep_b,
            cp_b["revision"].as_u64().unwrap(),
            cp_b["checkpoint_id"].as_str().unwrap().to_owned(),
            "submitted via reserve".to_owned(),
        )
        .unwrap();
    assert_eq!(sub_b["state"], "review");
    let rv_b = svc_b
        .task_review(
            lead_b,
            "fqb-rev".to_owned(),
            1,
            tid_b,
            sub_b["revision"].as_u64().unwrap(),
            Some(sub_b["submission_id"].as_str().unwrap().to_owned()),
            None,
            ReviewVerdict::Approve,
            None,
        )
        .unwrap();
    assert_eq!(rv_b["state"], "done");
}

#[test]
fn p202a_11_authorization_wrong_role_foreign_worker_cross_run_and_no_untrusted_logs() {
    let dir = TempDir::new("authz");
    let mut daemon = DaemonChild::spawn(dir.path(), &[]);
    let (r1, l1_sid, w1_sids) = daemon.create_run("cr1", "p1", "lead", &["w1", "w2"]);
    let (r2, _l2_sid, w2_sids) = daemon.create_run("cr2", "p1", "lead", &["wx"]);

    let inv_l1 = daemon.issue_invite("il1", "p1", &r1, &l1_sid, false);
    let inv_w1 = daemon.issue_invite("iw1", "p1", &r1, &w1_sids[0], false);
    let inv_w2 = daemon.issue_invite("iw2", "p1", &r1, &w1_sids[1], false);
    let inv_wx = daemon.issue_invite("iwx", "p1", &r2, &w2_sids[0], false);

    let (mut lfr, mut lw, _) = ipc_open_and_join(dir.path(), &inv_l1);
    let (mut w1fr, mut w1w, _) = ipc_open_and_join(dir.path(), &inv_w1);
    let (mut w2fr, mut w2w, _) = ipc_open_and_join(dir.path(), &inv_w2);
    let (mut wxfr, mut wxw, _) = ipc_open_and_join(dir.path(), &inv_wx);

    let c = ipc_rpc(
        &mut lfr,
        &mut lw,
        json!({
            "v": 1, "id": "c1", "protocol": "0.1", "request_id": "a-c1", "op": "task_create",
            "args": { "leader_epoch": 1, "goal": "secret task" }
        }),
    );
    let tid = c["result"]["task_id"].as_str().unwrap().to_owned();
    let trev = c["result"]["revision"].as_u64().unwrap();
    ipc_rpc(
        &mut lfr,
        &mut lw,
        json!({
            "v": 1, "id": "a1", "protocol": "0.1", "request_id": "a-a1", "op": "task_assign",
            "args": { "leader_epoch": 1, "task_id": tid, "expected_revision": trev, "target": w1_sids[0] }
        }),
    );
    let ev = ipc_rpc(
        &mut w1fr,
        &mut w1w,
        json!({ "v": 1, "id": "w1", "op": "inbox_wait", "args": { "after_seq": 0, "timeout_ms": 1000 } }),
    );
    let cl = ipc_rpc(
        &mut w1fr,
        &mut w1w,
        json!({
            "v": 1, "id": "cl1", "protocol": "0.1", "request_id": "a-cl1", "op": "task_claim",
            "args": { "event_id": ev["result"]["event_id"], "delivery_seq": ev["result"]["delivery_seq"], "task_id": tid, "offer_id": ev["result"]["offer_id"], "expected_revision": ev["result"]["revision"] }
        }),
    );
    let att_id = cl["result"]["attempt_id"].as_str().unwrap().to_owned();
    let ep = cl["result"]["epoch"].as_u64().unwrap();
    let crev = cl["result"]["revision"].as_u64().unwrap();

    // Foreign worker in same run & cross-run worker denied task_get.
    assert_eq!(
        ipc_rpc(
            &mut w2fr,
            &mut w2w,
            json!({ "v": 1, "id": "g2", "op": "task_get", "args": { "task_id": tid } })
        )["error"]["code"],
        "POLICY_DENIED"
    );
    assert_eq!(
        ipc_rpc(
            &mut wxfr,
            &mut wxw,
            json!({ "v": 1, "id": "gx", "op": "task_get", "args": { "task_id": tid } })
        )["error"]["code"],
        "POLICY_DENIED"
    );

    // Leader cannot checkpoint or submit for worker.
    assert_eq!(
        ipc_rpc(
            &mut lfr,
            &mut lw,
            json!({
                "v": 1, "id": "lc", "protocol": "0.1", "request_id": "a-lc", "op": "task_checkpoint",
                "args": { "task_id": tid, "attempt_id": att_id, "epoch": ep, "expected_revision": crev, "summary": "bad" }
            })
        )["error"]["code"],
        "POLICY_DENIED"
    );

    // Worker cannot review.
    assert_eq!(
        ipc_rpc(
            &mut w1fr,
            &mut w1w,
            json!({
                "v": 1, "id": "wr", "protocol": "0.1", "request_id": "a-wr", "op": "task_review",
                "args": { "leader_epoch": 1, "task_id": tid, "expected_revision": crev, "submission_id": "sub-1", "verdict": "approve" }
            })
        )["error"]["code"],
        "POLICY_DENIED"
    );

    // Unknown field in checkpoint check rejected; untrusted checkpoint/result/notes never appear in errors or stderr.
    let bad_cp = ipc_rpc(
        &mut w1fr,
        &mut w1w,
        json!({
            "v": 1, "id": "bc", "protocol": "0.1", "request_id": "a-bc", "op": "task_checkpoint",
            "args": {
                "task_id": tid, "attempt_id": att_id, "epoch": ep, "expected_revision": crev,
                "summary": "UNTRUSTED-CP-SENTINEL",
                "checks": [{ "name": "t", "status": "passed", "note": "ok", "sneaky": 1 }]
            }
        }),
    );
    assert_eq!(bad_cp["error"]["code"], "INVALID_INPUT");
    assert!(!bad_cp.to_string().contains("UNTRUSTED-CP-SENTINEL"));

    let ok_cp = ipc_rpc(
        &mut w1fr,
        &mut w1w,
        json!({
            "v": 1, "id": "okc", "protocol": "0.1", "request_id": "a-okc", "op": "task_checkpoint",
            "args": {
                "task_id": tid, "attempt_id": att_id, "epoch": ep, "expected_revision": crev,
                "summary": "UNTRUSTED-CP-SENTINEL",
                "checks": [{ "name": "t", "status": "passed", "note": "UNTRUSTED-NOTE-SENTINEL" }]
            }
        }),
    );
    let ok_sub = ipc_rpc(
        &mut w1fr,
        &mut w1w,
        json!({
            "v": 1, "id": "oks", "protocol": "0.1", "request_id": "a-oks", "op": "task_submit",
            "args": {
                "task_id": tid, "attempt_id": att_id, "epoch": ep,
                "expected_revision": ok_cp["result"]["revision"],
                "checkpoint_id": ok_cp["result"]["checkpoint_id"],
                "result": "UNTRUSTED-RES-SENTINEL"
            }
        }),
    );
    let _ = ipc_rpc(
        &mut lfr,
        &mut lw,
        json!({
            "v": 1, "id": "okr", "protocol": "0.1", "request_id": "a-okr", "op": "task_review",
            "args": {
                "leader_epoch": 1, "task_id": tid,
                "expected_revision": ok_sub["result"]["revision"],
                "submission_id": ok_sub["result"]["submission_id"],
                "verdict": "reject", "notes": "UNTRUSTED-REV-SENTINEL"
            }
        }),
    );

    let stderr = daemon.shutdown_with_stderr();
    for sentinel in [
        "UNTRUSTED-CP-SENTINEL",
        "UNTRUSTED-NOTE-SENTINEL",
        "UNTRUSTED-RES-SENTINEL",
        "UNTRUSTED-REV-SENTINEL",
    ] {
        assert!(
            !stderr.contains(sentinel),
            "daemon stderr leaked untrusted text: {sentinel}"
        );
    }
}

#[test]
fn p202a_12_idle_60s_simulated_time_zero_model_calls() {
    let clock = Arc::new(ManualClock::new(1_000_000));
    let (svc, proj, run_id, _lead, _w1, _w2) =
        setup_service(Arc::clone(&clock), ServiceConfig::default());
    let hook_hits = Arc::new(AtomicUsize::new(0));
    let hh = Arc::clone(&hook_hits);
    svc.set_test_hook(Some(Arc::new(move |_| {
        hh.fetch_add(1, Ordering::SeqCst);
    })));
    for _ in 0..6 {
        clock.advance_ms(10_000);
        assert_eq!(svc.sweep_now().unwrap(), 0);
    }
    let insp = svc.inspect_run(proj, run_id).unwrap();
    assert_eq!(insp.daemon_model_dispatches, 0);
    assert_eq!(svc.daemon_model_dispatches(), 0);
    assert_eq!(hook_hits.load(Ordering::SeqCst), 0);
    let _ = TaskId::new("unused");
    let _ = SessionId::new("unused");
}

#[test]
fn p202a_r1_1_model_stale_owner_error_does_not_stop_active_lease_renewal() {
    let dir = TempDir::new("r1-model-err");
    let mut daemon = DaemonChild::spawn(
        dir.path(),
        &["--lease-ttl-ms", "800", "--heartbeat-interval-ms", "150"],
    );
    let (run_id, lead_sid, w_sids) = daemon.create_run("cr", "p1", "lead", &["w1"]);
    let inv_l = daemon.issue_invite("il", "p1", &run_id, &lead_sid, false);
    let inv_w = daemon.issue_invite("iw", "p1", &run_id, &w_sids[0], false);

    let mut lead = RawMcpClient::spawn(dir.path(), &inv_l, false);
    let mut w = RawMcpClient::spawn(dir.path(), &inv_w, true);
    lead.handshake();
    w.handshake();

    let t = lead.call_tool_ok(
        "dispatch",
        json!({ "action": "create", "request_id": "r1-c", "leader_epoch": 1, "goal": "survive model typo" }),
    );
    let tid = t["task_id"].as_str().unwrap().to_owned();
    lead.call_tool_ok(
        "dispatch",
        json!({
            "action": "assign", "request_id": "r1-a", "leader_epoch": 1,
            "task_id": tid, "expected_revision": t["revision"], "target": w_sids[0]
        }),
    );
    let ev = w.call_tool_ok(
        "task",
        json!({ "action": "wait", "after_seq": 0, "timeout_ms": 2000 }),
    );
    let cl = w.call_tool_ok(
        "task",
        json!({
            "action": "claim", "request_id": "r1-cl",
            "event_id": ev["event_id"], "delivery_seq": ev["delivery_seq"],
            "task_id": tid, "offer_id": ev["offer_id"], "expected_revision": ev["revision"]
        }),
    );
    let att_id = cl["attempt_id"].as_str().unwrap().to_owned();
    let epoch = cl["epoch"].as_u64().unwrap();
    let rev = cl["revision"].as_u64().unwrap();

    // Model sends checkpoint with wrong epoch (epoch + 1) -> STALE_OWNER.
    let bad_cp = w.call_tool(
        "task",
        json!({
            "action": "checkpoint", "request_id": "r1-bad-cp",
            "task_id": tid, "attempt_id": att_id, "epoch": epoch + 1,
            "expected_revision": rev, "summary": "wrong epoch"
        }),
    );
    assert_eq!(bad_cp["isError"], true);
    assert_eq!(bad_cp["structuredContent"]["error"]["code"], "STALE_OWNER");

    // Wait > 2x TTL (1800ms > 800ms); healthy lease MUST keep renewing and remain Running!
    thread::sleep(Duration::from_millis(1800));
    let insp = daemon.inspect_run("p1", &run_id);
    let tv = insp["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["task_id"] == tid)
        .unwrap();
    assert_eq!(
        tv["state"], "running",
        "model STALE_OWNER error must not stop background lease renewal"
    );

    // Valid checkpoint and submit still succeed.
    let ok_cp = w.call_tool_ok(
        "task",
        json!({
            "action": "checkpoint", "request_id": "r1-ok-cp",
            "task_id": tid, "attempt_id": att_id, "epoch": epoch,
            "expected_revision": rev, "summary": "still alive"
        }),
    );
    let ok_sub = w.call_tool_ok(
        "task",
        json!({
            "action": "submit", "request_id": "r1-ok-sub",
            "task_id": tid, "attempt_id": att_id, "epoch": epoch,
            "expected_revision": ok_cp["revision"],
            "checkpoint_id": ok_cp["checkpoint_id"],
            "result": "completed after model error"
        }),
    );
    assert_eq!(ok_sub["state"], "review");

    lead.close_eof();
    w.close_eof();
    daemon.shutdown();
}

#[test]
fn p202a_r1_2_transient_sqlite_lock_does_not_stop_background_lease_renewal() {
    let dir = TempDir::new("r1-sqlite-lock");
    // TTL 60s, heartbeat 2s; daemon busy_timeout_ms is 5s. SQLite adds up the sleeps it asked
    // for, not real time, so the timeout takes much longer where short sleeps overrun (macOS CI).
    // Hold BEGIN IMMEDIATE on live.db for up to 40s so at least one background task_renew fails
    // with retryable STORAGE_UNAVAILABLE (verified via daemon status degraded == true),
    // then ROLLBACK and wait 62s (> 60s TTL) to verify renewal resumed and kept the task running.
    let mut daemon = DaemonChild::spawn(
        dir.path(),
        &["--lease-ttl-ms", "60000", "--heartbeat-interval-ms", "2000"],
    );
    let (run_id, lead_sid, w_sids) = daemon.create_run("cr", "p1", "lead", &["w1"]);
    let inv_l = daemon.issue_invite("il", "p1", &run_id, &lead_sid, false);
    let inv_w = daemon.issue_invite("iw", "p1", &run_id, &w_sids[0], false);

    let mut lead = RawMcpClient::spawn(dir.path(), &inv_l, false);
    let mut w = RawMcpClient::spawn(dir.path(), &inv_w, true);
    lead.handshake();
    w.handshake();

    let t = lead.call_tool_ok(
        "dispatch",
        json!({ "action": "create", "request_id": "r2-c", "leader_epoch": 1, "goal": "survive db lock" }),
    );
    let tid = t["task_id"].as_str().unwrap().to_owned();
    lead.call_tool_ok(
        "dispatch",
        json!({
            "action": "assign", "request_id": "r2-a", "leader_epoch": 1,
            "task_id": tid, "expected_revision": t["revision"], "target": w_sids[0]
        }),
    );
    let ev = w.call_tool_ok(
        "task",
        json!({ "action": "wait", "after_seq": 0, "timeout_ms": 2000 }),
    );
    let cl = w.call_tool_ok(
        "task",
        json!({
            "action": "claim", "request_id": "r2-cl",
            "event_id": ev["event_id"], "delivery_seq": ev["delivery_seq"],
            "task_id": tid, "offer_id": ev["offer_id"], "expected_revision": ev["revision"]
        }),
    );
    let att_id = cl["attempt_id"].as_str().unwrap().to_owned();
    let epoch = cl["epoch"].as_u64().unwrap();
    let rev = cl["revision"].as_u64().unwrap();

    // Hold BEGIN IMMEDIATE until the error shows (> 5s busy_timeout, < 60s lease TTL) and prove at least
    // one background renewal hit a storage commit error (`degraded == true`).
    let mut observed_storage_error = false;
    {
        let conn = rusqlite::Connection::open(dir.path().join("live.db")).unwrap();
        conn.execute_batch("BEGIN IMMEDIATE;").unwrap();
        let lock_end = Instant::now() + Duration::from_secs(40);
        while !observed_storage_error && Instant::now() < lock_end {
            if let Ok(st) = batonloom::ipc::run_daemon_status(dir.path())
                && st["degraded"].as_bool() == Some(true)
            {
                observed_storage_error = true;
            }
            thread::sleep(Duration::from_millis(200));
        }
        conn.execute_batch("ROLLBACK;").unwrap();
    }
    assert!(
        observed_storage_error,
        "at least one background task_renew must have failed with a storage error during the lock"
    );

    // Wait 62s (> 60s TTL) AFTER releasing the lock; bridge MUST have resumed renewing!
    thread::sleep(Duration::from_secs(62));
    let insp = daemon.inspect_run("p1", &run_id);
    let tv = insp["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["task_id"] == tid)
        .unwrap();
    assert_eq!(
        tv["state"], "running",
        "transient STORAGE_UNAVAILABLE must not permanently stop lease renewal"
    );
    let status_after = batonloom::ipc::run_daemon_status(dir.path()).unwrap();
    assert_eq!(
        status_after["degraded"], false,
        "subsequent successful renewal should clear degraded state"
    );

    let ok_cp = w.call_tool_ok(
        "task",
        json!({
            "action": "checkpoint", "request_id": "r2-cp",
            "task_id": tid, "attempt_id": att_id, "epoch": epoch,
            "expected_revision": rev, "summary": "recovered after sqlite lock"
        }),
    );
    assert_eq!(ok_cp["snapshot_kind"], "record_only");

    lead.close_eof();
    w.close_eof();
    daemon.shutdown();
}

#[test]
fn p202a_r1_3_replayed_old_claim_does_not_replace_newer_attempt_and_active_replay_preserves_renewal()
 {
    let dir = TempDir::new("r1-old-claim");
    let mut daemon = DaemonChild::spawn(
        dir.path(),
        &["--lease-ttl-ms", "800", "--heartbeat-interval-ms", "150"],
    );
    let (run_id, lead_sid, w_sids) = daemon.create_run("cr", "p1", "lead", &["w1"]);
    let inv_l = daemon.issue_invite("il", "p1", &run_id, &lead_sid, false);
    let inv_w = daemon.issue_invite("iw", "p1", &run_id, &w_sids[0], false);

    let mut lead = RawMcpClient::spawn(dir.path(), &inv_l, false);
    let mut w = RawMcpClient::spawn(dir.path(), &inv_w, true);
    lead.handshake();
    w.handshake();

    let t = lead.call_tool_ok(
        "dispatch",
        json!({ "action": "create", "request_id": "r3-c", "leader_epoch": 1, "goal": "two attempts" }),
    );
    let tid = t["task_id"].as_str().unwrap().to_owned();
    lead.call_tool_ok(
        "dispatch",
        json!({
            "action": "assign", "request_id": "r3-a1", "leader_epoch": 1,
            "task_id": tid, "expected_revision": t["revision"], "target": w_sids[0]
        }),
    );
    let ev1 = w.call_tool_ok(
        "task",
        json!({ "action": "wait", "after_seq": 0, "timeout_ms": 2000 }),
    );
    let claim1_args = json!({
        "action": "claim", "request_id": "r3-cl1",
        "event_id": ev1["event_id"], "delivery_seq": ev1["delivery_seq"],
        "task_id": tid, "offer_id": ev1["offer_id"], "expected_revision": ev1["revision"]
    });
    let cl1 = w.call_tool_ok("task", claim1_args.clone());
    let cp1 = w.call_tool_ok(
        "task",
        json!({
            "action": "checkpoint", "request_id": "r3-cp1",
            "task_id": tid, "attempt_id": cl1["attempt_id"], "epoch": cl1["epoch"],
            "expected_revision": cl1["revision"], "summary": "attempt 1"
        }),
    );
    let sub1 = w.call_tool_ok(
        "task",
        json!({
            "action": "submit", "request_id": "r3-sub1",
            "task_id": tid, "attempt_id": cl1["attempt_id"], "epoch": cl1["epoch"],
            "expected_revision": cp1["revision"],
            "checkpoint_id": cp1["checkpoint_id"], "result": "draft 1"
        }),
    );
    let rej1 = lead.call_tool_ok(
        "dispatch",
        json!({
            "action": "review", "request_id": "r3-rej1", "leader_epoch": 1,
            "task_id": tid, "expected_revision": sub1["revision"],
            "submission_id": sub1["submission_id"], "verdict": "reject", "notes": "try again"
        }),
    );
    // Drain rejection event on worker before second offer.
    let wev_rej = w.call_tool_ok(
        "task",
        json!({ "action": "wait", "after_seq": 0, "timeout_ms": 2000 }),
    );
    w.call_tool_ok(
        "task",
        json!({ "action": "ack", "request_id": "r3-wack", "event_id": wev_rej["event_id"], "delivery_seq": wev_rej["delivery_seq"] }),
    );

    // Same worker claims att-2 (higher epoch).
    lead.call_tool_ok(
        "dispatch",
        json!({
            "action": "assign", "request_id": "r3-a2", "leader_epoch": 1,
            "task_id": tid, "expected_revision": rej1["revision"], "target": w_sids[0]
        }),
    );
    let ev2 = w.call_tool_ok(
        "task",
        json!({ "action": "wait", "after_seq": 0, "timeout_ms": 2000 }),
    );
    let claim2_args = json!({
        "action": "claim", "request_id": "r3-cl2",
        "event_id": ev2["event_id"], "delivery_seq": ev2["delivery_seq"],
        "task_id": tid, "offer_id": ev2["offer_id"], "expected_revision": ev2["revision"]
    });
    let cl2 = w.call_tool_ok("task", claim2_args.clone());
    assert!(cl2["epoch"].as_u64().unwrap() > cl1["epoch"].as_u64().unwrap());

    // Replay the OLD first claim (returns replayed att-1 with older epoch).
    let cl1_replay = w.call_tool_ok("task", claim1_args);
    assert_eq!(cl1_replay["replayed"], true);
    assert_eq!(cl1_replay["attempt_id"], cl1["attempt_id"]);

    // Wait > 2x TTL (1800ms > 800ms); att-2 MUST stay Running!
    thread::sleep(Duration::from_millis(1800));
    let insp = daemon.inspect_run("p1", &run_id);
    let tv = insp["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["task_id"] == tid)
        .unwrap();
    assert_eq!(
        tv["state"], "running",
        "replayed old claim must not replace newer active attempt"
    );
    assert_eq!(tv["active_attempt_id"], cl2["attempt_id"]);

    // Replaying the CURRENT active claim preserves renewal across another TTL.
    let cl2_replay = w.call_tool_ok("task", claim2_args);
    assert_eq!(cl2_replay["replayed"], true);
    assert_eq!(cl2_replay["attempt_id"], cl2["attempt_id"]);
    thread::sleep(Duration::from_millis(1200));
    let insp2 = daemon.inspect_run("p1", &run_id);
    let tv2 = insp2["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["task_id"] == tid)
        .unwrap();
    assert_eq!(
        tv2["state"], "running",
        "replayed current claim must preserve active lease renewal"
    );

    lead.close_eof();
    w.close_eof();
    daemon.shutdown();
}

#[test]
fn p202a_r1_5_daemon_rejects_heartbeat_exceeding_half_lease_ttl_before_ready() {
    let dir = TempDir::new("r1-hb-invalid");
    let out = Command::new(env!("CARGO_BIN_EXE_batonloom"))
        .args([
            "daemon",
            "serve",
            "--state-dir",
            &dir.path().to_string_lossy(),
            "--control-stdio",
            "--lease-ttl-ms",
            "1000",
            "--heartbeat-interval-ms",
            "5000",
        ])
        .stdin(Stdio::null())
        .output()
        .expect("run daemon serve with invalid heartbeat");
    assert!(
        !out.status.success(),
        "daemon must fail when heartbeat_interval_ms > lease_ttl_ms / 2"
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !stdout.contains("\"ready\""),
        "daemon must fail BEFORE emitting ready frame: stdout={stdout}"
    );
    assert!(
        stderr.contains("heartbeat") && stderr.contains("lease"),
        "expected clear heartbeat/lease error message, got stderr={stderr}"
    );
}
