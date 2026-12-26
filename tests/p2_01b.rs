use batonloom::coordination::{
    CallerContext, CoordErrorCode, CoordinationService, OperatorRunSpec, ServiceConfig, WaitResult,
};
use batonloom::ipc::{FrameReader, LocalStream, read_invite_file_verified, write_frame};
use batonloom::storage::{DbMode, SCHEMA_VERSION, SqliteStore};
use batonloom_core::{
    Clock, ManualClock, ProjectId, RequestId, RunId, SessionId, TaskCommand, TaskId, TaskState,
};
use serde_json::{Value, json};
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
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
        Self(std::env::temp_dir().join(format!("batonloom-acc-{prefix}-{nanos}-{seq}")))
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
    #[allow(dead_code)]
    daemon_generation: u64,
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
        assert_eq!(ready["event"], "ready");
        let daemon_generation = ready["daemon_generation"]
            .as_u64()
            .expect("daemon_generation");
        Self {
            child,
            stdin: Some(stdin),
            stdout,
            daemon_generation,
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
                "goal": "Acceptance run",
                "participants": participants,
                "leader": lead,
                "edges": edges
            }
        }));
        assert_eq!(resp["ok"], true, "create_run failed: {resp}");
        let run_id = resp["result"]["run_id"].as_str().unwrap().to_owned();
        let parts = resp["result"]["participants"].as_array().unwrap();
        let find = |alias: &str| {
            parts.iter().find(|p| p[0].as_str() == Some(alias)).unwrap()[1]
                .as_str()
                .unwrap()
                .to_owned()
        };
        let lead_sid = find(lead);
        let worker_sids = workers.iter().map(|w| find(w)).collect();
        (run_id, lead_sid, worker_sids)
    }

    fn issue_invite(
        &mut self,
        req_id: &str,
        project_id: &str,
        run_id: &str,
        session_id: &str,
        allow_replace: bool,
    ) -> String {
        let resp = self.ctl(json!({
            "v": 1, "id": format!("ii-{req_id}"), "protocol": "0.1", "request_id": req_id,
            "op": "issue_invite",
            "args": {
                "project_id": project_id,
                "run_id": run_id,
                "session_id": session_id,
                "mode": "agent",
                "allow_replace": allow_replace
            }
        }));
        assert_eq!(resp["ok"], true, "issue_invite failed: {resp}");
        assert!(
            resp["result"].get("secret").is_none(),
            "secret must never be returned to operator"
        );
        resp["result"]["invite_file"].as_str().unwrap().to_owned()
    }

    fn inspect_run(&mut self, project_id: &str, run_id: &str) -> Value {
        let resp = self.ctl(json!({
            "v": 1, "id": "insp", "op": "inspect_run",
            "args": { "project_id": project_id, "run_id": run_id }
        }));
        assert_eq!(resp["ok"], true, "inspect_run failed: {resp}");
        resp["result"].clone()
    }

    fn shutdown(mut self) -> Duration {
        let start = Instant::now();
        let resp = self.ctl(json!({"v":1,"id":"sd","op":"shutdown"}));
        assert_eq!(resp["ok"], true);
        self.stdin.take();
        let status = self.child.wait().expect("wait daemon exit");
        assert!(status.success(), "daemon exited non-zero: {status}");
        start.elapsed()
    }

    fn kill_now(mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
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
    modern: bool,
    next_id: u64,
}

impl RawMcpClient {
    fn spawn(state_dir: &Path, invite_file: &str, modern: bool) -> Self {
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
            .expect("spawn mcp bridge");
        let stdin = child.stdin.take().unwrap();
        let stdout = BufReader::new(child.stdout.take().unwrap());
        Self {
            child,
            stdin: Some(stdin),
            stdout,
            modern,
            next_id: 1,
        }
    }

    fn send_raw(&mut self, line: &str) {
        let w = self.stdin.as_mut().expect("mcp stdin");
        w.write_all(line.as_bytes()).expect("write raw mcp");
        w.flush().expect("flush raw mcp");
    }

    fn recv_json(&mut self) -> Value {
        let mut line = String::new();
        let n = self.stdout.read_line(&mut line).expect("read mcp stdout");
        assert!(n > 0, "unexpected EOF on mcp stdout");
        serde_json::from_str(&line).expect("mcp stdout must be pure JSON-RPC")
    }

    fn handshake(&mut self) {
        if self.modern {
            let id = self.take_id();
            self.send_raw(&format!(
                r#"{{"jsonrpc":"2.0","id":{id},"method":"server/discover","params":{{"_meta":{{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{{}}}}}}}}"#
            ));
            self.send_raw("\n");
            let r = self.recv_json();
            assert_eq!(r["result"]["supportedVersions"][0], "2026-07-28");
        } else {
            let id = self.take_id();
            self.send_raw(&format!(
                r#"{{"jsonrpc":"2.0","id":{id},"method":"initialize","params":{{"protocolVersion":"2025-11-25","capabilities":{{}},"clientInfo":{{"name":"raw-legacy-client","version":"1.0"}}}}}}"#
            ));
            self.send_raw("\n");
            let r = self.recv_json();
            assert_eq!(r["result"]["protocolVersion"], "2025-11-25");
            self.send_raw(r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#);
            self.send_raw("\n");
        }
    }

    fn take_id(&mut self) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        id
    }

    fn tools_list(&mut self) -> Vec<String> {
        let id = self.take_id();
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
        r["result"]["tools"]
            .as_array()
            .expect("tools array")
            .iter()
            .map(|t| t["name"].as_str().unwrap().to_owned())
            .collect()
    }

    fn send_tool_call(&mut self, name: &str, args: Value) -> u64 {
        let id = self.take_id();
        let payload = if self.modern {
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools/call",
                "params": {
                    "_meta": {
                        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                        "io.modelcontextprotocol/clientCapabilities": {}
                    },
                    "name": name,
                    "arguments": args
                }
            })
        } else {
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools/call",
                "params": {
                    "name": name,
                    "arguments": args
                }
            })
        };
        let mut s = serde_json::to_string(&payload).unwrap();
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

    fn close_eof(mut self) -> Duration {
        let start = Instant::now();
        self.stdin.take();
        let _ = self.child.wait();
        start.elapsed()
    }

    fn drop_now(mut self) {
        let _ = self.stdin.take();
        let _ = self.child.kill();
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

fn ipc_open(state_dir: &Path) -> (FrameReader<impl Read>, impl Write) {
    let (stream, _) = LocalStream::connect(state_dir).expect("connect ipc");
    let (r, w, _s) = stream.split();
    (FrameReader::new(r), w)
}

fn ipc_rpc(fr: &mut FrameReader<impl Read>, w: &mut impl Write, frame: Value) -> Value {
    write_frame(w, &frame).expect("write ipc");
    fr.read_json().expect("read ipc").expect("ipc reply")
}

fn in_mem_service(
    clock: Arc<ManualClock>,
    offer_ttl_ms: u64,
    lease_ttl_ms: u64,
) -> CoordinationService {
    let cfg = ServiceConfig {
        offer_ttl_ms,
        lease_ttl_ms,
        busy_timeout_ms: 5_000,
        ..ServiceConfig::default()
    };
    CoordinationService::open_live_in_memory(clock, cfg).expect("open in-memory live service")
}

fn setup_two_party_service(
    clock: Arc<ManualClock>,
    offer_ttl_ms: u64,
    lease_ttl_ms: u64,
) -> (CoordinationService, String, CallerContext, CallerContext) {
    let svc = in_mem_service(clock, offer_ttl_ms, lease_ttl_ms);
    let run = svc
        .create_run(
            "cr-1".to_owned(),
            OperatorRunSpec {
                project_id: "proj-a".to_owned(),
                goal: "Acceptance".to_owned(),
                participants: vec!["lead".to_owned(), "work".to_owned()],
                leader: "lead".to_owned(),
                edges: vec![("lead".to_owned(), "work".to_owned())],
            },
        )
        .unwrap();
    let work_sid = run
        .participants
        .iter()
        .find(|p| p.0 == "work")
        .unwrap()
        .1
        .clone();
    let lead = svc
        .join_session(
            ProjectId::new("proj-a"),
            run.run_id.clone(),
            run.leader_session_id,
            false,
        )
        .unwrap();
    let work = svc
        .join_session(
            ProjectId::new("proj-a"),
            run.run_id.clone(),
            work_sid,
            false,
        )
        .unwrap();
    (svc, run.run_id.as_str().to_owned(), lead, work)
}
#[test]
fn b01_upgrade_v1_v2_demo_live_isolation_and_second_owner() {
    let dir = TempDir::new("b01");
    let v1_path = dir.path().join("legacy_v1.db");
    fs::create_dir_all(dir.path()).unwrap();
    {
        let conn = rusqlite::Connection::open(&v1_path).unwrap();
        conn.execute_batch(
            "CREATE TABLE schema_meta (id INTEGER PRIMARY KEY CHECK (id = 1), version INTEGER NOT NULL);
             INSERT INTO schema_meta (id, version) VALUES (1, 1);
             CREATE TABLE chat_messages (id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT NOT NULL, author TEXT NOT NULL, is_user INTEGER NOT NULL, text TEXT NOT NULL, created_at_utc_ms INTEGER NOT NULL);
             INSERT INTO chat_messages (session_id, author, is_user, text, created_at_utc_ms) VALUES ('sim-deepseek', 'You', 1, 'preserved chat', 1000);",
        )
        .unwrap();
    }
    assert!(
        SqliteStore::open_live(&v1_path).is_err(),
        "live must reject legacy v1 DB"
    );
    let demo = SqliteStore::open(&v1_path).unwrap();
    assert_eq!(demo.db_mode().unwrap(), DbMode::Demo);
    let ver: u32 = demo
        .conn()
        .query_row("SELECT version FROM schema_meta WHERE id = 1", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(i64::from(ver), SCHEMA_VERSION);
    let chat_body: String = demo
        .conn()
        .query_row("SELECT text FROM chat_messages WHERE id = 1", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(chat_body, "preserved chat");
    drop(demo);
    assert!(
        SqliteStore::open_live(&v1_path).is_err(),
        "live must reject demo DB"
    );

    let daemon_dir = TempDir::new("b01-daemon");
    let d1 = DaemonChild::spawn(daemon_dir.path(), &[]);
    let second = Command::new(env!("CARGO_BIN_EXE_batonloom"))
        .args([
            "daemon",
            "serve",
            "--state-dir",
            &daemon_dir.path().to_string_lossy(),
            "--control-stdio",
        ])
        .output()
        .unwrap();
    assert!(!second.status.success());
    d1.shutdown();
}

#[test]
fn b02_commit_failure_disconnect_after_commit_and_id_reuse() {
    let clock = Arc::new(ManualClock::new(10_000));
    let (svc, run_id, lead, _work) = setup_two_party_service(clock, 30_000, 60_000);

    svc.set_abort_next_commit(true);
    let err = svc
        .task_create(
            lead.clone(),
            "tc-1".into(),
            1,
            "Task 1".into(),
            vec![],
            vec![],
            vec![],
        )
        .unwrap_err();
    assert_eq!(err.code, CoordErrorCode::StorageUnavailable);
    assert!(
        svc.inspect_run("proj-a".into(), run_id)
            .unwrap()
            .tasks
            .is_empty()
    );

    let created = svc
        .task_create(
            lead.clone(),
            "tc-2".into(),
            1,
            "Task 2".into(),
            vec![],
            vec![],
            vec![],
        )
        .unwrap();
    let replay = svc
        .task_create(
            lead.clone(),
            "tc-2".into(),
            1,
            "Task 2".into(),
            vec![],
            vec![],
            vec![],
        )
        .unwrap();
    assert_eq!(created["task_id"], replay["task_id"]);
    assert_eq!(replay["replayed"], true);
    let reused = svc
        .task_create(
            lead,
            "tc-2".into(),
            1,
            "DIFFERENT".into(),
            vec![],
            vec![],
            vec![],
        )
        .unwrap_err();
    assert_eq!(reused.code, CoordErrorCode::IdReuse);
    let _ = svc.shutdown_bounded(Duration::from_secs(2));
}

#[test]
fn b03_wait_ordering_no_listener_simultaneous_timeout_cancel_eof() {
    let clock = Arc::new(ManualClock::new(20_000));
    let (svc, run_id, lead, work) = setup_two_party_service(clock.clone(), 30_000, 60_000);

    let t = svc
        .task_create(
            lead.clone(),
            "c1".into(),
            1,
            "W".into(),
            vec![],
            vec![],
            vec![],
        )
        .unwrap();
    let task_id = t["task_id"].as_str().unwrap().to_owned();
    svc.task_assign(
        lead.clone(),
        "a1".into(),
        1,
        task_id,
        1,
        work.session_id.as_str().to_owned(),
        None,
    )
    .unwrap();
    let insp = svc.inspect_run("proj-a".into(), run_id.clone()).unwrap();
    assert_eq!(insp.pending_intents, 1);
    assert_eq!(insp.offered_intents, 0);

    let wres = svc.inbox_wait(work, "w1".into(), 0, 500).unwrap();
    assert!(matches!(wres, WaitResult::Event { .. }));

    let rx1 = svc
        .start_inbox_wait(lead.clone(), "lw1".into(), 0, 5_000)
        .unwrap();
    let err2 = svc
        .start_inbox_wait(lead.clone(), "lw2".into(), 0, 5_000)
        .unwrap()
        .recv_timeout(Duration::from_secs(1))
        .unwrap()
        .unwrap_err();
    assert_eq!(err2.code, CoordErrorCode::WaitInProgress);

    assert!(svc.cancel_wait(lead.clone(), "lw1".into()).unwrap());
    let _ = rx1.recv_timeout(Duration::from_secs(1));
    assert_eq!(
        svc.inspect_run("proj-a".into(), run_id)
            .unwrap()
            .active_waits,
        0
    );

    let rx_t = svc.start_inbox_wait(lead, "lw3".into(), 0, 50).unwrap();
    std::thread::sleep(Duration::from_millis(20));
    clock.advance_ms(60);
    let _ = svc.sweep_now();
    let tout = rx_t.recv_timeout(Duration::from_secs(2)).unwrap().unwrap();
    assert!(matches!(tout, WaitResult::Timeout { .. }));
    let _ = svc.shutdown_bounded(Duration::from_secs(2));
}

#[test]
fn b04_ack_reliability_lost_ack_stale_gen_foreign_future_and_restart() {
    let dir = TempDir::new("b04");
    let db = dir.path().join("live.db");
    let clock = Arc::new(ManualClock::new(30_000));
    let (event_id, seq, old_work, run_id, lead_sid, work_sid) = {
        let svc =
            CoordinationService::open_live(&db, clock.clone(), ServiceConfig::default()).unwrap();
        let run = svc
            .create_run(
                "cr".into(),
                OperatorRunSpec {
                    project_id: "p".into(),
                    goal: "B04".into(),
                    participants: vec!["lead".into(), "work".into()],
                    leader: "lead".into(),
                    edges: vec![("lead".into(), "work".into())],
                },
            )
            .unwrap();
        let wsid = run
            .participants
            .iter()
            .find(|p| p.0 == "work")
            .unwrap()
            .1
            .clone();
        let lead = svc
            .join_session(
                ProjectId::new("p"),
                run.run_id.clone(),
                run.leader_session_id.clone(),
                false,
            )
            .unwrap();
        let work = svc
            .join_session(ProjectId::new("p"), run.run_id.clone(), wsid.clone(), false)
            .unwrap();
        let t = svc
            .task_create(
                lead.clone(),
                "t1".into(),
                1,
                "Work".into(),
                vec![],
                vec![],
                vec![],
            )
            .unwrap();
        let tid = t["task_id"].as_str().unwrap().to_owned();
        svc.task_assign(
            lead.clone(),
            "a1".into(),
            1,
            tid,
            1,
            wsid.as_str().to_owned(),
            None,
        )
        .unwrap();

        let WaitResult::Event {
            event_id,
            delivery_seq,
            offer_id,
            ..
        } = svc.inbox_wait(work.clone(), "w1".into(), 0, 500).unwrap()
        else {
            panic!("expected offer");
        };
        let oid = offer_id.unwrap();
        let WaitResult::Event {
            event_id: e2,
            delivery_seq: s2,
            offer_id: o2,
            ..
        } = svc.inbox_wait(work.clone(), "w2".into(), 0, 500).unwrap()
        else {
            panic!("expected redelivery");
        };
        assert_eq!(e2, event_id);
        assert_eq!(s2, delivery_seq);
        assert_eq!(o2.as_ref().map(|o| o.as_str()), Some(oid.as_str()));

        assert!(
            svc.event_ack(lead, "fk".into(), event_id.to_string(), delivery_seq)
                .is_err()
        );
        assert!(
            svc.event_ack(
                work.clone(),
                "fu".into(),
                event_id.to_string(),
                delivery_seq + 99
            )
            .is_err()
        );
        let WaitResult::Event {
            delivery_seq: future_seq,
            ..
        } = svc
            .inbox_wait(work.clone(), "wf".into(), delivery_seq + 50, 50)
            .unwrap()
        else {
            panic!("future cursor must not skip unacked event");
        };
        assert_eq!(future_seq, delivery_seq);
        svc.event_ack(
            work.clone(),
            "ack1".into(),
            event_id.to_string(),
            delivery_seq,
        )
        .unwrap();
        assert_eq!(
            svc.event_ack(
                work.clone(),
                "ack1".into(),
                event_id.to_string(),
                delivery_seq
            )
            .unwrap()["replayed"],
            true
        );

        let _work2 = svc
            .join_session(ProjectId::new("p"), run.run_id.clone(), wsid.clone(), true)
            .unwrap();
        assert!(
            svc.event_ack(
                work.clone(),
                "stale".into(),
                event_id.to_string(),
                delivery_seq
            )
            .is_err()
        );
        let _ = svc.shutdown_bounded(Duration::from_secs(2));
        (
            event_id,
            delivery_seq,
            work,
            run.run_id,
            run.leader_session_id,
            wsid,
        )
    };
    let svc2 = CoordinationService::open_live(&db, clock, ServiceConfig::default()).unwrap();
    let _ = svc2
        .join_session(ProjectId::new("p"), run_id.clone(), lead_sid, false)
        .unwrap();
    let work3 = svc2
        .join_session(ProjectId::new("p"), run_id, work_sid, false)
        .unwrap();
    assert_eq!(svc2.stream_frontier(work3).unwrap().acked_through, seq);
    assert!(
        svc2.event_ack(old_work, "old-gen".into(), event_id.to_string(), seq)
            .is_err()
    );
    let _ = svc2.shutdown_bounded(Duration::from_secs(2));
}

#[test]
fn b05_claim_decline_cancel_expiry_and_stale_revision() {
    let clock = Arc::new(ManualClock::new(40_000));
    let svc = in_mem_service(clock.clone(), 500, 1_000);
    let run = svc
        .create_run(
            "cr".into(),
            OperatorRunSpec {
                project_id: "p".into(),
                goal: "B05".into(),
                participants: vec!["lead".into(), "w1".into(), "w2".into()],
                leader: "lead".into(),
                edges: vec![("lead".into(), "w1".into()), ("lead".into(), "w2".into())],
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
            ProjectId::new("p"),
            run.run_id.clone(),
            run.leader_session_id,
            false,
        )
        .unwrap();
    let w1 = svc
        .join_session(
            ProjectId::new("p"),
            run.run_id.clone(),
            w1_sid.clone(),
            false,
        )
        .unwrap();
    let w2 = svc
        .join_session(ProjectId::new("p"), run.run_id.clone(), w2_sid, false)
        .unwrap();

    let t1 = svc
        .task_create(
            lead.clone(),
            "c1".into(),
            1,
            "T1".into(),
            vec![],
            vec![],
            vec![],
        )
        .unwrap()["task_id"]
        .as_str()
        .unwrap()
        .to_owned();
    svc.task_assign(
        lead.clone(),
        "a1".into(),
        1,
        t1.clone(),
        1,
        w1_sid.as_str().to_owned(),
        None,
    )
    .unwrap();
    let WaitResult::Event {
        event_id,
        delivery_seq,
        offer_id,
        revision,
        ..
    } = svc.inbox_wait(w1.clone(), "ww1".into(), 0, 500).unwrap()
    else {
        panic!()
    };
    let oid = offer_id.unwrap();
    svc.event_ack(
        w1.clone(),
        "ack1".into(),
        event_id.to_string(),
        delivery_seq,
    )
    .unwrap();
    assert_eq!(
        svc.task_get(w1.clone(), t1.clone()).unwrap()["state"],
        "offered"
    );
    assert!(
        svc.task_claim(
            w2,
            "steal".into(),
            event_id.to_string(),
            delivery_seq,
            t1.clone(),
            oid.to_string(),
            revision
        )
        .is_err()
    );
    assert!(
        svc.task_claim(
            w1.clone(),
            "bad-rev".into(),
            event_id.to_string(),
            delivery_seq,
            t1.clone(),
            oid.to_string(),
            revision + 5
        )
        .is_err()
    );
    let claim1 = svc
        .task_claim(
            w1.clone(),
            "cl1".into(),
            event_id.to_string(),
            delivery_seq,
            t1.clone(),
            oid.to_string(),
            revision,
        )
        .unwrap();
    let claim_dup = svc
        .task_claim(
            w1.clone(),
            "cl1".into(),
            event_id.to_string(),
            delivery_seq,
            t1,
            oid.to_string(),
            revision,
        )
        .unwrap();
    assert_eq!(claim1["attempt_id"], claim_dup["attempt_id"]);
    assert_eq!(claim_dup["replayed"], true);

    let t2 = svc
        .task_create(
            lead.clone(),
            "c2".into(),
            1,
            "T2".into(),
            vec![],
            vec![],
            vec![],
        )
        .unwrap()["task_id"]
        .as_str()
        .unwrap()
        .to_owned();
    svc.task_assign(
        lead.clone(),
        "a2".into(),
        1,
        t2.clone(),
        1,
        w1_sid.as_str().to_owned(),
        None,
    )
    .unwrap();
    let WaitResult::Event {
        event_id: e2,
        delivery_seq: s2,
        offer_id: o2,
        revision: r2,
        ..
    } = svc.inbox_wait(w1.clone(), "ww2".into(), 0, 500).unwrap()
    else {
        panic!()
    };
    svc.offer_decline(
        w1.clone(),
        "dec2".into(),
        e2.to_string(),
        s2,
        t2.clone(),
        o2.unwrap().to_string(),
        r2,
        Some("busy".into()),
    )
    .unwrap();
    assert_eq!(svc.task_get(lead.clone(), t2).unwrap()["state"], "queued");

    let t3 = svc
        .task_create(
            lead.clone(),
            "c3".into(),
            1,
            "T3".into(),
            vec![],
            vec![],
            vec![],
        )
        .unwrap()["task_id"]
        .as_str()
        .unwrap()
        .to_owned();
    svc.task_assign(
        lead.clone(),
        "a3".into(),
        1,
        t3.clone(),
        1,
        w1_sid.as_str().to_owned(),
        None,
    )
    .unwrap();
    let WaitResult::Event {
        event_id: e3,
        delivery_seq: s3,
        offer_id: o3,
        revision: r3,
        ..
    } = svc.inbox_wait(w1.clone(), "ww3".into(), 0, 500).unwrap()
    else {
        panic!()
    };
    clock.advance_ms(600);
    assert!(
        svc.task_claim(
            w1,
            "exp-cl".into(),
            e3.to_string(),
            s3,
            t3.clone(),
            o3.unwrap().to_string(),
            r3
        )
        .is_err()
    );
    let _ = svc.sweep_now();
    let t3_rev = svc.task_get(lead.clone(), t3.clone()).unwrap()["revision"]
        .as_u64()
        .unwrap();
    svc.task_cancel(
        lead,
        "can3".into(),
        1,
        t3,
        t3_rev,
        "no longer needed".into(),
    )
    .unwrap();
    let _ = svc.shutdown_bounded(Duration::from_secs(2));
}

#[test]
fn b06_daemon_restart_recovery_and_monotonic_expiry() {
    let dir = TempDir::new("b06");
    let db = dir.path().join("live.db");
    let clock = Arc::new(ManualClock::new(100_000));
    let (run_id, t_pending, t_offered, t_running, offer_id, work_sid, lead_sid) = {
        let svc = CoordinationService::open_live(
            &db,
            clock.clone(),
            ServiceConfig {
                offer_ttl_ms: 500,
                lease_ttl_ms: 1_000,
                busy_timeout_ms: 5_000,
                ..ServiceConfig::default()
            },
        )
        .unwrap();
        let run = svc
            .create_run(
                "cr".into(),
                OperatorRunSpec {
                    project_id: "p".into(),
                    goal: "B06".into(),
                    participants: vec!["l".into(), "w".into(), "w2".into()],
                    leader: "l".into(),
                    edges: vec![("l".into(), "w".into()), ("l".into(), "w2".into())],
                },
            )
            .unwrap();
        let wsid = run
            .participants
            .iter()
            .find(|p| p.0 == "w")
            .unwrap()
            .1
            .clone();
        let w2sid = run
            .participants
            .iter()
            .find(|p| p.0 == "w2")
            .unwrap()
            .1
            .clone();
        let lead = svc
            .join_session(
                ProjectId::new("p"),
                run.run_id.clone(),
                run.leader_session_id.clone(),
                false,
            )
            .unwrap();
        let work = svc
            .join_session(ProjectId::new("p"), run.run_id.clone(), wsid.clone(), false)
            .unwrap();
        let work2 = svc
            .join_session(
                ProjectId::new("p"),
                run.run_id.clone(),
                w2sid.clone(),
                false,
            )
            .unwrap();
        let tp = svc
            .task_create(
                lead.clone(),
                "tp".into(),
                1,
                "Pend".into(),
                vec![],
                vec![],
                vec![],
            )
            .unwrap()["task_id"]
            .as_str()
            .unwrap()
            .to_owned();
        let to = svc
            .task_create(
                lead.clone(),
                "to".into(),
                1,
                "Off".into(),
                vec![],
                vec![],
                vec![],
            )
            .unwrap()["task_id"]
            .as_str()
            .unwrap()
            .to_owned();
        svc.task_assign(
            lead.clone(),
            "ao".into(),
            1,
            to.clone(),
            1,
            wsid.as_str().to_owned(),
            None,
        )
        .unwrap();
        let WaitResult::Event { offer_id: oo, .. } =
            svc.inbox_wait(work, "wo".into(), 0, 500).unwrap()
        else {
            panic!()
        };
        let tr = svc
            .task_create(
                lead.clone(),
                "tr".into(),
                1,
                "Run".into(),
                vec![],
                vec![],
                vec![],
            )
            .unwrap()["task_id"]
            .as_str()
            .unwrap()
            .to_owned();
        svc.task_assign(
            lead.clone(),
            "ar".into(),
            1,
            tr.clone(),
            1,
            w2sid.as_str().to_owned(),
            None,
        )
        .unwrap();
        let WaitResult::Event {
            event_id: er,
            delivery_seq: sr,
            offer_id: or,
            revision: rr,
            ..
        } = svc.inbox_wait(work2.clone(), "wr".into(), 0, 500).unwrap()
        else {
            panic!()
        };
        svc.task_claim(
            work2,
            "clr".into(),
            er.to_string(),
            sr,
            tr.clone(),
            or.unwrap().to_string(),
            rr,
        )
        .unwrap();
        clock.jump_utc_only(-50_000_000);
        let _ = svc.shutdown_bounded(Duration::from_secs(2));
        (
            run.run_id,
            tp,
            to,
            tr,
            oo.unwrap(),
            wsid,
            run.leader_session_id,
        )
    };
    let svc2 = CoordinationService::open_live(
        &db,
        clock,
        ServiceConfig {
            offer_ttl_ms: 500,
            lease_ttl_ms: 1_000,
            busy_timeout_ms: 5_000,
            ..ServiceConfig::default()
        },
    )
    .unwrap();
    let insp = svc2
        .inspect_run("p".into(), run_id.as_str().to_owned())
        .unwrap();
    let state_of = |tid: &str| {
        insp.tasks
            .iter()
            .find(|t| t.task_id.as_str() == tid)
            .unwrap()
            .state
    };
    assert_eq!(state_of(&t_pending), TaskState::Queued);
    assert_eq!(state_of(&t_offered), TaskState::Queued);
    assert_eq!(state_of(&t_running), TaskState::Recovering);
    let work2 = svc2
        .join_session(ProjectId::new("p"), run_id.clone(), work_sid, false)
        .unwrap();
    assert!(
        svc2.task_claim(
            work2,
            "old-o".into(),
            "ev-old".into(),
            1,
            t_offered,
            offer_id.to_string(),
            1
        )
        .is_err()
    );
    let lead2 = svc2
        .join_session(ProjectId::new("p"), run_id, lead_sid, false)
        .unwrap();
    assert_eq!(
        svc2.task_create(lead2, "tp".into(), 1, "Pend".into(), vec![], vec![], vec![])
            .unwrap()["replayed"],
        true
    );
    let _ = svc2.shutdown_bounded(Duration::from_secs(2));
}

#[test]
fn b07_authorization_sec01_and_cross_run_isolation() {
    let clock = Arc::new(ManualClock::new(50_000));
    let svc = in_mem_service(clock, 30_000, 60_000);
    let r1 = svc
        .create_run(
            "r1".into(),
            OperatorRunSpec {
                project_id: "p1".into(),
                goal: "R1".into(),
                participants: vec!["l1".into(), "w1".into()],
                leader: "l1".into(),
                edges: vec![("l1".into(), "w1".into())],
            },
        )
        .unwrap();
    let r2 = svc
        .create_run(
            "r2".into(),
            OperatorRunSpec {
                project_id: "p2".into(),
                goal: "R2".into(),
                participants: vec!["l2".into(), "w2".into()],
                leader: "l2".into(),
                edges: vec![],
            },
        )
        .unwrap();
    let w1_sid = r1
        .participants
        .iter()
        .find(|p| p.0 == "w1")
        .unwrap()
        .1
        .clone();
    let l1 = svc
        .join_session(
            ProjectId::new("p1"),
            r1.run_id.clone(),
            r1.leader_session_id,
            false,
        )
        .unwrap();
    let w1 = svc
        .join_session(ProjectId::new("p1"), r1.run_id.clone(), w1_sid, false)
        .unwrap();
    let l2 = svc
        .join_session(
            ProjectId::new("p2"),
            r2.run_id.clone(),
            r2.leader_session_id,
            false,
        )
        .unwrap();
    let t2 = svc
        .task_create(
            l2,
            "t2".into(),
            1,
            "Secret R2".into(),
            vec![],
            vec![],
            vec![],
        )
        .unwrap()["task_id"]
        .as_str()
        .unwrap()
        .to_owned();

    for caller in [&l1, &w1] {
        let err = svc
            .apply_raw_command(
                caller.clone(),
                format!("sw-{}", caller.session_id.as_str()),
                TaskCommand::SwitchLeader {
                    new_leader: Some(SessionId::new("attacker")),
                    expected_leader_epoch: 1,
                },
            )
            .unwrap_err();
        assert_eq!(err.code, CoordErrorCode::PolicyDenied);
    }
    let cross_get = svc.task_get(l1.clone(), t2.clone()).unwrap_err();
    assert_eq!(cross_get.code, CoordErrorCode::PolicyDenied);
    assert!(!cross_get.message.contains("Secret R2"));
    let cross_dep = svc
        .task_create(
            l1,
            "bad-dep".into(),
            1,
            "X".into(),
            vec![],
            vec![],
            vec![t2],
        )
        .unwrap_err();
    assert_eq!(cross_dep.code, CoordErrorCode::PolicyDenied);
    let _ = (RequestId::new("x"), RunId::new("x"), TaskId::new("x"));
    let _ = svc.shutdown_bounded(Duration::from_secs(2));
}
#[test]
fn b08_invite_security_peer_controls_and_generation_replacement() {
    let dir = TempDir::new("b08");
    let mut daemon = DaemonChild::spawn(dir.path(), &["--invite-ttl-ms", "300"]);
    let (run_id, lead_sid, _) = daemon.create_run("cr-1", "p1", "lead", &["work"]);

    let inv1_path = daemon.issue_invite("inv-1", "p1", &run_id, &lead_sid, false);
    let inv1 = read_invite_file_verified(Path::new(&inv1_path)).unwrap();

    // First join succeeds.
    let (mut r1, mut w1) = ipc_open(dir.path());
    let j1 = ipc_rpc(
        &mut r1,
        &mut w1,
        json!({
            "v": 1, "id": "j1", "op": "join",
            "args": { "invite_id": inv1.invite_id, "daemon_generation": inv1.daemon_generation, "mode": inv1.mode, "secret": inv1.secret }
        }),
    );
    assert_eq!(j1["ok"], true);
    assert!(!Path::new(&inv1_path).exists());

    // Competing join without allow_replace rejected.
    let inv2_path = daemon.issue_invite("inv-2", "p1", &run_id, &lead_sid, false);
    let inv2 = read_invite_file_verified(Path::new(&inv2_path)).unwrap();
    let (mut r2, mut w2) = ipc_open(dir.path());
    let j2 = ipc_rpc(
        &mut r2,
        &mut w2,
        json!({
            "v": 1, "id": "j2", "op": "join",
            "args": { "invite_id": inv2.invite_id, "daemon_generation": inv2.daemon_generation, "mode": inv2.mode, "secret": inv2.secret }
        }),
    );
    assert_eq!(j2["ok"], false);

    // Operator-authorized replacement fences old connection immediately.
    let inv3_path = daemon.issue_invite("inv-3", "p1", &run_id, &lead_sid, true);
    let inv3 = read_invite_file_verified(Path::new(&inv3_path)).unwrap();
    let (mut r3, mut w3) = ipc_open(dir.path());
    let j3 = ipc_rpc(
        &mut r3,
        &mut w3,
        json!({
            "v": 1, "id": "j3", "op": "join",
            "args": { "invite_id": inv3.invite_id, "daemon_generation": inv3.daemon_generation, "mode": inv3.mode, "secret": inv3.secret }
        }),
    );
    assert_eq!(j3["ok"], true);
    assert!(
        j3["result"]["generation"].as_u64().unwrap() > j1["result"]["generation"].as_u64().unwrap()
    );

    let _ = write_frame(&mut w1, &json!({"v":1,"id":"old","op":"session_list"}));
    let old_resp = r1.read_json();
    assert!(
        matches!(old_resp, Ok(None) | Err(_))
            || matches!(old_resp, Ok(Some(ref v)) if v["ok"] == false)
    );

    // Directory path rejected as invite file.
    assert!(read_invite_file_verified(dir.path()).is_err());

    // Expired invite rejected.
    let inv_exp = daemon.issue_invite("inv-exp", "p1", &run_id, &lead_sid, true);
    let exp_p = read_invite_file_verified(Path::new(&inv_exp)).unwrap();
    std::thread::sleep(Duration::from_millis(380));
    let (mut re, mut we) = ipc_open(dir.path());
    let je = ipc_rpc(
        &mut re,
        &mut we,
        json!({
            "v": 1, "id": "je", "op": "join",
            "args": { "invite_id": exp_p.invite_id, "daemon_generation": exp_p.daemon_generation, "mode": exp_p.mode, "secret": exp_p.secret }
        }),
    );
    assert_eq!(je["ok"], false);
    daemon.shutdown();
}

#[test]
fn b09_storage_write_failure_during_expiry_and_queue_saturation() {
    let clock = Arc::new(ManualClock::new(60_000));
    let (svc, _run_id, lead, work) = setup_two_party_service(clock.clone(), 200, 400);
    let tid = svc
        .task_create(
            lead.clone(),
            "t1".into(),
            1,
            "Exp".into(),
            vec![],
            vec![],
            vec![],
        )
        .unwrap()["task_id"]
        .as_str()
        .unwrap()
        .to_owned();
    svc.task_assign(
        lead.clone(),
        "a1".into(),
        1,
        tid.clone(),
        1,
        work.session_id.as_str().to_owned(),
        None,
    )
    .unwrap();
    let WaitResult::Event {
        event_id,
        delivery_seq,
        offer_id,
        revision,
        ..
    } = svc.inbox_wait(work.clone(), "w1".into(), 0, 500).unwrap()
    else {
        panic!()
    };
    svc.task_claim(
        work,
        "cl".into(),
        event_id.to_string(),
        delivery_seq,
        tid.clone(),
        offer_id.unwrap().to_string(),
        revision,
    )
    .unwrap();

    // Advance past lease expiry while writes fail -> no memory-only success.
    svc.set_fail_all_writes(true);
    clock.advance_ms(500);
    assert!(svc.sweep_now().is_err());
    svc.set_fail_all_writes(false);
    let _ = svc.sweep_now();
    assert_eq!(
        svc.task_get(lead.clone(), tid).unwrap()["state"],
        "recovering"
    );

    // Deterministic paused-writer saturation: fill MAX_WRITER_QUEUE (64) and require 65th to return BACKPRESSURE.
    svc.set_writer_paused(true);
    let mut waiters = Vec::new();
    for i in 0..batonloom::coordination::MAX_WRITER_QUEUE {
        waiters.push(
            svc.start_inbox_wait(lead.clone(), format!("sat-{i}"), 0, 1_000)
                .expect("queue slot must accept within MAX_WRITER_QUEUE"),
        );
    }
    let overflow = svc
        .start_inbox_wait(lead, "sat-overflow".into(), 0, 1_000)
        .unwrap_err();
    assert_eq!(overflow.code, CoordErrorCode::Backpressure);
    svc.set_writer_paused(false);
    // All 64 queued requests drain cleanly without silent drop or deadlock (first waits, rest return WAIT_IN_PROGRESS).
    let mut received = 0usize;
    for rx in waiters {
        if rx.recv_timeout(Duration::from_secs(2)).is_ok() {
            received += 1;
        }
    }
    assert_eq!(received, batonloom::coordination::MAX_WRITER_QUEUE);
    let _ = svc.shutdown_bounded(Duration::from_secs(5));
}

#[test]
fn b10_framing_malformed_duplicate_keys_utf8_cap_slow_reader() {
    let dir = TempDir::new("b10");
    let mut daemon = DaemonChild::spawn(dir.path(), &[]);
    let (run_id, lead_sid, _) = daemon.create_run("cr", "p1", "lead", &["work"]);

    // Hold a slow/idle unauthenticated socket open.
    let (_slow_r, mut slow_w) = ipc_open(dir.path());
    slow_w.write_all(b"{\"v\":1,").unwrap();
    slow_w.flush().unwrap();

    // Second client sends malformed, duplicate-key, invalid-UTF-8, oversized frames.
    {
        let (mut r, mut w) = ipc_open(dir.path());
        w.write_all(b"not-json\n").unwrap();
        w.flush().unwrap();
        assert_eq!(r.read_json().unwrap().unwrap()["ok"], false);
    }
    {
        let (mut r, mut w) = ipc_open(dir.path());
        w.write_all(b"{\"v\":1,\"v\":1,\"op\":\"status\"}\n")
            .unwrap();
        w.flush().unwrap();
        assert_eq!(r.read_json().unwrap().unwrap()["ok"], false);
    }
    {
        let (mut r, mut w) = ipc_open(dir.path());
        w.write_all(&[0x80, 0x81, b'\n']).unwrap();
        w.flush().unwrap();
        assert_eq!(r.read_json().unwrap().unwrap()["ok"], false);
    }
    {
        let (mut r, mut w) = ipc_open(dir.path());
        let _ = w.write_all(&vec![b'x'; 256 * 1024 + 64]);
        let _ = w.flush();
        assert_eq!(r.read_json().unwrap().unwrap()["ok"], false);
    }

    // Healthy leader session remains completely responsive while slow reader sits half-framed.
    let inv = daemon.issue_invite("i1", "p1", &run_id, &lead_sid, false);
    let mut lead = RawMcpClient::spawn(dir.path(), &inv, false);
    lead.handshake();
    assert_eq!(lead.tools_list(), vec!["task", "team", "dispatch"]);
    lead.close_eof();
    assert!(daemon.shutdown() < Duration::from_secs(3));
}

#[test]
fn b11_b12_mcp_profiles_cancellation_and_late_cancel() {
    let dir = TempDir::new("b11-b12");
    let mut daemon = DaemonChild::spawn(dir.path(), &[]);
    let (run_id, lead_sid, w_sids) = daemon.create_run("cr", "p1", "lead", &["work"]);

    let inv_w = daemon.issue_invite("iw", "p1", &run_id, &w_sids[0], false);
    let mut w = RawMcpClient::spawn(dir.path(), &inv_w, true);
    // Direct modern call without discover or clientInfo.
    assert_eq!(w.tools_list(), vec!["task"]);

    // Missing modern _meta -> -32602.
    w.send_raw("{\"jsonrpc\":\"2.0\",\"id\":90,\"method\":\"tools/list\"}\n");
    assert_eq!(w.recv_json()["error"]["code"], -32602);

    // Unsupported modern version -> -32022 with requested & supported.
    w.send_raw("{\"jsonrpc\":\"2.0\",\"id\":91,\"method\":\"server/discover\",\"params\":{\"_meta\":{\"io.modelcontextprotocol/protocolVersion\":\"2099-09-09\",\"io.modelcontextprotocol/clientCapabilities\":{}}}}\n");
    let unsup = w.recv_json();
    assert_eq!(unsup["error"]["code"], -32022);
    assert_eq!(unsup["error"]["data"]["requested"], "2099-09-09");
    assert_eq!(unsup["error"]["data"]["supported"][0], "2026-07-28");

    // Domain error returned as MCP tool error (isError: true) with structuredContent + text fallback.
    let dom_err = w.call_tool("task", json!({ "action": "get", "task_id": "nonexistent" }));
    assert_eq!(dom_err["isError"], true);
    assert!(dom_err.get("structuredContent").is_some());
    assert!(dom_err["content"][0]["text"].is_string());

    // Cancel wait #1, start wait #2, send late cancel for wait #1 -> wait #2 MUST still respond.
    let w1_id = w.send_tool_call(
        "task",
        json!({ "action": "wait", "after_seq": 0, "timeout_ms": 10000 }),
    );
    std::thread::sleep(Duration::from_millis(60));
    w.send_raw(&format!(
        "{{\"jsonrpc\":\"2.0\",\"method\":\"notifications/cancelled\",\"params\":{{\"requestId\":{w1_id}}}}}\n"
    ));
    std::thread::sleep(Duration::from_millis(60));
    let w2_id = w.send_tool_call(
        "task",
        json!({ "action": "wait", "after_seq": 0, "timeout_ms": 150 }),
    );
    // Late duplicate cancel for w1_id must not kill w2_id.
    w.send_raw(&format!(
        "{{\"jsonrpc\":\"2.0\",\"method\":\"notifications/cancelled\",\"params\":{{\"requestId\":{w1_id}}}}}\n"
    ));
    let w2_resp = w.recv_json();
    assert_eq!(w2_resp["id"], w2_id);
    assert_eq!(w2_resp["result"]["structuredContent"]["kind"], "timeout");
    assert!(w.close_eof() < Duration::from_secs(3));

    // Legacy leader bridge exits boundedly on daemon kill even with open stdin.
    let inv_l = daemon.issue_invite("il", "p1", &run_id, &lead_sid, false);
    let mut l = RawMcpClient::spawn(dir.path(), &inv_l, false);
    l.handshake();
    daemon.kill_now();
    let start = Instant::now();
    let mut exited = false;
    while start.elapsed() < Duration::from_secs(3) {
        if let Some(status) = l.child.try_wait().unwrap() {
            assert!(!status.success());
            exited = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(exited, "bridge must exit boundedly on IPC loss");
}

#[test]
fn b13_bounded_shutdown_blocked_io_and_db_lock_guard() {
    let dir = TempDir::new("b13");
    let mut daemon = DaemonChild::spawn(dir.path(), &[]);
    let (run_id, _lead_sid, w_sids) = daemon.create_run("cr", "p1", "lead", &["work"]);
    let inv_w = daemon.issue_invite("iw", "p1", &run_id, &w_sids[0], false);
    let mut w = RawMcpClient::spawn(dir.path(), &inv_w, true);
    w.handshake();
    // Start a long blocked wait.
    let _ = w.send_tool_call(
        "task",
        json!({ "action": "wait", "after_seq": 0, "timeout_ms": 20000 }),
    );
    std::thread::sleep(Duration::from_millis(60));

    let shutdown_elapsed = daemon.shutdown();
    assert!(
        shutdown_elapsed < Duration::from_secs(3),
        "shutdown took {shutdown_elapsed:?}"
    );
    assert!(!dir.path().join("endpoint.json").exists());

    // After daemon exit, DB guard is released and a new daemon starts cleanly.
    let d2 = DaemonChild::spawn(dir.path(), &[]);
    assert!(d2.daemon_generation >= 2);
    d2.shutdown();
    w.drop_now();
}

fn run_full_acceptance_trace(leader_modern: bool) {
    let dir = TempDir::new(if leader_modern {
        "b14-swap"
    } else {
        "b14-main"
    });
    let mut daemon = DaemonChild::spawn(
        dir.path(),
        &["--offer-ttl-ms", "1500", "--lease-ttl-ms", "400"],
    );
    let gen1 = daemon.daemon_generation;
    let (run_id, lead_sid, w_sids) = daemon.create_run("cr-1", "proj-1", "A", &["B"]);
    let work_sid = w_sids[0].clone();

    // Step 1: Two OS bridge processes with distinct protocol profiles.
    let inv_a1 = daemon.issue_invite("ia1", "proj-1", &run_id, &lead_sid, false);
    let inv_b1 = daemon.issue_invite("ib1", "proj-1", &run_id, &work_sid, false);
    let mut a = RawMcpClient::spawn(dir.path(), &inv_a1, leader_modern);
    let mut b = RawMcpClient::spawn(dir.path(), &inv_b1, !leader_modern);
    a.handshake();
    b.handshake();
    assert_eq!(a.tools_list(), vec!["task", "team", "dispatch"]);
    assert_eq!(b.tools_list(), vec!["task"]);

    // Verify team.list exposes leader_epoch and external_usage: "unknown".
    let team = a.call_tool("team", json!({ "action": "list" }));
    assert_eq!(team["structuredContent"]["leader_epoch"], 1);
    assert_eq!(team["structuredContent"]["external_usage"], "unknown");

    // Step 2: B waits then cancels; A creates & assigns T -> 1 queued intent, 0 offers, 0 active waits.
    let bw = b.send_tool_call(
        "task",
        json!({ "action": "wait", "after_seq": 0, "timeout_ms": 10000 }),
    );
    std::thread::sleep(Duration::from_millis(60));
    b.send_raw(&format!(
        "{{\"jsonrpc\":\"2.0\",\"method\":\"notifications/cancelled\",\"params\":{{\"requestId\":{bw}}}}}\n"
    ));
    std::thread::sleep(Duration::from_millis(60));
    let created = a.call_tool("dispatch", json!({ "action": "create", "request_id": "t-req-1", "leader_epoch": 1, "goal": "Verify trace" }));
    let task_id = created["structuredContent"]["task_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let assigned = a.call_tool("dispatch", json!({ "action": "assign", "request_id": "as-req-1", "leader_epoch": 1, "task_id": task_id, "expected_revision": 1, "target": work_sid }));
    assert_eq!(assigned["isError"], false, "assign failed: {assigned}");
    let insp = daemon.inspect_run("proj-1", &run_id);
    assert_eq!(insp["pending_intents"], 1);
    assert_eq!(insp["offered_intents"], 0);
    assert_eq!(insp["active_waits"], 0);
    assert_eq!(insp["daemon_model_dispatches"], 0);

    // Restart daemon & reconnect with fresh invites.
    a.close_eof();
    b.close_eof();
    daemon.shutdown();
    let mut daemon2 = DaemonChild::spawn(
        dir.path(),
        &["--offer-ttl-ms", "1500", "--lease-ttl-ms", "400"],
    );
    assert!(daemon2.daemon_generation > gen1);

    let inv_a2 = daemon2.issue_invite("ia2", "proj-1", &run_id, &lead_sid, false);
    let inv_b2 = daemon2.issue_invite("ib2", "proj-1", &run_id, &work_sid, false);
    let mut a2 = RawMcpClient::spawn(dir.path(), &inv_a2, leader_modern);
    let mut b2 = RawMcpClient::spawn(dir.path(), &inv_b2, !leader_modern);
    a2.handshake();
    b2.handshake();

    // Step 3: B waits -> E1/O1, drops before ACK, reconnects -> same E1/O1, ACKs, no lease before claim.
    let w1 = b2.call_tool(
        "task",
        json!({ "action": "wait", "after_seq": 0, "timeout_ms": 2000 }),
    );
    let e1 = w1["structuredContent"]["event_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let s1 = w1["structuredContent"]["delivery_seq"].as_u64().unwrap();
    let o1 = w1["structuredContent"]["offer_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let r1 = w1["structuredContent"]["revision"].as_u64().unwrap();
    b2.drop_now();
    std::thread::sleep(Duration::from_millis(60));

    let inv_b3 = daemon2.issue_invite("ib3", "proj-1", &run_id, &work_sid, true);
    let mut b3 = RawMcpClient::spawn(dir.path(), &inv_b3, !leader_modern);
    b3.handshake();
    let w2 = b3.call_tool(
        "task",
        json!({ "action": "wait", "after_seq": 0, "timeout_ms": 2000 }),
    );
    assert_eq!(w2["structuredContent"]["event_id"], e1);
    assert_eq!(w2["structuredContent"]["offer_id"], o1);
    b3.call_tool(
        "task",
        json!({ "action": "ack", "request_id": "ack-1", "event_id": e1, "delivery_seq": s1 }),
    );
    let pre_claim = b3.call_tool("task", json!({ "action": "get", "task_id": task_id }));
    assert_eq!(pre_claim["structuredContent"]["state"], "offered");

    // Step 4: Claim + idempotent retry; leader observes directed claim event.
    let cl1 = b3.call_tool(
        "task",
        json!({
            "action": "claim", "request_id": "cl-req-1", "event_id": e1, "delivery_seq": s1,
            "task_id": task_id, "offer_id": o1, "expected_revision": r1
        }),
    );
    let attempt1 = cl1["structuredContent"]["attempt_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let cl_dup = b3.call_tool(
        "task",
        json!({
            "action": "claim", "request_id": "cl-req-1", "event_id": e1, "delivery_seq": s1,
            "task_id": task_id, "offer_id": o1, "expected_revision": r1
        }),
    );
    assert_eq!(cl_dup["structuredContent"]["attempt_id"], attempt1);
    assert_eq!(cl_dup["structuredContent"]["replayed"], true);
    let lead_ev = a2.call_tool(
        "task",
        json!({ "action": "wait", "after_seq": 0, "timeout_ms": 2000 }),
    );
    assert_eq!(lead_ev["structuredContent"]["event_type"], "task_claimed");

    // Step 5: Drop worker, let short lease expire -> Recovering, restart preserves it with zero model dispatches.
    b3.drop_now();
    std::thread::sleep(Duration::from_millis(550));
    let insp_rec = daemon2.inspect_run("proj-1", &run_id);
    let t_state = insp_rec["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["task_id"] == task_id)
        .unwrap()["state"]
        .as_str()
        .unwrap();
    assert_eq!(t_state, "recovering");
    assert_eq!(insp_rec["daemon_model_dispatches"], 0);
    assert_eq!(insp_rec["external_usage"], "unknown");

    a2.close_eof();
    daemon2.shutdown();
    let mut daemon3 = DaemonChild::spawn(dir.path(), &[]);
    let insp_final = daemon3.inspect_run("proj-1", &run_id);
    assert_eq!(insp_final["daemon_model_dispatches"], 0);
    assert_eq!(insp_final["external_usage"], "unknown");
    let t_state_final = insp_final["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["task_id"] == task_id)
        .unwrap()["state"]
        .as_str()
        .unwrap();
    assert_eq!(t_state_final, "recovering");
    daemon3.shutdown();
}

#[test]
fn b14_full_acceptance_trace_twice_with_swapped_roles() {
    run_full_acceptance_trace(false); // Run 1: Legacy Leader + Modern Worker
    run_full_acceptance_trace(true); // Run 2: Modern Leader + Legacy Worker
}

fn run_br1_reconnect_profile(leader_modern: bool) {
    let dir = TempDir::new(if leader_modern {
        "br1-mod-lead"
    } else {
        "br1-leg-lead"
    });
    let mut daemon = DaemonChild::spawn(
        dir.path(),
        &["--offer-ttl-ms", "15000", "--lease-ttl-ms", "15000"],
    );
    let (run_id, lead_sid, w_sids) = daemon.create_run("cr-br1", "p-br1", "L", &["W"]);
    let work_sid = w_sids[0].clone();

    let inv_l = daemon.issue_invite("il1", "p-br1", &run_id, &lead_sid, false);
    let mut leader = RawMcpClient::spawn(dir.path(), &inv_l, leader_modern);
    leader.handshake();

    // Task 1: ACK -> EOF -> fresh invite reconnect -> outstanding_offer -> claim succeeds!
    let t1 = leader.call_tool("dispatch", json!({ "action": "create", "request_id": "t1", "leader_epoch": 1, "goal": "Claim after ACK reconnect" }));
    let t1_id = t1["structuredContent"]["task_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let a1 = leader.call_tool("dispatch", json!({ "action": "assign", "request_id": "a1", "leader_epoch": 1, "task_id": t1_id, "expected_revision": 1, "target": work_sid }));
    assert_eq!(a1["structuredContent"]["state"], "queued");

    let inv_w1 = daemon.issue_invite("iw1", "p-br1", &run_id, &work_sid, false);
    let mut w1 = RawMcpClient::spawn(dir.path(), &inv_w1, !leader_modern);
    w1.handshake();
    let ev1 = w1.call_tool(
        "task",
        json!({ "action": "wait", "after_seq": 0, "timeout_ms": 2000 }),
    );
    let e1 = ev1["structuredContent"]["event_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let s1 = ev1["structuredContent"]["delivery_seq"].as_u64().unwrap();
    let o1 = ev1["structuredContent"]["offer_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let r1 = ev1["structuredContent"]["revision"].as_u64().unwrap();
    let ack1 = w1.call_tool(
        "task",
        json!({ "action": "ack", "request_id": "ack-1", "event_id": e1, "delivery_seq": s1 }),
    );
    assert_eq!(ack1["isError"], false);
    w1.close_eof();

    let inv_w2 = daemon.issue_invite("iw2", "p-br1", &run_id, &work_sid, true);
    let mut w2 = RawMcpClient::spawn(dir.path(), &inv_w2, !leader_modern);
    w2.handshake();
    let rem1 = w2.call_tool(
        "task",
        json!({ "action": "wait", "after_seq": s1, "timeout_ms": 2000 }),
    );
    assert_eq!(rem1["structuredContent"]["kind"], "outstanding_offer");
    assert_eq!(rem1["structuredContent"]["event_id"], e1);
    assert_eq!(rem1["structuredContent"]["offer_id"], o1);
    assert!(
        rem1["structuredContent"]["remaining_ttl_ms"]
            .as_u64()
            .unwrap()
            > 0
    );
    let cl1 = w2.call_tool("task", json!({
        "action": "claim", "request_id": "cl-recon-1",
        "event_id": e1, "delivery_seq": s1, "task_id": t1_id, "offer_id": o1, "expected_revision": r1
    }));
    assert_eq!(
        cl1["isError"], false,
        "claim after ACK reconnect must succeed: {cl1}"
    );
    let att1 = cl1["structuredContent"]["attempt_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let lead_ev1 = leader.call_tool(
        "task",
        json!({ "action": "wait", "after_seq": 0, "timeout_ms": 2000 }),
    );
    assert_eq!(lead_ev1["structuredContent"]["event_type"], "task_claimed");
    assert_eq!(lead_ev1["structuredContent"]["task_id"], t1_id);
    let ls1 = lead_ev1["structuredContent"]["delivery_seq"]
        .as_u64()
        .unwrap();
    leader.call_tool("task", json!({ "action": "ack", "request_id": "lack-1", "event_id": lead_ev1["structuredContent"]["event_id"], "delivery_seq": ls1 }));
    // Ensure no duplicate leader notification.
    let no_dup1 = leader.call_tool(
        "task",
        json!({ "action": "wait", "after_seq": ls1, "timeout_ms": 100 }),
    );
    assert_eq!(no_dup1["structuredContent"]["kind"], "timeout");
    w2.close_eof();

    // Task 2: ACK -> EOF -> fresh invite reconnect -> outstanding_offer -> decline succeeds!
    let t2 = leader.call_tool("dispatch", json!({ "action": "create", "request_id": "t2", "leader_epoch": 1, "goal": "Decline after ACK reconnect" }));
    let t2_id = t2["structuredContent"]["task_id"]
        .as_str()
        .unwrap()
        .to_owned();
    leader.call_tool("dispatch", json!({ "action": "assign", "request_id": "a2", "leader_epoch": 1, "task_id": t2_id, "expected_revision": 1, "target": work_sid }));

    let inv_w3 = daemon.issue_invite("iw3", "p-br1", &run_id, &work_sid, true);
    let mut w3 = RawMcpClient::spawn(dir.path(), &inv_w3, !leader_modern);
    w3.handshake();
    let ev2 = w3.call_tool(
        "task",
        json!({ "action": "wait", "after_seq": s1, "timeout_ms": 2000 }),
    );
    let e2 = ev2["structuredContent"]["event_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let s2 = ev2["structuredContent"]["delivery_seq"].as_u64().unwrap();
    let o2 = ev2["structuredContent"]["offer_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let r2 = ev2["structuredContent"]["revision"].as_u64().unwrap();
    w3.call_tool(
        "task",
        json!({ "action": "ack", "request_id": "ack-2", "event_id": e2, "delivery_seq": s2 }),
    );
    w3.close_eof();

    let inv_w4 = daemon.issue_invite("iw4", "p-br1", &run_id, &work_sid, true);
    let mut w4 = RawMcpClient::spawn(dir.path(), &inv_w4, !leader_modern);
    w4.handshake();
    let rem2 = w4.call_tool(
        "task",
        json!({ "action": "wait", "after_seq": s2, "timeout_ms": 2000 }),
    );
    assert_eq!(rem2["structuredContent"]["kind"], "outstanding_offer");
    assert_eq!(rem2["structuredContent"]["event_id"], e2);
    let dec = w4.call_tool("task", json!({
        "action": "decline", "request_id": "dec-recon-2",
        "event_id": e2, "delivery_seq": s2, "task_id": t2_id, "offer_id": o2, "expected_revision": r2, "reason": "busy"
    }));
    assert_eq!(
        dec["isError"], false,
        "decline after ACK reconnect must succeed: {dec}"
    );
    assert_eq!(dec["structuredContent"]["state"], "queued");
    let lead_ev2 = leader.call_tool(
        "task",
        json!({ "action": "wait", "after_seq": ls1, "timeout_ms": 2000 }),
    );
    assert_eq!(
        lead_ev2["structuredContent"]["event_type"],
        "offer_declined"
    );
    assert_eq!(lead_ev2["structuredContent"]["task_id"], t2_id);
    let ls2 = lead_ev2["structuredContent"]["delivery_seq"]
        .as_u64()
        .unwrap();
    leader.call_tool("task", json!({ "action": "ack", "request_id": "lack-2", "event_id": lead_ev2["structuredContent"]["event_id"], "delivery_seq": ls2 }));
    w4.close_eof();

    // Positive control (B02/B14): send claim, leave response unread until leader receives task_claimed,
    // close worker, reconnect fresh bridge, retry same request_id -> replayed=true + same attempt;
    // changed expected_revision -> ID_REUSE.
    let t3 = leader.call_tool("dispatch", json!({ "action": "create", "request_id": "t3", "leader_epoch": 1, "goal": "Lost claim reply" }));
    let t3_id = t3["structuredContent"]["task_id"]
        .as_str()
        .unwrap()
        .to_owned();
    leader.call_tool("dispatch", json!({ "action": "assign", "request_id": "a3", "leader_epoch": 1, "task_id": t3_id, "expected_revision": 1, "target": work_sid }));
    let inv_w5 = daemon.issue_invite("iw5", "p-br1", &run_id, &work_sid, true);
    let mut w5 = RawMcpClient::spawn(dir.path(), &inv_w5, !leader_modern);
    w5.handshake();
    let ev3 = w5.call_tool(
        "task",
        json!({ "action": "wait", "after_seq": s2, "timeout_ms": 2000 }),
    );
    let e3 = ev3["structuredContent"]["event_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let s3 = ev3["structuredContent"]["delivery_seq"].as_u64().unwrap();
    let o3 = ev3["structuredContent"]["offer_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let r3 = ev3["structuredContent"]["revision"].as_u64().unwrap();
    // Send claim WITHOUT reading stdout!
    let _ = w5.send_tool_call("task", json!({
        "action": "claim", "request_id": "cl-lost-3",
        "event_id": e3, "delivery_seq": s3, "task_id": t3_id, "offer_id": o3, "expected_revision": r3
    }));
    let lead_ev3 = leader.call_tool(
        "task",
        json!({ "action": "wait", "after_seq": ls2, "timeout_ms": 2000 }),
    );
    assert_eq!(lead_ev3["structuredContent"]["event_type"], "task_claimed");
    let att3_leader = lead_ev3["structuredContent"]["attempt_id"]
        .as_str()
        .unwrap()
        .to_owned();
    w5.drop_now();

    let inv_w6 = daemon.issue_invite("iw6", "p-br1", &run_id, &work_sid, true);
    let mut w6 = RawMcpClient::spawn(dir.path(), &inv_w6, !leader_modern);
    w6.handshake();
    let replay = w6.call_tool("task", json!({
        "action": "claim", "request_id": "cl-lost-3",
        "event_id": e3, "delivery_seq": s3, "task_id": t3_id, "offer_id": o3, "expected_revision": r3
    }));
    assert_eq!(replay["isError"], false);
    assert_eq!(replay["structuredContent"]["replayed"], true);
    assert_eq!(replay["structuredContent"]["attempt_id"], att3_leader);
    let reuse = w6.call_tool("task", json!({
        "action": "claim", "request_id": "cl-lost-3",
        "event_id": e3, "delivery_seq": s3, "task_id": t3_id, "offer_id": o3, "expected_revision": r3 + 1
    }));
    assert_eq!(reuse["isError"], true);
    assert_eq!(reuse["structuredContent"]["error"]["code"], "ID_REUSE");
    assert_ne!(att1, att3_leader);

    w6.close_eof();
    leader.close_eof();
    daemon.shutdown();
}

#[test]
fn br1_recover_acked_offer_claim_and_decline_both_profiles() {
    run_br1_reconnect_profile(false);
    run_br1_reconnect_profile(true);

    // Service-level checks: old instance fenced, mismatched offer/task rejected, expiry wins!
    let clock = Arc::new(ManualClock::new(70_000));
    let (svc, run_id, lead, work) = setup_two_party_service(clock.clone(), 500, 1_000);
    let tid = svc
        .task_create(
            lead.clone(),
            "c1".into(),
            1,
            "Exp".into(),
            vec![],
            vec![],
            vec![],
        )
        .unwrap()["task_id"]
        .as_str()
        .unwrap()
        .to_owned();
    svc.task_assign(
        lead,
        "a1".into(),
        1,
        tid.clone(),
        1,
        work.session_id.as_str().to_owned(),
        None,
    )
    .unwrap();
    let WaitResult::Event {
        event_id,
        delivery_seq,
        offer_id,
        revision,
        ..
    } = svc.inbox_wait(work.clone(), "w1".into(), 0, 500).unwrap()
    else {
        panic!("expected offer")
    };
    let oid = offer_id.unwrap();
    svc.event_ack(
        work.clone(),
        "ack".into(),
        event_id.to_string(),
        delivery_seq,
    )
    .unwrap();

    let work2 = svc
        .join_session(
            ProjectId::new("proj-a"),
            RunId::new(&run_id),
            work.session_id.clone(),
            true,
        )
        .unwrap();
    // Fenced old instance still denied.
    let fenced = svc
        .task_claim(
            work,
            "old".into(),
            event_id.to_string(),
            delivery_seq,
            tid.clone(),
            oid.to_string(),
            revision,
        )
        .unwrap_err();
    assert_eq!(fenced.code, CoordErrorCode::PolicyDenied);
    // Mismatched offer_id rejected.
    let mismatch = svc
        .task_claim(
            work2.clone(),
            "mm".into(),
            event_id.to_string(),
            delivery_seq,
            tid.clone(),
            "wrong-offer".into(),
            revision,
        )
        .unwrap_err();
    assert_eq!(mismatch.code, CoordErrorCode::PolicyDenied);
    // Expiry wins over ACKed offer recovery!
    clock.advance_ms(600);
    let exp = svc
        .task_claim(
            work2,
            "exp".into(),
            event_id.to_string(),
            delivery_seq,
            tid,
            oid.to_string(),
            revision,
        )
        .unwrap_err();
    assert_eq!(exp.code, CoordErrorCode::OfferExpired);
    let _ = svc.shutdown_bounded(Duration::from_secs(2));
}

#[test]
fn br2_assign_committed_state_and_durable_fifo_order() {
    let dir = TempDir::new("br2");
    let db = dir.path().join("live.db");
    let clock = Arc::new(ManualClock::new(100_000));
    let svc = CoordinationService::open_live(&db, clock.clone(), ServiceConfig::default()).unwrap();
    let run = svc
        .create_run(
            "cr".into(),
            OperatorRunSpec {
                project_id: "p".into(),
                goal: "B-R2".into(),
                participants: vec!["lead".into(), "work".into()],
                leader: "lead".into(),
                edges: vec![("lead".into(), "work".into())],
            },
        )
        .unwrap();
    let wsid = run
        .participants
        .iter()
        .find(|p| p.0 == "work")
        .unwrap()
        .1
        .clone();
    let lead = svc
        .join_session(
            ProjectId::new("p"),
            run.run_id.clone(),
            run.leader_session_id.clone(),
            false,
        )
        .unwrap();
    let work = svc
        .join_session(ProjectId::new("p"), run.run_id.clone(), wsid.clone(), false)
        .unwrap();

    // Case 1: active waiter present -> assign MUST return committed state="offered", revision=2.
    let tw = svc
        .task_create(
            lead.clone(),
            "cw".into(),
            1,
            "Waiter ready".into(),
            vec![],
            vec![],
            vec![],
        )
        .unwrap()["task_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let wrx = svc
        .start_inbox_wait(work.clone(), "ww".into(), 0, 5_000)
        .unwrap();
    // Wait until writer has registered active_waits=1 (bounded polling, not a blind sleep).
    let start = Instant::now();
    while svc
        .inspect_run("p".into(), run.run_id.as_str().to_owned())
        .unwrap()
        .active_waits
        != 1
    {
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "waiter never registered"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    let assigned_live = svc
        .task_assign(
            lead.clone(),
            "aw".into(),
            1,
            tw.clone(),
            1,
            wsid.as_str().to_owned(),
            None,
        )
        .unwrap();
    assert_eq!(assigned_live["state"], "offered");
    assert_eq!(assigned_live["delivery_status"], "offered");
    assert_eq!(assigned_live["revision"], 2);
    let get_live = svc.task_get(lead.clone(), tw.clone()).unwrap();
    assert_eq!(get_live["state"], "offered");
    assert_eq!(get_live["revision"], 2);
    // Replay returns the exact same committed receipt.
    let replay_live = svc
        .task_assign(
            lead.clone(),
            "aw".into(),
            1,
            tw.clone(),
            1,
            wsid.as_str().to_owned(),
            None,
        )
        .unwrap();
    assert_eq!(replay_live["state"], "offered");
    assert_eq!(replay_live["revision"], 2);
    assert_eq!(replay_live["replayed"], true);
    let WaitResult::Event {
        event_id: ew,
        delivery_seq: sw,
        offer_id: ow,
        revision: rw,
        ..
    } = wrx.recv_timeout(Duration::from_secs(2)).unwrap().unwrap()
    else {
        panic!()
    };
    svc.offer_decline(
        work,
        "dec-w".into(),
        ew.to_string(),
        sw,
        tw,
        ow.unwrap().to_string(),
        rw,
        None,
    )
    .unwrap();

    // Case 2: idle worker + equal UTC timestamps + backward UTC jump -> durable FIFO T1, T2, T3 across reopen!
    let t1 = svc
        .task_create(
            lead.clone(),
            "c1".into(),
            1,
            "T1".into(),
            vec![],
            vec![],
            vec![],
        )
        .unwrap()["task_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let t2 = svc
        .task_create(
            lead.clone(),
            "c2".into(),
            1,
            "T2".into(),
            vec![],
            vec![],
            vec![],
        )
        .unwrap()["task_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let t3 = svc
        .task_create(
            lead.clone(),
            "c3".into(),
            1,
            "T3".into(),
            vec![],
            vec![],
            vec![],
        )
        .unwrap()["task_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let a1 = svc
        .task_assign(
            lead.clone(),
            "a1".into(),
            1,
            t1.clone(),
            1,
            wsid.as_str().to_owned(),
            None,
        )
        .unwrap();
    assert_eq!(a1["state"], "queued");
    assert_eq!(a1["delivery_status"], "waiting_for_client");
    assert_eq!(a1["revision"], 1);
    let a1_rep = svc
        .task_assign(
            lead.clone(),
            "a1".into(),
            1,
            t1.clone(),
            1,
            wsid.as_str().to_owned(),
            None,
        )
        .unwrap();
    assert_eq!(a1_rep["state"], "queued");
    assert_eq!(a1_rep["replayed"], true);
    // Equal UTC timestamp for T2.
    svc.task_assign(
        lead.clone(),
        "a2".into(),
        1,
        t2.clone(),
        1,
        wsid.as_str().to_owned(),
        None,
    )
    .unwrap();
    // Backward UTC jump before T3: UTC-based sort would erroneously deliver T3 first!
    clock.jump_utc_only(-10_000_000);
    svc.task_assign(
        lead,
        "a3".into(),
        1,
        t3.clone(),
        1,
        wsid.as_str().to_owned(),
        None,
    )
    .unwrap();
    let _ = svc.shutdown_bounded(Duration::from_secs(2));

    let svc2 = CoordinationService::open_live(&db, clock, ServiceConfig::default()).unwrap();
    let work2 = svc2
        .join_session(ProjectId::new("p"), run.run_id, wsid, false)
        .unwrap();
    let mut delivered_order = Vec::new();
    for i in 0..3 {
        let WaitResult::Event {
            event_id,
            delivery_seq,
            offer_id,
            revision,
            task_id,
            ..
        } = svc2
            .inbox_wait(work2.clone(), format!("fifo-{i}"), 0, 500)
            .unwrap()
        else {
            panic!("expected FIFO offer {i}")
        };
        delivered_order.push(task_id.as_str().to_owned());
        svc2.offer_decline(
            work2.clone(),
            format!("fdec-{i}"),
            event_id.to_string(),
            delivery_seq,
            task_id.as_str().to_owned(),
            offer_id.unwrap().to_string(),
            revision,
            None,
        )
        .unwrap();
    }
    assert_eq!(delivered_order, vec![t1, t2, t3]);
    let _ = svc2.shutdown_bounded(Duration::from_secs(2));
}

#[test]
fn br3_enforce_app_protocol_0_1_on_mutations() {
    let dir = TempDir::new("br3");
    let mut daemon = DaemonChild::spawn(dir.path(), &[]);

    // Control create_run: missing, malformed, and unsupported protocol all fail without creating a run.
    for bad_proto in [None, Some(json!(123)), Some(json!("999.0"))] {
        let mut frame = json!({
            "v": 1, "id": "bad", "request_id": "cr-1", "op": "create_run",
            "args": { "project_id": "p1", "goal": "Bad", "participants": ["l", "w"], "leader": "l", "edges": [["l", "w"]] }
        });
        if let Some(pv) = bad_proto {
            frame["protocol"] = pv;
        }
        let resp = daemon.ctl(frame);
        assert_eq!(resp["ok"], false, "expected rejection for bad protocol");
        assert_eq!(resp["error"]["code"], "INVALID_INPUT");
    }
    // Missing/empty request_id rejected.
    let no_req = daemon.ctl(json!({
        "v": 1, "id": "nr", "protocol": "0.1", "op": "create_run",
        "args": { "project_id": "p1", "goal": "Bad", "participants": ["l", "w"], "leader": "l", "edges": [["l", "w"]] }
    }));
    assert_eq!(no_req["ok"], false);
    assert_eq!(no_req["error"]["code"], "INVALID_INPUT");

    // Valid retry with protocol "0.1" and the SAME request_id succeeds (no prior receipt existed).
    let (run_id, lead_sid, w_sids) = daemon.create_run("cr-1", "p1", "l", &["w"]);
    let work_sid = w_sids[0].clone();

    // issue_invite and revoke_connection require protocol "0.1" and request_id.
    let bad_inv = daemon.ctl(json!({
        "v": 1, "id": "bi", "protocol": "2.0", "request_id": "inv-1", "op": "issue_invite",
        "args": { "project_id": "p1", "run_id": run_id, "session_id": lead_sid }
    }));
    assert_eq!(bad_inv["ok"], false);
    assert_eq!(bad_inv["error"]["code"], "INVALID_INPUT");
    let inv_file = daemon.issue_invite("inv-1", "p1", &run_id, &lead_sid, false);
    let bad_rev = daemon.ctl(json!({
        "v": 1, "id": "br", "request_id": "rev-1", "op": "revoke_connection",
        "args": { "project_id": "p1", "run_id": run_id, "session_id": work_sid }
    }));
    assert_eq!(bad_rev["ok"], false);
    assert_eq!(bad_rev["error"]["code"], "INVALID_INPUT");

    // Bad protocol on join fails WITHOUT consuming the invite file!
    let inv_payload = read_invite_file_verified(Path::new(&inv_file)).unwrap();
    {
        let (mut r, mut w) = ipc_open(dir.path());
        let bad_join = ipc_rpc(
            &mut r,
            &mut w,
            json!({
                "v": 1, "id": "bj", "protocol": "999.0", "op": "join",
                "args": { "invite_id": inv_payload.invite_id, "daemon_generation": inv_payload.daemon_generation, "mode": inv_payload.mode, "secret": inv_payload.secret }
            }),
        );
        assert_eq!(bad_join["ok"], false);
        assert_eq!(bad_join["error"]["code"], "INVALID_INPUT");
        assert!(
            Path::new(&inv_file).exists(),
            "failed join with bad protocol must not consume invite"
        );
    }

    // Valid join with same invite succeeds.
    let (mut lr, mut lw) = ipc_open(dir.path());
    let ok_join = ipc_rpc(
        &mut lr,
        &mut lw,
        json!({
            "v": 1, "id": "oj", "op": "join",
            "args": { "invite_id": inv_payload.invite_id, "daemon_generation": inv_payload.daemon_generation, "mode": inv_payload.mode, "secret": inv_payload.secret }
        }),
    );
    assert_eq!(ok_join["ok"], true);

    // Agent IPC mutations reject missing/unsupported protocol without creating receipt.
    for bad in [
        json!({ "v": 1, "id": "m1", "request_id": "tc-1", "op": "task_create", "args": { "leader_epoch": 1, "goal": "G" } }),
        json!({ "v": 1, "id": "m2", "protocol": "999.0", "request_id": "tc-1", "op": "task_create", "args": { "leader_epoch": 1, "goal": "G" } }),
        json!({ "v": 1, "id": "m3", "protocol": 1, "request_id": "tc-1", "op": "task_create", "args": { "leader_epoch": 1, "goal": "G" } }),
    ] {
        let resp = ipc_rpc(&mut lr, &mut lw, bad);
        assert_eq!(resp["ok"], false);
        assert_eq!(resp["error"]["code"], "INVALID_INPUT");
    }
    // Valid retry with protocol "0.1" and SAME request_id succeeds cleanly.
    let ok_tc = ipc_rpc(
        &mut lr,
        &mut lw,
        json!({
            "v": 1, "id": "m4", "protocol": "0.1", "request_id": "tc-1", "op": "task_create",
            "args": { "leader_epoch": 1, "goal": "G" }
        }),
    );
    assert_eq!(ok_tc["ok"], true);
    assert_eq!(ok_tc["result"]["replayed"], false);
    daemon.shutdown();
}

#[test]
fn br4_paused_cancel_order_bounded_shutdown_and_ipc_deadlines() {
    // Part 1: Paused-writer cancel ordering (cancel overtakes registration).
    let clock = Arc::new(ManualClock::new(10_000));
    let (svc, run_id, lead, work) = setup_two_party_service(clock, 10_000, 10_000);
    let tid = svc
        .task_create(
            lead.clone(),
            "t1".into(),
            1,
            "Cancel order".into(),
            vec![],
            vec![],
            vec![],
        )
        .unwrap()["task_id"]
        .as_str()
        .unwrap()
        .to_owned();

    svc.set_writer_paused(true);
    let wrx = svc
        .start_inbox_wait(work.clone(), "w-race".into(), 0, 10_000)
        .unwrap();
    // Cancel BEFORE writer even dequeues `w-race`.
    assert!(svc.cancel_wait(work.clone(), "w-race".into()).unwrap());
    // Also assign a task while writer is paused.
    let assign_svc = svc.clone();
    let assign_lead = lead.clone();
    let assign_tid = tid.clone();
    let assign_wsid = work.session_id.as_str().to_owned();
    let assign_thr = std::thread::spawn(move || {
        assign_svc.task_assign(
            assign_lead,
            "a-race".into(),
            1,
            assign_tid,
            1,
            assign_wsid,
            None,
        )
    });
    // Wait deterministically for the assign command to enqueue behind the cancelled wait.
    let eq1_deadline = Instant::now() + Duration::from_secs(2);
    while svc.queue_stats().pending_commands < 2 {
        assert!(
            Instant::now() < eq1_deadline,
            "timed out waiting for paused assign command to enqueue"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    svc.set_writer_paused(false);
    let assign_res = assign_thr.join().unwrap().unwrap();
    assert_eq!(assign_res["state"], "queued");
    assert_eq!(assign_res["delivery_status"], "waiting_for_client");
    // Wait returned cancelled/timeout without registering or staging an offer.
    let wres = wrx.recv_timeout(Duration::from_secs(2)).unwrap().unwrap();
    assert!(matches!(wres, WaitResult::Timeout { .. }));
    let insp = svc.inspect_run("proj-a".into(), run_id).unwrap();
    assert_eq!(insp.active_waits, 0);
    assert_eq!(insp.offered_intents, 0);
    assert_eq!(insp.pending_intents, 1);
    assert_eq!(svc.active_cancel_slots_len(), 0);
    // Late/unmatched cancel returns false and retains zero entries.
    assert!(!svc.cancel_wait(work, "w-never-existed".into()).unwrap());
    assert_eq!(svc.active_cancel_slots_len(), 0);
    let _ = svc.shutdown_bounded(Duration::from_secs(2));

    // Part 2: Bounded shutdown under paused writer keeps DB exclusive lock until writer actually exits!
    let dir = TempDir::new("br4-sd");
    let db = dir.path().join("live.db");
    let clock2 = Arc::new(ManualClock::new(20_000));
    let svc2 = CoordinationService::open_live(&db, clock2, ServiceConfig::default()).unwrap();
    svc2.set_writer_paused(true);
    // Enqueue 2 unconfirmed commands while paused and wait deterministically until both are queued.
    let s2a = svc2.clone();
    let t2a = std::thread::spawn(move || s2a.sweep_now());
    let s2b = svc2.clone();
    let t2b = std::thread::spawn(move || s2b.sweep_now());
    let eq2_deadline = Instant::now() + Duration::from_secs(2);
    while svc2.queue_stats().pending_commands < 2 {
        assert!(
            Instant::now() < eq2_deadline,
            "timed out waiting for paused commands to enqueue before shutdown"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    let sd_start = Instant::now();
    let saturated = svc2.saturate_control_queue_for_test();
    assert_eq!(saturated, 128, "control queue must fill to 128 slots");
    let summary = svc2.shutdown_bounded(Duration::from_millis(200));
    assert!(sd_start.elapsed() < Duration::from_millis(1_000));
    assert!(!summary.writer_exited);
    assert!(summary.timed_out);
    assert!(summary.degraded);
    assert!(summary.unconfirmed_commands >= 1);
    // DB guard MUST still be held while the paused writer thread has not exited!
    assert!(batonloom::storage::DbExclusiveLock::acquire(&db).is_err());
    svc2.set_writer_paused(false);
    assert!(svc2.wait_for_writer_exit(Duration::from_secs(2)));
    let _ = t2a.join();
    let _ = t2b.join();
    // Now DB guard MUST be released!
    let guard =
        batonloom::storage::DbExclusiveLock::acquire(&db).expect("lock released after writer exit");
    drop(guard);

    // Part 3: IPC handshake and incomplete-frame deadlines reclaim blocked connections.
    let ddir = TempDir::new("br4-ipc");
    let mut daemon = DaemonChild::spawn(
        ddir.path(),
        &[
            "--ipc-handshake-timeout-ms",
            "200",
            "--ipc-io-timeout-ms",
            "200",
        ],
    );
    let (run_id, lead_sid, _) = daemon.create_run("cr-dl", "p1", "l", &["w"]);
    // Silent pre-handshake client.
    let (_sr, _sw) = ipc_open(ddir.path());
    // Half-framed authenticated client.
    let inv = daemon.issue_invite("i-half", "p1", &run_id, &lead_sid, false);
    let ip = read_invite_file_verified(Path::new(&inv)).unwrap();
    let (mut hr, mut hw) = ipc_open(ddir.path());
    let jr = ipc_rpc(
        &mut hr,
        &mut hw,
        json!({
            "v": 1, "id": "j", "op": "join",
            "args": { "invite_id": ip.invite_id, "daemon_generation": ip.daemon_generation, "mode": ip.mode, "secret": ip.secret }
        }),
    );
    assert_eq!(jr["ok"], true);
    hw.write_all(b"{\"v\":1,").unwrap();
    hw.flush().unwrap();

    // Poll passive status until both blocked peers are reclaimed.
    let poll_start = Instant::now();
    loop {
        let out = Command::new(env!("CARGO_BIN_EXE_batonloom"))
            .args([
                "daemon",
                "status",
                "--state-dir",
                &ddir.path().to_string_lossy(),
            ])
            .output()
            .unwrap();
        assert!(out.status.success());
        let status: Value = serde_json::from_slice(&out.stdout).unwrap();
        if status["active_connections"].as_u64() == Some(0) {
            break;
        }
        assert!(
            poll_start.elapsed() < Duration::from_secs(3),
            "blocked IPC connections not reclaimed: {status}"
        );
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(daemon.shutdown() < Duration::from_secs(3));
}

#[test]
fn br5_delivery_reserve_and_real_adapter_dispatch_observer() {
    use batonloom::adapters::simulator::{AdapterMetrics, SimulatorAdapter};
    use batonloom_core::HumanInput;

    // Part 1: Prove the real AdapterMetrics spy increments on a controlled local simulator dispatch.
    let spy_metrics = AdapterMetrics::default();
    let mut sim = SimulatorAdapter::new(
        SessionId::new("sim-spy"),
        "Spy Sim",
        spy_metrics.clone(),
        10,
        60_000,
        vec![],
    );
    let clock_spy = ManualClock::new(1_000);
    assert_eq!(spy_metrics.total_dispatches(), 0);
    sim.send_human_input(
        &HumanInput {
            target_session: SessionId::new("sim-spy"),
            text: "controlled dispatch probe".to_owned(),
            submitted_at_utc_ms: 1_000,
        },
        clock_spy.now(),
    );
    assert_eq!(spy_metrics.total_dispatches(), 1);

    // Part 2: Share a fresh AdapterMetrics with CoordinationService -> must remain 0 throughout coordination!
    let daemon_metrics = AdapterMetrics::default();
    let clock = Arc::new(ManualClock::new(50_000));
    let cfg = ServiceConfig {
        offer_ttl_ms: 500,
        lease_ttl_ms: 1_000,
        heartbeat_interval_ms: None,
        busy_timeout_ms: 5_000,
        max_recipient_intents: 16,
        max_unacked_deliveries: 6,
        terminal_delivery_reserve: 3, // assign cap = 6 - 3 = 3
        dispatch_metrics: daemon_metrics.clone(),
    };
    let svc = CoordinationService::open_live_in_memory(clock.clone(), cfg).unwrap();
    let run = svc
        .create_run(
            "cr".into(),
            OperatorRunSpec {
                project_id: "p".into(),
                goal: "B-R5".into(),
                participants: vec!["lead".into(), "w".into()],
                leader: "lead".into(),
                edges: vec![("lead".into(), "w".into())],
            },
        )
        .unwrap();
    let wsid = run
        .participants
        .iter()
        .find(|p| p.0 == "w")
        .unwrap()
        .1
        .clone();
    let lead = svc
        .join_session(
            ProjectId::new("p"),
            run.run_id.clone(),
            run.leader_session_id,
            false,
        )
        .unwrap();
    let work = svc
        .join_session(ProjectId::new("p"), run.run_id.clone(), wsid.clone(), false)
        .unwrap();

    // Create 4 tasks, assign 3 (each stages 1 worker delivery when polled -> fills assign cap of 3),
    // verify 4th assign returns BACKPRESSURE when 3 unacked deliveries exist, yet terminal transition
    // (decline) on an already-accepted task still succeeds into the reserved leader delivery slots!
    let mut tids = Vec::new();
    for i in 0..4 {
        tids.push(
            svc.task_create(
                lead.clone(),
                format!("c{i}"),
                1,
                format!("T{i}"),
                vec![],
                vec![],
                vec![],
            )
            .unwrap()["task_id"]
                .as_str()
                .unwrap()
                .to_owned(),
        );
    }
    let mut first_offer = None;
    for (i, tid) in tids[..3].iter().enumerate() {
        svc.task_assign(
            lead.clone(),
            format!("a{i}"),
            1,
            tid.clone(),
            1,
            wsid.as_str().to_owned(),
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
            .inbox_wait(work.clone(), format!("w{i}"), 0, 500)
            .unwrap()
        else {
            panic!()
        };
        if i == 0 {
            first_offer = Some((
                tid.clone(),
                event_id.clone(),
                delivery_seq,
                offer_id.clone().unwrap(),
                revision,
            ));
        }
        // Decline each offered task to accumulate 3 unacked leader deliveries (offer_declined x3 == cap 6 - reserve 3).
        svc.offer_decline(
            work.clone(),
            format!("d{i}"),
            event_id.to_string(),
            delivery_seq,
            tid.clone(),
            offer_id.unwrap().to_string(),
            revision,
            None,
        )
        .unwrap();
    }
    let _ = first_offer;

    // Next assign MUST fail with BACKPRESSURE because leader has >= 3 unacked deliveries (cap 6 - reserve 3 = 3).
    let bp = svc
        .task_assign(
            lead.clone(),
            "a-over".into(),
            1,
            tids[3].clone(),
            1,
            wsid.as_str().to_owned(),
            None,
        )
        .unwrap_err();
    assert_eq!(bp.code, CoordErrorCode::Backpressure);

    // Yet cancelling an already-created task still succeeds using reserved terminal headroom!
    let ok_cancel = svc.task_cancel(
        lead.clone(),
        "can-ok".into(),
        1,
        tids[3].clone(),
        1,
        "terminal allowed".into(),
    );
    assert!(
        ok_cancel.is_ok(),
        "terminal transition must succeed in reserved headroom: {ok_cancel:?}"
    );

    assert_eq!(daemon_metrics.total_dispatches(), 0);
    assert_eq!(svc.daemon_model_dispatches(), 0);
    assert_eq!(
        svc.inspect_run("p".into(), run.run_id.as_str().to_owned())
            .unwrap()
            .external_usage,
        "unknown"
    );
    let _ = svc.shutdown_bounded(Duration::from_secs(2));
}

#[test]
fn perf_zero_idle_sweep_snapshot_clones() {
    let clock = Arc::new(ManualClock::new(200_000));
    let (svc, _run_id, lead, work) = setup_two_party_service(clock.clone(), 60_000, 60_000);
    let tid = svc
        .task_create(
            lead.clone(),
            "pt1".into(),
            1,
            "Long deadline".into(),
            vec![],
            vec![],
            vec![],
        )
        .unwrap()["task_id"]
        .as_str()
        .unwrap()
        .to_owned();
    svc.task_assign(
        lead.clone(),
        "pa1".into(),
        1,
        tid.clone(),
        1,
        work.session_id.as_str().to_owned(),
        None,
    )
    .unwrap();
    let WaitResult::Event { .. } = svc.inbox_wait(work, "pw1".into(), 0, 500).unwrap() else {
        panic!()
    };

    let clones_before = svc.sweep_snapshot_clones();
    // Idle across 25+ 10ms writer ticks plus explicit sweep_now() calls while deadline is 60s away.
    std::thread::sleep(Duration::from_millis(250));
    assert_eq!(svc.sweep_now().unwrap(), 0);
    assert_eq!(svc.sweep_now().unwrap(), 0);
    assert_eq!(
        svc.sweep_snapshot_clones(),
        clones_before,
        "idle ticks must perform zero full-state clones"
    );

    // Advance past offer deadline -> exactly 1 sweep clone fires and expires the offer!
    clock.advance_ms(60_001);
    // Background 10ms tick or explicit sweep_now() may claim the single expiry transition.
    let _ = svc.sweep_now().unwrap();
    assert_eq!(svc.sweep_snapshot_clones(), clones_before + 1);
    assert_eq!(svc.task_get(lead, tid).unwrap()["state"], "queued");

    // Idle again with no armed timers -> zero additional clones!
    std::thread::sleep(Duration::from_millis(120));
    assert_eq!(svc.sweep_now().unwrap(), 0);
    assert_eq!(svc.sweep_snapshot_clones(), clones_before + 1);
    let _ = svc.shutdown_bounded(Duration::from_secs(2));
}

#[test]
fn br6_retire_cancel_slots_on_all_exit_paths() {
    let clock = Arc::new(ManualClock::new(300_000));
    let (svc, run_id, lead, work) = setup_two_party_service(clock.clone(), 10_000, 10_000);
    let wait_for_active = |expected: usize| {
        let start = Instant::now();
        while svc
            .inspect_run("proj-a".into(), run_id.clone())
            .unwrap()
            .active_waits
            != expected
        {
            assert!(
                start.elapsed() < Duration::from_secs(2),
                "expected active_waits={expected}"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    };

    // 1. Exact recheck reproduction: worker active wait "ww" woken by task_assign.
    let tw = svc
        .task_create(
            lead.clone(),
            "br6-t1".into(),
            1,
            "Wake worker".into(),
            vec![],
            vec![],
            vec![],
        )
        .unwrap()["task_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let wrx = svc
        .start_inbox_wait(work.clone(), "ww".into(), 0, 5_000)
        .unwrap();
    wait_for_active(1);
    let assigned = svc
        .task_assign(
            lead.clone(),
            "br6-a1".into(),
            1,
            tw.clone(),
            1,
            work.session_id.as_str().to_owned(),
            None,
        )
        .unwrap();
    assert_eq!(assigned["state"], "offered");
    let WaitResult::Event {
        event_id,
        delivery_seq,
        offer_id,
        revision,
        ..
    } = wrx.recv_timeout(Duration::from_secs(2)).unwrap().unwrap()
    else {
        panic!("expected worker offer event");
    };
    assert_eq!(
        svc.inspect_run("proj-a".into(), run_id.clone())
            .unwrap()
            .active_waits,
        0
    );
    assert_eq!(svc.active_cancel_slots_len(), 0);
    assert!(!svc.cancel_wait(work.clone(), "ww".into()).unwrap());

    // 2. Leader wake_if_present path: active leader wait "lw" woken by worker decline.
    let lrx = svc
        .start_inbox_wait(lead.clone(), "lw".into(), 0, 5_000)
        .unwrap();
    wait_for_active(1);
    svc.offer_decline(
        work.clone(),
        "br6-dec".into(),
        event_id.to_string(),
        delivery_seq,
        tw,
        offer_id.unwrap().to_string(),
        revision,
        Some("done".into()),
    )
    .unwrap();
    let WaitResult::Event { .. } = lrx.recv_timeout(Duration::from_secs(2)).unwrap().unwrap()
    else {
        panic!("expected leader decline notification");
    };
    assert_eq!(
        svc.inspect_run("proj-a".into(), run_id.clone())
            .unwrap()
            .active_waits,
        0
    );
    assert_eq!(svc.active_cancel_slots_len(), 0);
    assert!(!svc.cancel_wait(lead.clone(), "lw".into()).unwrap());

    // 3. Conflicting active wire_id rejected without overwriting original slot.
    svc.set_writer_paused(true);
    let dup_rx = svc
        .start_inbox_wait(work.clone(), "dup".into(), 0, 5_000)
        .unwrap();
    let conflict = svc
        .start_inbox_wait(work.clone(), "dup".into(), 0, 5_000)
        .unwrap_err();
    assert_eq!(conflict.code, CoordErrorCode::Conflict);
    assert_eq!(svc.active_cancel_slots_len(), 1);
    assert!(svc.cancel_wait(work.clone(), "dup".into()).unwrap());
    svc.set_writer_paused(false);
    let dup_res = dup_rx
        .recv_timeout(Duration::from_secs(2))
        .unwrap()
        .unwrap();
    assert!(matches!(dup_res, WaitResult::Timeout { .. }));
    assert_eq!(svc.active_cancel_slots_len(), 0);

    // 4. Replacement with the exact same wire ID: old instance cannot cancel/remove replacement token.
    let rep_old_rx = svc
        .start_inbox_wait(work.clone(), "same-id".into(), 0, 5_000)
        .unwrap();
    wait_for_active(1);
    let work2 = svc
        .join_session(
            ProjectId::new("proj-a"),
            RunId::new(&run_id),
            work.session_id.clone(),
            true,
        )
        .unwrap();
    assert!(
        rep_old_rx
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .is_err()
    );
    assert_eq!(svc.active_cancel_slots_len(), 0);
    let rep_new_rx = svc
        .start_inbox_wait(work2.clone(), "same-id".into(), 0, 5_000)
        .unwrap();
    wait_for_active(1);
    // Late disconnect and late cancel from old instance leave work2 intact.
    svc.disconnect_instance(work.clone()).unwrap();
    assert!(!svc.cancel_wait(work, "same-id".into()).unwrap());
    assert_eq!(
        svc.inspect_run("proj-a".into(), run_id.clone())
            .unwrap()
            .active_waits,
        1
    );
    assert_eq!(svc.active_cancel_slots_len(), 1);
    assert!(svc.cancel_wait(work2.clone(), "same-id".into()).unwrap());
    let _ = rep_new_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    assert_eq!(svc.active_cancel_slots_len(), 0);

    // 5. Timeout and disconnect clear tokens without relying on shutdown.
    let to_rx = svc
        .start_inbox_wait(work2.clone(), "to-id".into(), 0, 50)
        .unwrap();
    wait_for_active(1);
    clock.advance_ms(60);
    let _ = svc.sweep_now();
    assert!(matches!(
        to_rx.recv_timeout(Duration::from_secs(2)).unwrap().unwrap(),
        WaitResult::Timeout { .. }
    ));
    assert_eq!(svc.active_cancel_slots_len(), 0);

    let dc_rx = svc
        .start_inbox_wait(work2.clone(), "dc-id".into(), 0, 5_000)
        .unwrap();
    wait_for_active(1);
    svc.disconnect_instance(work2).unwrap();
    assert!(dc_rx.recv_timeout(Duration::from_secs(2)).unwrap().is_err());
    assert_eq!(svc.active_cancel_slots_len(), 0);

    // 6. Repeated waits with distinct IDs leave zero slots (leader still has unacked offer_declined).
    let WaitResult::Event {
        event_id: le,
        delivery_seq: ls,
        ..
    } = svc
        .inbox_wait(lead.clone(), "distinct-1".into(), 0, 0)
        .unwrap()
    else {
        panic!("expected redelivered unacked leader event");
    };
    svc.event_ack(lead.clone(), "br6-lack".into(), le.to_string(), ls)
        .unwrap();
    let r2 = svc.inbox_wait(lead, "distinct-2".into(), ls, 0).unwrap();
    assert!(matches!(r2, WaitResult::Timeout { .. }));
    assert_eq!(svc.active_cancel_slots_len(), 0);
    let _ = svc.shutdown_bounded(Duration::from_secs(2));
}

#[test]
fn br7_batch_capacity_reservation_shared_leader_and_restart() {
    // Part 1: Exact recheck reproduction (8 batched assignments before worker polls).
    let clock = Arc::new(ManualClock::new(400_000));
    let cfg = ServiceConfig {
        offer_ttl_ms: 500,
        lease_ttl_ms: 1_000,
        busy_timeout_ms: 5_000,
        max_recipient_intents: 16,
        max_unacked_deliveries: 6,
        terminal_delivery_reserve: 3,
        ..ServiceConfig::default()
    };
    let svc = CoordinationService::open_live_in_memory(clock.clone(), cfg).unwrap();
    let run = svc
        .create_run(
            "cr".into(),
            OperatorRunSpec {
                project_id: "p".into(),
                goal: "B-R7 batch".into(),
                participants: vec!["lead".into(), "work".into()],
                leader: "lead".into(),
                edges: vec![("lead".into(), "work".into())],
            },
        )
        .unwrap();
    let wsid = run
        .participants
        .iter()
        .find(|p| p.0 == "work")
        .unwrap()
        .1
        .clone();
    let lead = svc
        .join_session(
            ProjectId::new("p"),
            run.run_id.clone(),
            run.leader_session_id,
            false,
        )
        .unwrap();
    let work = svc
        .join_session(ProjectId::new("p"), run.run_id.clone(), wsid.clone(), false)
        .unwrap();

    let mut tids = Vec::new();
    for i in 0..8 {
        tids.push(
            svc.task_create(
                lead.clone(),
                format!("bt-{i}"),
                1,
                format!("Batch {i}"),
                vec![],
                vec![],
                vec![],
            )
            .unwrap()["task_id"]
                .as_str()
                .unwrap()
                .to_owned(),
        );
    }
    let mut accepted = 0usize;
    let mut rejected = 0usize;
    for (i, tid) in tids.iter().enumerate() {
        match svc.task_assign(
            lead.clone(),
            format!("ba-{i}"),
            1,
            tid.clone(),
            1,
            wsid.as_str().to_owned(),
            None,
        ) {
            Ok(_) => accepted += 1,
            Err(e) => {
                assert_eq!(e.code, CoordErrorCode::Backpressure);
                rejected += 1;
            }
        }
    }
    assert_eq!(
        accepted, 3,
        "exactly 3 assignments admitted under max=6, reserve=3"
    );
    assert_eq!(rejected, 5);
    // Rejected task #4 stays untouched at queued rev 1.
    let untouched = svc.task_get(lead.clone(), tids[3].clone()).unwrap();
    assert_eq!(untouched["state"], "queued");
    assert_eq!(untouched["revision"], 1);

    // Poll and decline all 3 accepted tasks while leader stays offline (never ACKs).
    for i in 0..accepted {
        let WaitResult::Event {
            event_id,
            delivery_seq,
            offer_id,
            revision,
            task_id,
            ..
        } = svc
            .inbox_wait(work.clone(), format!("bw-{i}"), 0, 500)
            .unwrap()
        else {
            panic!("expected offer {i}");
        };
        svc.offer_decline(
            work.clone(),
            format!("bd-{i}"),
            event_id.to_string(),
            delivery_seq,
            task_id.as_str().to_owned(),
            offer_id.unwrap().to_string(),
            revision,
            None,
        )
        .unwrap();
    }
    let insp = svc
        .inspect_run("p".into(), run.run_id.as_str().to_owned())
        .unwrap();
    let leader_undelivered = insp
        .sessions
        .iter()
        .find(|s| s.role == batonloom::coordination::ParticipantRole::Leader)
        .unwrap()
        .undelivered_events;
    assert_eq!(leader_undelivered, 3);
    assert!(leader_undelivered <= 6);
    let _ = svc.shutdown_bounded(Duration::from_secs(2));

    // Part 2: Two workers sharing one leader, restart with outstanding obligations,
    // terminal/recovery transitions under pressure, then ACK frees capacity for retry.
    let dir = TempDir::new("br7-restart");
    let db = dir.path().join("live.db");
    let clock2 = Arc::new(ManualClock::new(500_000));
    let mk_cfg = || ServiceConfig {
        offer_ttl_ms: 500,
        lease_ttl_ms: 1_000,
        busy_timeout_ms: 5_000,
        max_recipient_intents: 16,
        max_unacked_deliveries: 6,
        terminal_delivery_reserve: 3,
        ..ServiceConfig::default()
    };
    let (run_id, lead_sid, w1_sid, w2_sid, t1, t2, t3, t4) = {
        let s = CoordinationService::open_live(&db, clock2.clone(), mk_cfg()).unwrap();
        let r = s
            .create_run(
                "cr2".into(),
                OperatorRunSpec {
                    project_id: "p2".into(),
                    goal: "Shared leader".into(),
                    participants: vec!["lead".into(), "w1".into(), "w2".into()],
                    leader: "lead".into(),
                    edges: vec![("lead".into(), "w1".into()), ("lead".into(), "w2".into())],
                },
            )
            .unwrap();
        let w1s = r
            .participants
            .iter()
            .find(|p| p.0 == "w1")
            .unwrap()
            .1
            .clone();
        let w2s = r
            .participants
            .iter()
            .find(|p| p.0 == "w2")
            .unwrap()
            .1
            .clone();
        let l = s
            .join_session(
                ProjectId::new("p2"),
                r.run_id.clone(),
                r.leader_session_id.clone(),
                false,
            )
            .unwrap();
        let w1 = s
            .join_session(ProjectId::new("p2"), r.run_id.clone(), w1s.clone(), false)
            .unwrap();
        let mut ts = Vec::new();
        for i in 0..4 {
            ts.push(
                s.task_create(
                    l.clone(),
                    format!("st-{i}"),
                    1,
                    format!("Shared {i}"),
                    vec![],
                    vec![],
                    vec![],
                )
                .unwrap()["task_id"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
            );
        }
        // Admit 2 to w1 and 1 to w2 (shared leader cap reached at 3).
        s.task_assign(
            l.clone(),
            "sa-0".into(),
            1,
            ts[0].clone(),
            1,
            w1s.as_str().to_owned(),
            None,
        )
        .unwrap();
        s.task_assign(
            l.clone(),
            "sa-1".into(),
            1,
            ts[1].clone(),
            1,
            w1s.as_str().to_owned(),
            None,
        )
        .unwrap();
        s.task_assign(
            l.clone(),
            "sa-2".into(),
            1,
            ts[2].clone(),
            1,
            w2s.as_str().to_owned(),
            None,
        )
        .unwrap();
        let bp = s
            .task_assign(
                l.clone(),
                "sa-3".into(),
                1,
                ts[3].clone(),
                1,
                w2s.as_str().to_owned(),
                None,
            )
            .unwrap_err();
        assert_eq!(bp.code, CoordErrorCode::Backpressure);

        // Claim task #1 on w1 -> leader gets 1 TaskClaimed (Running=1, active_intents=2).
        let WaitResult::Event {
            event_id,
            delivery_seq,
            offer_id,
            revision,
            ..
        } = s.inbox_wait(w1.clone(), "sw1".into(), 0, 500).unwrap()
        else {
            panic!("expected offer for t1");
        };
        s.task_claim(
            w1,
            "scl-0".into(),
            event_id.to_string(),
            delivery_seq,
            ts[0].clone(),
            offer_id.unwrap().to_string(),
            revision,
        )
        .unwrap();
        let _ = s.shutdown_bounded(Duration::from_secs(2));
        (
            r.run_id,
            r.leader_session_id,
            w1s,
            w2s,
            ts[0].clone(),
            ts[1].clone(),
            ts[2].clone(),
            ts[3].clone(),
        )
    };

    // Reopen: task #1 recovered -> Recovering (leader has 2 unacked: TaskClaimed + LeaseRecovered).
    let s2 = CoordinationService::open_live(&db, clock2.clone(), mk_cfg()).unwrap();
    let l2 = s2
        .join_session(ProjectId::new("p2"), run_id.clone(), lead_sid, false)
        .unwrap();
    let w1_2 = s2
        .join_session(ProjectId::new("p2"), run_id.clone(), w1_sid, false)
        .unwrap();
    let w2_2 = s2
        .join_session(ProjectId::new("p2"), run_id.clone(), w2_sid.clone(), false)
        .unwrap();
    assert_eq!(s2.task_get(l2.clone(), t1).unwrap()["state"], "recovering");

    // 4th assignment STILL rejected after restart (obligations reconciled without double counting).
    let bp_after = s2
        .task_assign(
            l2.clone(),
            "sa-3".into(),
            1,
            t4.clone(),
            1,
            w2_sid.as_str().to_owned(),
            None,
        )
        .unwrap_err();
    assert_eq!(bp_after.code, CoordErrorCode::Backpressure);

    // Drive t2 to claim + lease expiry, and t3 to offer expiry while leader NEVER ACKs!
    let WaitResult::Event {
        event_id: e2,
        delivery_seq: d2,
        offer_id: o2,
        revision: r2,
        ..
    } = s2.inbox_wait(w1_2.clone(), "sw1-2".into(), 0, 500).unwrap()
    else {
        panic!("expected offer for t2");
    };
    s2.task_claim(
        w1_2,
        "scl-1".into(),
        e2.to_string(),
        d2,
        t2.clone(),
        o2.unwrap().to_string(),
        r2,
    )
    .unwrap();
    let WaitResult::Event { .. } = s2.inbox_wait(w2_2, "sw2-1".into(), 0, 500).unwrap() else {
        panic!("expected offer for t3");
    };
    clock2.advance_ms(1_500);
    let _ = s2.sweep_now().unwrap();
    assert_eq!(s2.task_get(l2.clone(), t2).unwrap()["state"], "recovering");
    assert_eq!(s2.task_get(l2.clone(), t3).unwrap()["state"], "queued");

    let insp2 = s2
        .inspect_run("p2".into(), run_id.as_str().to_owned())
        .unwrap();
    let lead_undel = insp2
        .sessions
        .iter()
        .find(|s| s.role == batonloom::coordination::ParticipantRole::Leader)
        .unwrap()
        .undelivered_events;
    assert_eq!(
        lead_undel, 5,
        "TaskClaimed(t1)+LeaseRecovered(t1)+TaskClaimed(t2)+LeaseRecovered(t2)+OfferExpired(t3)"
    );
    assert!(lead_undel <= 6);

    // Leader ACKs all 5 deliveries -> capacity freed -> retry t4 with SAME request_id succeeds!
    for i in 0..5 {
        let WaitResult::Event {
            event_id,
            delivery_seq,
            ..
        } = s2
            .inbox_wait(l2.clone(), format!("la-{i}"), 0, 500)
            .unwrap()
        else {
            panic!("expected leader event {i}");
        };
        s2.event_ack(
            l2.clone(),
            format!("lack-{i}"),
            event_id.to_string(),
            delivery_seq,
        )
        .unwrap();
    }
    let insp_clear = s2
        .inspect_run("p2".into(), run_id.as_str().to_owned())
        .unwrap();
    assert_eq!(
        insp_clear
            .sessions
            .iter()
            .find(|s| s.role == batonloom::coordination::ParticipantRole::Leader)
            .unwrap()
            .undelivered_events,
        0
    );
    let admitted_retry = s2
        .task_assign(
            l2,
            "sa-3".into(),
            1,
            t4,
            1,
            w2_sid.as_str().to_owned(),
            None,
        )
        .unwrap();
    assert_eq!(admitted_retry["replayed"], false);
    assert_eq!(admitted_retry["state"], "queued");
    let _ = s2.shutdown_bounded(Duration::from_secs(2));
}

#[test]
fn br7_restart_before_claim_respects_delivery_bound_and_resumes_after_ack() {
    let mk_cfg = || ServiceConfig {
        offer_ttl_ms: 500,
        lease_ttl_ms: 1_000,
        busy_timeout_ms: 5_000,
        max_recipient_intents: 16,
        max_unacked_deliveries: 6,
        terminal_delivery_reserve: 3,
        ..ServiceConfig::default()
    };
    let undelivered = |svc: &CoordinationService,
                       proj: &str,
                       run: &str,
                       role: batonloom::coordination::ParticipantRole| {
        svc.inspect_run(proj.to_owned(), run.to_owned())
            .unwrap()
            .sessions
            .into_iter()
            .find(|s| s.role == role)
            .unwrap()
            .undelivered_events
    };

    // Subcase A: exact reproduction from P2-01B-recheck-2.md.
    let dir_a = TempDir::new("br7-rbc-a");
    let db_a = dir_a.path().join("live.db");
    let clock_a = Arc::new(ManualClock::new(600_000));
    let (run_a, lead_a_sid, work_a_sid, t1, t2, t3, old_o1) = {
        let svc = CoordinationService::open_live(&db_a, clock_a.clone(), mk_cfg()).unwrap();
        let run = svc
            .create_run(
                "cr-rbc-a".into(),
                OperatorRunSpec {
                    project_id: "pa".into(),
                    goal: "B-R7 restart before claim".into(),
                    participants: vec!["lead".into(), "work".into()],
                    leader: "lead".into(),
                    edges: vec![("lead".into(), "work".into())],
                },
            )
            .unwrap();
        let wsid = run
            .participants
            .iter()
            .find(|p| p.0 == "work")
            .unwrap()
            .1
            .clone();
        let lead = svc
            .join_session(
                ProjectId::new("pa"),
                run.run_id.clone(),
                run.leader_session_id.clone(),
                false,
            )
            .unwrap();
        let work = svc
            .join_session(
                ProjectId::new("pa"),
                run.run_id.clone(),
                wsid.clone(),
                false,
            )
            .unwrap();
        let mut tids = Vec::new();
        for i in 0..8 {
            tids.push(
                svc.task_create(
                    lead.clone(),
                    format!("rbc-t-{i}"),
                    1,
                    format!("Task {i}"),
                    vec![],
                    vec![],
                    vec![],
                )
                .unwrap()["task_id"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
            );
        }
        let mut accepted = 0usize;
        let mut rejected = 0usize;
        for (i, tid) in tids.iter().enumerate() {
            match svc.task_assign(
                lead.clone(),
                format!("rbc-a-{i}"),
                1,
                tid.clone(),
                1,
                wsid.as_str().to_owned(),
                None,
            ) {
                Ok(_) => accepted += 1,
                Err(e) => {
                    assert_eq!(e.code, CoordErrorCode::Backpressure);
                    rejected += 1;
                }
            }
        }
        assert_eq!(accepted, 3);
        assert_eq!(rejected, 5);
        let t4_state = svc.task_get(lead, tids[3].clone()).unwrap();
        assert_eq!(t4_state["state"], "queued");
        assert_eq!(t4_state["revision"], 1);

        // Call inbox_wait once, keep offer ID, neither ACK nor claim.
        let WaitResult::Event {
            offer_id, task_id, ..
        } = svc.inbox_wait(work, "rbc-w1".into(), 0, 500).unwrap()
        else {
            panic!("expected offer for t1");
        };
        assert_eq!(task_id.as_str(), tids[0]);
        let summary = svc.shutdown_bounded(Duration::from_secs(2));
        assert!(summary.writer_exited);
        (
            run.run_id,
            run.leader_session_id,
            wsid,
            tids[0].clone(),
            tids[1].clone(),
            tids[2].clone(),
            offer_id.unwrap(),
        )
    };

    let svc2 = CoordinationService::open_live(&db_a, clock_a.clone(), mk_cfg()).unwrap();
    let lead2 = svc2
        .join_session(ProjectId::new("pa"), run_a.clone(), lead_a_sid, false)
        .unwrap();
    let work2 = svc2
        .join_session(ProjectId::new("pa"), run_a.clone(), work_a_sid, false)
        .unwrap();
    let insp0 = svc2
        .inspect_run("pa".into(), run_a.as_str().to_owned())
        .unwrap();
    assert_eq!(insp0.pending_intents, 3);
    assert_eq!(insp0.offered_intents, 0);
    assert_eq!(
        undelivered(
            &svc2,
            "pa",
            run_a.as_str(),
            batonloom::coordination::ParticipantRole::Leader
        ),
        1
    );
    assert_eq!(
        undelivered(
            &svc2,
            "pa",
            run_a.as_str(),
            batonloom::coordination::ParticipantRole::Worker
        ),
        0
    );
    let t1_after = svc2.task_get(lead2.clone(), t1.clone()).unwrap();
    assert_eq!(t1_after["state"], "queued");
    assert_eq!(t1_after["revision"], 3);
    // Old offer invalidated on restart.
    assert!(
        svc2.task_claim(
            work2.clone(),
            "stale-o1".into(),
            "ev-old".into(),
            1,
            t1.clone(),
            old_o1.to_string(),
            2
        )
        .is_err()
    );

    // First claim and expiry: leader 1 -> 3 (<= 6), worker 0 (<= 6). FIFO preserves t1.
    let WaitResult::Event {
        event_id: e1,
        delivery_seq: s1,
        offer_id: o1,
        revision: r1,
        task_id: got1,
        ..
    } = svc2
        .inbox_wait(work2.clone(), "rbc-p1".into(), 0, 500)
        .unwrap()
    else {
        panic!("expected fresh offer for t1")
    };
    assert_eq!(got1.as_str(), t1);
    svc2.task_claim(
        work2.clone(),
        "rbc-cl1".into(),
        e1.to_string(),
        s1,
        t1,
        o1.unwrap().to_string(),
        r1,
    )
    .unwrap();
    clock_a.advance_ms(1_500);
    let _ = svc2.sweep_now().unwrap();
    let l_after_1 = undelivered(
        &svc2,
        "pa",
        run_a.as_str(),
        batonloom::coordination::ParticipantRole::Leader,
    );
    println!("AFTER_CLAIM_EXPIRY_1: leader_undelivered={l_after_1}");
    assert!(
        l_after_1 <= 6,
        "leader undelivered exceeded 6 after 1st claim+expiry: {l_after_1}"
    );
    assert_eq!(l_after_1, 3);
    assert_eq!(
        undelivered(
            &svc2,
            "pa",
            run_a.as_str(),
            batonloom::coordination::ParticipantRole::Worker
        ),
        0
    );

    // Second claim and expiry: leader 3 -> 5 (<= 6), worker 0 (<= 6). FIFO preserves t2.
    let WaitResult::Event {
        event_id: e2,
        delivery_seq: s2,
        offer_id: o2,
        revision: r2,
        task_id: got2,
        ..
    } = svc2
        .inbox_wait(work2.clone(), "rbc-p2".into(), 0, 500)
        .unwrap()
    else {
        panic!("expected fresh offer for t2")
    };
    assert_eq!(got2.as_str(), t2);
    svc2.task_claim(
        work2.clone(),
        "rbc-cl2".into(),
        e2.to_string(),
        s2,
        t2,
        o2.unwrap().to_string(),
        r2,
    )
    .unwrap();
    clock_a.advance_ms(1_500);
    let _ = svc2.sweep_now().unwrap();
    let l_after_2 = undelivered(
        &svc2,
        "pa",
        run_a.as_str(),
        batonloom::coordination::ParticipantRole::Leader,
    );
    println!("AFTER_CLAIM_EXPIRY_2: leader_undelivered={l_after_2}");
    assert!(
        l_after_2 <= 6,
        "leader undelivered exceeded 6 after 2nd claim+expiry: {l_after_2}"
    );
    assert_eq!(l_after_2, 5);
    assert_eq!(
        undelivered(
            &svc2,
            "pa",
            run_a.as_str(),
            batonloom::coordination::ParticipantRole::Worker
        ),
        0
    );

    // At leader_undelivered == 5, staging t3 (worst-case +2 = 7 > 6) must be deferred safely.
    let deferred = svc2
        .inbox_wait(work2.clone(), "rbc-p3-deferred".into(), 0, 0)
        .unwrap();
    println!("AT_LEADER_5_POLL_T3: {deferred:?}");
    assert!(
        matches!(deferred, WaitResult::Timeout { .. }),
        "t3 must stay pending when 5+2>6, got {deferred:?}"
    );
    let insp_def = svc2
        .inspect_run("pa".into(), run_a.as_str().to_owned())
        .unwrap();
    assert_eq!(insp_def.pending_intents, 1);
    assert_eq!(insp_def.offered_intents, 0);
    assert_eq!(
        undelivered(
            &svc2,
            "pa",
            run_a.as_str(),
            batonloom::coordination::ParticipantRole::Leader
        ),
        5
    );

    // Worker registers active wait; leader ACKs 1 event (5 -> 4); worker wakes with t3 without resubmission!
    let wait_t3 = svc2
        .start_inbox_wait(work2.clone(), "wait-t3".into(), 0, 5_000)
        .unwrap();
    let start_w = Instant::now();
    while svc2
        .inspect_run("pa".into(), run_a.as_str().to_owned())
        .unwrap()
        .active_waits
        != 1
    {
        assert!(start_w.elapsed() < Duration::from_secs(2));
        std::thread::sleep(Duration::from_millis(5));
    }
    let WaitResult::Event {
        event_id: le1,
        delivery_seq: ls1,
        ..
    } = svc2
        .inbox_wait(lead2.clone(), "rbc-l1".into(), 0, 500)
        .unwrap()
    else {
        panic!("expected leader event")
    };
    svc2.event_ack(lead2.clone(), "rbc-lack1".into(), le1.to_string(), ls1)
        .unwrap();

    let WaitResult::Event {
        event_id: e3,
        delivery_seq: s3,
        offer_id: o3,
        revision: r3,
        task_id: got3,
        ..
    } = wait_t3
        .recv_timeout(Duration::from_secs(2))
        .unwrap()
        .unwrap()
    else {
        panic!("expected worker wait-t3 to wake with fresh offer after leader ACK")
    };
    assert_eq!(got3.as_str(), t3);
    assert_eq!(svc2.active_cancel_slots_len(), 0);

    svc2.task_claim(
        work2,
        "rbc-cl3".into(),
        e3.to_string(),
        s3,
        t3.clone(),
        o3.unwrap().to_string(),
        r3,
    )
    .unwrap();
    clock_a.advance_ms(1_500);
    let _ = svc2.sweep_now().unwrap();
    assert_eq!(svc2.task_get(lead2, t3).unwrap()["state"], "recovering");
    let l_after_3 = undelivered(
        &svc2,
        "pa",
        run_a.as_str(),
        batonloom::coordination::ParticipantRole::Leader,
    );
    println!("AFTER_ACK_AND_CLAIM_EXPIRY_3: leader_undelivered={l_after_3}");
    assert_eq!(l_after_3, 6);
    assert!(l_after_3 <= 6);
    assert_eq!(
        undelivered(
            &svc2,
            "pa",
            run_a.as_str(),
            batonloom::coordination::ParticipantRole::Worker
        ),
        0
    );
    let _ = svc2.shutdown_bounded(Duration::from_secs(2));

    // Subcase B: second restart after fresh offer, idle reopen (zero duplicate event),
    // and running-task terminal protection.
    let dir_b = TempDir::new("br7-rbc-b");
    let db_b = dir_b.path().join("live.db");
    let clock_b = Arc::new(ManualClock::new(700_000));
    let (run_b, lead_b_sid, work_b_sid, u1, u2, u3) = {
        let s = CoordinationService::open_live(&db_b, clock_b.clone(), mk_cfg()).unwrap();
        let r = s
            .create_run(
                "cr-rbc-b".into(),
                OperatorRunSpec {
                    project_id: "pb".into(),
                    goal: "Multi-restart and running protection".into(),
                    participants: vec!["lead".into(), "work".into()],
                    leader: "lead".into(),
                    edges: vec![("lead".into(), "work".into())],
                },
            )
            .unwrap();
        let wsid = r
            .participants
            .iter()
            .find(|p| p.0 == "work")
            .unwrap()
            .1
            .clone();
        let l = s
            .join_session(
                ProjectId::new("pb"),
                r.run_id.clone(),
                r.leader_session_id.clone(),
                false,
            )
            .unwrap();
        let w = s
            .join_session(ProjectId::new("pb"), r.run_id.clone(), wsid.clone(), false)
            .unwrap();
        let mut us = Vec::new();
        for i in 0..3 {
            let tid = s
                .task_create(
                    l.clone(),
                    format!("u-{i}"),
                    1,
                    format!("U{i}"),
                    vec![],
                    vec![],
                    vec![],
                )
                .unwrap()["task_id"]
                .as_str()
                .unwrap()
                .to_owned();
            s.task_assign(
                l.clone(),
                format!("ua-{i}"),
                1,
                tid.clone(),
                1,
                wsid.as_str().to_owned(),
                None,
            )
            .unwrap();
            us.push(tid);
        }
        // Offer #1 for u1.
        let WaitResult::Event { task_id, .. } = s.inbox_wait(w, "uw1".into(), 0, 500).unwrap()
        else {
            panic!()
        };
        assert_eq!(task_id.as_str(), us[0]);
        assert!(s.shutdown_bounded(Duration::from_secs(2)).writer_exited);
        (
            r.run_id,
            r.leader_session_id,
            wsid,
            us[0].clone(),
            us[1].clone(),
            us[2].clone(),
        )
    };

    // Restart #1 -> offer #2 for u1.
    {
        let s = CoordinationService::open_live(&db_b, clock_b.clone(), mk_cfg()).unwrap();
        assert_eq!(
            undelivered(
                &s,
                "pb",
                run_b.as_str(),
                batonloom::coordination::ParticipantRole::Leader
            ),
            1
        );
        let w = s
            .join_session(
                ProjectId::new("pb"),
                run_b.clone(),
                work_b_sid.clone(),
                false,
            )
            .unwrap();
        let WaitResult::Event { task_id, .. } = s.inbox_wait(w, "uw2".into(), 0, 500).unwrap()
        else {
            panic!()
        };
        assert_eq!(task_id.as_str(), u1);
        assert!(s.shutdown_bounded(Duration::from_secs(2)).writer_exited);
    }

    // Restart #2 -> leader has 2 OfferExpired deliveries, u1 is queued rev 5.
    {
        let s = CoordinationService::open_live(&db_b, clock_b.clone(), mk_cfg()).unwrap();
        assert_eq!(
            undelivered(
                &s,
                "pb",
                run_b.as_str(),
                batonloom::coordination::ParticipantRole::Leader
            ),
            2
        );
        let l = s
            .join_session(
                ProjectId::new("pb"),
                run_b.clone(),
                lead_b_sid.clone(),
                false,
            )
            .unwrap();
        let u1_info = s.task_get(l, u1.clone()).unwrap();
        assert_eq!(u1_info["state"], "queued");
        assert_eq!(u1_info["revision"], 5);
        assert!(s.shutdown_bounded(Duration::from_secs(2)).writer_exited);
    }

    // Restart #3 without intervening work -> NO duplicate recovery event.
    let sf = CoordinationService::open_live(&db_b, clock_b.clone(), mk_cfg()).unwrap();
    let insp_idle = sf
        .inspect_run("pb".into(), run_b.as_str().to_owned())
        .unwrap();
    assert_eq!(insp_idle.pending_intents, 3);
    assert_eq!(
        undelivered(
            &sf,
            "pb",
            run_b.as_str(),
            batonloom::coordination::ParticipantRole::Leader
        ),
        2
    );
    let lf = sf
        .join_session(ProjectId::new("pb"), run_b.clone(), lead_b_sid, false)
        .unwrap();
    let wf = sf
        .join_session(ProjectId::new("pb"), run_b.clone(), work_b_sid, false)
        .unwrap();

    // Claim u1 and u2 (both Running -> leader 4 + 2 running == 6 == max_d).
    let WaitResult::Event {
        event_id: ue1,
        delivery_seq: us1,
        offer_id: uo1,
        revision: ur1,
        task_id: ug1,
        ..
    } = sf.inbox_wait(wf.clone(), "u-c1".into(), 0, 500).unwrap()
    else {
        panic!()
    };
    assert_eq!(ug1.as_str(), u1);
    sf.task_claim(
        wf.clone(),
        "ucl-1".into(),
        ue1.to_string(),
        us1,
        u1.clone(),
        uo1.unwrap().to_string(),
        ur1,
    )
    .unwrap();
    let WaitResult::Event {
        event_id: ue2,
        delivery_seq: us2,
        offer_id: uo2,
        revision: ur2,
        task_id: ug2,
        ..
    } = sf.inbox_wait(wf.clone(), "u-c2".into(), 0, 500).unwrap()
    else {
        panic!()
    };
    assert_eq!(ug2.as_str(), u2);
    sf.task_claim(
        wf.clone(),
        "ucl-2".into(),
        ue2.to_string(),
        us2,
        u2.clone(),
        uo2.unwrap().to_string(),
        ur2,
    )
    .unwrap();
    assert_eq!(
        undelivered(
            &sf,
            "pb",
            run_b.as_str(),
            batonloom::coordination::ParticipantRole::Leader
        ),
        4
    );

    // u3 cannot stage while u1 and u2 are Running (4 + 2 + 2 = 8 > 6).
    let u3_def = sf.inbox_wait(wf.clone(), "u-def".into(), 0, 0).unwrap();
    assert!(matches!(u3_def, WaitResult::Timeout { .. }));

    // Both running tasks reach Recovering cleanly within max_d=6.
    clock_b.advance_ms(1_500);
    let _ = sf.sweep_now().unwrap();
    assert_eq!(sf.task_get(lf.clone(), u1).unwrap()["state"], "recovering");
    assert_eq!(sf.task_get(lf.clone(), u2).unwrap()["state"], "recovering");
    assert_eq!(
        undelivered(
            &sf,
            "pb",
            run_b.as_str(),
            batonloom::coordination::ParticipantRole::Leader
        ),
        6
    );

    // Leader ACKs 2 events (6 -> 4), then u3 stages, claims, and expires cleanly within bound 6!
    for i in 0..2 {
        let WaitResult::Event {
            event_id,
            delivery_seq,
            ..
        } = sf
            .inbox_wait(lf.clone(), format!("ul-{i}"), 0, 500)
            .unwrap()
        else {
            panic!()
        };
        sf.event_ack(
            lf.clone(),
            format!("ulack-{i}"),
            event_id.to_string(),
            delivery_seq,
        )
        .unwrap();
    }
    assert_eq!(
        undelivered(
            &sf,
            "pb",
            run_b.as_str(),
            batonloom::coordination::ParticipantRole::Leader
        ),
        4
    );
    let WaitResult::Event {
        event_id: ue3,
        delivery_seq: us3,
        offer_id: uo3,
        revision: ur3,
        task_id: ug3,
        ..
    } = sf.inbox_wait(wf.clone(), "u-c3".into(), 0, 500).unwrap()
    else {
        panic!("u3 should stage after 2 leader ACKs")
    };
    assert_eq!(ug3.as_str(), u3);
    sf.task_claim(
        wf,
        "ucl-3".into(),
        ue3.to_string(),
        us3,
        u3.clone(),
        uo3.unwrap().to_string(),
        ur3,
    )
    .unwrap();
    clock_b.advance_ms(1_500);
    let _ = sf.sweep_now().unwrap();
    assert_eq!(sf.task_get(lf, u3).unwrap()["state"], "recovering");
    assert_eq!(
        undelivered(
            &sf,
            "pb",
            run_b.as_str(),
            batonloom::coordination::ParticipantRole::Leader
        ),
        6
    );
    assert_eq!(
        undelivered(
            &sf,
            "pb",
            run_b.as_str(),
            batonloom::coordination::ParticipantRole::Worker
        ),
        0
    );
    let _ = sf.shutdown_bounded(Duration::from_secs(2));
}

struct Br8Offer {
    event_id: String,
    delivery_seq: u64,
    task_id: String,
    offer_id: String,
    revision: u64,
}

struct Br8Setup {
    _dir: TempDir,
    clock: Arc<ManualClock>,
    svc: CoordinationService,
    run_id: RunId,
    lead: CallerContext,
    w1: CallerContext,
    w2: CallerContext,
    w3: CallerContext,
    w3_sid: SessionId,
    t1: String,
    t2: String,
    t3: String,
    t4: String,
    offer1: Br8Offer,
    offer2: Br8Offer,
    w3_rx: std::sync::mpsc::Receiver<Result<WaitResult, batonloom::coordination::CoordError>>,
    w3_thread: std::thread::JoinHandle<()>,
}

fn br8_assert_all_queues_le_6(svc: &CoordinationService, proj: &str, run_id: &RunId, step: &str) {
    let insp = svc
        .inspect_run(proj.to_owned(), run_id.as_str().to_owned())
        .expect("inspect_run succeeds");
    for s in insp.sessions {
        assert!(
            s.undelivered_events <= 6,
            "step {step}: session {} ({:?}) has {} undelivered events (> 6)",
            s.session_id,
            s.role,
            s.undelivered_events
        );
    }
}

fn setup_br8_blocked_w3(label: &str) -> Br8Setup {
    let mk_cfg = || ServiceConfig {
        offer_ttl_ms: 500,
        lease_ttl_ms: 1_000,
        busy_timeout_ms: 5_000,
        max_recipient_intents: 16,
        max_unacked_deliveries: 6,
        terminal_delivery_reserve: 3,
        ..ServiceConfig::default()
    };
    let dir = TempDir::new(label);
    let db = dir.path().join("live.db");
    let clock = Arc::new(ManualClock::new(400_000));
    let proj = "p-br8";

    let (run_id, lead_sid, w1_sid, w2_sid, w3_sid, t1, t2, t3, t4) = {
        let svc = CoordinationService::open_live(&db, clock.clone(), mk_cfg()).unwrap();
        let run = svc
            .create_run(
                format!("cr-{label}"),
                OperatorRunSpec {
                    project_id: proj.into(),
                    goal: "B-R8 repro".into(),
                    participants: vec!["lead".into(), "w1".into(), "w2".into(), "w3".into()],
                    leader: "lead".into(),
                    edges: vec![
                        ("lead".into(), "w1".into()),
                        ("lead".into(), "w2".into()),
                        ("lead".into(), "w3".into()),
                    ],
                },
            )
            .unwrap();
        let sid_of = |name: &str| {
            run.participants
                .iter()
                .find(|p| p.0 == name)
                .unwrap()
                .1
                .clone()
        };
        let w1_sid = sid_of("w1");
        let w2_sid = sid_of("w2");
        let w3_sid = sid_of("w3");

        let lead = svc
            .join_session(
                ProjectId::new(proj),
                run.run_id.clone(),
                run.leader_session_id.clone(),
                false,
            )
            .unwrap();
        let w1 = svc
            .join_session(
                ProjectId::new(proj),
                run.run_id.clone(),
                w1_sid.clone(),
                false,
            )
            .unwrap();
        let mut tids = Vec::new();
        for i in 1..=4 {
            let tid = svc
                .task_create(
                    lead.clone(),
                    format!("br8-t{i}"),
                    1,
                    format!("Task {i}"),
                    vec![],
                    vec![],
                    vec![],
                )
                .unwrap()["task_id"]
                .as_str()
                .unwrap()
                .to_owned();
            tids.push(tid);
        }
        for (i, (tid, target)) in [
            (&tids[0], &w1_sid),
            (&tids[1], &w2_sid),
            (&tids[2], &w3_sid),
        ]
        .into_iter()
        .enumerate()
        {
            svc.task_assign(
                lead.clone(),
                format!("br8-a{}", i + 1),
                1,
                tid.clone(),
                1,
                target.as_str().to_owned(),
                None,
            )
            .unwrap();
        }
        // w1 polls offer without ACK or claim.
        let WaitResult::Event { task_id, .. } =
            svc.inbox_wait(w1, "br8-pre-w1".into(), 0, 500).unwrap()
        else {
            panic!("expected pre-restart offer for t1");
        };
        assert_eq!(task_id.as_str(), tids[0]);
        br8_assert_all_queues_le_6(&svc, proj, &run.run_id, "pre-restart");

        let summary = svc.shutdown_bounded(Duration::from_secs(2));
        assert!(summary.writer_exited);
        (
            run.run_id,
            run.leader_session_id,
            w1_sid,
            w2_sid,
            w3_sid,
            tids[0].clone(),
            tids[1].clone(),
            tids[2].clone(),
            tids[3].clone(),
        )
    };

    let svc = CoordinationService::open_live(&db, clock.clone(), mk_cfg()).unwrap();
    let lead = svc
        .join_session(ProjectId::new(proj), run_id.clone(), lead_sid, false)
        .unwrap();
    let w1 = svc
        .join_session(ProjectId::new(proj), run_id.clone(), w1_sid, false)
        .unwrap();
    let w2 = svc
        .join_session(ProjectId::new(proj), run_id.clone(), w2_sid, false)
        .unwrap();
    let w3 = svc
        .join_session(ProjectId::new(proj), run_id.clone(), w3_sid.clone(), false)
        .unwrap();

    let insp = svc
        .inspect_run(proj.to_owned(), run_id.as_str().to_owned())
        .unwrap();
    let leader_undelivered = insp
        .sessions
        .iter()
        .find(|s| s.role == batonloom::coordination::ParticipantRole::Leader)
        .unwrap()
        .undelivered_events;
    assert_eq!(
        leader_undelivered, 1,
        "expected 1 leader event after restart"
    );
    br8_assert_all_queues_le_6(&svc, proj, &run_id, "post-restart");

    let poll_offer = |w: &CallerContext, wire: &str, expected_tid: &str| {
        let WaitResult::Event {
            event_id,
            delivery_seq,
            task_id,
            offer_id,
            revision,
            ..
        } = svc.inbox_wait(w.clone(), wire.to_owned(), 0, 500).unwrap()
        else {
            panic!("expected offer for {expected_tid}");
        };
        assert_eq!(task_id.as_str(), expected_tid);
        Br8Offer {
            event_id: event_id.to_string(),
            delivery_seq,
            task_id: task_id.to_string(),
            offer_id: offer_id.unwrap().to_string(),
            revision,
        }
    };
    let offer1 = poll_offer(&w1, "br8-w1-offer", &t1);
    let offer2 = poll_offer(&w2, "br8-w2-offer", &t2);
    br8_assert_all_queues_le_6(&svc, proj, &run_id, "after-w1-w2-offers");

    // 1 + 2 * 3 = 7 > 6, so w3 cannot receive t3 yet.
    assert!(matches!(
        svc.inbox_wait(w3.clone(), "br8-w3-poll0".into(), 0, 0)
            .unwrap(),
        WaitResult::Timeout { .. }
    ));
    br8_assert_all_queues_le_6(&svc, proj, &run_id, "after-w3-timeout0");

    let (w3_tx, w3_rx) = std::sync::mpsc::channel();
    let svc_bg = svc.clone();
    let w3_bg = w3.clone();
    let w3_thread = std::thread::spawn(move || {
        let res = svc_bg.inbox_wait(w3_bg, "br8-w3-wait".into(), 0, 5_000);
        let _ = w3_tx.send(res);
    });

    let deadline = Instant::now() + Duration::from_secs(2);
    while svc.queue_stats().active_waits < 1 {
        assert!(
            Instant::now() < deadline,
            "w3 wait did not register in time"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(svc.queue_stats().active_waits, 1);
    assert_eq!(svc.active_cancel_slots_len(), 1);
    br8_assert_all_queues_le_6(&svc, proj, &run_id, "w3-waiting");

    Br8Setup {
        _dir: dir,
        clock,
        svc,
        run_id,
        lead,
        w1,
        w2,
        w3,
        w3_sid,
        t1,
        t2,
        t3,
        t4,
        offer1,
        offer2,
        w3_rx,
        w3_thread,
    }
}

fn br8_recv_w3_or_shutdown(s: Br8Setup, context: &str) -> WaitResult {
    match s.w3_rx.recv_timeout(Duration::from_secs(2)) {
        Ok(res) => {
            s.w3_thread.join().unwrap();
            let val = res.expect("w3 wait should return Ok");
            assert_eq!(
                s.svc.queue_stats().active_waits,
                0,
                "{context}: active_waits"
            );
            assert_eq!(
                s.svc.active_cancel_slots_len(),
                0,
                "{context}: active_cancel_slots_len"
            );
            assert!(
                !s.svc
                    .cancel_wait(s.w3.clone(), "br8-w3-wait".into())
                    .unwrap(),
                "{context}: late cancel_wait must return false"
            );
            br8_assert_all_queues_le_6(&s.svc, "p-br8", &s.run_id, context);
            let _ = s.svc.shutdown_bounded(Duration::from_secs(2));
            val
        }
        Err(_) => {
            let _ = s.svc.cancel_wait(s.w3.clone(), "br8-w3-wait".into());
            let _ = s.w3_thread.join();
            let _ = s.svc.shutdown_bounded(Duration::from_secs(2));
            panic!("{context}: w3 remained waiting and was not woken");
        }
    }
}

#[test]
fn br8_a_decline_wakes_waiting_worker_without_leader_ack() {
    let s = setup_br8_blocked_w3("br8-a-decline");
    s.svc
        .offer_decline(
            s.w1.clone(),
            "br8-d1".into(),
            s.offer1.event_id.clone(),
            s.offer1.delivery_seq,
            s.offer1.task_id.clone(),
            s.offer1.offer_id.clone(),
            s.offer1.revision,
            Some("busy".into()),
        )
        .unwrap();
    br8_assert_all_queues_le_6(&s.svc, "p-br8", &s.run_id, "after-d1");
    s.svc
        .offer_decline(
            s.w2.clone(),
            "br8-d2".into(),
            s.offer2.event_id.clone(),
            s.offer2.delivery_seq,
            s.offer2.task_id.clone(),
            s.offer2.offer_id.clone(),
            s.offer2.revision,
            Some("busy".into()),
        )
        .unwrap();
    br8_assert_all_queues_le_6(&s.svc, "p-br8", &s.run_id, "after-d2");

    let t3 = s.t3.clone();
    let res = br8_recv_w3_or_shutdown(s, "decline");
    let WaitResult::Event {
        event_type,
        task_id,
        offer_id,
        ..
    } = res
    else {
        panic!("expected TaskOffer event for t3 after declines");
    };
    assert_eq!(
        event_type,
        batonloom::coordination::DeliveryEventKind::TaskOffer
    );
    assert_eq!(task_id.as_str(), t3);
    assert!(offer_id.is_some());
}

#[test]
fn br8_a_cancel_wakes_waiting_worker_without_leader_ack() {
    let s = setup_br8_blocked_w3("br8-a-cancel");
    s.svc
        .task_cancel(
            s.lead.clone(),
            "br8-c1".into(),
            1,
            s.t1.clone(),
            s.offer1.revision,
            "drop t1".into(),
        )
        .unwrap();
    br8_assert_all_queues_le_6(&s.svc, "p-br8", &s.run_id, "after-c1");
    s.svc
        .task_cancel(
            s.lead.clone(),
            "br8-c2".into(),
            1,
            s.t2.clone(),
            s.offer2.revision,
            "drop t2".into(),
        )
        .unwrap();
    br8_assert_all_queues_le_6(&s.svc, "p-br8", &s.run_id, "after-c2");

    let t3 = s.t3.clone();
    let res = br8_recv_w3_or_shutdown(s, "cancel");
    let WaitResult::Event {
        event_type,
        task_id,
        offer_id,
        ..
    } = res
    else {
        panic!("expected TaskOffer event for t3 after cancels");
    };
    assert_eq!(
        event_type,
        batonloom::coordination::DeliveryEventKind::TaskOffer
    );
    assert_eq!(task_id.as_str(), t3);
    assert!(offer_id.is_some());
}

#[test]
fn br8_a_expiry_wakes_waiting_worker_without_leader_ack() {
    let s = setup_br8_blocked_w3("br8-a-expiry");
    s.clock.advance_ms(600);
    let _ = s.svc.sweep_now().unwrap();
    br8_assert_all_queues_le_6(&s.svc, "p-br8", &s.run_id, "after-expiry");

    let t3 = s.t3.clone();
    let res = br8_recv_w3_or_shutdown(s, "expiry");
    let WaitResult::Event {
        event_type,
        task_id,
        offer_id,
        ..
    } = res
    else {
        panic!("expected TaskOffer event for t3 after expiry");
    };
    assert_eq!(
        event_type,
        batonloom::coordination::DeliveryEventKind::TaskOffer
    );
    assert_eq!(task_id.as_str(), t3);
    assert!(offer_id.is_some());
}

#[test]
fn br8_b_cancel_then_assign_preserves_fifo_order() {
    let s = setup_br8_blocked_w3("br8-b-fifo");
    s.svc
        .task_cancel(
            s.lead.clone(),
            "br8-bf-c1".into(),
            1,
            s.t1.clone(),
            s.offer1.revision,
            "drop t1".into(),
        )
        .unwrap();
    br8_assert_all_queues_le_6(&s.svc, "p-br8", &s.run_id, "after-c1");
    s.svc
        .task_cancel(
            s.lead.clone(),
            "br8-bf-c2".into(),
            1,
            s.t2.clone(),
            s.offer2.revision,
            "drop t2".into(),
        )
        .unwrap();
    br8_assert_all_queues_le_6(&s.svc, "p-br8", &s.run_id, "after-c2");

    let assign_resp = s
        .svc
        .task_assign(
            s.lead.clone(),
            "br8-bf-a4".into(),
            1,
            s.t4.clone(),
            1,
            s.w3_sid.as_str().to_owned(),
            None,
        )
        .unwrap();
    br8_assert_all_queues_le_6(&s.svc, "p-br8", &s.run_id, "after-a4");
    let assign_replay = s
        .svc
        .task_assign(
            s.lead.clone(),
            "br8-bf-a4".into(),
            1,
            s.t4.clone(),
            1,
            s.w3_sid.as_str().to_owned(),
            None,
        )
        .unwrap();

    let first = s
        .w3_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("w3 should receive an offer")
        .expect("w3 wait should return Ok");
    s.w3_thread.join().unwrap();
    let WaitResult::Event {
        event_id: e3,
        delivery_seq: ds3,
        event_type,
        task_id,
        offer_id: o3,
        revision: r3,
        ..
    } = first
    else {
        panic!("expected TaskOffer event");
    };
    assert_eq!(
        event_type,
        batonloom::coordination::DeliveryEventKind::TaskOffer
    );
    assert_eq!(
        task_id.as_str(),
        s.t3,
        "FIFO violation: t3 must be offered before t4"
    );
    assert_eq!(assign_resp["state"], "queued");
    assert_eq!(assign_resp["delivery_status"], "waiting_for_client");
    assert_eq!(assign_resp["revision"], 1);
    assert_eq!(assign_replay["state"], "queued");
    assert_eq!(assign_replay["delivery_status"], "waiting_for_client");
    assert_eq!(assign_replay["revision"], 1);
    assert_eq!(assign_replay["replayed"], true);
    assert_eq!(s.svc.queue_stats().active_waits, 0);
    assert_eq!(s.svc.active_cancel_slots_len(), 0);
    assert!(
        !s.svc
            .cancel_wait(s.w3.clone(), "br8-w3-wait".into())
            .unwrap()
    );

    s.svc
        .offer_decline(
            s.w3.clone(),
            "br8-bf-d3".into(),
            e3.to_string(),
            ds3,
            s.t3.clone(),
            o3.unwrap().to_string(),
            r3,
            Some("next".into()),
        )
        .unwrap();
    br8_assert_all_queues_le_6(&s.svc, "p-br8", &s.run_id, "after-d3");
    let second = s
        .svc
        .inbox_wait(s.w3.clone(), "br8-bf-w4".into(), 0, 500)
        .unwrap();
    let WaitResult::Event {
        task_id: t_second, ..
    } = second
    else {
        panic!("expected TaskOffer for t4 after declining t3");
    };
    assert_eq!(t_second.as_str(), s.t4);
    br8_assert_all_queues_le_6(&s.svc, "p-br8", &s.run_id, "after-t4");
    let _ = s.svc.shutdown_bounded(Duration::from_secs(2));
}
#[test]
fn br8_ab_secondary_dispatch_commit_failure_preserves_primary_and_fifo() {
    // Subcase 1: cancel succeeds while secondary dispatch commit fails;
    // t3 stays Pending and a subsequent assign(t4 -> w3) must still offer t3 first.
    {
        let s = setup_br8_blocked_w3("br8-secfail-cancel");

        s.svc.set_abort_nth_commit(2);
        let c1 = s
            .svc
            .task_cancel(
                s.lead.clone(),
                "br8-sf-c1".into(),
                1,
                s.t1.clone(),
                s.offer1.revision,
                "drop t1".into(),
            )
            .expect("primary cancel t1 must succeed even when secondary commit aborts");
        assert_eq!(c1["state"], "cancelled");
        assert_eq!(
            s.svc.task_get(s.lead.clone(), s.t3.clone()).unwrap()["state"],
            "queued"
        );
        assert_eq!(s.svc.queue_stats().active_waits, 1);
        assert_eq!(s.svc.active_cancel_slots_len(), 1);
        assert!(s.w3_rx.try_recv().is_err());
        br8_assert_all_queues_le_6(&s.svc, "p-br8", &s.run_id, "sf-after-c1");

        s.svc.set_abort_nth_commit(2);
        let c2 = s
            .svc
            .task_cancel(
                s.lead.clone(),
                "br8-sf-c2".into(),
                1,
                s.t2.clone(),
                s.offer2.revision,
                "drop t2".into(),
            )
            .expect("primary cancel t2 must succeed even when secondary commit aborts");
        assert_eq!(c2["state"], "cancelled");
        assert_eq!(
            s.svc.task_get(s.lead.clone(), s.t3.clone()).unwrap()["state"],
            "queued"
        );
        assert_eq!(s.svc.queue_stats().active_waits, 1);
        assert_eq!(s.svc.active_cancel_slots_len(), 1);
        assert!(s.w3_rx.try_recv().is_err());
        br8_assert_all_queues_le_6(&s.svc, "p-br8", &s.run_id, "sf-after-c2");

        let assign_resp = s
            .svc
            .task_assign(
                s.lead.clone(),
                "br8-sf-a4".into(),
                1,
                s.t4.clone(),
                1,
                s.w3_sid.as_str().to_owned(),
                None,
            )
            .unwrap();
        assert_eq!(assign_resp["state"], "queued");
        assert_eq!(assign_resp["delivery_status"], "waiting_for_client");
        assert_eq!(assign_resp["revision"], 1);
        assert_eq!(assign_resp["replayed"], false);
        br8_assert_all_queues_le_6(&s.svc, "p-br8", &s.run_id, "sf-after-a4");

        let assign_replay = s
            .svc
            .task_assign(
                s.lead.clone(),
                "br8-sf-a4".into(),
                1,
                s.t4.clone(),
                1,
                s.w3_sid.as_str().to_owned(),
                None,
            )
            .unwrap();
        assert_eq!(assign_replay["state"], "queued");
        assert_eq!(assign_replay["delivery_status"], "waiting_for_client");
        assert_eq!(assign_replay["revision"], 1);
        assert_eq!(assign_replay["replayed"], true);

        let first = s
            .w3_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("w3 should receive oldest intent t3")
            .expect("w3 wait should succeed");
        s.w3_thread.join().unwrap();
        let WaitResult::Event {
            event_id: e3,
            delivery_seq: ds3,
            event_type,
            task_id,
            offer_id: o3,
            revision: r3,
            ..
        } = first
        else {
            panic!("expected TaskOffer event for t3");
        };
        assert_eq!(
            event_type,
            batonloom::coordination::DeliveryEventKind::TaskOffer
        );
        assert_eq!(
            task_id.as_str(),
            s.t3,
            "t4 must not overtake older pending t3"
        );
        assert_eq!(
            s.svc.task_get(s.lead.clone(), s.t4.clone()).unwrap()["state"],
            "queued"
        );
        assert_eq!(
            s.svc.task_get(s.lead.clone(), s.t4.clone()).unwrap()["revision"],
            1
        );
        assert_eq!(s.svc.queue_stats().active_waits, 0);
        assert_eq!(s.svc.active_cancel_slots_len(), 0);
        assert!(
            !s.svc
                .cancel_wait(s.w3.clone(), "br8-w3-wait".into())
                .unwrap()
        );

        s.svc
            .offer_decline(
                s.w3.clone(),
                "br8-sf-d3".into(),
                e3.to_string(),
                ds3,
                s.t3.clone(),
                o3.unwrap().to_string(),
                r3,
                Some("next".into()),
            )
            .unwrap();
        br8_assert_all_queues_le_6(&s.svc, "p-br8", &s.run_id, "sf-after-d3");
        let second = s
            .svc
            .inbox_wait(s.w3.clone(), "br8-sf-w4".into(), 0, 500)
            .unwrap();
        let WaitResult::Event {
            task_id: t_second, ..
        } = second
        else {
            panic!("expected TaskOffer for t4 after declining t3");
        };
        assert_eq!(t_second.as_str(), s.t4);
        br8_assert_all_queues_le_6(&s.svc, "p-br8", &s.run_id, "sf-after-t4");
        let _ = s.svc.shutdown_bounded(Duration::from_secs(2));
    }

    // Subcase 2: decline succeeds while secondary dispatch commit fails;
    // next decline wakes w3 with t3 cleanly.
    {
        let s = setup_br8_blocked_w3("br8-secfail-decline");
        s.svc.set_abort_nth_commit(2);
        let d1 = s
            .svc
            .offer_decline(
                s.w1.clone(),
                "br8-sfd-1".into(),
                s.offer1.event_id.clone(),
                s.offer1.delivery_seq,
                s.offer1.task_id.clone(),
                s.offer1.offer_id.clone(),
                s.offer1.revision,
                Some("busy".into()),
            )
            .expect("primary decline t1 must succeed even when secondary commit aborts");
        assert_eq!(d1["state"], "queued");
        assert_eq!(
            s.svc.task_get(s.lead.clone(), s.t3.clone()).unwrap()["state"],
            "queued"
        );
        assert_eq!(s.svc.queue_stats().active_waits, 1);
        assert_eq!(s.svc.active_cancel_slots_len(), 1);
        assert!(s.w3_rx.try_recv().is_err());
        br8_assert_all_queues_le_6(&s.svc, "p-br8", &s.run_id, "sfd-after-d1");

        let d2 = s
            .svc
            .offer_decline(
                s.w2.clone(),
                "br8-sfd-2".into(),
                s.offer2.event_id.clone(),
                s.offer2.delivery_seq,
                s.offer2.task_id.clone(),
                s.offer2.offer_id.clone(),
                s.offer2.revision,
                Some("busy".into()),
            )
            .unwrap();
        assert_eq!(d2["state"], "queued");
        let t3 = s.t3.clone();
        let res = br8_recv_w3_or_shutdown(s, "secfail-decline");
        let WaitResult::Event {
            event_type,
            task_id,
            offer_id,
            ..
        } = res
        else {
            panic!("expected TaskOffer event for t3");
        };
        assert_eq!(
            event_type,
            batonloom::coordination::DeliveryEventKind::TaskOffer
        );
        assert_eq!(task_id.as_str(), t3);
        assert!(offer_id.is_some());
    }
}

#[cfg(windows)]
#[test]
fn closing_a_stream_ends_blocked_and_later_reads() {
    use batonloom::ipc::transport::{LocalListener, validate_private_state_dir};

    let dir = TempDir::new("closed-read");
    validate_private_state_dir(dir.path()).unwrap();
    let listener = LocalListener::bind(dir.path(), 1).unwrap();
    for close_first in [false, true] {
        let client = std::thread::spawn({
            let dir = dir.path().to_owned();
            move || LocalStream::connect(&dir).unwrap().0
        });
        let server = listener.accept().unwrap().expect("accepted stream");
        let _client = client.join().unwrap();
        let (reader, _writer, shutdown) = server.split();
        if close_first {
            shutdown.trigger();
        }
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let ended = matches!(FrameReader::new(reader).read_json(), Ok(None) | Err(_));
            let _ = tx.send(ended);
        });
        if !close_first {
            std::thread::sleep(Duration::from_millis(100));
            shutdown.trigger();
        }
        let ended = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("read must end after the stream is closed");
        assert!(ended);
    }
}
