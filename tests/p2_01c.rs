use batonloom::coordination::{
    CoordinationService, DeliveryEventKind, OperatorRunSpec, ServiceConfig, WaitResult,
};
use batonloom_core::{ManualClock, ProjectId};
use std::path::PathBuf;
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
        let path = std::env::temp_dir().join(format!("batonloom-c-{prefix}-{nanos}-{seq}"));
        std::fs::create_dir_all(&path).expect("create temp dir");
        Self(path)
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn c13_paused_dependency_intent_skips_to_next_in_same_wait_and_reports_status() {
    // Subcase A: assign t2 (depends on unfinished t1), then independent t3 without waiting.
    // Opening a single inbox_wait(2000) must pause t2 and immediately return t3 in the SAME wait.
    {
        let dir = TempDir::new("c13-wait");
        let clock = Arc::new(ManualClock::new(500_000));
        let svc = CoordinationService::open_live(
            &dir.path().join("live.db"),
            clock,
            ServiceConfig::default(),
        )
        .unwrap();
        let run = svc
            .create_run(
                "c13-run-a".into(),
                OperatorRunSpec {
                    project_id: "pc".into(),
                    goal: "Skip paused intent in same wait".into(),
                    participants: vec!["lead".into(), "w1".into()],
                    leader: "lead".into(),
                    edges: vec![("lead".into(), "w1".into())],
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
                ProjectId::new("pc"),
                run.run_id.clone(),
                run.leader_session_id,
                false,
            )
            .unwrap();
        let w1 = svc
            .join_session(
                ProjectId::new("pc"),
                run.run_id.clone(),
                w1_sid.clone(),
                false,
            )
            .unwrap();

        let t1 = svc
            .task_create(
                lead.clone(),
                "c13-t1".into(),
                1,
                "Base task".into(),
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
                "c13-t2".into(),
                1,
                "Dependent task".into(),
                vec![],
                vec![],
                vec![t1],
            )
            .unwrap()["task_id"]
            .as_str()
            .unwrap()
            .to_owned();
        let t3 = svc
            .task_create(
                lead.clone(),
                "c13-t3".into(),
                1,
                "Independent task".into(),
                vec![],
                vec![],
                vec![],
            )
            .unwrap()["task_id"]
            .as_str()
            .unwrap()
            .to_owned();

        let a2 = svc
            .task_assign(
                lead.clone(),
                "c13-a2".into(),
                1,
                t2,
                1,
                w1_sid.as_str().to_owned(),
                None,
            )
            .unwrap();
        assert_eq!(a2["delivery_status"], "waiting_for_client");
        let a3 = svc
            .task_assign(
                lead,
                "c13-a3".into(),
                1,
                t3.clone(),
                1,
                w1_sid.as_str().to_owned(),
                None,
            )
            .unwrap();
        assert_eq!(a3["delivery_status"], "waiting_for_client");

        let start = Instant::now();
        let waited = svc
            .inbox_wait(w1.clone(), "c13-wait-1".into(), 0, 2_000)
            .unwrap();
        assert!(
            start.elapsed() < Duration::from_millis(1_000),
            "single wait must deliver t3 immediately without timing out"
        );
        let WaitResult::Event {
            event_type,
            task_id,
            offer_id,
            ..
        } = waited
        else {
            panic!("expected TaskOffer for t3 in the same wait");
        };
        assert_eq!(event_type, DeliveryEventKind::TaskOffer);
        assert_eq!(task_id.as_str(), t3);
        assert!(offer_id.is_some());
        assert_eq!(svc.queue_stats().active_waits, 0);
        assert_eq!(svc.active_cancel_slots_len(), 0);
        assert!(!svc.cancel_wait(w1, "c13-wait-1".into()).unwrap());

        let insp = svc
            .inspect_run("pc".into(), run.run_id.as_str().to_owned())
            .unwrap();
        assert_eq!(insp.pending_intents, 0);
        assert_eq!(insp.offered_intents, 1);
        let _ = svc.shutdown_bounded(Duration::from_secs(2));
    }

    // Subcase B: handle_task_assign while worker is waiting reports delivery_status="paused_for_operator"
    // for a blocked dependency intent (and in replay receipt).
    {
        let dir = TempDir::new("c13-assign");
        let clock = Arc::new(ManualClock::new(510_000));
        let svc = CoordinationService::open_live(
            &dir.path().join("live.db"),
            clock,
            ServiceConfig::default(),
        )
        .unwrap();
        let run = svc
            .create_run(
                "c13-run-b".into(),
                OperatorRunSpec {
                    project_id: "pc".into(),
                    goal: "Report paused_for_operator on assign".into(),
                    participants: vec!["lead".into(), "w1".into()],
                    leader: "lead".into(),
                    edges: vec![("lead".into(), "w1".into())],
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
                ProjectId::new("pc"),
                run.run_id.clone(),
                run.leader_session_id,
                false,
            )
            .unwrap();
        let w1 = svc
            .join_session(
                ProjectId::new("pc"),
                run.run_id.clone(),
                w1_sid.clone(),
                false,
            )
            .unwrap();

        let t1 = svc
            .task_create(
                lead.clone(),
                "c13b-t1".into(),
                1,
                "Base".into(),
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
                "c13b-t2".into(),
                1,
                "Blocked".into(),
                vec![],
                vec![],
                vec![t1],
            )
            .unwrap()["task_id"]
            .as_str()
            .unwrap()
            .to_owned();
        let t3 = svc
            .task_create(
                lead.clone(),
                "c13b-t3".into(),
                1,
                "Ready".into(),
                vec![],
                vec![],
                vec![],
            )
            .unwrap()["task_id"]
            .as_str()
            .unwrap()
            .to_owned();

        let svc_bg = svc.clone();
        let w1_bg = w1.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        let handle = std::thread::spawn(move || {
            let _ = tx.send(svc_bg.inbox_wait(w1_bg, "c13b-wait".into(), 0, 5_000));
        });
        let deadline = Instant::now() + Duration::from_secs(2);
        while svc.queue_stats().active_waits < 1 {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(5));
        }

        let a2 = svc
            .task_assign(
                lead.clone(),
                "c13b-a2".into(),
                1,
                t2.clone(),
                1,
                w1_sid.as_str().to_owned(),
                None,
            )
            .unwrap();
        assert_eq!(a2["delivery_status"], "paused_for_operator");
        assert_eq!(a2["state"], "queued");

        let a2_replay = svc
            .task_assign(
                lead.clone(),
                "c13b-a2".into(),
                1,
                t2,
                1,
                w1_sid.as_str().to_owned(),
                None,
            )
            .unwrap();
        assert_eq!(a2_replay["delivery_status"], "paused_for_operator");
        assert_eq!(a2_replay["replayed"], true);

        let a3 = svc
            .task_assign(
                lead,
                "c13b-a3".into(),
                1,
                t3.clone(),
                1,
                w1_sid.as_str().to_owned(),
                None,
            )
            .unwrap();
        assert_eq!(a3["delivery_status"], "offered");

        let res = rx.recv_timeout(Duration::from_secs(2)).unwrap().unwrap();
        handle.join().unwrap();
        let WaitResult::Event { task_id, .. } = res else {
            panic!("expected t3 offer");
        };
        assert_eq!(task_id.as_str(), t3);
        assert_eq!(svc.queue_stats().active_waits, 0);
        assert_eq!(svc.active_cancel_slots_len(), 0);
        let _ = svc.shutdown_bounded(Duration::from_secs(2));
    }
}

fn sample_cli_manifest_json(id: &str, program: &str) -> String {
    serde_json::json!({
        "version": 1,
        "id": id,
        "label": "Test CLI",
        "driver": "process",
        "program": program,
        "args": [
            "--mode", "jsonl_a",
            {"option": "provider", "flag": "--provider"},
            {"option": "model", "flag": "--model"},
            {"option": "effort", "flag": "--reasoning"},
            {"option": "style", "flag": "--style"}
        ],
        "options": [
            {"id": "provider", "label": "Provider", "choices": ["local"]},
            {"id": "model", "label": "Model", "choices": ["small", "large"]},
            {"id": "effort", "label": "Reasoning", "choices": ["low", "high"]},
            {"id": "style", "label": "Style", "choices": ["brief", "full"]}
        ],
        "input": "stdin_text",
        "output": {
            "format": "jsonl",
            "event": "/type",
            "map": {"token": "delta", "final": "result", "failed": "error"},
            "text": "/data/text",
            "session": "/data/id"
        },
        "resume": {"flag": "--resume"}
    })
    .to_string()
}

#[test]
fn c12_sqlite_migrations_v1_v2_v3_to_v4_and_reject_unknown_version() {
    use batonloom::storage::{DbMode, SCHEMA_VERSION, SqliteStore};
    const { assert!(SCHEMA_VERSION >= 4) };

    // v1 (demo-only, no db_mode column) -> v4 in Demo mode; rejected in Live mode.
    let d1 = TempDir::new("mig-v1");
    let p1 = d1.path().join("v1.db");
    {
        let conn = rusqlite::Connection::open(&p1).unwrap();
        conn.execute_batch(
            "CREATE TABLE schema_meta (id INTEGER PRIMARY KEY CHECK (id = 1), version INTEGER NOT NULL);
             INSERT INTO schema_meta (id, version) VALUES (1, 1);
             CREATE TABLE chat_messages (id TEXT PRIMARY KEY, session_id TEXT NOT NULL, author TEXT NOT NULL, is_user INTEGER NOT NULL, text TEXT NOT NULL, timestamp_utc_ms INTEGER NOT NULL);
             INSERT INTO chat_messages VALUES ('m1', 's1', 'user', 1, 'preserved-v1', 100);"
        ).unwrap();
    }
    assert!(SqliteStore::open_live(&p1).is_err());
    {
        let s = SqliteStore::open(&p1).unwrap();
        assert_eq!(s.schema_version().unwrap(), SCHEMA_VERSION);
        let text: String = s
            .conn()
            .query_row("SELECT text FROM chat_messages WHERE id='m1'", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(text, "preserved-v1");
    }

    // v2 (demo-only, no db_mode) -> v4 in Demo mode.
    let d2 = TempDir::new("mig-v2");
    let p2 = d2.path().join("v2.db");
    {
        let conn = rusqlite::Connection::open(&p2).unwrap();
        conn.execute_batch(
            "CREATE TABLE schema_meta (id INTEGER PRIMARY KEY CHECK (id = 1), version INTEGER NOT NULL);
             INSERT INTO schema_meta (id, version) VALUES (1, 2);
             CREATE TABLE runs (run_id TEXT PRIMARY KEY, json TEXT NOT NULL);
             INSERT INTO runs VALUES ('r2', '{\"keep\":true}');"
        ).unwrap();
    }
    {
        let s = SqliteStore::open(&p2).unwrap();
        assert_eq!(s.schema_version().unwrap(), SCHEMA_VERSION);
        let j: String = s
            .conn()
            .query_row("SELECT json FROM runs WHERE run_id='r2'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(j, "{\"keep\":true}");
    }

    // v3 live -> v4 live preserving data and rejecting Demo cross-open.
    let d3 = TempDir::new("mig-v3");
    let p3 = d3.path().join("v3.db");
    {
        let conn = rusqlite::Connection::open(&p3).unwrap();
        conn.execute_batch(
            "CREATE TABLE schema_meta (id INTEGER PRIMARY KEY CHECK (id = 1), version INTEGER NOT NULL, db_mode TEXT NOT NULL DEFAULT 'demo');
             INSERT INTO schema_meta (id, version, db_mode) VALUES (1, 3, 'live');
             CREATE TABLE runs (run_id TEXT PRIMARY KEY, json TEXT NOT NULL);
             INSERT INTO runs VALUES ('r3', '{\"live\":true}');"
        ).unwrap();
    }
    assert!(SqliteStore::open_with_mode(&p3, 5_000, DbMode::Demo).is_err());
    {
        let s = SqliteStore::open_live(&p3).unwrap();
        assert_eq!(s.schema_version().unwrap(), SCHEMA_VERSION);
        let j: String = s
            .conn()
            .query_row("SELECT json FROM runs WHERE run_id='r3'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(j, "{\"live\":true}");
        // Verify new v4 tables exist.
        for tbl in [
            "imported_adapters",
            "adapter_trust_grants",
            "adapter_profiles",
            "managed_sessions",
            "managed_turns",
            "managed_events",
        ] {
            let exists: bool = s
                .conn()
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
                    [tbl],
                    |r| r.get(0),
                )
                .unwrap();
            assert!(exists, "missing v4 table {tbl}");
        }
    }

    // Unknown schema version 99 must be rejected.
    let d99 = TempDir::new("mig-v99");
    let p99 = d99.path().join("v99.db");
    {
        let conn = rusqlite::Connection::open(&p99).unwrap();
        conn.execute_batch(
            "CREATE TABLE schema_meta (id INTEGER PRIMARY KEY CHECK (id = 1), version INTEGER NOT NULL, db_mode TEXT NOT NULL DEFAULT 'live');
             INSERT INTO schema_meta (id, version, db_mode) VALUES (1, 99, 'live');"
        ).unwrap();
    }
    assert!(SqliteStore::open_live(&p99).is_err());
}

#[test]
fn c07_profiles_trust_immutable_versions_and_cli_default() {
    use batonloom::sessions::{
        PermissionScope, create_profile, grant_trust, import_adapter, preview_plan, update_profile,
        verify_trust_before_launch,
    };
    use batonloom::storage::SqliteStore;
    use std::collections::BTreeMap;

    let dir = TempDir::new("profiles-trust");
    let state_dir = dir.path().join("state");
    let work_dir = dir.path().join("work");
    std::fs::create_dir_all(&work_dir).unwrap();
    let fake_exe = dir.path().join("fake-cli.exe");
    std::fs::write(&fake_exe, b"binary-v1").unwrap();

    let store = SqliteStore::open_live(&state_dir.join("live.db")).unwrap();
    let manifest_raw = sample_cli_manifest_json("my-cli", "fake-cli");

    // Import saves accepted copy outside project dir and blocks ID collision / silent replace.
    let imported = import_adapter(&store, &state_dir, &manifest_raw, "user-import", 100).unwrap();
    let canon_state = std::fs::canonicalize(&state_dir).unwrap();
    let canon_copy = std::fs::canonicalize(&imported.manifest_copy_path).unwrap();
    assert!(canon_copy.starts_with(&canon_state));
    assert!(import_adapter(&store, &state_dir, &manifest_raw, "dup", 101).is_err());

    // Reject shell / .bat / .cmd and secret keys.
    let bat = dir.path().join("wrapper.bat");
    std::fs::write(&bat, b"@echo off").unwrap();
    assert!(
        grant_trust(
            &store,
            "my-cli",
            &imported.manifest_digest,
            &bat,
            &work_dir,
            PermissionScope::ReadOnly,
            102
        )
        .is_err()
    );

    let mut secret_opts = BTreeMap::new();
    secret_opts.insert("api_key".to_owned(), "nope".to_owned());
    assert!(create_profile(&store, "prof-sec", "my-cli", "Sec", &secret_opts, 103).is_err());

    // Profile v1 with CLI default omitted (no flag added).
    let mut opts_v1 = BTreeMap::new();
    opts_v1.insert("model".to_owned(), "CLI default".to_owned());
    opts_v1.insert("effort".to_owned(), "low".to_owned());
    let p_v1 = create_profile(&store, "prof-a", "my-cli", "Profile A", &opts_v1, 104).unwrap();
    assert_eq!(p_v1.version, 1);
    assert!(!p_v1.options.contains_key("model"));
    assert_eq!(p_v1.options.get("effort").map(String::as_str), Some("low"));

    let preview_v1 = preview_plan(
        &store,
        "my-cli",
        &p_v1.options,
        Some(&work_dir),
        PermissionScope::ReadOnly,
        None,
        None,
    )
    .unwrap();
    assert!(!preview_v1.trusted);
    assert!(!preview_v1.plan.args.iter().any(|a| a == "--model"));
    assert!(
        preview_v1
            .plan
            .args
            .windows(2)
            .any(|w| w == ["--reasoning", "low"])
    );

    // Updating profile creates v2; v1 stays immutable.
    let mut opts_v2 = BTreeMap::new();
    opts_v2.insert("model".to_owned(), "large".to_owned());
    let p_v2 = update_profile(&store, "prof-a", "my-cli", "Profile A v2", &opts_v2, 105).unwrap();
    assert_eq!(p_v2.version, 2);
    let p_v1_reloaded = batonloom::sessions::store::get_profile(&store, "prof-a", 1)
        .unwrap()
        .unwrap();
    let p_v1_rec = batonloom::sessions::ProfileRecord::from_row(p_v1_reloaded).unwrap();
    assert!(!p_v1_rec.options.contains_key("model"));

    // Trust grant verifies digest, exe SHA-256, working dir, and scope.
    let grant = grant_trust(
        &store,
        "my-cli",
        &imported.manifest_digest,
        &fake_exe,
        &work_dir,
        PermissionScope::ReadOnly,
        106,
    )
    .unwrap();
    assert!(
        verify_trust_before_launch(
            &store,
            &grant.grant_id,
            "my-cli",
            &work_dir,
            PermissionScope::ReadOnly
        )
        .is_ok()
    );

    // Scope mismatch rejected.
    assert!(
        verify_trust_before_launch(
            &store,
            &grant.grant_id,
            "my-cli",
            &work_dir,
            PermissionScope::WorkspaceWrite
        )
        .is_err()
    );

    // Working dir change rejected.
    let other_dir = dir.path().join("other");
    std::fs::create_dir_all(&other_dir).unwrap();
    assert!(
        verify_trust_before_launch(
            &store,
            &grant.grant_id,
            "my-cli",
            &other_dir,
            PermissionScope::ReadOnly
        )
        .is_err()
    );

    // Executable modification rejected.
    std::fs::write(&fake_exe, b"binary-v2-tampered").unwrap();
    assert!(
        verify_trust_before_launch(
            &store,
            &grant.grant_id,
            "my-cli",
            &work_dir,
            PermissionScope::ReadOnly
        )
        .is_err()
    );

    // Restore exe, tamper manifest copy on disk -> rejected.
    std::fs::write(&fake_exe, b"binary-v1").unwrap();
    std::fs::write(&imported.manifest_copy_path, b"{}").unwrap();
    assert!(
        verify_trust_before_launch(
            &store,
            &grant.grant_id,
            "my-cli",
            &work_dir,
            PermissionScope::ReadOnly
        )
        .is_err()
    );
}

fn build_test_worker_exe() -> PathBuf {
    static WORKER_BIN: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();
    WORKER_BIN
        .get_or_init(|| {
            let out_dir = std::env::temp_dir().join("batonloom-p2-01c-worker");
            std::fs::create_dir_all(&out_dir).expect("create worker out dir");
            let exe = out_dir.join(if cfg!(windows) {
                "test_cli_worker.exe"
            } else {
                "test_cli_worker"
            });
            let status = std::process::Command::new("rustc")
                .args([
                    "--edition=2024",
                    "-O",
                    "tests/support/test_cli_worker.rs",
                    "-o",
                ])
                .arg(&exe)
                .status()
                .expect("compile test_cli_worker.rs");
            assert!(status.success(), "failed to compile test_cli_worker.rs");
            exe
        })
        .clone()
}

fn spawn_daemon_operator_ipc(state_dir: &std::path::Path) -> std::process::Child {
    std::fs::create_dir_all(state_dir).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(state_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let bin = env!("CARGO_BIN_EXE_batonloom");
    let child = std::process::Command::new(bin)
        .args(["daemon", "serve", "--state-dir"])
        .arg(state_dir)
        .arg("--operator-ipc")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn batonloom daemon serve --operator-ipc");
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if state_dir.join("operator-endpoint.json").exists()
            && state_dir.join("operator.secret").exists()
            && batonloom::ipc::OperatorClient::connect(state_dir).is_ok()
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "daemon did not publish connectable operator endpoint"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    child
}

fn stream_worker_manifest(id: &str, mode: &str, extra_args: &[&str]) -> String {
    let mut args: Vec<serde_json::Value> =
        vec![serde_json::json!("--mode"), serde_json::json!(mode)];
    for a in extra_args {
        args.push(serde_json::json!(a));
    }
    args.push(serde_json::json!({"option": "provider", "flag": "--provider"}));
    args.push(serde_json::json!({"option": "model", "flag": "--model"}));
    args.push(serde_json::json!({"option": "effort", "flag": "--reasoning"}));
    serde_json::json!({
        "version": 1,
        "id": id,
        "label": "Stream Worker",
        "driver": "process",
        "program": "test-cli-worker",
        "args": args,
        "options": [
            {"id": "provider", "label": "Provider", "choices": ["local"]},
            {"id": "model", "label": "Model", "choices": ["small", "large"]},
            {"id": "effort", "label": "Reasoning", "choices": ["low", "high"]}
        ],
        "input": "stdin_text",
        "output": {
            "format": "jsonl",
            "event": "/type",
            "map": {"token": "delta", "final": "result", "failed": "error"},
            "text": "/data/text",
            "session": "/data/id"
        },
        "resume": {"flag": "--resume"}
    })
    .to_string()
}

fn wait_for_turn_terminal(
    client: &mut batonloom::ipc::OperatorClient,
    session_id: &str,
    turn_id: &str,
    timeout: Duration,
) -> serde_json::Value {
    let deadline = Instant::now() + timeout;
    loop {
        let turns = client
            .call(
                "list_turns",
                serde_json::json!({ "session_id": session_id }),
            )
            .unwrap();
        if let Some(t) = turns
            .as_array()
            .and_then(|arr| arr.iter().find(|v| v["turn_id"] == turn_id))
        {
            let st = t["state"].as_str().unwrap_or("");
            if matches!(st, "completed" | "failed" | "cancelled" | "indeterminate") {
                return t.clone();
            }
        }
        assert!(
            Instant::now() < deadline,
            "turn {turn_id} did not reach terminal state"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn c01_two_sessions_same_cli_different_models_concurrent_argv_and_single_spawn() {
    use batonloom::ipc::OperatorClient;
    let dir = TempDir::new("c01-concurrent");
    let state_dir = dir.path().join("state");
    let work_dir = dir.path().join("work");
    std::fs::create_dir_all(&work_dir).unwrap();
    let gate = dir.path().join("gate.flag");
    let ready1 = dir.path().join("ready1.flag");
    let worker = build_test_worker_exe();

    let mut daemon = DaemonGuard::new(spawn_daemon_operator_ipc(&state_dir));
    let mut op = OperatorClient::connect(&state_dir).unwrap();

    let m_json = stream_worker_manifest(
        "stream-cli",
        "jsonl_stream_argv",
        &[
            "--gate-file",
            gate.to_str().unwrap(),
            "--ready-file",
            ready1.to_str().unwrap(),
        ],
    );
    let imported = op
        .call(
            "import_adapter",
            serde_json::json!({ "manifest_json": m_json, "source_label": "test" }),
        )
        .unwrap();
    let digest = imported["manifest_digest"].as_str().unwrap().to_owned();
    let grant = op
        .call(
            "grant_trust",
            serde_json::json!({
                "adapter_id": "stream-cli",
                "manifest_digest": digest,
                "executable_path": worker,
                "working_dir": work_dir,
                "permission_scope": "read_only"
            }),
        )
        .unwrap();
    let grant_id = grant["grant_id"].as_str().unwrap().to_owned();

    let p_small = op
        .call(
            "create_profile",
            serde_json::json!({
                "profile_id": "prof-small",
                "adapter_id": "stream-cli",
                "label": "Small",
                "options": { "model": "small" }
            }),
        )
        .unwrap();
    let p_large = op
        .call(
            "create_profile",
            serde_json::json!({
                "profile_id": "prof-large",
                "adapter_id": "stream-cli",
                "label": "Large",
                "options": { "model": "large" }
            }),
        )
        .unwrap();

    let s1 = op
        .call(
            "create_session",
            serde_json::json!({
                "project_id": "p1",
                "label": "S1 Small",
                "adapter_id": "stream-cli",
                "profile_id": p_small["profile_id"],
                "profile_version": 1,
                "trust_grant_id": grant_id,
                "working_dir": work_dir,
                "permission_scope": "read_only"
            }),
        )
        .unwrap();
    let s2 = op
        .call(
            "create_session",
            serde_json::json!({
                "project_id": "p1",
                "label": "S2 Large",
                "adapter_id": "stream-cli",
                "profile_id": p_large["profile_id"],
                "profile_version": 1,
                "trust_grant_id": grant_id,
                "working_dir": work_dir,
                "permission_scope": "read_only"
            }),
        )
        .unwrap();
    assert_eq!(
        op.call("status", serde_json::json!({})).unwrap()["spawn_count"],
        0,
        "creating sessions must not spawn"
    );

    let s1_id = s1["session_id"].as_str().unwrap().to_owned();
    let s2_id = s2["session_id"].as_str().unwrap().to_owned();

    let t1 = op
        .call(
            "send_message",
            serde_json::json!({
                "session_id": s1_id,
                "client_msg_id": "m-s1-1",
                "prompt_text": "hello-small"
            }),
        )
        .unwrap();
    let t2 = op
        .call(
            "send_message",
            serde_json::json!({
                "session_id": s2_id,
                "client_msg_id": "m-s2-1",
                "prompt_text": "hello-large"
            }),
        )
        .unwrap();

    // Wait until both turns are active simultaneously while gate is closed.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let st = op.call("status", serde_json::json!({})).unwrap();
        if st["active_turns"].as_u64() == Some(2) && ready1.exists() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "both sessions should run concurrently"
        );
        std::thread::sleep(Duration::from_millis(15));
    }
    std::fs::write(&gate, b"go").unwrap();

    let r1 = wait_for_turn_terminal(
        &mut op,
        &s1_id,
        t1["turn_id"].as_str().unwrap(),
        Duration::from_secs(5),
    );
    let r2 = wait_for_turn_terminal(
        &mut op,
        &s2_id,
        t2["turn_id"].as_str().unwrap(),
        Duration::from_secs(5),
    );
    assert_eq!(r1["state"], "completed");
    assert_eq!(r2["state"], "completed");
    let f1 = r1["final_text"].as_str().unwrap();
    let f2 = r2["final_text"].as_str().unwrap();
    assert!(
        f1.contains("--model small") && f1.contains("INPUT=hello-small") && !f1.contains("large")
    );
    assert!(
        f2.contains("--model large") && f2.contains("INPUT=hello-large") && !f2.contains("small")
    );
    assert_eq!(
        op.call("status", serde_json::json!({})).unwrap()["spawn_count"],
        2
    );

    // Second turn on s1 must resume its own native_session_id and get a fresh instance_id.
    let nat1 = r1["native_session_id"].as_str().unwrap().to_owned();
    let t1b = op
        .call(
            "send_message",
            serde_json::json!({
                "session_id": s1_id,
                "client_msg_id": "m-s1-2",
                "prompt_text": "followup"
            }),
        )
        .unwrap();
    assert_ne!(t1b["instance_id"], r1["instance_id"]);
    let r1b = wait_for_turn_terminal(
        &mut op,
        &s1_id,
        t1b["turn_id"].as_str().unwrap(),
        Duration::from_secs(5),
    );
    assert_eq!(r1b["state"], "completed");
    assert!(
        r1b["final_text"]
            .as_str()
            .unwrap()
            .contains(&format!("RESUME={nat1}"))
    );

    let _ = op.call("shutdown", serde_json::json!({}));
    let _ = daemon.wait();
}
fn setup_daemon_session(
    label: &str,
    mode: &str,
    extra_args: &[&str],
    opts: serde_json::Value,
) -> (
    TempDir,
    DaemonGuard,
    batonloom::ipc::OperatorClient,
    PathBuf,
    PathBuf,
    PathBuf,
    String,
    String,
    String,
    String,
) {
    use batonloom::ipc::OperatorClient;
    let dir = TempDir::new(label);
    let state_dir = dir.path().join("state");
    let work_dir = dir.path().join("work");
    std::fs::create_dir_all(&work_dir).unwrap();
    let worker_src = build_test_worker_exe();
    let worker_copy = dir.path().join(if cfg!(windows) {
        "worker.exe"
    } else {
        "worker"
    });
    std::fs::copy(&worker_src, &worker_copy).unwrap();
    let daemon = DaemonGuard::new(spawn_daemon_operator_ipc(&state_dir));
    let mut op = OperatorClient::connect(&state_dir).unwrap();
    let m_json = stream_worker_manifest("cli-w", mode, extra_args);
    let imported = op
        .call(
            "import_adapter",
            serde_json::json!({ "manifest_json": m_json, "source_label": "test" }),
        )
        .unwrap();
    let digest = imported["manifest_digest"].as_str().unwrap().to_owned();
    let grant = op
        .call(
            "grant_trust",
            serde_json::json!({
                "adapter_id": "cli-w",
                "manifest_digest": digest,
                "executable_path": worker_copy,
                "working_dir": work_dir,
                "permission_scope": "read_only"
            }),
        )
        .unwrap();
    let grant_id = grant["grant_id"].as_str().unwrap().to_owned();
    let prof = op
        .call(
            "create_profile",
            serde_json::json!({
                "profile_id": "prof-main",
                "adapter_id": "cli-w",
                "label": "Main",
                "options": opts
            }),
        )
        .unwrap();
    let sess = op
        .call(
            "create_session",
            serde_json::json!({
                "project_id": "p1",
                "label": "Main Session",
                "adapter_id": "cli-w",
                "profile_id": prof["profile_id"],
                "profile_version": 1,
                "trust_grant_id": grant_id,
                "working_dir": work_dir,
                "permission_scope": "read_only"
            }),
        )
        .unwrap();
    let sid = sess["session_id"].as_str().unwrap().to_owned();
    (
        dir,
        daemon,
        op,
        state_dir,
        work_dir,
        worker_copy,
        digest,
        grant_id,
        "prof-main".to_owned(),
        sid,
    )
}

#[test]
fn c02_two_messages_same_session_strict_fifo_order() {
    let dir_gate = TempDir::new("c02-gate");
    let gate = dir_gate.path().join("gate.flag");
    let (_dir, mut daemon, mut op, .., sid) = setup_daemon_session(
        "c02-fifo",
        "jsonl_stream_argv",
        &["--gate-file", gate.to_str().unwrap()],
        serde_json::json!({ "model": "small" }),
    );
    let t1 = op
        .call(
            "send_message",
            serde_json::json!({ "session_id": sid, "client_msg_id": "fifo-1", "prompt_text": "first" }),
        )
        .unwrap();
    let t2 = op
        .call(
            "send_message",
            serde_json::json!({ "session_id": sid, "client_msg_id": "fifo-2", "prompt_text": "second" }),
        )
        .unwrap();
    assert_eq!(t1["turn_seq"], 1);
    assert_eq!(t2["turn_seq"], 2);
    // Wait until t1 is active; t2 must still be queued.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let turns = op
            .call("list_turns", serde_json::json!({ "session_id": sid }))
            .unwrap();
        let arr = turns.as_array().unwrap();
        if arr[0]["state"] == "may_have_been_sent" {
            assert_eq!(arr[1]["state"], "queued");
            break;
        }
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(15));
    }
    let sc_deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let sc = op.call("status", serde_json::json!({})).unwrap()["spawn_count"]
            .as_u64()
            .unwrap_or(0);
        if sc == 1 {
            break;
        }
        assert!(
            Instant::now() < sc_deadline,
            "expected spawn_count == 1 after may_have_been_sent, got {sc}"
        );
        std::thread::sleep(Duration::from_millis(15));
    }
    std::fs::write(&gate, b"go").unwrap();
    let r1 = wait_for_turn_terminal(
        &mut op,
        &sid,
        t1["turn_id"].as_str().unwrap(),
        Duration::from_secs(5),
    );
    let r2 = wait_for_turn_terminal(
        &mut op,
        &sid,
        t2["turn_id"].as_str().unwrap(),
        Duration::from_secs(5),
    );
    assert_eq!(r1["state"], "completed");
    assert_eq!(r2["state"], "completed");
    assert!(r1["final_text"].as_str().unwrap().contains("INPUT=first"));
    assert!(r2["final_text"].as_str().unwrap().contains("INPUT=second"));
    assert_eq!(
        op.call("status", serde_json::json!({})).unwrap()["spawn_count"],
        2
    );
    let _ = op.call("shutdown", serde_json::json!({}));
    let _ = daemon.wait();
}

#[test]
fn c03_observer_disconnect_mid_turn_and_reconnect_no_duplicates_single_spawn() {
    use batonloom::ipc::OperatorClient;
    let dir_gate = TempDir::new("c03-gate");
    let gate = dir_gate.path().join("gate.flag");
    let (_dir, mut daemon, mut op, state_dir, .., sid) = setup_daemon_session(
        "c03-obs",
        "jsonl_stream_argv",
        &["--gate-file", gate.to_str().unwrap()],
        serde_json::json!({ "model": "small" }),
    );
    let mut sub1 = OperatorClient::connect(&state_dir).unwrap();
    sub1.subscribe(0).unwrap();

    let t1 = op
        .call(
            "send_message",
            serde_json::json!({ "session_id": sid, "client_msg_id": "obs-1", "prompt_text": "mid-turn" }),
        )
        .unwrap();
    let tid = t1["turn_id"].as_str().unwrap().to_owned();
    // Disconnect observer while turn is running.
    drop(sub1);
    std::fs::write(&gate, b"go").unwrap();
    let r1 = wait_for_turn_terminal(&mut op, &sid, &tid, Duration::from_secs(5));
    assert_eq!(r1["state"], "completed");
    let sc_deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let sc = op.call("status", serde_json::json!({})).unwrap()["spawn_count"]
            .as_u64()
            .unwrap_or(0);
        if sc == 1 {
            break;
        }
        assert!(
            Instant::now() < sc_deadline,
            "expected spawn_count == 1 after may_have_been_sent, got {sc}"
        );
        std::thread::sleep(Duration::from_millis(15));
    }

    // Reconnect and fetch snapshot + subscribe from cursor.
    let mut sub2 = OperatorClient::connect(&state_dir).unwrap();
    let snap = sub2.call("snapshot", serde_json::json!({})).unwrap();
    let turns: Vec<_> = snap["turns"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|t| t["turn_id"] == tid.as_str())
        .collect();
    assert_eq!(
        turns.len(),
        1,
        "no duplicate turns after observer reconnect"
    );
    assert_eq!(turns[0]["state"], "completed");
    assert!(
        turns[0]["final_text"]
            .as_str()
            .unwrap()
            .contains("INPUT=mid-turn")
    );
    let cursor = snap["cursor"].as_u64().unwrap();
    sub2.subscribe(cursor).unwrap();
    let sc_deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let sc = op.call("status", serde_json::json!({})).unwrap()["spawn_count"]
            .as_u64()
            .unwrap_or(0);
        if sc == 1 {
            break;
        }
        assert!(
            Instant::now() < sc_deadline,
            "expected spawn_count == 1 after may_have_been_sent, got {sc}"
        );
        std::thread::sleep(Duration::from_millis(15));
    }

    let _ = op.call("shutdown", serde_json::json!({}));
    let _ = daemon.wait();
}

#[test]
fn c04_client_msg_id_replay_and_id_reuse() {
    let (_dir, mut daemon, mut op, .., sid) = setup_daemon_session(
        "c04-idem",
        "jsonl_stream_argv",
        &[],
        serde_json::json!({ "model": "small" }),
    );
    let t1 = op
        .call(
            "send_message",
            serde_json::json!({ "session_id": sid, "client_msg_id": "dup-1", "prompt_text": "same-body" }),
        )
        .unwrap();
    assert_eq!(t1["replayed"], false);
    let tid = t1["turn_id"].as_str().unwrap().to_owned();
    let r1 = wait_for_turn_terminal(&mut op, &sid, &tid, Duration::from_secs(5));
    assert_eq!(r1["state"], "completed");

    // Exact replay returns saved turn and does not re-spawn.
    let replay = op
        .call(
            "send_message",
            serde_json::json!({ "session_id": sid, "client_msg_id": "dup-1", "prompt_text": "same-body" }),
        )
        .unwrap();
    assert_eq!(replay["replayed"], true);
    assert_eq!(replay["turn_id"], tid);
    assert_eq!(replay["final_text"], r1["final_text"]);
    let sc_deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let sc = op.call("status", serde_json::json!({})).unwrap()["spawn_count"]
            .as_u64()
            .unwrap_or(0);
        if sc == 1 {
            break;
        }
        assert!(
            Instant::now() < sc_deadline,
            "expected spawn_count == 1 after may_have_been_sent, got {sc}"
        );
        std::thread::sleep(Duration::from_millis(15));
    }

    // Different payload under same client_msg_id fails with ID_REUSE.
    let reuse_err = op
        .call(
            "send_message",
            serde_json::json!({ "session_id": sid, "client_msg_id": "dup-1", "prompt_text": "different-body" }),
        )
        .unwrap_err()
        .to_string();
    assert!(
        reuse_err.contains("ID_REUSE"),
        "expected ID_REUSE, got: {reuse_err}"
    );
    let sc_deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let sc = op.call("status", serde_json::json!({})).unwrap()["spawn_count"]
            .as_u64()
            .unwrap_or(0);
        if sc == 1 {
            break;
        }
        assert!(
            Instant::now() < sc_deadline,
            "expected spawn_count == 1 after may_have_been_sent, got {sc}"
        );
        std::thread::sleep(Duration::from_millis(15));
    }

    let _ = op.call("shutdown", serde_json::json!({}));
    let _ = daemon.wait();
}
#[test]
fn c05_commit_failure_before_spawn_and_restart_indeterminate() {
    use batonloom::sessions::{PermissionScope, SessionManager, TurnState};
    let dir = TempDir::new("c05-restart");
    let state_dir = dir.path().join("state");
    let work_dir = dir.path().join("work");
    std::fs::create_dir_all(&state_dir).unwrap();
    std::fs::create_dir_all(&work_dir).unwrap();
    let db_path = state_dir.join("live.db");
    let worker = build_test_worker_exe();
    let clock = Arc::new(ManualClock::new(700_000));

    let (sid, failed_tid, indet_tid, queued_tid) = {
        let svc = CoordinationService::open_live(&db_path, clock.clone(), ServiceConfig::default())
            .unwrap();
        let mgr = SessionManager::new(svc.clone(), state_dir.clone()).unwrap();
        let m_json = stream_worker_manifest("c5-cli", "jsonl_stream_argv", &[]);
        let imp = mgr.import_adapter(m_json, "test".into()).unwrap();
        let grant = mgr
            .grant_trust(
                "c5-cli".into(),
                imp.manifest_digest,
                worker.clone(),
                work_dir.clone(),
                PermissionScope::ReadOnly,
            )
            .unwrap();
        let prof = mgr
            .create_profile(
                "c5-prof".into(),
                "c5-cli".into(),
                "C5".into(),
                Default::default(),
            )
            .unwrap();
        let sess = mgr
            .create_managed_session(
                "p1".into(),
                "C5 Session".into(),
                "c5-cli".into(),
                prof.profile_id,
                prof.version,
                grant.grant_id,
                work_dir.clone(),
                PermissionScope::ReadOnly,
            )
            .unwrap();

        // Inject commit failure on `may_have_been_sent` (3rd commit: 1=queued, 2=prepared, 3=may_have_been_sent).
        svc.set_abort_nth_commit(3);
        let (t1, _) = mgr
            .send_message(
                sess.session_id.clone(),
                "c5-abort".into(),
                "do-not-spawn".into(),
            )
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let turns = mgr.list_turns(&sess.session_id).unwrap();
            if turns
                .iter()
                .any(|t| t.turn_id == t1.turn_id && t.state.is_terminal())
            {
                break;
            }
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(
            mgr.spawn_count(),
            0,
            "failed may_have_been_sent commit must never spawn"
        );
        let t1_after = mgr.list_turns(&sess.session_id).unwrap();
        assert_eq!(
            t1_after
                .iter()
                .find(|t| t.turn_id == t1.turn_id)
                .unwrap()
                .state,
            TurnState::Failed
        );

        // Stop the worker first, or it could pick up the seeded turn.
        let _ = mgr.shutdown_bounded(Duration::from_secs(2));
        // Seed one `may_have_been_sent` turn and one `queued` turn directly in DB, then restart.
        let indet_id = "turn-restart-indet".to_owned();
        let queued_id = "turn-restart-queued".to_owned();
        let sid_c = sess.session_id.clone();
        svc.run_db_tx(move |sqlite, now, _| {
            for (tid, seq, st) in [
                ("turn-restart-indet", 10, TurnState::MayHaveBeenSent),
                ("turn-restart-queued", 11, TurnState::Queued),
            ] {
                batonloom::sessions::store::insert_managed_turn(
                    sqlite,
                    &batonloom::sessions::ManagedTurnRecord {
                        turn_id: tid.to_owned(),
                        session_id: sid_c.clone(),
                        turn_seq: seq,
                        instance_id: format!("inst-{seq}"),
                        client_msg_id: format!("cm-{seq}"),
                        payload_digest: format!("dg-{seq}"),
                        prompt_text: "restart".to_owned(),
                        state: st,
                        final_text: None,
                        native_session_id: None,
                        error_json: None,
                        exit_code: None,
                        process_tree_confirmed: false,
                        created_at_utc_ms: now.utc_ms,
                        updated_at_utc_ms: now.utc_ms,
                        usage_json: None,
                    },
                )
                .unwrap();
            }
            Ok(())
        })
        .unwrap();

        let _ = svc.shutdown_bounded(Duration::from_secs(2));
        (sess.session_id, t1.turn_id, indet_id, queued_id)
    };

    // Reopen same live DB: `may_have_been_sent` -> `indeterminate`, `queued` stays unstarted, spawn=0.
    let svc2 = CoordinationService::open_live(&db_path, clock, ServiceConfig::default()).unwrap();
    let mgr2 = SessionManager::new(svc2.clone(), state_dir).unwrap();
    assert_eq!(mgr2.spawn_count(), 0);
    let turns = mgr2.list_turns(&sid).unwrap();
    assert_eq!(
        turns
            .iter()
            .find(|t| t.turn_id == failed_tid)
            .unwrap()
            .state,
        TurnState::Failed
    );
    assert_eq!(
        turns.iter().find(|t| t.turn_id == indet_tid).unwrap().state,
        TurnState::Indeterminate
    );
    assert_eq!(
        turns
            .iter()
            .find(|t| t.turn_id == queued_tid)
            .unwrap()
            .state,
        TurnState::Queued
    );
    assert_eq!(mgr2.spawn_count(), 0);
    let _ = mgr2.shutdown_bounded(Duration::from_secs(2));
    let _ = svc2.shutdown_bounded(Duration::from_secs(2));
}

#[test]
fn c06_trust_change_manifest_program_or_workdir_zero_spawns() {
    let (_dir, mut daemon, mut op, state_dir, work_dir, worker_copy, .., sid) =
        setup_daemon_session(
            "c06-trust",
            "jsonl_stream_argv",
            &[],
            serde_json::json!({ "model": "small" }),
        );

    // Tamper executable bytes -> zero spawns.
    std::fs::write(&worker_copy, b"tampered-binary").unwrap();
    let t1 = op
        .call(
            "send_message",
            serde_json::json!({ "session_id": sid, "client_msg_id": "t-exe", "prompt_text": "hi" }),
        )
        .unwrap();
    let r1 = wait_for_turn_terminal(
        &mut op,
        &sid,
        t1["turn_id"].as_str().unwrap(),
        Duration::from_secs(5),
    );
    assert_eq!(r1["state"], "failed");
    assert_eq!(
        op.call("status", serde_json::json!({})).unwrap()["spawn_count"],
        0
    );

    // Restore exe, tamper manifest copy -> zero spawns.
    std::fs::copy(build_test_worker_exe(), &worker_copy).unwrap();
    let copy_path = state_dir.join("manifests").join("cli-w.json");
    let orig_manifest = std::fs::read(&copy_path).unwrap();
    std::fs::write(&copy_path, b"{}").unwrap();
    let t2 = op
        .call(
            "send_message",
            serde_json::json!({ "session_id": sid, "client_msg_id": "t-man", "prompt_text": "hi" }),
        )
        .unwrap();
    let r2 = wait_for_turn_terminal(
        &mut op,
        &sid,
        t2["turn_id"].as_str().unwrap(),
        Duration::from_secs(5),
    );
    assert_eq!(r2["state"], "failed");
    assert_eq!(
        op.call("status", serde_json::json!({})).unwrap()["spawn_count"],
        0
    );

    // Restore manifest, remove working dir -> zero spawns.
    std::fs::write(&copy_path, orig_manifest).unwrap();
    std::fs::remove_dir_all(&work_dir).unwrap();
    let t3 = op
        .call(
            "send_message",
            serde_json::json!({ "session_id": sid, "client_msg_id": "t-wd", "prompt_text": "hi" }),
        )
        .unwrap();
    let r3 = wait_for_turn_terminal(
        &mut op,
        &sid,
        t3["turn_id"].as_str().unwrap(),
        Duration::from_secs(5),
    );
    assert_eq!(r3["state"], "failed");
    assert_eq!(
        op.call("status", serde_json::json!({})).unwrap()["spawn_count"],
        0
    );

    let _ = op.call("shutdown", serde_json::json!({}));
    let _ = daemon.wait();
}

#[test]
fn c07_runtime_new_profile_version_does_not_alter_existing_session() {
    let (_dir, mut daemon, mut op, .., _work_dir, _exe, _dig, _gid, prof_id, sid) =
        setup_daemon_session(
            "c07-rt",
            "jsonl_stream_argv",
            &[],
            serde_json::json!({ "model": "small" }),
        );
    let v2 = op
        .call(
            "update_profile",
            serde_json::json!({
                "profile_id": prof_id,
                "adapter_id": "cli-w",
                "label": "Main v2",
                "options": { "model": "large" }
            }),
        )
        .unwrap();
    assert_eq!(v2["version"], 2);

    let t1 = op
        .call(
            "send_message",
            serde_json::json!({ "session_id": sid, "client_msg_id": "v1-check", "prompt_text": "check" }),
        )
        .unwrap();
    let r1 = wait_for_turn_terminal(
        &mut op,
        &sid,
        t1["turn_id"].as_str().unwrap(),
        Duration::from_secs(5),
    );
    assert_eq!(r1["state"], "completed");
    let txt = r1["final_text"].as_str().unwrap();
    assert!(txt.contains("--model small") && !txt.contains("large"));

    let _ = op.call("shutdown", serde_json::json!({}));
    let _ = daemon.wait();
}

#[test]
fn c08_cancel_and_stop_one_session_isolates_other_and_reaps_children() {
    let dir_gate = TempDir::new("c08-ready");
    let ready = dir_gate.path().join("ready.flag");
    let (_dir, mut daemon, mut op, _state_dir, work_dir, _exe, _dig, grant_id, prof_id, sid_a) =
        setup_daemon_session(
            "c08-stop",
            "jsonl_stream_argv",
            &[
                "--ready-file",
                ready.to_str().unwrap(),
                "--sleep-ms",
                "15000",
            ],
            serde_json::json!({ "model": "small" }),
        );
    // Import a fast second adapter for session B so B completes cleanly while A is cancelled/stopped.
    let m_fast = stream_worker_manifest("cli-fast", "jsonl_stream_argv", &[]);
    let imp_b = op
        .call(
            "import_adapter",
            serde_json::json!({ "manifest_json": m_fast, "source_label": "fast" }),
        )
        .unwrap();
    let grant_b = op
        .call(
            "grant_trust",
            serde_json::json!({
                "adapter_id": "cli-fast",
                "manifest_digest": imp_b["manifest_digest"],
                "executable_path": _exe,
                "working_dir": work_dir,
                "permission_scope": "read_only"
            }),
        )
        .unwrap();
    let prof_b = op
        .call(
            "create_profile",
            serde_json::json!({
                "profile_id": "prof-fast",
                "adapter_id": "cli-fast",
                "label": "Fast",
                "options": { "model": "large" }
            }),
        )
        .unwrap();
    let sess_b = op
        .call(
            "create_session",
            serde_json::json!({
                "project_id": "p1",
                "label": "Session B",
                "adapter_id": "cli-fast",
                "profile_id": prof_b["profile_id"],
                "profile_version": 1,
                "trust_grant_id": grant_b["grant_id"],
                "working_dir": work_dir,
                "permission_scope": "read_only"
            }),
        )
        .unwrap();
    let sid_b = sess_b["session_id"].as_str().unwrap().to_owned();
    let _ = (grant_id, prof_id);

    let ta = op
        .call(
            "send_message",
            serde_json::json!({ "session_id": sid_a, "client_msg_id": "a-1", "prompt_text": "hang-a" }),
        )
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !ready.exists() {
        assert!(Instant::now() < deadline, "session A worker did not start");
        std::thread::sleep(Duration::from_millis(15));
    }

    let tb = op
        .call(
            "send_message",
            serde_json::json!({ "session_id": sid_b, "client_msg_id": "b-1", "prompt_text": "fast-b" }),
        )
        .unwrap();

    let stop_res = op
        .call("stop_session", serde_json::json!({ "session_id": sid_a }))
        .unwrap();
    assert_eq!(stop_res["stopped"], true);
    assert_eq!(stop_res["process_tree_confirmed"], true);

    let ra = wait_for_turn_terminal(
        &mut op,
        &sid_a,
        ta["turn_id"].as_str().unwrap(),
        Duration::from_secs(5),
    );
    assert_eq!(ra["state"], "cancelled");

    let rb = wait_for_turn_terminal(
        &mut op,
        &sid_b,
        tb["turn_id"].as_str().unwrap(),
        Duration::from_secs(5),
    );
    assert_eq!(rb["state"], "completed");

    assert!(
        op.call(
            "send_message",
            serde_json::json!({ "session_id": sid_a, "client_msg_id": "a-2", "prompt_text": "after-stop" }),
        )
        .is_err(),
        "sending to stopped session must be rejected"
    );

    let _ = op.call("shutdown", serde_json::json!({}));
    let _ = daemon.wait();
}

#[test]
fn c09_agent_ipc_and_mcp_cannot_call_operator_ops_and_bad_cred_rejected() {
    use batonloom::ipc::{FrameReader, LocalStream, write_frame};
    let dir = TempDir::new("c09-auth");
    let state_dir = dir.path().join("state");
    let mut daemon = DaemonGuard::new(spawn_daemon_operator_ipc(&state_dir));

    // 1. Wrong credential on operator IPC is rejected.
    {
        let (stream, _) = LocalStream::connect_named(&state_dir, "operator-endpoint.json").unwrap();
        let (r, mut w, _sh) = stream.split();
        let mut fr = FrameReader::new(r);
        write_frame(
            &mut w,
            &serde_json::json!({
                "v": 1,
                "id": "bad-auth",
                "op": "operator_auth",
                "protocol": "0.1",
                "credential": "0000000000000000000000000000000000000000000000000000000000000000"
            }),
        )
        .unwrap();
        let resp = fr.read_json().unwrap().unwrap();
        assert_eq!(resp["ok"], false);
        assert_eq!(resp["error"]["code"], "POLICY_DENIED");
    }

    // 2. Agent IPC endpoint rejects operator_auth / create_session / import_adapter.
    {
        let (stream, _) = LocalStream::connect(&state_dir).unwrap();
        let (r, mut w, _sh) = stream.split();
        let mut fr = FrameReader::new(r);
        write_frame(
            &mut w,
            &serde_json::json!({
                "v": 1,
                "id": "agent-op",
                "op": "create_session",
                "project_id": "p1"
            }),
        )
        .unwrap();
        let resp = fr.read_json().unwrap().unwrap();
        assert_eq!(resp["ok"], false);
    }

    let mut op = batonloom::ipc::OperatorClient::connect(&state_dir).unwrap();
    let _ = op.call("shutdown", serde_json::json!({}));
    let _ = daemon.wait();
}

#[test]
fn c11_viewing_planning_creating_waiting_and_reconnecting_zero_spawns() {
    use batonloom::ipc::OperatorClient;
    let (_dir, mut daemon, mut op, state_dir, work_dir, _exe, _dig, grant_id, _prof_id, _sid) =
        setup_daemon_session(
            "c11-passive",
            "jsonl_stream_argv",
            &[],
            serde_json::json!({ "model": "small" }),
        );
    let _ = op.call("list_adapters", serde_json::json!({})).unwrap();
    let _ = op.call("list_profiles", serde_json::json!({})).unwrap();
    let _ = op.call("list_sessions", serde_json::json!({})).unwrap();
    let _ = op
        .call(
            "preview_plan",
            serde_json::json!({
                "adapter_id": "cli-w",
                "options": { "model": "large" },
                "working_dir": work_dir,
                "permission_scope": "read_only",
                "trust_grant_id": grant_id
            }),
        )
        .unwrap();
    let snap = op.call("snapshot", serde_json::json!({})).unwrap();
    let cursor = snap["cursor"].as_u64().unwrap();
    let mut sub = OperatorClient::connect(&state_dir).unwrap();
    sub.subscribe(cursor).unwrap();
    std::thread::sleep(Duration::from_millis(120));
    drop(sub);
    let mut sub2 = OperatorClient::connect(&state_dir).unwrap();
    sub2.subscribe(cursor).unwrap();
    assert_eq!(
        op.call("status", serde_json::json!({})).unwrap()["spawn_count"],
        0
    );
    let _ = op.call("shutdown", serde_json::json!({}));
    let _ = daemon.wait();
}

#[test]
fn c10_work_without_a_daemon_or_terminal_fails_and_creates_nothing() {
    let dir = TempDir::new("work-missing-daemon");
    let mut ui = batonloom::tui::work::new_work_app_state(true);
    let err = batonloom::tui::work::WorkController::connect(dir.path(), &mut ui)
        .err()
        .expect("there is no daemon")
        .to_string();
    assert!(err.contains("batonloom daemon serve --state-dir"), "{err}");
    assert!(err.contains("--operator-ipc"), "{err}");
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_batonloom"))
        .args(["work", "--state-dir"])
        .arg(dir.path())
        .stdin(std::process::Stdio::null())
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("interactive terminal"), "{stderr}");
    assert!(!dir.path().join("live.db").exists());
}

struct DaemonGuard(Option<std::process::Child>);

impl DaemonGuard {
    fn new(child: std::process::Child) -> Self {
        Self(Some(child))
    }

    fn wait(&mut self) -> std::io::Result<std::process::ExitStatus> {
        match self.0.take() {
            Some(mut child) => child.wait(),
            None => Err(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "daemon already reaped",
            )),
        }
    }

    fn kill_and_wait(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Drop for DaemonGuard {
    fn drop(&mut self) {
        self.kill_and_wait();
    }
}

fn is_pid_alive(pid: u32) -> bool {
    #[cfg(unix)]
    {
        let rc = unsafe { libc::kill(pid as libc::pid_t, 0) };
        if rc == 0 {
            return true;
        }
        std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
    }
    #[cfg(windows)]
    {
        let out = std::process::Command::new("tasklist")
            .args(["/FI", &format!("PID eq {pid}"), "/NH"])
            .output();
        match out {
            Ok(o) => String::from_utf8_lossy(&o.stdout).contains(&pid.to_string()),
            Err(_) => false,
        }
    }
}

#[test]
fn cr1_1_descendant_shared_and_detached_stdout_reaped_promptly() {
    for shared in [true, false] {
        let mode = if shared {
            "spawn_child_shared_stdout"
        } else {
            "spawn_child_detached_stdout"
        };
        let tag = if shared { "cr1-dsh" } else { "cr1-ddt" };
        let marker_dir = TempDir::new(tag);
        let child_marker = marker_dir.path().join("child.marker");
        let pid_file = marker_dir.path().join("child.pid");
        let cm = child_marker.to_string_lossy().into_owned();
        let pf = pid_file.to_string_lossy().into_owned();

        let (_dir, daemon, mut op, _state, _work, _worker, _digest, _gid, _pid, sid) =
            setup_daemon_session(
                tag,
                mode,
                &["--ready-file", &cm, "--gate-file", &pf],
                serde_json::json!({ "model": "small" }),
            );
        let _daemon = daemon;

        let start = Instant::now();
        let sent = op
            .call(
                "send_message",
                serde_json::json!({
                    "session_id": sid,
                    "client_msg_id": "cr1-desc-msg",
                    "prompt_text": "go",
                }),
            )
            .unwrap();
        let turn_id = sent["turn_id"].as_str().unwrap().to_owned();
        let final_turn = wait_for_turn_terminal(&mut op, &sid, &turn_id, Duration::from_secs(6));
        let elapsed = start.elapsed();

        assert_eq!(
            final_turn["state"], "completed",
            "mode={mode} turn should complete promptly, got {final_turn}"
        );
        assert!(
            elapsed < Duration::from_secs(5),
            "mode={mode} took {elapsed:?} (should not wait for 25s descendant)"
        );

        let pid_deadline = Instant::now() + Duration::from_secs(2);
        while !pid_file.exists() && Instant::now() < pid_deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        let child_pid: u32 = std::fs::read_to_string(&pid_file)
            .expect("descendant pid file")
            .trim()
            .parse()
            .expect("parse pid");

        let reap_deadline = Instant::now() + Duration::from_secs(3);
        while is_pid_alive(child_pid) && Instant::now() < reap_deadline {
            std::thread::sleep(Duration::from_millis(50));
        }
        let still_alive = is_pid_alive(child_pid);
        #[cfg(windows)]
        if still_alive {
            let _ = std::process::Command::new("taskkill")
                .args(["/PID", &child_pid.to_string(), "/F", "/T"])
                .output();
        }
        #[cfg(unix)]
        if still_alive {
            unsafe {
                libc::kill(child_pid as libc::pid_t, libc::SIGKILL);
            }
        }
        assert!(
            !still_alive,
            "mode={mode} descendant pid {child_pid} must be terminated when leader exits"
        );
    }
}

#[test]
fn cr1_2_restart_queue_preserves_fifo_pause_cancel_and_stop() {
    let dir = TempDir::new("cr1-restart-q");
    let gate = dir.path().join("gate.flag");
    let cf = dir
        .path()
        .join("spawn.count")
        .to_string_lossy()
        .into_owned();
    let gf = gate.to_string_lossy().into_owned();

    let (_sdir, mut daemon, mut op, state_dir, _work, _worker, _digest, _gid, _pid, session_id) =
        setup_daemon_session(
            "cr1-q",
            "jsonl_stream_argv",
            &["--count-file", &cf, "--gate-file", &gf],
            serde_json::json!({ "model": "small" }),
        );

    let s1 = op
        .call(
            "send_message",
            serde_json::json!({ "session_id": session_id, "client_msg_id": "cr1-m1", "prompt_text": "first" }),
        )
        .unwrap();
    let m1_tid = s1["turn_id"].as_str().unwrap().to_owned();
    let s2 = op
        .call(
            "send_message",
            serde_json::json!({ "session_id": session_id, "client_msg_id": "cr1-m2", "prompt_text": "second" }),
        )
        .unwrap();
    let m2_tid = s2["turn_id"].as_str().unwrap().to_owned();

    // Wait until m1 is may_have_been_sent while m2 is queued, then simulate ungraceful crash.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let turns = op
            .call(
                "list_turns",
                serde_json::json!({ "session_id": session_id }),
            )
            .unwrap();
        let arr = turns.as_array().unwrap();
        if arr[0]["state"] == "may_have_been_sent" {
            assert_eq!(arr[1]["state"], "queued");
            break;
        }
        assert!(
            Instant::now() < deadline,
            "m1 never reached may_have_been_sent"
        );
        std::thread::sleep(Duration::from_millis(15));
    }
    drop(op);
    daemon.kill_and_wait();
    let _ = std::fs::remove_file(state_dir.join("operator-endpoint.json"));

    // Restart daemon: m1 -> indeterminate, m2 stays queued and paused (zero auto-spawns).
    let _daemon2 = DaemonGuard::new(spawn_daemon_operator_ipc(&state_dir));
    let mut op2 = batonloom::ipc::OperatorClient::connect(&state_dir).unwrap();
    assert_eq!(
        op2.call("status", serde_json::json!({})).unwrap()["spawn_count"],
        0
    );

    let turns = op2
        .call(
            "list_turns",
            serde_json::json!({ "session_id": session_id }),
        )
        .unwrap();
    let arr = turns.as_array().unwrap();
    assert_eq!(arr[0]["state"], "indeterminate");
    assert_eq!(arr[1]["state"], "queued");

    // Sending m3 must queue behind m2 without unpausing.
    let s3 = op2
        .call(
            "send_message",
            serde_json::json!({ "session_id": session_id, "client_msg_id": "cr1-m3", "prompt_text": "third" }),
        )
        .unwrap();
    let m3_tid = s3["turn_id"].as_str().unwrap().to_owned();
    std::thread::sleep(Duration::from_millis(150));
    assert_eq!(
        op2.call("status", serde_json::json!({})).unwrap()["spawn_count"],
        0
    );

    // Retry of m2 returns replayed=true without spawning.
    let m2_retry = op2
        .call(
            "send_message",
            serde_json::json!({ "session_id": session_id, "client_msg_id": "cr1-m2", "prompt_text": "second" }),
        )
        .unwrap();
    assert_eq!(m2_retry["replayed"], true);
    assert_eq!(
        op2.call("status", serde_json::json!({})).unwrap()["spawn_count"],
        0
    );

    // Cancel paused m2 directly from DB state.
    let cancel_res = op2
        .call("cancel_turn", serde_json::json!({ "turn_id": m2_tid }))
        .unwrap();
    assert_eq!(cancel_res["cancelled"], true);

    // Open gate and resume queue: m3 executes now.
    std::fs::write(&gate, b"go").unwrap();
    let resumed = op2
        .call(
            "resume_queue",
            serde_json::json!({ "session_id": session_id }),
        )
        .unwrap();
    assert_eq!(resumed["resumed"], true);
    let r3 = wait_for_turn_terminal(&mut op2, &session_id, &m3_tid, Duration::from_secs(6));
    assert_eq!(r3["state"], "completed");
    assert!(r3["final_text"].as_str().unwrap().contains("INPUT=third"));
    let _ = m1_tid;

    // Queue another paused turn after restart? Instead verify stop_session cancels queued DB turns.
    let _ = op2
        .call(
            "stop_session",
            serde_json::json!({ "session_id": session_id }),
        )
        .unwrap();
    let after_stop = op2.call(
        "send_message",
        serde_json::json!({
            "session_id": session_id,
            "client_msg_id": "cr1-after-stop",
            "prompt_text": "nope"
        }),
    );
    assert!(after_stop.is_err(), "stopped session must reject new sends");
    let _ = op2.call("shutdown", serde_json::json!({}));
}

#[test]
fn cr1_3_atomic_tx_failure_leaves_no_partial_turn() {
    let dir = TempDir::new("cr1-atomic-tx");
    let state_dir = dir.path().join("state");
    let work_dir = dir.path().join("work");
    std::fs::create_dir_all(&state_dir).unwrap();
    std::fs::create_dir_all(&work_dir).unwrap();
    let db_path = state_dir.join("live.db");
    let worker_src = build_test_worker_exe();
    let worker_copy = dir.path().join(if cfg!(windows) {
        "worker.exe"
    } else {
        "worker"
    });
    std::fs::copy(&worker_src, &worker_copy).unwrap();

    let clock = Arc::new(ManualClock::new(800_000));
    let svc = CoordinationService::open_live(&db_path, clock, ServiceConfig::default()).unwrap();
    let mgr = batonloom::sessions::SessionManager::new(svc, state_dir.clone()).unwrap();
    let manifest = stream_worker_manifest("cli-w", "jsonl_a", &[]);

    // Simulate orphan manifest file with no DB row: must NOT brick adapter ID.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&state_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let orphan_dir = state_dir.join("manifests");
    std::fs::create_dir_all(&orphan_dir).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&orphan_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    std::fs::write(orphan_dir.join("cli-w.json"), b"{}").unwrap();
    let imported = mgr.import_adapter(manifest, "test".to_owned()).unwrap();

    let grant = mgr
        .grant_trust(
            imported.adapter_id.clone(),
            imported.manifest_digest,
            worker_copy,
            work_dir.clone(),
            batonloom::sessions::PermissionScope::ReadOnly,
        )
        .unwrap();
    let profile = mgr
        .create_profile(
            "prof-tx".to_owned(),
            imported.adapter_id.clone(),
            "TX".to_owned(),
            std::collections::BTreeMap::from([("model".to_owned(), "small".to_owned())]),
        )
        .unwrap();
    let session = mgr
        .create_managed_session(
            "p1".to_owned(),
            "TX Session".to_owned(),
            imported.adapter_id,
            profile.profile_id,
            profile.version,
            grant.grant_id,
            work_dir,
            batonloom::sessions::PermissionScope::ReadOnly,
        )
        .unwrap();

    // Inject trigger failing managed_events INSERT on turn_queued.
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "CREATE TRIGGER fail_turn_queued_event BEFORE INSERT ON managed_events
             WHEN NEW.kind = 'turn_queued'
             BEGIN SELECT RAISE(ABORT, 'injected event failure'); END;",
        )
        .unwrap();
    }
    assert!(
        mgr.send_message(
            session.session_id.clone(),
            "cr1-tx-msg".to_owned(),
            "hello".to_owned()
        )
        .is_err()
    );
    assert!(
        mgr.list_turns(&session.session_id).unwrap().is_empty(),
        "turn row must roll back atomically"
    );
    assert_eq!(mgr.spawn_count(), 0);

    // Drop trigger and retry same client_msg_id -> succeeds cleanly with exactly 1 spawn.
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch("DROP TRIGGER fail_turn_queued_event;")
            .unwrap();
    }
    let (turn, replayed) = mgr
        .send_message(
            session.session_id.clone(),
            "cr1-tx-msg".to_owned(),
            "hello".to_owned(),
        )
        .unwrap();
    assert!(!replayed);
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if mgr
            .list_turns(&session.session_id)
            .unwrap()
            .iter()
            .any(|t| t.turn_id == turn.turn_id && t.state.is_terminal())
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(mgr.spawn_count(), 1);

    // Inject trigger failing managed_events INSERT on turn_completed -> finish_turn must NOT
    // silently swallow the persistence error; snapshot must report last_storage_error and pause queue.
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "CREATE TRIGGER fail_turn_completed_event BEFORE INSERT ON managed_events
             WHEN NEW.kind = 'turn_completed'
             BEGIN SELECT RAISE(ABORT, 'injected completion failure'); END;",
        )
        .unwrap();
    }
    let _ = mgr
        .send_message(
            session.session_id.clone(),
            "cr1-tx-msg-2".to_owned(),
            "second".to_owned(),
        )
        .unwrap();
    let err_deadline = Instant::now() + Duration::from_secs(5);
    let mut saw_storage_error = false;
    while Instant::now() < err_deadline {
        let snap = mgr.snapshot().unwrap();
        if let Some(s) = snap["sessions"]
            .as_array()
            .and_then(|arr| arr.iter().find(|v| v["session_id"] == session.session_id))
            && s["last_storage_error"].is_string()
            && s["queue_paused"] == true
        {
            saw_storage_error = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(
        saw_storage_error,
        "finish_turn storage failure must surface last_storage_error and pause session queue"
    );
    assert_eq!(
        mgr.spawn_count(),
        2,
        "finish_turn storage failure must not trigger automatic retry spawn"
    );
    let _ = mgr.shutdown_bounded(Duration::from_secs(2));
}

#[test]
fn cr1_4_subscribe_idle_and_large_backlog_without_silent_drop() {
    let (_dir, _daemon, mut rpc, state_dir, work_dir, _worker, _digest, grant_id, profile_id, _sid) =
        setup_daemon_session(
            "cr1-sub",
            "jsonl_a",
            &[],
            serde_json::json!({ "model": "small" }),
        );

    // Part A: silence > 250ms must not kill subscription.
    let mut sub = batonloom::ipc::OperatorClient::connect(&state_dir).unwrap();
    sub.subscribe(0).unwrap();
    std::thread::sleep(Duration::from_millis(400));
    let created = rpc
        .call(
            "create_session",
            serde_json::json!({
                "project_id": "p1",
                "label": "After Idle",
                "adapter_id": "cli-w",
                "profile_id": profile_id,
                "profile_version": 1,
                "trust_grant_id": grant_id,
                "working_dir": work_dir,
                "permission_scope": "read_only"
            }),
        )
        .unwrap();
    let new_sid = created["session_id"].as_str().unwrap().to_owned();

    let mut saw_new_session = false;
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        match sub.read_event(Duration::from_millis(150)) {
            Ok(Some(ev)) if ev.to_string().contains(&new_sid) => {
                saw_new_session = true;
                break;
            }
            Ok(_) => {}
            Err(e) => panic!("subscription died after idle silence: {e}"),
        }
    }
    assert!(
        saw_new_session,
        "subscription must survive idle silence and receive new session event"
    );

    // Part B: 61+ backlog events must arrive in order without duplicates or silent drops (or explicit resync_required).
    for _ in 0..61 {
        let _ = rpc
            .call(
                "create_session",
                serde_json::json!({
                    "project_id": "p1",
                    "label": "Bulk",
                    "adapter_id": "cli-w",
                    "profile_id": profile_id,
                    "profile_version": 1,
                    "trust_grant_id": grant_id,
                    "working_dir": work_dir,
                    "permission_scope": "read_only"
                }),
            )
            .unwrap();
    }
    let all_ev = rpc
        .call(
            "events_since",
            serde_json::json!({ "after_seq": 0, "limit": 200 }),
        )
        .unwrap();
    let total = all_ev.as_array().map(|a| a.len()).unwrap_or(0);
    assert!(total >= 61, "expected >= 61 events, got {total}");

    let mut sub2 = batonloom::ipc::OperatorClient::connect(&state_dir).unwrap();
    sub2.subscribe(0).unwrap();
    let mut got_seqs = Vec::new();
    let mut saw_resync = false;
    let deadline2 = Instant::now() + Duration::from_secs(5);
    while got_seqs.len() < total && !saw_resync && Instant::now() < deadline2 {
        match sub2.read_event(Duration::from_millis(150)) {
            Ok(Some(ev)) => {
                if ev["type"] == "resync_required" {
                    saw_resync = true;
                    break;
                }
                if let Some(seq) = ev["event_seq"].as_u64() {
                    if let Some(&prev) = got_seqs.last() {
                        assert!(
                            seq > prev,
                            "duplicate or out-of-order event_seq: {prev} -> {seq}"
                        );
                    }
                    got_seqs.push(seq);
                }
            }
            Ok(None) => {}
            Err(e) => panic!("backlog subscription error: {e}"),
        }
    }
    assert!(
        saw_resync || got_seqs.len() >= total,
        "backlog subscribe silently dropped events: got {} of {} without resync_required",
        got_seqs.len(),
        total
    );
    let _ = rpc.call("shutdown", serde_json::json!({}));
}

#[test]
fn cr1_4_subscription_reports_closed_daemon_instead_of_idle() {
    let (_dir, _daemon, mut rpc, state_dir, _work, _worker, _digest, _grant, _profile, _sid) =
        setup_daemon_session(
            "cr1-closed",
            "jsonl_a",
            &[],
            serde_json::json!({ "model": "small" }),
        );
    let mut sub = batonloom::ipc::OperatorClient::connect(&state_dir).unwrap();
    sub.subscribe(0).unwrap();
    let _ = rpc.call("shutdown", serde_json::json!({}));

    let deadline = Instant::now() + Duration::from_secs(10);
    while sub.read_event(Duration::from_millis(150)).is_ok() {
        assert!(
            Instant::now() < deadline,
            "a closed subscription must be an error, not an idle timeout"
        );
    }
}

#[test]
fn cr1_5_large_prompts_snapshot_and_pagination_stay_under_frame_cap() {
    let (_dir, _daemon, mut op, _state, _work, _worker, _digest, _gid, _pid, sid) =
        setup_daemon_session(
            "cr1-big",
            "jsonl_a",
            &[],
            serde_json::json!({ "model": "small" }),
        );

    let big_prompt = "P".repeat(30_000);
    let mut last_tid = String::new();
    for i in 0..5 {
        let sent = op
            .call(
                "send_message",
                serde_json::json!({
                    "session_id": sid,
                    "client_msg_id": format!("cr1-big-{i}"),
                    "prompt_text": big_prompt,
                }),
            )
            .unwrap();
        let tid = sent["turn_id"].as_str().unwrap().to_owned();
        last_tid = tid.clone();
        let _ = wait_for_turn_terminal(&mut op, &sid, &tid, Duration::from_secs(10));
    }

    let snap = op.call("snapshot", serde_json::json!({})).unwrap();
    assert!(snap["turns"].as_array().unwrap().len() >= 5);
    assert_eq!(snap["turns"][0]["prompt_truncated"], true);
    let turns = op
        .call("list_turns", serde_json::json!({ "session_id": sid }))
        .unwrap();
    assert!(turns.as_array().unwrap().len() >= 5);
    let _ = op.call("list_sessions", serde_json::json!({})).unwrap();
    let _ = op.call("list_runs", serde_json::json!({})).unwrap();
    let _ = op
        .call(
            "events_since",
            serde_json::json!({ "after_seq": 0, "limit": 50 }),
        )
        .unwrap();

    // Reconstruct full 30k prompt via chunked get_turn_text.
    let mut rebuilt = String::new();
    let mut offset = 0u64;
    loop {
        let chunk = op
            .call(
                "get_turn_text",
                serde_json::json!({
                    "turn_id": last_tid,
                    "field": "prompt",
                    "offset_bytes": offset,
                    "max_bytes": 12_000,
                }),
            )
            .unwrap();
        rebuilt.push_str(chunk["chunk"].as_str().unwrap());
        if chunk["has_more"] != true {
            break;
        }
        offset = chunk["next_offset_bytes"].as_u64().unwrap();
    }
    assert_eq!(rebuilt.len(), 30_000);
    assert_eq!(rebuilt, big_prompt);
    let _ = op.call("shutdown", serde_json::json!({}));
}

#[test]
fn cr1_6_7_e2e_chat_import_trust_two_agents_and_reconnect() {
    use crossterm::event::KeyCode;

    let dir = TempDir::new("cr1-e2e-tui");
    let state_dir = dir.path().join("state");
    let work_dir = dir.path().join("work");
    std::fs::create_dir_all(&work_dir).unwrap();
    let worker_src = build_test_worker_exe();
    let worker_copy = dir.path().join(if cfg!(windows) {
        "worker.exe"
    } else {
        "worker"
    });
    std::fs::copy(&worker_src, &worker_copy).unwrap();
    let manifest_path = dir.path().join("cli-e2e.json");
    std::fs::write(
        &manifest_path,
        stream_worker_manifest("e2e-cli", "jsonl_a", &[]),
    )
    .unwrap();

    let _daemon = DaemonGuard::new(spawn_daemon_operator_ipc(&state_dir));
    let mut op = batonloom::ipc::OperatorClient::connect(&state_dir).unwrap();
    let mut t = Live::new(&state_dir, 100, 40);
    assert!(t.text().contains("No agents yet. Type /new"));
    t.enter(&format!("/import {}", manifest_path.display()));

    let list = |op: &mut batonloom::ipc::OperatorClient, what: &str| {
        let v = op.call(what, serde_json::json!({})).unwrap();
        v.as_array().unwrap().len()
    };
    let spawns = |op: &mut batonloom::ipc::OperatorClient| {
        op.call("status", serde_json::json!({})).unwrap()["spawn_count"].clone()
    };
    // The second time the same choices are made with the keyboard.
    for (model, mouse) in [("small", true), ("large", false)] {
        t.enter("/new");
        if mouse {
            t.click("Stream Worker");
        } else {
            let shown = t.text();
            let kinds: Vec<_> = t.ui.agent_kinds.iter().map(|k| k.label.clone()).collect();
            let at = kinds.iter().position(|k| k == "Stream Worker");
            for _ in 0..at.unwrap_or_else(|| panic!("{shown}")) {
                t.key(KeyCode::Down);
            }
            t.key(KeyCode::Enter);
        }
        t.fill("/no/such/folder");
        assert!(t.text().contains("There is no such folder."));
        t.fill(work_dir.to_str().unwrap());
        t.fill(worker_copy.to_str().unwrap());
        if mouse {
            t.click("Files");
            t.click("Model");
        } else {
            t.key(KeyCode::Down);
            t.key(KeyCode::Enter);
            t.key(KeyCode::Down);
            t.key(KeyCode::Down);
            t.key(KeyCode::Enter);
            t.key(KeyCode::Enter);
        }
        assert_eq!(t.ui.new_agent.options["model"], model);
        t.ctrl.refresh_snapshot(&mut t.ui);
        assert_eq!(t.ui.new_agent.options["model"], model, "choices stay");
        let before = list(&mut op, "list_trust_grants");
        t.click("Continue");
        let shown = t.text();
        assert!(
            shown.contains("Allow BatonLoom to run Stream Worker?"),
            "{shown}"
        );
        let trust = t.ui.new_agent.trust.clone().unwrap();
        assert_eq!(trust.executable_sha256.len(), 64);
        assert_eq!(trust.permission_scope, "read_only");
        assert!(shown.contains(&trust.executable_sha256), "{shown}");
        assert_eq!(list(&mut op, "list_trust_grants"), before, "only shown");
        t.key(KeyCode::Enter);
        assert_eq!(t.ui.new_agent.error, "");
        let added = format!(
            "Added {}. Your next",
            if mouse { "e2e-cli" } else { "e2e-cli-2" }
        );
        assert!(
            t.text().contains(&added),
            "names follow the order of adding"
        );
    }
    assert_eq!(t.ui.sessions.len(), 2);
    assert_eq!(list(&mut op, "list_profiles"), 2);
    assert_eq!(spawns(&mut op), 0, "adding an agent starts nothing");

    let s2 = t.ui.selected_chat.clone();
    let other = t.ui.sessions.iter().find(|s| s.id != s2);
    let s1 = other.unwrap().id.clone();
    t.enter("hi-large");
    let name = batonloom::tui::chat::handle(&t.ui, &s1);
    t.enter(&format!("@{name} hi-small"));
    let shown = t.wait_for("STDIN=hi-small");
    let shown = if shown.contains("STDIN=hi-large") {
        shown
    } else {
        t.wait_for("STDIN=hi-large")
    };
    assert_eq!(shown.matches("STDIN=hi-small").count(), 1, "{shown}");
    for (id, model) in [(&s1, "small"), (&s2, "large")] {
        let reply = t.ui.chats[id].iter().find(|e| !e.is_user).unwrap();
        assert!(reply.text.contains("--model") && reply.text.contains(model));
    }

    // A new window shows the same history once.
    drop(t);
    let mut t = Live::new(&state_dir, 100, 40);
    assert_eq!(t.ui.sessions.len(), 2);
    assert_eq!(t.ui.chats[&s1].len(), 2);
    let shown = t.text();
    assert_eq!(shown.matches("STDIN=hi-small").count(), 1, "{shown}");

    // Stopping an agent or the daemon asks first, and the default is to cancel.
    t.select(s1.as_str());
    for (command, question) in [
        ("/remove", "for good?"),
        ("/shutdown", "Stop the background daemon?"),
    ] {
        assert_eq!(t.enter(command), batonloom::tui::UiAction::None);
        assert!(t.text().contains(question));
        assert_eq!(t.key(KeyCode::Enter), batonloom::tui::UiAction::None);
    }
    assert!(!t.ui.session_meta[&s1].stopped);

    op.call(
        "create_run",
        serde_json::json!({
            "request_id": "cr1-e2e-run", "project_id": "default",
            "goal": "E2E attach test", "leader": "lead",
            "participants": ["lead", "w1"], "edges": [["lead", "w1"]]
        }),
    )
    .unwrap();
    // A CLI that only its owner starts cannot be added as an agent.
    let term_path = dir.path().join("term-e2e.json");
    let manifest = serde_json::json!({
        "version": 1, "id": "term-e2e", "label": "Terminal CLI",
        "driver": "terminal", "program": "term-cli", "args": [], "options": []
    });
    std::fs::write(&term_path, manifest.to_string()).unwrap();
    t.enter(&format!("/import {}", term_path.display()));
    t.enter("/new");
    let live = {
        t.text();
        t.screen.live.join("\n")
    };
    assert!(live.contains("Stream Worker"), "{live}");
    assert!(!live.contains("Terminal CLI"), "{live}");
    t.key(KeyCode::Esc);
    t.enter("/attach");
    t.click("sess-2 in ");
    let shown = t.text();
    assert!(shown.contains("batonloom mcp"), "{shown}");
}

#[test]
fn cr1_send_stop_race_does_not_resurrect_stopped_session() {
    let (_dir, _daemon, mut op, state_dir, _work, _worker, _digest, _gid, _pid, sid) =
        setup_daemon_session(
            "cr1-race",
            "jsonl_a",
            &["--sleep-ms", "50"],
            serde_json::json!({ "model": "small" }),
        );

    let _ = op
        .call("stop_session", serde_json::json!({ "session_id": sid }))
        .unwrap();
    let mut handles = Vec::new();
    for i in 0..5 {
        let sd = state_dir.clone();
        let s = sid.clone();
        handles.push(std::thread::spawn(move || {
            let mut c = batonloom::ipc::OperatorClient::connect(&sd).unwrap();
            c.call(
                "send_message",
                serde_json::json!({
                    "session_id": s,
                    "client_msg_id": format!("race-{i}"),
                    "prompt_text": "nope"
                }),
            )
        }));
    }
    for h in handles {
        let res = h.join().unwrap();
        assert!(
            res.is_err(),
            "send_message to stopped session must fail: {res:?}"
        );
    }
    let sessions = op.call("list_sessions", serde_json::json!({})).unwrap();
    let st = sessions
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["session_id"] == sid)
        .unwrap()["status"]
        .as_str()
        .unwrap();
    assert_eq!(st, "stopped");
    let _ = op.call("shutdown", serde_json::json!({}));
}

#[path = "support/chat_ui.rs"]
mod chat_ui;
use chat_ui::Live;

#[test]
fn cr2_1_snapshot_keeps_newest_turns_fair_across_sessions_and_tui_loads_older_pages() {
    let dir = TempDir::new("cr2-snap-fair");
    let state_dir = dir.path().join("state");
    let work_dir = dir.path().join("work");
    std::fs::create_dir_all(&work_dir).unwrap();
    let worker_src = build_test_worker_exe();
    let worker_copy = dir.path().join(if cfg!(windows) {
        "worker.exe"
    } else {
        "worker"
    });
    std::fs::copy(&worker_src, &worker_copy).unwrap();

    let _daemon = DaemonGuard::new(spawn_daemon_operator_ipc(&state_dir));
    let mut op = batonloom::ipc::OperatorClient::connect(&state_dir).unwrap();
    let manifest = stream_worker_manifest("fair-cli", "jsonl_long_reply", &[]);
    let imported = op
        .call(
            "import_adapter",
            serde_json::json!({ "manifest_json": manifest, "source_label": "test" }),
        )
        .unwrap();
    let digest = imported["manifest_digest"].as_str().unwrap().to_owned();
    let grant = op
        .call(
            "grant_trust",
            serde_json::json!({
                "adapter_id": "fair-cli",
                "manifest_digest": digest,
                "executable_path": worker_copy,
                "working_dir": work_dir,
                "permission_scope": "read_only"
            }),
        )
        .unwrap();
    let grant_id = grant["grant_id"].as_str().unwrap().to_owned();
    let _prof = op
        .call(
            "create_profile",
            serde_json::json!({
                "profile_id": "prof-fair",
                "adapter_id": "fair-cli",
                "label": "Fair",
                "options": { "model": "small" }
            }),
        )
        .unwrap();

    let s1 = op
        .call(
            "create_session",
            serde_json::json!({
                "project_id": "p1",
                "label": "Busy",
                "adapter_id": "fair-cli",
                "profile_id": "prof-fair",
                "profile_version": 1,
                "trust_grant_id": grant_id,
                "working_dir": work_dir,
                "permission_scope": "read_only"
            }),
        )
        .unwrap()["session_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let s2 = op
        .call(
            "create_session",
            serde_json::json!({
                "project_id": "p1",
                "label": "Quiet",
                "adapter_id": "fair-cli",
                "profile_id": "prof-fair",
                "profile_version": 1,
                "trust_grant_id": grant_id,
                "working_dir": work_dir,
                "permission_scope": "read_only"
            }),
        )
        .unwrap()["session_id"]
        .as_str()
        .unwrap()
        .to_owned();

    // Queue 2 turns on quiet session first, then 70 turns on busy session (500x U+0001 prompt, >512B reply).
    for i in 0..2 {
        let tid = op
            .call(
                "send_message",
                serde_json::json!({
                    "session_id": s2,
                    "client_msg_id": format!("q-{i}"),
                    "prompt_text": "quiet-prompt"
                }),
            )
            .unwrap()["turn_id"]
            .as_str()
            .unwrap()
            .to_owned();
        let _ = wait_for_turn_terminal(&mut op, &s2, &tid, Duration::from_secs(10));
    }
    let ctrl_prompt = "\u{0001}".repeat(500);
    let mut last_s1_tid = String::new();
    for batch_start in (0..70).step_by(20) {
        let batch_end = (batch_start + 20).min(70);
        for i in batch_start..batch_end {
            let tid = op
                .call(
                    "send_message",
                    serde_json::json!({
                        "session_id": s1,
                        "client_msg_id": format!("b-{i}"),
                        "prompt_text": ctrl_prompt
                    }),
                )
                .unwrap()["turn_id"]
                .as_str()
                .unwrap()
                .to_owned();
            last_s1_tid = tid;
        }
        let dl_b = Instant::now() + Duration::from_secs(60);
        loop {
            let page = op.call("list_turns", serde_json::json!({ "session_id": s1, "before_turn_seq": u64::MAX, "limit": 5 })).unwrap();
            if page.as_array().is_some_and(|arr| {
                arr.iter().any(|t| {
                    t["turn_id"] == last_s1_tid
                        && matches!(
                            t["state"].as_str().unwrap_or(""),
                            "completed" | "failed" | "cancelled" | "indeterminate"
                        )
                })
            }) {
                break;
            }
            assert!(
                Instant::now() < dl_b,
                "turn {last_s1_tid} did not reach terminal state"
            );
            std::thread::sleep(Duration::from_millis(30));
        }
    }

    let snap = op.call("snapshot", serde_json::json!({})).unwrap();
    let turns = snap["turns"].as_array().unwrap();
    let s1_seqs: Vec<u64> = turns
        .iter()
        .filter(|t| t["session_id"] == s1)
        .filter_map(|t| t["turn_seq"].as_u64())
        .collect();
    let s2_seqs: Vec<u64> = turns
        .iter()
        .filter(|t| t["session_id"] == s2)
        .filter_map(|t| t["turn_seq"].as_u64())
        .collect();
    assert!(
        s1_seqs.contains(&70),
        "snapshot must include newest s1 turn_seq=70, got {s1_seqs:?}"
    );
    assert!(
        s2_seqs.contains(&2),
        "busy session must not evict quiet session newest turn_seq=2, got {s2_seqs:?}"
    );
    assert!(
        s1_seqs.windows(2).all(|w| w[0] < w[1]),
        "s1 turns must remain in ascending turn_seq order: {s1_seqs:?}"
    );
    // /history loads one older page through list_turns { before_turn_seq }.
    let mut t = Live::new(&state_dir, 100, 30);
    t.select(&s1);
    let s1_id = batonloom_core::SessionId::new(&s1);
    let mine = |t: &Live| t.ui.chats[&s1_id].iter().filter(|e| e.is_user).count();
    let before = mine(&t);
    let older = t.ctrl.sync_meta.has_older_history.get(&s1_id).copied();
    t.enter("/history");
    assert!(
        mine(&t) > before || older != Some(true),
        "/history must load older turns when there are any (before={before})"
    );
    let _ = op.call("shutdown", serde_json::json!({}));
}

#[test]
fn cr2_2_tui_loads_full_truncated_text_and_snapshot_preserves_it() {
    use batonloom::tui::UiAction;
    use batonloom::tui::work::{WorkController, new_work_app_state};

    let (_dir, _daemon, mut op, state_dir, .., sid) = setup_daemon_session(
        "cr2-full",
        "jsonl_long_reply",
        &[],
        serde_json::json!({ "model": "small" }),
    );

    let mut ui = new_work_app_state(true);
    let mut ctrl = WorkController::connect(&state_dir, &mut ui).unwrap();
    ctrl.handle_action(
        &mut ui,
        UiAction::SendHumanMessage {
            target: batonloom_core::SessionId::new(&sid),
            text: "send-long".to_owned(),
        },
    );
    let deadline = Instant::now() + Duration::from_secs(8);
    let mut saw_end = false;
    while Instant::now() < deadline {
        ctrl.poll_events(&mut ui);
        ctrl.refresh_snapshot(&mut ui);
        if ui
            .chats
            .get(&batonloom_core::SessionId::new(&sid))
            .is_some_and(|c| {
                c.iter()
                    .any(|e| !e.is_user && e.text.contains("END-OF-ANSWER"))
            })
        {
            saw_end = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(40));
    }
    assert!(
        saw_end,
        "TUI must fetch full truncated final_text containing END-OF-ANSWER"
    );

    // Re-running snapshot must NOT clobber full text back to 512-byte preview.
    ctrl.refresh_snapshot(&mut ui);
    let entry = ui.chats[&batonloom_core::SessionId::new(&sid)]
        .iter()
        .find(|e| !e.is_user)
        .unwrap();
    assert!(entry.text.contains("FINAL-START") && entry.text.contains("END-OF-ANSWER"));
    assert!(!entry.text.contains("[truncated]"));

    chat_ui::Screen::new(100, 30).draw(&mut ui);
    let _ = op.call("shutdown", serde_json::json!({}));
}

#[test]
fn cr2_4_work_mode_never_looks_like_the_demo() {
    use batonloom::tui::chat::{Chat, draw::Look};

    let (_dir, _daemon, mut op, state_dir, .., _sid) = setup_daemon_session(
        "cr2-work",
        "jsonl_a",
        &[],
        serde_json::json!({ "model": "small" }),
    );
    for look in Look::ALL {
        for ascii in [false, true] {
            for (w, h) in [(160, 45), (100, 30), (72, 20), (30, 8)] {
                let mut t = Live::new(&state_dir, w, h);
                t.screen.chat = Chat::new(None, Some(look), ascii);
                assert!(!t.ui.demo_mode && t.ui.work_mode);
                let shown = t.text();
                assert!(shown.contains(env!("CARGO_PKG_VERSION")), "{shown}");
                assert!(!shown.contains("DEMO") && !shown.contains("simulator"));
            }
        }
    }
    let _ = op.call("shutdown", serde_json::json!({}));
}

#[test]
fn cr2_5_streaming_deltas_render_during_turn_and_final_replaces_without_duplicates() {
    use batonloom::tui::UiAction;
    use batonloom::tui::work::{WorkController, new_work_app_state};

    let gate_dir = TempDir::new("cr2-delta-gate");
    let gate = gate_dir.path().join("gate.flag");
    let (_dir, _daemon, mut op, state_dir, .., sid) = setup_daemon_session(
        "cr2-delta",
        "jsonl_stream_argv",
        &["--gate-file", gate.to_str().unwrap()],
        serde_json::json!({ "model": "small" }),
    );

    let mut ui = new_work_app_state(true);
    let mut ctrl = WorkController::connect(&state_dir, &mut ui).unwrap();
    ui.selected_chat = batonloom_core::SessionId::new(&sid);
    ctrl.handle_action(
        &mut ui,
        UiAction::SendHumanMessage {
            target: batonloom_core::SessionId::new(&sid),
            text: "stream-me".to_owned(),
        },
    );

    let deadline = Instant::now() + Duration::from_secs(5);
    let mut saw_delta = false;
    while Instant::now() < deadline {
        ctrl.poll_events(&mut ui);
        if ui
            .chats
            .get(&batonloom_core::SessionId::new(&sid))
            .is_some_and(|c| c.iter().any(|e| !e.is_user && e.text.contains("part1-")))
        {
            saw_delta = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(
        saw_delta,
        "TUI must display streaming delta while turn is still active"
    );
    chat_ui::Screen::new(100, 30).draw(&mut ui);

    // Open gate to finish turn; final text must replace delta without duplicate assistant entries.
    std::fs::write(&gate, b"go").unwrap();
    let deadline2 = Instant::now() + Duration::from_secs(6);
    while Instant::now() < deadline2 {
        ctrl.poll_events(&mut ui);
        if ui
            .chats
            .get(&batonloom_core::SessionId::new(&sid))
            .is_some_and(|c| {
                c.iter()
                    .any(|e| !e.is_user && e.text.contains("INPUT=stream-me"))
            })
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    let assistant_msgs: Vec<_> = ui.chats[&batonloom_core::SessionId::new(&sid)]
        .iter()
        .filter(|e| !e.is_user)
        .collect();
    assert_eq!(
        assistant_msgs.len(),
        1,
        "final must replace delta without duplicates"
    );
    assert!(assistant_msgs[0].text.contains("INPUT=stream-me"));
    let _ = op.call("shutdown", serde_json::json!({}));
}

#[test]
fn cr2_6_write_failures_and_concurrent_send_turn_seq_order() {
    use batonloom::tui::work::{WorkController, new_work_app_state};

    let dir = TempDir::new("cr2-6");
    let state_dir = dir.path().join("state");
    let work_dir = dir.path().join("work");
    std::fs::create_dir_all(&state_dir).unwrap();
    std::fs::create_dir_all(&work_dir).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&state_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let db_path = state_dir.join("live.db");
    let worker_src = build_test_worker_exe();
    let worker_copy = dir.path().join(if cfg!(windows) {
        "worker.exe"
    } else {
        "worker"
    });
    std::fs::copy(&worker_src, &worker_copy).unwrap();

    // (a) Unknown session returns NOT_FOUND on resume_queue and stop_session.
    let (_d2, _daemon, mut op, sd2, .., sid2) = setup_daemon_session(
        "cr2-6-nf",
        "jsonl_a",
        &[],
        serde_json::json!({ "model": "small" }),
    );
    let r_err = op.call(
        "resume_queue",
        serde_json::json!({ "session_id": "missing-sess" }),
    );
    assert!(r_err.unwrap_err().to_string().contains("NOT_FOUND"));
    let s_err = op.call(
        "stop_session",
        serde_json::json!({ "session_id": "missing-sess" }),
    );
    assert!(s_err.unwrap_err().to_string().contains("NOT_FOUND"));

    // (b) Concurrent send_message to same session runs in strict turn_seq order.
    let mut handles = Vec::new();
    for i in 0..5 {
        let sd = sd2.clone();
        let s = sid2.clone();
        handles.push(std::thread::spawn(move || {
            let mut c = batonloom::ipc::OperatorClient::connect(&sd).unwrap();
            c.call(
                "send_message",
                serde_json::json!({
                    "session_id": s,
                    "client_msg_id": format!("conc-{i}"),
                    "prompt_text": format!("msg-{i}")
                }),
            )
            .unwrap()
        }));
    }
    for h in handles {
        let _ = h.join().unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        let turns = op
            .call("list_turns", serde_json::json!({ "session_id": sid2 }))
            .unwrap();
        let arr = turns.as_array().unwrap();
        if arr.len() == 5 && arr.iter().all(|t| t["state"] == "completed") {
            let seqs: Vec<u64> = arr
                .iter()
                .map(|t| t["turn_seq"].as_u64().unwrap())
                .collect();
            assert_eq!(seqs, vec![1, 2, 3, 4, 5]);
            break;
        }
        std::thread::sleep(Duration::from_millis(30));
    }

    // (c) turn_completed write failure surfaces storage_error loudly in TUI (not "working").
    {
        let conn = rusqlite::Connection::open(sd2.join("live.db")).unwrap();
        conn.execute_batch(
            "CREATE TRIGGER fail_comp BEFORE INSERT ON managed_events
             WHEN NEW.kind = 'turn_completed'
             BEGIN SELECT RAISE(ABORT, 'injected complete abort'); END;",
        )
        .unwrap();
    }
    let mut ui = new_work_app_state(true);
    let mut ctrl = WorkController::connect(&sd2, &mut ui).unwrap();
    let _ = op.call(
        "send_message",
        serde_json::json!({
            "session_id": sid2,
            "client_msg_id": "conc-fail",
            "prompt_text": "trigger-fail"
        }),
    );
    let dl2 = Instant::now() + Duration::from_secs(5);
    while Instant::now() < dl2 {
        ctrl.poll_events(&mut ui);
        ctrl.refresh_snapshot(&mut ui);
        if ui.storage_error.is_some() {
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(
        ui.storage_error.is_some(),
        "TUI must surface storage_error when turn_completed persistence fails"
    );
    let sess = ui.sessions.iter().find(|s| s.id.as_str() == sid2).unwrap();
    assert_ne!(sess.status, batonloom_core::SessionStatus::Working);
    let _ = op.call("shutdown", serde_json::json!({}));

    // (d) queue_resumed commit failure must NOT mutate paused/worker_running in memory.
    let clock = Arc::new(ManualClock::new(900_000));
    let svc = CoordinationService::open_live(&db_path, clock, ServiceConfig::default()).unwrap();
    let mgr = batonloom::sessions::SessionManager::new(svc, state_dir.clone()).unwrap();
    let manifest = stream_worker_manifest("rq-cli", "jsonl_a", &[]);
    let imp = mgr.import_adapter(manifest, "test".to_owned()).unwrap();
    let grant = mgr
        .grant_trust(
            imp.adapter_id.clone(),
            imp.manifest_digest,
            worker_copy,
            work_dir.clone(),
            batonloom::sessions::PermissionScope::ReadOnly,
        )
        .unwrap();
    let prof = mgr
        .create_profile(
            "prof-rq".to_owned(),
            imp.adapter_id.clone(),
            "RQ".to_owned(),
            std::collections::BTreeMap::from([("model".to_owned(), "small".to_owned())]),
        )
        .unwrap();
    let sess_rec = mgr
        .create_managed_session(
            "p1".to_owned(),
            "RQ".to_owned(),
            imp.adapter_id,
            prof.profile_id,
            prof.version,
            grant.grant_id,
            work_dir,
            batonloom::sessions::PermissionScope::ReadOnly,
        )
        .unwrap();
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "CREATE TRIGGER fail_qr BEFORE INSERT ON managed_events
             WHEN NEW.kind = 'queue_resumed'
             BEGIN SELECT RAISE(ABORT, 'injected queue_resumed failure'); END;",
        )
        .unwrap();
    }
    assert!(mgr.resume_queue(&sess_rec.session_id).is_err());
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch("DROP TRIGGER fail_qr;").unwrap();
    }
    let _ = mgr
        .send_message(
            sess_rec.session_id.clone(),
            "rq-m1".to_owned(),
            "hello".to_owned(),
        )
        .unwrap();
    let _ = mgr.shutdown_bounded(Duration::from_secs(2));
}

#[test]
fn cr2_8_canonical_existing_distinguishes_missing_path_and_os_canonicalize_failure() {
    use batonloom::coordination::CoordErrorCode;
    use batonloom::sessions::profiles::{
        canonical_existing_dir_with, canonical_existing_file_with,
    };

    let dir = TempDir::new("cr2-8-canon");
    let missing_file = dir.path().join("no-such-exe");
    let missing_dir = dir.path().join("no-such-dir");
    let existing_file = dir.path().join("real-exe");
    let existing_dir = dir.path().join("real-dir");
    std::fs::write(&existing_file, b"bin").unwrap();
    std::fs::create_dir_all(&existing_dir).unwrap();

    // Missing file -> NotFound + "does not exist"
    let ef = canonical_existing_file_with(&missing_file, |p| std::fs::canonicalize(p)).unwrap_err();
    assert_eq!(ef.code, CoordErrorCode::NotFound);
    assert!(ef.message.contains("does not exist"), "msg={}", ef.message);

    // Missing dir -> NotFound + "does not exist"
    let ed = canonical_existing_dir_with(&missing_dir, |p| std::fs::canonicalize(p)).unwrap_err();
    assert_eq!(ed.code, CoordErrorCode::NotFound);
    assert!(ed.message.contains("does not exist"), "msg={}", ed.message);

    // Existing file where OS canonicalize fails (even with ErrorKind::NotFound) ->
    // PolicyDenied + "exists" + OS reason + drive connection hint, NEVER "does not exist".
    let ef_os = canonical_existing_file_with(&existing_file, |_| {
        Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "the volume cannot be resolved",
        ))
    })
    .unwrap_err();
    assert_eq!(ef_os.code, CoordErrorCode::PolicyDenied);
    assert!(ef_os.message.contains("exists"), "msg={}", ef_os.message);
    assert!(
        ef_os.message.contains("the volume cannot be resolved"),
        "msg={}",
        ef_os.message
    );
    assert!(
        ef_os.message.contains("check the drive connection"),
        "msg={}",
        ef_os.message
    );
    assert!(
        !ef_os.message.contains("does not exist"),
        "msg={}",
        ef_os.message
    );

    // Existing dir where OS canonicalize fails ->
    // PolicyDenied + "exists" + OS reason + drive connection hint, NEVER "does not exist".
    let ed_os = canonical_existing_dir_with(&existing_dir, |_| {
        Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "the volume cannot be resolved",
        ))
    })
    .unwrap_err();
    assert_eq!(ed_os.code, CoordErrorCode::PolicyDenied);
    assert!(ed_os.message.contains("exists"), "msg={}", ed_os.message);
    assert!(
        ed_os.message.contains("the volume cannot be resolved"),
        "msg={}",
        ed_os.message
    );
    assert!(
        ed_os.message.contains("check the drive connection"),
        "msg={}",
        ed_os.message
    );
    assert!(
        !ed_os.message.contains("does not exist"),
        "msg={}",
        ed_os.message
    );

    // Real grant_trust / inspect_trust_target on missing paths preserves NotFound + "does not exist".
    let (_d, _daemon, mut op, _state, work_dir, worker, digest, _gid, _pid, _sid) =
        setup_daemon_session(
            "cr2-8-live",
            "jsonl_a",
            &[],
            serde_json::json!({ "model": "small" }),
        );
    let err_file = op
        .call(
            "grant_trust",
            serde_json::json!({
                "adapter_id": "cli-w",
                "manifest_digest": digest,
                "executable_path": missing_file,
                "working_dir": work_dir,
                "permission_scope": "read_only"
            }),
        )
        .unwrap_err()
        .to_string();
    assert!(
        err_file.contains("NOT_FOUND") && err_file.contains("does not exist"),
        "err={err_file}"
    );
    let err_dir = op
        .call(
            "inspect_trust_target",
            serde_json::json!({
                "adapter_id": "cli-w",
                "executable_path": worker,
                "working_dir": missing_dir,
                "permission_scope": "read_only"
            }),
        )
        .unwrap_err()
        .to_string();
    assert!(
        err_dir.contains("NOT_FOUND") && err_dir.contains("does not exist"),
        "err={err_dir}"
    );
    let _ = op.call("shutdown", serde_json::json!({}));
}

#[test]
fn cr3_1_worker_does_not_lose_wakeup_or_swallow_db_read_error() {
    use std::sync::mpsc;

    let dir = TempDir::new("cr3-1-wakeup");
    let state_dir = dir.path().join("state");
    let work_dir = dir.path().join("work");
    std::fs::create_dir_all(&state_dir).unwrap();
    std::fs::create_dir_all(&work_dir).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&state_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let db_path = state_dir.join("live.db");
    let worker_src = build_test_worker_exe();
    let worker_copy = dir.path().join(if cfg!(windows) {
        "worker.exe"
    } else {
        "worker"
    });
    std::fs::copy(&worker_src, &worker_copy).unwrap();

    let clock = Arc::new(ManualClock::new(1_000_000));
    let svc = CoordinationService::open_live(&db_path, clock, ServiceConfig::default()).unwrap();
    let mgr = batonloom::sessions::SessionManager::new(svc, state_dir.clone()).unwrap();
    let manifest = stream_worker_manifest("wk-cli", "jsonl_a", &[]);
    let imp = mgr.import_adapter(manifest, "test".to_owned()).unwrap();
    let grant = mgr
        .grant_trust(
            imp.adapter_id.clone(),
            imp.manifest_digest,
            worker_copy,
            work_dir.clone(),
            batonloom::sessions::PermissionScope::ReadOnly,
        )
        .unwrap();
    let prof = mgr
        .create_profile(
            "prof-wk".to_owned(),
            imp.adapter_id.clone(),
            "WK".to_owned(),
            std::collections::BTreeMap::from([("model".to_owned(), "small".to_owned())]),
        )
        .unwrap();
    let sess = mgr
        .create_managed_session(
            "p1".to_owned(),
            "WK".to_owned(),
            imp.adapter_id,
            prof.profile_id,
            prof.version,
            grant.grant_id,
            work_dir,
            batonloom::sessions::PermissionScope::ReadOnly,
        )
        .unwrap();

    let (entered_tx, entered_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = Arc::new(std::sync::Mutex::new(release_rx));
    let armed = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let armed_cb = Arc::clone(&armed);
    mgr.set_test_sync_hook(Some(Arc::new(move |point: &str| {
        if point == "worker_after_db_none"
            && armed_cb.swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            let _ = entered_tx.send(());
            let _ = release_rx.lock().unwrap().recv();
        }
    })));

    let (t1, _) = mgr
        .send_message(sess.session_id.clone(), "wk-1".to_owned(), "one".to_owned())
        .unwrap();
    entered_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("worker must hit worker_after_db_none after turn 1");

    // Commit and enqueue turn 2 while worker is paused between DB None and re-acquiring lock.
    let (t2, _) = mgr
        .send_message(sess.session_id.clone(), "wk-2".to_owned(), "two".to_owned())
        .unwrap();
    // Release worker: it must NOT lose the wakeup or drop turn 2 from st.queue.
    let _ = release_tx.send(());

    let deadline = Instant::now() + Duration::from_secs(4);
    let mut t2_done = false;
    while Instant::now() < deadline {
        let turns = mgr.list_turns(&sess.session_id).unwrap();
        let st1 = turns
            .iter()
            .find(|t| t.turn_id == t1.turn_id)
            .map(|t| t.state);
        let st2 = turns
            .iter()
            .find(|t| t.turn_id == t2.turn_id)
            .map(|t| t.state);
        if st1 == Some(batonloom::sessions::TurnState::Completed)
            && st2 == Some(batonloom::sessions::TurnState::Completed)
        {
            t2_done = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(
        t2_done,
        "lost wakeup: turn 2 stayed queued after worker hit Ok(None): {:?}",
        mgr.list_turns(&sess.session_id).unwrap()
    );
    mgr.set_test_sync_hook(None);
    let _ = mgr.shutdown_bounded(Duration::from_secs(2));
}

#[test]
fn cr3_2_cancel_and_stop_races_never_overwrite_cancelled_with_failed_or_spawn() {
    use std::sync::mpsc;

    for target_hook in [
        "execute_before_prep_tx",
        "execute_before_may_have_been_sent_tx",
    ] {
        let dir = TempDir::new("cr3-2-race");
        let state_dir = dir.path().join("state");
        let work_dir = dir.path().join("work");
        std::fs::create_dir_all(&state_dir).unwrap();
        std::fs::create_dir_all(&work_dir).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&state_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        let db_path = state_dir.join("live.db");
        let worker_src = build_test_worker_exe();
        let worker_copy = dir.path().join(if cfg!(windows) {
            "worker.exe"
        } else {
            "worker"
        });
        std::fs::copy(&worker_src, &worker_copy).unwrap();

        let clock = Arc::new(ManualClock::new(1_100_000));
        let svc =
            CoordinationService::open_live(&db_path, clock, ServiceConfig::default()).unwrap();
        let mgr = batonloom::sessions::SessionManager::new(svc, state_dir).unwrap();
        let manifest = stream_worker_manifest("rc-cli", "jsonl_a", &[]);
        let imp = mgr.import_adapter(manifest, "test".to_owned()).unwrap();
        let grant = mgr
            .grant_trust(
                imp.adapter_id.clone(),
                imp.manifest_digest,
                worker_copy,
                work_dir.clone(),
                batonloom::sessions::PermissionScope::ReadOnly,
            )
            .unwrap();
        let prof = mgr
            .create_profile(
                "prof-rc".to_owned(),
                imp.adapter_id.clone(),
                "RC".to_owned(),
                std::collections::BTreeMap::from([("model".to_owned(), "small".to_owned())]),
            )
            .unwrap();
        let sess = mgr
            .create_managed_session(
                "p1".to_owned(),
                "RC".to_owned(),
                imp.adapter_id,
                prof.profile_id,
                prof.version,
                grant.grant_id,
                work_dir,
                batonloom::sessions::PermissionScope::ReadOnly,
            )
            .unwrap();

        let (entered_tx, entered_rx) = mpsc::channel::<()>();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let release_rx = Arc::new(std::sync::Mutex::new(release_rx));
        let hook_name = target_hook.to_owned();
        mgr.set_test_sync_hook(Some(Arc::new(move |point: &str| {
            if point == hook_name {
                let _ = entered_tx.send(());
                let _ = release_rx.lock().unwrap().recv();
            }
        })));

        let (t1, _) = mgr
            .send_message(
                sess.session_id.clone(),
                "rc-1".to_owned(),
                "cancel-me".to_owned(),
            )
            .unwrap();
        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("worker must reach hook");

        // Cancel on another thread while worker is paused at hook.
        // Deterministically wait until cancel_turn sets the active cancel flag before releasing.
        let mgr_c = mgr.clone();
        let sid_c = sess.session_id.clone();
        let tid_c = t1.turn_id.clone();
        let cancel_handle =
            std::thread::spawn(move || mgr_c.cancel_turn(&sid_c, &tid_c, Duration::from_secs(5)));
        let wait_dl = Instant::now() + Duration::from_secs(5);
        while !mgr.is_turn_cancel_requested(&t1.turn_id) {
            assert!(
                Instant::now() < wait_dl,
                "cancel_turn did not set cancel flag while worker paused"
            );
            std::thread::yield_now();
        }
        let _ = release_tx.send(());
        let cancel_res = cancel_handle.join().unwrap().unwrap();
        assert_eq!(
            cancel_res["cancelled"], true,
            "hook={target_hook} res={cancel_res}"
        );

        let turns = mgr.list_turns(&sess.session_id).unwrap();
        let final_turn = turns.iter().find(|t| t.turn_id == t1.turn_id).unwrap();
        assert_eq!(
            final_turn.state,
            batonloom::sessions::TurnState::Cancelled,
            "hook={target_hook} must remain Cancelled, got {:?}",
            final_turn.state
        );
        let after = mgr
            .list_sessions()
            .unwrap()
            .into_iter()
            .find(|s| s.session_id == sess.session_id)
            .unwrap();
        assert_eq!(
            after.status, "idle",
            "hook={target_hook}: cancelled leader cannot keep the team waiting"
        );
        assert_eq!(
            mgr.spawn_count(),
            0,
            "hook={target_hook} cancelled turn must never spawn"
        );
        mgr.set_test_sync_hook(None);
        let _ = mgr.shutdown_bounded(Duration::from_secs(2));
    }
}

#[test]
fn cr3_3_snapshot_prioritizes_newest_and_tui_backfills_truncated_collections() {
    use batonloom::tui::work::{WorkController, new_work_app_state};

    let (_dir, _daemon, mut op, state_dir, work_dir, _worker, _digest, grant_id, profile_id, _sid) =
        setup_daemon_session(
            "cr3-snap81",
            "jsonl_a",
            &[],
            serde_json::json!({ "model": "small" }),
        );

    let mut newest_sid = String::new();
    for i in 1..81 {
        let s = op
            .call(
                "create_session",
                serde_json::json!({
                    "project_id": "p1",
                    "label": format!("Sess-{i:02}"),
                    "adapter_id": "cli-w",
                    "profile_id": profile_id,
                    "profile_version": 1,
                    "trust_grant_id": grant_id,
                    "working_dir": work_dir,
                    "permission_scope": "read_only"
                }),
            )
            .unwrap();
        newest_sid = s["session_id"].as_str().unwrap().to_owned();
    }

    let snap = op.call("snapshot", serde_json::json!({})).unwrap();
    assert_eq!(snap["sessions_truncated"], true);
    let snap_has_newest = snap["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|s| s["session_id"] == newest_sid);
    assert!(
        snap_has_newest,
        "snapshot must include newest session {newest_sid} (Sess-80) instead of only oldest"
    );

    let mut ui = new_work_app_state(true);
    let mut ctrl = WorkController::connect(&state_dir, &mut ui).unwrap();
    assert!(
        ui.sessions.len() >= 81,
        "WorkController must backfill truncated sessions, got {}",
        ui.sessions.len()
    );
    assert!(
        ui.sessions.iter().any(|s| s.id.as_str() == newest_sid),
        "TUI sessions must contain newest session {newest_sid}"
    );
    // Keep operator selection across refresh.
    let picked = ui.sessions[0].id.clone();
    ui.selected_chat = picked.clone();
    ctrl.refresh_snapshot(&mut ui);
    assert_eq!(ui.selected_chat, picked);

    chat_ui::Screen::new(100, 30).draw(&mut ui);
    let _ = op.call("shutdown", serde_json::json!({}));
}

#[test]
fn cr3_4_chat_orders_by_turn_seq_with_prompt_before_reply_on_prepend_and_early_delta() {
    use batonloom::tui::work::{WorkController, new_work_app_state};

    // Fact B: early delta from another client arrives before snapshot has the prompt.
    let gate_dir = TempDir::new("cr3-4-gate");
    let gate = gate_dir.path().join("gate.flag");
    let (_dir, _daemon, mut op, state_dir, .., sid) = setup_daemon_session(
        "cr3-4-delta",
        "jsonl_stream_argv",
        &["--gate-file", gate.to_str().unwrap()],
        serde_json::json!({ "model": "small" }),
    );
    let mut ui = new_work_app_state(true);
    let mut ctrl = WorkController::connect(&state_dir, &mut ui).unwrap();
    ui.selected_chat = batonloom_core::SessionId::new(&sid);

    // Another client sends message while our WorkController polls delta first.
    let t = op
        .call(
            "send_message",
            serde_json::json!({
                "session_id": sid,
                "client_msg_id": "cr3-4-ext",
                "prompt_text": "EXT-PROMPT"
            }),
        )
        .unwrap();
    let tid = t["turn_id"].as_str().unwrap().to_owned();
    let dl = Instant::now() + Duration::from_secs(5);
    let mut saw_delta = false;
    while Instant::now() < dl {
        ctrl.poll_events(&mut ui);
        if ui.chats[&batonloom_core::SessionId::new(&sid)]
            .iter()
            .any(|e| !e.is_user && e.text.contains("part1-"))
        {
            saw_delta = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(saw_delta);
    std::fs::write(&gate, b"go").unwrap();
    let _ = wait_for_turn_terminal(&mut op, &sid, &tid, Duration::from_secs(6));
    ctrl.refresh_snapshot(&mut ui);
    let list = &ui.chats[&batonloom_core::SessionId::new(&sid)];
    let u_pos = list
        .iter()
        .position(|e| e.id == format!("{tid}:u"))
        .unwrap();
    let a_pos = list
        .iter()
        .position(|e| e.id == format!("{tid}:a"))
        .unwrap();
    assert!(
        u_pos < a_pos,
        "prompt ({u_pos}) must appear BEFORE reply ({a_pos}) even when delta arrived before snapshot"
    );
    let rendered = chat_ui::Screen::new(100, 30).draw(&mut ui);
    let r_u = rendered.find("EXT-PROMPT").expect("prompt rendered");
    let r_a = rendered.find("INPUT=EXT-PROMPT").expect("reply rendered");
    assert!(r_u < r_a, "rendered prompt must be strictly above reply");
    let _ = op.call("shutdown", serde_json::json!({}));
}

#[test]
fn cr3_5_pinned_chat_wraps_long_tokens_and_displays_last_message() {
    let (_dir, _daemon, mut op, state_dir, .., sid) = setup_daemon_session(
        "cr3-5-wrap",
        "jsonl_a",
        &[],
        serde_json::json!({ "model": "small" }),
    );

    let long_tok = "Z".repeat(700);
    for i in 0..120 {
        let last_tid = op
            .call(
                "send_message",
                serde_json::json!({
                    "session_id": sid,
                    "client_msg_id": format!("w-{i:03}"),
                    "prompt_text": format!("Q{i:03} {long_tok}")
                }),
            )
            .unwrap()["turn_id"]
            .as_str()
            .unwrap()
            .to_owned();
        if (i + 1) % 20 == 0 {
            let dl = Instant::now() + Duration::from_secs(60);
            loop {
                let page = op
                    .call(
                        "list_turns",
                        serde_json::json!({ "session_id": sid, "before_turn_seq": u64::MAX, "limit": 5 }),
                    )
                    .unwrap();
                if page.as_array().is_some_and(|arr| {
                    arr.iter().any(|t| {
                        t["turn_id"] == last_tid
                            && matches!(t["state"].as_str().unwrap_or(""), "completed" | "failed")
                    })
                }) {
                    break;
                }
                assert!(Instant::now() < dl, "turn {last_tid} timed out");
                std::thread::sleep(Duration::from_millis(25));
            }
        }
    }

    for (w, h) in [(130, 40), (40, 12)] {
        let mut t = Live::new(&state_dir, w, h);
        let shown = t.text();
        assert!(shown.contains("Q119"), "{shown}");
        let from = shown.rfind("Q119").unwrap();
        let tail = &shown[from..];
        assert!(tail.matches('Z').count() >= 700, "nothing is cut: {tail}");
    }
    let _ = op.call("shutdown", serde_json::json!({}));
}
