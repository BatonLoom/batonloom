use batonloom::coordination::{
    CoordErrorCode, CoordinationService, CoordinationStore, DeliveryEventKind, IntentState,
    OperatorRunSpec, ServiceConfig, WaitResult,
};
use batonloom::storage::{DbMode, SCHEMA_VERSION, SqliteStore};
use batonloom_core::{Clock, LeasePolicy, ManualClock, SessionId, TaskCommand, TaskState};
use rusqlite::{Connection, params};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn temp_db(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!("batonloom-p201b-b1-{label}-{nanos}.db"))
}

fn cleanup_db(path: &Path) {
    let _ = std::fs::remove_file(path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
    let _ = std::fs::remove_file(batonloom::storage::lock_path_for_db(path));
}

fn basic_spec() -> OperatorRunSpec {
    OperatorRunSpec {
        project_id: "proj-1".to_owned(),
        goal: "Durable coordination test".to_owned(),
        participants: vec!["lead".to_owned(), "work".to_owned()],
        leader: "lead".to_owned(),
        edges: vec![("lead".to_owned(), "work".to_owned())],
    }
}

#[test]
fn b01_schema_v1_v2_upgrade_and_demo_live_isolation() {
    // 1. Upgrade legacy v1 database -> v3 preserving chat rows.
    let v1_path = temp_db("v1");
    cleanup_db(&v1_path);
    {
        let conn = Connection::open(&v1_path).unwrap();
        conn.execute_batch(
            "CREATE TABLE schema_meta (id INTEGER PRIMARY KEY CHECK (id = 1), version INTEGER NOT NULL);
             INSERT INTO schema_meta (id, version) VALUES (1, 1);
             CREATE TABLE chat_messages (id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT NOT NULL, author TEXT NOT NULL, is_user INTEGER NOT NULL, text TEXT NOT NULL, created_at_utc_ms INTEGER NOT NULL);
             INSERT INTO chat_messages (session_id, author, is_user, text, created_at_utc_ms) VALUES ('s1', 'User', 1, 'legacy hello', 1000);",
        )
        .unwrap();
    }
    // Opening a legacy demo DB as live must fail closed before modifying it.
    assert!(SqliteStore::open_live(&v1_path).is_err());

    let store = SqliteStore::open(&v1_path).unwrap();
    assert_eq!(store.schema_version().unwrap(), SCHEMA_VERSION);
    assert_eq!(store.db_mode().unwrap(), DbMode::Demo);
    let msgs = store.load_chat_messages(&SessionId::new("s1")).unwrap();
    assert_eq!(msgs.len(), 1);
    assert_eq!(msgs[0].text, "legacy hello");
    drop(store);

    // 2. Demo DB cannot be opened as Live, and Live DB cannot be opened as Demo.
    assert!(SqliteStore::open_live(&v1_path).is_err());
    let live_path = temp_db("live");
    cleanup_db(&live_path);
    let live = SqliteStore::open_live(&live_path).unwrap();
    assert_eq!(live.schema_version().unwrap(), SCHEMA_VERSION);
    assert_eq!(live.db_mode().unwrap(), DbMode::Live);
    drop(live);
    assert!(SqliteStore::open(&live_path).is_err());

    // 3. Second owner cannot open locked live DB via CoordinationService.
    let clock = Arc::new(ManualClock::new(1_700_000_000_000));
    let svc1 = CoordinationService::open_live(&live_path, clock.clone(), ServiceConfig::default())
        .unwrap();
    assert!(CoordinationService::open_live(&live_path, clock, ServiceConfig::default()).is_err());
    let _ = svc1.shutdown_bounded(Duration::from_secs(2));

    // 4. Legacy v2 DB upgrades cleanly to v3.
    let v2_path = temp_db("v2");
    cleanup_db(&v2_path);
    {
        let conn = Connection::open(&v2_path).unwrap();
        conn.execute_batch(
            "CREATE TABLE schema_meta (id INTEGER PRIMARY KEY CHECK (id = 1), version INTEGER NOT NULL);
             INSERT INTO schema_meta (id, version) VALUES (1, 2);
             CREATE TABLE chat_messages (id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT NOT NULL, author TEXT NOT NULL, is_user INTEGER NOT NULL, text TEXT NOT NULL, created_at_utc_ms INTEGER NOT NULL, chat_seq INTEGER, client_msg_id TEXT);",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO chat_messages (session_id, author, is_user, text, created_at_utc_ms, chat_seq, client_msg_id) VALUES ('s2', 'A', 0, 'v2 msg', 2000, 1, 'm-1')",
            params![],
        )
        .unwrap();
    }
    let s2 = SqliteStore::open(&v2_path).unwrap();
    assert_eq!(s2.schema_version().unwrap(), SCHEMA_VERSION);
    assert_eq!(
        s2.load_chat_messages(&SessionId::new("s2")).unwrap()[0].text,
        "v2 msg"
    );
    drop(s2);

    cleanup_db(&v1_path);
    cleanup_db(&live_path);
    cleanup_db(&v2_path);
}

#[test]
fn b02_b03_b04_b05_atomic_commit_wait_ack_claim_and_id_reuse() {
    let db = temp_db("core");
    cleanup_db(&db);
    let clock = Arc::new(ManualClock::new(1_700_000_000_000));
    let svc = CoordinationService::open_live(&db, clock.clone(), ServiceConfig::default()).unwrap();

    let created = svc.create_run("op-1".to_owned(), basic_spec()).unwrap();
    let lead_sid = created.participants[0].1.clone();
    let work_sid = created.participants[1].1.clone();
    let lead_ctx = svc
        .join_session(
            created.project_id.clone(),
            created.run_id.clone(),
            lead_sid.clone(),
            false,
        )
        .unwrap();
    let work_ctx = svc
        .join_session(
            created.project_id.clone(),
            created.run_id.clone(),
            work_sid.clone(),
            false,
        )
        .unwrap();

    // B02: Abort before commit leaves zero change.
    svc.set_abort_next_commit(true);
    let ab_err = svc
        .task_create(
            lead_ctx.clone(),
            "req-create-1".to_owned(),
            1,
            "Goal A".to_owned(),
            vec!["acc".to_owned()],
            vec!["src/".to_owned()],
            vec![],
        )
        .unwrap_err();
    assert_eq!(ab_err.code, CoordErrorCode::StorageUnavailable);
    assert!(
        svc.inspect_run("proj-1".to_owned(), created.run_id.as_str().to_owned())
            .unwrap()
            .tasks
            .is_empty()
    );

    // Succeed and verify idempotent replay + ID_REUSE.
    let c1 = svc
        .task_create(
            lead_ctx.clone(),
            "req-create-1".to_owned(),
            1,
            "Goal A".to_owned(),
            vec!["acc".to_owned()],
            vec!["src/".to_owned()],
            vec![],
        )
        .unwrap();
    let task_id = c1["task_id"].as_str().unwrap().to_owned();
    let c1_replay = svc
        .task_create(
            lead_ctx.clone(),
            "req-create-1".to_owned(),
            1,
            "Goal A".to_owned(),
            vec!["acc".to_owned()],
            vec!["src/".to_owned()],
            vec![],
        )
        .unwrap();
    assert_eq!(c1_replay["task_id"], c1["task_id"]);
    assert_eq!(c1_replay["replayed"], true);
    let reuse_err = svc
        .task_create(
            lead_ctx.clone(),
            "req-create-1".to_owned(),
            1,
            "Different Goal".to_owned(),
            vec![],
            vec![],
            vec![],
        )
        .unwrap_err();
    assert_eq!(reuse_err.code, CoordErrorCode::IdReuse);

    // B03: Assignment with no listener stays queued/pending; zero model dispatches.
    let a1 = svc
        .task_assign(
            lead_ctx.clone(),
            "req-assign-1".to_owned(),
            1,
            task_id.clone(),
            1,
            work_sid.as_str().to_owned(),
            None,
        )
        .unwrap();
    assert_eq!(a1["delivery_status"], "waiting_for_client");
    assert_eq!(svc.daemon_model_dispatches(), 0);

    // Wait matches FIFO intent into a 45s offer.
    let w1 = svc
        .inbox_wait(work_ctx.clone(), "wire-1".to_owned(), 999, 1_000)
        .unwrap();
    let (ev_id, seq, offer_id, rev) = match w1 {
        WaitResult::Event {
            event_id,
            delivery_seq,
            event_type,
            offer_id,
            revision,
            ..
        } => {
            assert_eq!(event_type, DeliveryEventKind::TaskOffer);
            assert_eq!(delivery_seq, 1); // future after_seq=999 cannot skip work
            (event_id, delivery_seq, offer_id.unwrap(), revision)
        }
        other => panic!("expected Event, got {other:?}"),
    };

    // B04: Foreign/unseen ACK denied; ACK does not create a lease; OutstandingOffer after ACK.
    let stale_ack = svc
        .event_ack(
            work_ctx.clone(),
            "ack-bad".to_owned(),
            ev_id.as_str().to_owned(),
            99,
        )
        .unwrap_err();
    assert_eq!(stale_ack.code, CoordErrorCode::PolicyDenied);
    let ack = svc
        .event_ack(
            work_ctx.clone(),
            "ack-1".to_owned(),
            ev_id.as_str().to_owned(),
            seq,
        )
        .unwrap();
    assert_eq!(ack["acked_through"], 1);
    let rem = svc
        .inbox_wait(work_ctx.clone(), "wire-2".to_owned(), 1, 0)
        .unwrap();
    assert!(matches!(rem, WaitResult::OutstandingOffer { .. }));

    // B05: Claim once + replay + SEC-01 SwitchLeader denial.
    let claim = svc
        .task_claim(
            work_ctx.clone(),
            "claim-1".to_owned(),
            ev_id.as_str().to_owned(),
            seq,
            task_id.clone(),
            offer_id.as_str().to_owned(),
            rev,
        )
        .unwrap();
    let claim_replay = svc
        .task_claim(
            work_ctx.clone(),
            "claim-1".to_owned(),
            ev_id.as_str().to_owned(),
            seq,
            task_id.clone(),
            offer_id.as_str().to_owned(),
            rev,
        )
        .unwrap();
    assert_eq!(claim_replay["attempt_id"], claim["attempt_id"]);
    assert_eq!(claim_replay["replayed"], true);

    let sw_err = svc
        .apply_raw_command(
            lead_ctx.clone(),
            "sw-1".to_owned(),
            TaskCommand::SwitchLeader {
                expected_leader_epoch: 1,
                new_leader: Some(work_sid),
            },
        )
        .unwrap_err();
    assert_eq!(sw_err.code, CoordErrorCode::PolicyDenied);

    // Leader receives directed TaskClaimed event even though it waits after the fact.
    let lev = svc
        .inbox_wait(lead_ctx, "wire-l1".to_owned(), 0, 1_000)
        .unwrap();
    assert!(matches!(
        lev,
        WaitResult::Event {
            event_type: DeliveryEventKind::TaskClaimed,
            ..
        }
    ));
    assert_eq!(svc.daemon_model_dispatches(), 0);
    let _ = svc.shutdown_bounded(Duration::from_secs(2));
    cleanup_db(&db);
}

#[test]
fn b06_b09_restart_recovery_monotonic_expiry_and_write_failure() {
    let db = temp_db("restart");
    cleanup_db(&db);
    let clock = Arc::new(ManualClock::new(1_700_000_000_000));
    let svc = CoordinationService::open_live(&db, clock.clone(), ServiceConfig::default()).unwrap();

    let created = svc.create_run("op-r".to_owned(), basic_spec()).unwrap();
    let lead_sid = created.participants[0].1.clone();
    let work_sid = created.participants[1].1.clone();
    let lead_ctx = svc
        .join_session(
            created.project_id.clone(),
            created.run_id.clone(),
            lead_sid.clone(),
            false,
        )
        .unwrap();
    let work_ctx = svc
        .join_session(
            created.project_id.clone(),
            created.run_id.clone(),
            work_sid.clone(),
            false,
        )
        .unwrap();

    let t = svc
        .task_create(
            lead_ctx.clone(),
            "c1".to_owned(),
            1,
            "Task 1".to_owned(),
            vec![],
            vec![],
            vec![],
        )
        .unwrap();
    let tid = t["task_id"].as_str().unwrap().to_owned();
    let _ = svc
        .task_assign(
            lead_ctx.clone(),
            "a1".to_owned(),
            1,
            tid.clone(),
            1,
            work_sid.as_str().to_owned(),
            None,
        )
        .unwrap();
    let ev = svc
        .inbox_wait(work_ctx.clone(), "w1".to_owned(), 0, 100)
        .unwrap();
    let (ev_id, seq, oid, rev) = match ev {
        WaitResult::Event {
            event_id,
            delivery_seq,
            offer_id,
            revision,
            ..
        } => (event_id, delivery_seq, offer_id.unwrap(), revision),
        other => panic!("expected offer, got {other:?}"),
    };
    let _ = svc
        .task_claim(
            work_ctx,
            "cl1".to_owned(),
            ev_id.as_str().to_owned(),
            seq,
            tid.clone(),
            oid.as_str().to_owned(),
            rev,
        )
        .unwrap();

    // B09: Failed write during monotonic expiry must never report success or lose durability.
    clock.jump_utc_only(-100_000_000_000); // Roll UTC backward!
    clock.advance_ms(60_000); // Advance monotonic past 60s lease.
    svc.set_fail_all_writes(true);
    let sweep_err = svc.sweep_now().unwrap_err();
    assert_eq!(sweep_err.code, CoordErrorCode::StorageUnavailable);
    assert!(svc.queue_stats().degraded);
    svc.set_fail_all_writes(false);
    let _ = svc.sweep_now().unwrap();
    // Second sweep must emit zero duplicate transitions.
    assert_eq!(svc.sweep_now().unwrap(), 0);

    let ins = svc
        .inspect_run("proj-1".to_owned(), created.run_id.as_str().to_owned())
        .unwrap();
    assert_eq!(ins.tasks[0].state, TaskState::Recovering);
    let _ = svc.shutdown_bounded(Duration::from_secs(2));

    // B06: Reopen and confirm recovery is idempotent (zero duplicate transitions).
    let mut raw = CoordinationStore::new(SqliteStore::open_live(&db).unwrap());
    let s1 = raw
        .load_and_recover_on_restart(LeasePolicy::default(), clock.now())
        .unwrap();
    let ev_count_1 = s1.engine.events().len();
    let s2 = raw
        .load_and_recover_on_restart(LeasePolicy::default(), clock.now())
        .unwrap();
    assert_eq!(s2.engine.events().len(), ev_count_1);
    assert!(!s2.intents.values().any(|i| i.state == IntentState::Offered));
    drop(raw);

    cleanup_db(&db);
}
