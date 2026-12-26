use batonloom::adapters::{
    ANTIGRAVITY_ADAPTER_ID, ANTIGRAVITY_DEFAULT_TURN_TIMEOUT_SECS, AdapterErrorCode,
    AntigravityDiscovery, AntigravityDriver, DriverLimits, ProcessRunRequest, TurnContext,
    TurnEvent, builtin_antigravity_digest, builtin_antigravity_manifest, format_usage_summary,
    parse_manifest_str, plan_launch,
};
use batonloom::coordination::{CoordinationService, ServiceConfig};
use batonloom::ipc::{InviteManager, OperatorClient, OperatorIpcServer};
use batonloom::sessions::{
    EVENT_KIND_TURN_DELTA, EVENT_TYPE_DELTA, PermissionScope, SessionManager, TurnState,
};
use batonloom::storage::{DbMode, SCHEMA_VERSION, SqliteStore};
use batonloom::tui::UiAction;
use batonloom::tui::work::{
    SnapshotSyncMeta, WorkController, apply_snapshot_with_meta, new_work_app_state,
};
use batonloom_core::SystemClock;
use crossterm::event::KeyCode;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, mpsc};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

#[path = "support/chat_ui.rs"]
mod chat_ui;
use chat_ui::Screen;

static TEMP_SEQ: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let seq = TEMP_SEQ.fetch_add(1, Ordering::SeqCst);
        let path = std::env::temp_dir().join(format!("batonloom-p201da-{prefix}-{nanos}-{seq}"));
        fs::create_dir_all(&path).expect("create temp dir");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(&path, fs::Permissions::from_mode(0o700));
        }
        Self(path)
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

/// These tests cover the stream-json mode, which is used with `cli-rules`.
fn headless() -> BTreeMap<String, String> {
    BTreeMap::from([("approvals".to_owned(), "cli-rules".to_owned())])
}

fn compiled_fake_agy() -> &'static Path {
    static BIN: OnceLock<PathBuf> = OnceLock::new();
    BIN.get_or_init(|| {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("batonloom-fake-agy-{nanos}"));
        fs::create_dir_all(&dir).unwrap();
        let exe_name = if cfg!(windows) {
            "fake_agy.exe"
        } else {
            "fake_agy"
        };
        let out = dir.join(exe_name);
        let src = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests")
            .join("support")
            .join("fake_agy.rs");
        let status = Command::new("rustc")
            .args(["--edition", "2024", "-O", "-o"])
            .arg(&out)
            .arg(&src)
            .status()
            .expect("rustc must compile fake_agy.rs");
        assert!(status.success(), "failed to compile fake_agy.rs");
        out
    })
    .as_path()
}

fn copy_fake_agy(dir: &Path, name: &str) -> PathBuf {
    let fname = if cfg!(windows) {
        format!("{name}.exe")
    } else {
        name.to_owned()
    };
    let dst = dir.join(fname);
    fs::copy(compiled_fake_agy(), &dst).expect("copy fake_agy");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&dst, fs::Permissions::from_mode(0o755));
    }
    dst
}

fn open_manager(state_dir: &Path) -> (CoordinationService, SessionManager) {
    let svc = CoordinationService::open_live(
        &state_dir.join("live.db"),
        Arc::new(SystemClock::new()),
        ServiceConfig::default(),
    )
    .expect("open live coordination service");
    let mgr = SessionManager::new(svc.clone(), state_dir.to_path_buf()).expect("session manager");
    (svc, mgr)
}

fn start_operator_ipc(
    state_dir: &Path,
    svc: &CoordinationService,
    mgr: &SessionManager,
) -> OperatorIpcServer {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(state_dir, fs::Permissions::from_mode(0o700))
            .expect("operator state dir must be owner-only");
    }
    let invites = InviteManager::new(state_dir, 1, 60_000, Arc::new(SystemClock::new()))
        .expect("invite manager");
    OperatorIpcServer::start(
        state_dir,
        1,
        svc.clone(),
        mgr.clone(),
        Arc::new(Mutex::new(invites)),
        Duration::from_secs(2),
        Duration::from_secs(5),
        Arc::new(AtomicBool::new(false)),
        Arc::new(|| {}),
    )
    .expect("start operator IPC")
}

fn setup_agy_managed_session(
    state_dir: &Path,
    work_dir: &Path,
    fake_exe: &Path,
) -> (
    CoordinationService,
    SessionManager,
    batonloom::sessions::TrustGrantRecord,
    batonloom::sessions::ManagedSessionRecord,
) {
    let (svc, mgr) = open_manager(state_dir);
    let insp = mgr
        .inspect_trust_target(
            ANTIGRAVITY_ADAPTER_ID.to_owned(),
            fake_exe.to_path_buf(),
            work_dir.to_path_buf(),
            PermissionScope::ReadOnly,
        )
        .unwrap();
    let grant = mgr
        .grant_trust(
            ANTIGRAVITY_ADAPTER_ID.to_owned(),
            insp.manifest_digest,
            fake_exe.to_path_buf(),
            work_dir.to_path_buf(),
            PermissionScope::ReadOnly,
        )
        .unwrap();
    let prof = mgr
        .create_profile(
            "agy-r2".into(),
            ANTIGRAVITY_ADAPTER_ID.into(),
            "Agy R2".into(),
            headless(),
        )
        .unwrap();
    let sess = mgr
        .create_managed_session(
            "proj-r2".into(),
            "Agy R2 Session".into(),
            ANTIGRAVITY_ADAPTER_ID.into(),
            prof.profile_id,
            prof.version,
            grant.grant_id.clone(),
            work_dir.to_path_buf(),
            PermissionScope::ReadOnly,
        )
        .unwrap();
    (svc, mgr, grant, sess)
}

fn arm_blocking_hash_hook(mgr: &SessionManager) -> (mpsc::Receiver<String>, mpsc::Sender<()>) {
    let (point_tx, point_rx) = mpsc::channel::<String>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let armed = Arc::new(AtomicBool::new(true));
    let armed_hook = Arc::clone(&armed);
    mgr.set_test_sync_hook(Some(Arc::new(move |point: &str| {
        let _ = point_tx.send(point.to_owned());
        if point == "hash_chunk" && armed_hook.swap(false, Ordering::SeqCst) {
            let _ = release_rx.lock().unwrap().recv();
        }
    })));
    (point_rx, release_tx)
}

fn wait_hook_point(rx: &mpsc::Receiver<String>, expected: &str, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(
            !remaining.is_zero(),
            "timed out waiting for hook {expected}"
        );
        match rx.recv_timeout(remaining) {
            Ok(point) if point == expected => return,
            Ok(_) => continue,
            Err(e) => panic!("timed out waiting for hook {expected}: {e}"),
        }
    }
}

fn wait_for_turn_terminal(mgr: &SessionManager, session_id: &str, turn_id: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if let Ok(turns) = mgr.list_turns(session_id)
            && let Some(t) = turns.into_iter().find(|t| t.turn_id == turn_id)
            && t.state.is_terminal()
        {
            return batonloom::sessions::manager::summarize_turn_json(&t, 4_096);
        }
        thread::sleep(Duration::from_millis(20));
    }
    panic!("turn {turn_id} did not reach terminal state in time");
}

fn is_pid_alive(pid: u32) -> bool {
    #[cfg(windows)]
    {
        use windows_sys::Win32::Foundation::{CloseHandle, STILL_ACTIVE};
        use windows_sys::Win32::System::Threading::{
            GetExitCodeProcess, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION,
        };
        unsafe {
            let h = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid);
            if h.is_null() {
                return false;
            }
            let mut code: u32 = 0;
            let ok = GetExitCodeProcess(h, &mut code);
            let _ = CloseHandle(h);
            ok != 0 && code == STILL_ACTIVE as u32
        }
    }
    #[cfg(unix)]
    {
        unsafe { libc::kill(pid as i32, 0) == 0 }
    }
}

fn read_record_lines(work_dir: &Path) -> Vec<Value> {
    let raw = fs::read_to_string(work_dir.join(".fake-agy-record.jsonl")).unwrap_or_default();
    raw.lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).expect("valid record json"))
        .collect()
}

#[test]
fn p201d_a_01_stream_deltas_final_result_and_conversation_resume() {
    let dir = TempDir::new("stream-resume");
    let state_dir = dir.path().join("state");
    let work_dir = dir.path().join("work");
    fs::create_dir_all(&state_dir).unwrap();
    fs::create_dir_all(&work_dir).unwrap();
    let fake_exe = copy_fake_agy(dir.path(), "agy");

    let (svc, mgr) = open_manager(&state_dir);
    let insp = mgr
        .inspect_trust_target(
            ANTIGRAVITY_ADAPTER_ID.to_owned(),
            fake_exe.clone(),
            work_dir.clone(),
            PermissionScope::ReadOnly,
        )
        .unwrap();
    assert_eq!(insp.driver, "antigravity");
    assert_eq!(insp.manifest_digest, builtin_antigravity_digest());
    assert_eq!(mgr.spawn_count(), 0);

    let grant = mgr
        .grant_trust(
            ANTIGRAVITY_ADAPTER_ID.to_owned(),
            insp.manifest_digest,
            fake_exe,
            work_dir.clone(),
            PermissionScope::ReadOnly,
        )
        .unwrap();

    let mut opts = headless();
    opts.insert("model".to_owned(), "Gemini 3.1 Pro (High)".to_owned());
    opts.insert("effort".to_owned(), "high".to_owned());
    opts.insert("mode".to_owned(), "plan".to_owned());
    let prof = mgr
        .create_profile(
            "agy-prof".to_owned(),
            ANTIGRAVITY_ADAPTER_ID.to_owned(),
            "Agy Profile".to_owned(),
            opts,
        )
        .unwrap();
    assert_eq!(
        prof.turn_timeout_secs,
        Some(ANTIGRAVITY_DEFAULT_TURN_TIMEOUT_SECS)
    );

    let sess = mgr
        .create_managed_session(
            "proj-1".to_owned(),
            "Agy Session".to_owned(),
            ANTIGRAVITY_ADAPTER_ID.to_owned(),
            prof.profile_id.clone(),
            prof.version,
            grant.grant_id.clone(),
            work_dir.clone(),
            PermissionScope::ReadOnly,
        )
        .unwrap();
    assert_eq!(mgr.spawn_count(), 0);

    let sub = mgr.subscribe();
    let secret_prompt_1 = "Hello from BatonLoom turn one!";
    let (t1, replayed1) = mgr
        .send_message(
            sess.session_id.clone(),
            "m-1".to_owned(),
            secret_prompt_1.to_owned(),
        )
        .unwrap();
    assert!(!replayed1);

    let t1_done = wait_for_turn_terminal(&mgr, &sess.session_id, &t1.turn_id);
    assert_eq!(t1_done["state"], "completed");
    assert_eq!(
        t1_done["final_text"],
        format!("fresh(conv-agy-001): {secret_prompt_1}")
    );
    assert_eq!(t1_done["native_session_id"], "conv-agy-001");
    assert_eq!(t1_done["usage"]["input_tokens"], 100);
    assert_eq!(t1_done["usage"]["output_tokens"], 40);
    assert_eq!(t1_done["usage"]["total_tokens"], 140);
    assert_eq!(mgr.spawn_count(), 1);

    // Collect live streaming deltas observed during Turn 1.
    let mut deltas = String::new();
    while let Ok(ev) = sub.rx.try_recv() {
        if ev["type"] == EVENT_TYPE_DELTA
            && ev["kind"] == EVENT_KIND_TURN_DELTA
            && let Some(txt) = ev["payload"]["text"].as_str()
        {
            deltas.push_str(txt);
        }
    }
    assert_eq!(deltas, "chunk-1 chunk-2");

    // Turn 2 must continue the SAME conversation via `--conversation conv-agy-001`.
    let secret_prompt_2 = "Follow-up turn two!";
    let (t2, _) = mgr
        .send_message(
            sess.session_id.clone(),
            "m-2".to_owned(),
            secret_prompt_2.to_owned(),
        )
        .unwrap();
    let t2_done = wait_for_turn_terminal(&mgr, &sess.session_id, &t2.turn_id);
    assert_eq!(t2_done["state"], "completed");
    assert_eq!(
        t2_done["final_text"],
        format!("resumed(conv-agy-001): {secret_prompt_2}")
    );
    assert_eq!(t2_done["usage"]["total_tokens"], 335);
    assert_eq!(mgr.spawn_count(), 2);

    // Inspect recorded argv of both spawns: NO -p, NO prompt in argv, --sandbox present, --conversation on turn 2 only.
    let records = read_record_lines(&work_dir);
    assert_eq!(records.len(), 2);
    let argv1: Vec<&str> = records[0]["argv"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert_eq!(
        argv1,
        vec![
            "--input-format",
            "stream-json",
            "--output-format",
            "stream-json",
            "--model",
            "Gemini 3.1 Pro (High)",
            "--effort",
            "high",
            "--mode",
            "plan",
            "--sandbox",
        ]
    );
    assert!(!argv1.iter().any(|a| a.contains(secret_prompt_1)));

    let argv2: Vec<&str> = records[1]["argv"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert!(
        argv2
            .windows(2)
            .any(|w| w == ["--conversation", "conv-agy-001"])
    );
    assert!(!argv2.iter().any(|a| a.contains(secret_prompt_2)));

    let _ = mgr.shutdown_bounded(Duration::from_secs(2));
    let _ = svc.shutdown_bounded(Duration::from_secs(2));
}

#[test]
fn p201d_a_02_split_utf8_and_unknown_events_and_fields() {
    let dir = TempDir::new("utf8-unknown");
    let work_dir = dir.path().join("work");
    fs::create_dir_all(&work_dir).unwrap();
    let fake_exe = copy_fake_agy(dir.path(), "agy");

    let manifest = builtin_antigravity_manifest();
    let plan = plan_launch(&manifest, &headless(), None, &[]).unwrap();

    // Subcase A: line split byte-by-byte across multi-byte UTF-8.
    let (dtx, drx) = mpsc::sync_channel::<TurnEvent>(32);
    let out_utf8 = AntigravityDriver::execute_streaming(
        ProcessRunRequest {
            manifest: manifest.clone(),
            plan: plan.clone(),
            executable_path: fake_exe.clone(),
            working_dir: work_dir.clone(),
            context: TurnContext {
                instance_id: "i1".into(),
                session_id: "s1".into(),
                request_id: "r1".into(),
                turn_id: "t1".into(),
            },
            prompt_text: "[SCENARIO:split_utf8]".into(),
            limits: DriverLimits::default(),
            timeout: Duration::from_secs(10),
            cancel: Arc::new(AtomicBool::new(false)),
        },
        Some(dtx),
        None,
    )
    .unwrap();
    assert_eq!(out_utf8.final_text, "Привет 🚀 世界!");
    let mut streamed = String::new();
    while let Ok(TurnEvent::Delta { text, .. }) = drx.try_recv() {
        streamed.push_str(&text);
    }
    assert_eq!(streamed, "Привет 🚀 世界!");
    assert_eq!(out_utf8.usage.as_ref().unwrap()["input_tokens"], 12);

    // Subcase B: unknown events and unknown fields skipped with counters.
    let out_unk = AntigravityDriver::execute_streaming(
        ProcessRunRequest {
            manifest,
            plan,
            executable_path: fake_exe,
            working_dir: work_dir,
            context: TurnContext {
                instance_id: "i2".into(),
                session_id: "s1".into(),
                request_id: "r2".into(),
                turn_id: "t2".into(),
            },
            prompt_text: "[SCENARIO:unknown_events]".into(),
            limits: DriverLimits::default(),
            timeout: Duration::from_secs(10),
            cancel: Arc::new(AtomicBool::new(false)),
        },
        None,
        None,
    )
    .unwrap();
    assert_eq!(out_unk.final_text, "unknown-handled");
    assert_eq!(out_unk.ignored_unknown_events, 2);
    assert_eq!(out_unk.ignored_unknown_fields, 3);
}

#[test]
fn p201d_a_03_error_statuses_eof_without_result_and_two_results() {
    let dir = TempDir::new("errors");
    let work_dir = dir.path().join("work");
    fs::create_dir_all(&work_dir).unwrap();
    let fake_exe = copy_fake_agy(dir.path(), "agy");

    let manifest = builtin_antigravity_manifest();
    let plan = plan_launch(&manifest, &headless(), None, &[]).unwrap();

    let run = |scenario: &str| {
        AntigravityDriver::execute_streaming(
            ProcessRunRequest {
                manifest: manifest.clone(),
                plan: plan.clone(),
                executable_path: fake_exe.clone(),
                working_dir: work_dir.clone(),
                context: TurnContext {
                    instance_id: "i".into(),
                    session_id: "s".into(),
                    request_id: "r".into(),
                    turn_id: "t".into(),
                },
                prompt_text: scenario.to_owned(),
                limits: DriverLimits::default(),
                timeout: Duration::from_secs(10),
                cancel: Arc::new(AtomicBool::new(false)),
            },
            None,
            None,
        )
    };

    let err_auth = run("[SCENARIO:error_auth]").unwrap_err();
    assert_eq!(err_auth.code, AdapterErrorCode::ProcessFailed);
    assert!(
        err_auth.message.contains("not logged in"),
        "msg={}",
        err_auth.message
    );

    let err_limit = run("[SCENARIO:error_limit]").unwrap_err();
    assert_eq!(err_limit.code, AdapterErrorCode::ProcessFailed);
    assert!(
        err_limit.message.contains("rate limit"),
        "msg={}",
        err_limit.message
    );

    let err_perm = run("[SCENARIO:error_permission]").unwrap_err();
    assert_eq!(err_perm.code, AdapterErrorCode::ProcessFailed);
    assert!(
        err_perm.message.contains("permission denied"),
        "msg={}",
        err_perm.message
    );

    let err_gen = run("[SCENARIO:error_generic]").unwrap_err();
    assert_eq!(err_gen.code, AdapterErrorCode::ProcessFailed);
    assert!(
        err_gen.message.contains("backend execution crashed"),
        "msg={}",
        err_gen.message
    );

    let err_nonzero = run("[SCENARIO:success_nonzero_exit]").unwrap_err();
    assert_eq!(err_nonzero.code, AdapterErrorCode::ProcessFailed);
    assert!(err_nonzero.uncertain_outcome);

    let err_eof = run("[SCENARIO:eof_no_result]").unwrap_err();
    assert_eq!(err_eof.code, AdapterErrorCode::ProtocolError);
    assert!(err_eof.uncertain_outcome);
    assert!(err_eof.message.contains("EOF without a result"));

    // Flat result format without nested `result` object must fail as protocol error.
    let err_flat = run("[SCENARIO:flat_result]").unwrap_err();
    assert_eq!(err_flat.code, AdapterErrorCode::ProtocolError);
    assert_eq!(err_flat.field.as_deref(), Some("/result"));

    // Two results must fail promptly (reaping the 10s sleeping process immediately).
    let start = Instant::now();
    let err_dup = run("[SCENARIO:two_results]").unwrap_err();
    assert!(
        start.elapsed() < Duration::from_secs(4),
        "duplicate result must reap process promptly"
    );
    assert_eq!(err_dup.code, AdapterErrorCode::ProtocolError);
    assert!(err_dup.uncertain_outcome);
    assert!(err_dup.message.contains("duplicate result"));
}

#[test]
fn p201d_a_04_stop_and_timeout_reap_process_tree_and_profile_timeout_bounds() {
    let dir = TempDir::new("stop-timeout");
    let state_dir = dir.path().join("state");
    let work_dir = dir.path().join("work");
    fs::create_dir_all(&state_dir).unwrap();
    fs::create_dir_all(&work_dir).unwrap();
    let fake_exe = copy_fake_agy(dir.path(), "agy");

    let (svc, mgr) = open_manager(&state_dir);
    let insp = mgr
        .inspect_trust_target(
            ANTIGRAVITY_ADAPTER_ID.to_owned(),
            fake_exe.clone(),
            work_dir.clone(),
            PermissionScope::ReadOnly,
        )
        .unwrap();
    let grant = mgr
        .grant_trust(
            ANTIGRAVITY_ADAPTER_ID.to_owned(),
            insp.manifest_digest,
            fake_exe,
            work_dir.clone(),
            PermissionScope::ReadOnly,
        )
        .unwrap();

    // Timeout range validation: < 60s and > 14400s rejected; 60s and 14400s accepted.
    assert!(
        mgr.create_profile_with_timeout(
            "too-short".into(),
            ANTIGRAVITY_ADAPTER_ID.into(),
            "Short".into(),
            headless(),
            Some(59),
        )
        .is_err()
    );
    assert!(
        mgr.create_profile_with_timeout(
            "too-long".into(),
            ANTIGRAVITY_ADAPTER_ID.into(),
            "Long".into(),
            headless(),
            Some(14_401),
        )
        .is_err()
    );
    let p_min = mgr
        .create_profile_with_timeout(
            "min-ok".into(),
            ANTIGRAVITY_ADAPTER_ID.into(),
            "Min".into(),
            headless(),
            Some(60),
        )
        .unwrap();
    assert_eq!(p_min.turn_timeout_secs, Some(60));
    let p_max = mgr
        .create_profile_with_timeout(
            "max-ok".into(),
            ANTIGRAVITY_ADAPTER_ID.into(),
            "Max".into(),
            headless(),
            Some(14_400),
        )
        .unwrap();
    assert_eq!(p_max.turn_timeout_secs, Some(14_400));

    // Subcase A: Operator stop during active turn kills parent + spawned descendant.
    let sess1 = mgr
        .create_managed_session(
            "p1".into(),
            "Stop Test".into(),
            ANTIGRAVITY_ADAPTER_ID.into(),
            p_min.profile_id.clone(),
            p_min.version,
            grant.grant_id.clone(),
            work_dir.clone(),
            PermissionScope::ReadOnly,
        )
        .unwrap();
    let ready1 = dir.path().join("ready1.txt");
    let child_pid1 = dir.path().join("child1.pid");
    let prompt1 = format!(
        "[SCENARIO:sleep_child:{}|{}]",
        ready1.display(),
        child_pid1.display()
    );
    let (t1, _) = mgr
        .send_message(sess1.session_id.clone(), "stop-1".into(), prompt1)
        .unwrap();

    let wait_dl = Instant::now() + Duration::from_secs(5);
    while !ready1.exists() && Instant::now() < wait_dl {
        thread::sleep(Duration::from_millis(20));
    }
    assert!(ready1.exists(), "fake-agy must start before stop");
    let cpid1: u32 = fs::read_to_string(&child_pid1)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(is_pid_alive(cpid1), "child descendant must be running");

    let stop_res = mgr
        .stop_session(&sess1.session_id, Duration::from_secs(3))
        .unwrap();
    assert_eq!(stop_res["stopped"], true);
    assert_eq!(stop_res["process_tree_confirmed"], true);

    let reap_dl = Instant::now() + Duration::from_secs(3);
    while is_pid_alive(cpid1) && Instant::now() < reap_dl {
        thread::sleep(Duration::from_millis(20));
    }
    assert!(
        !is_pid_alive(cpid1),
        "descendant process must not survive stop_session"
    );
    let t1_done = wait_for_turn_terminal(&mgr, &sess1.session_id, &t1.turn_id);
    assert_eq!(t1_done["state"], "cancelled");

    // Subcase B: Timeout kills parent + spawned descendant, marks indeterminate, zero retries.
    mgr.set_turn_timeout_override(Some(Duration::from_millis(500)));
    let sess2 = mgr
        .create_managed_session(
            "p1".into(),
            "Timeout Test".into(),
            ANTIGRAVITY_ADAPTER_ID.into(),
            p_min.profile_id,
            p_min.version,
            grant.grant_id,
            work_dir,
            PermissionScope::ReadOnly,
        )
        .unwrap();
    let ready2 = dir.path().join("ready2.txt");
    let child_pid2 = dir.path().join("child2.pid");
    let prompt2 = format!(
        "[SCENARIO:sleep_child:{}|{}]",
        ready2.display(),
        child_pid2.display()
    );
    let spawns_before = mgr.spawn_count();
    let (t2, _) = mgr
        .send_message(sess2.session_id.clone(), "to-1".into(), prompt2)
        .unwrap();
    let t2_done = wait_for_turn_terminal(&mgr, &sess2.session_id, &t2.turn_id);
    assert_eq!(t2_done["state"], "indeterminate");
    assert!(
        t2_done["error_json"]
            .as_str()
            .unwrap_or("")
            .contains("timeout")
    );
    assert_eq!(mgr.spawn_count(), spawns_before + 1, "no retry on timeout");
    if child_pid2.exists() {
        let cpid2: u32 = fs::read_to_string(&child_pid2)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let reap_dl2 = Instant::now() + Duration::from_secs(3);
        while is_pid_alive(cpid2) && Instant::now() < reap_dl2 {
            thread::sleep(Duration::from_millis(20));
        }
        assert!(
            !is_pid_alive(cpid2),
            "descendant process must not survive timeout"
        );
    }

    let _ = mgr.shutdown_bounded(Duration::from_secs(2));
    let _ = svc.shutdown_bounded(Duration::from_secs(2));
}

#[test]
fn p201d_a_05_daemon_restart_during_turn_marks_indeterminate_and_preserves_usage() {
    let dir = TempDir::new("restart-usage");
    let state_dir = dir.path().join("state");
    let work_dir = dir.path().join("work");
    fs::create_dir_all(&state_dir).unwrap();
    fs::create_dir_all(&work_dir).unwrap();
    let fake_exe = copy_fake_agy(dir.path(), "agy");

    let (session_id, t1_id, t2_id, t3_id);
    {
        let (svc, mgr) = open_manager(&state_dir);
        let insp = mgr
            .inspect_trust_target(
                ANTIGRAVITY_ADAPTER_ID.to_owned(),
                fake_exe.clone(),
                work_dir.clone(),
                PermissionScope::ReadOnly,
            )
            .unwrap();
        let grant = mgr
            .grant_trust(
                ANTIGRAVITY_ADAPTER_ID.to_owned(),
                insp.manifest_digest,
                fake_exe,
                work_dir.clone(),
                PermissionScope::ReadOnly,
            )
            .unwrap();
        let prof = mgr
            .create_profile(
                "agy-r".into(),
                ANTIGRAVITY_ADAPTER_ID.into(),
                "Agy Restart".into(),
                headless(),
            )
            .unwrap();
        let sess = mgr
            .create_managed_session(
                "p1".into(),
                "Restart Sess".into(),
                ANTIGRAVITY_ADAPTER_ID.into(),
                prof.profile_id,
                prof.version,
                grant.grant_id,
                work_dir,
                PermissionScope::ReadOnly,
            )
            .unwrap();
        session_id = sess.session_id.clone();

        // Turn 1: completes with usage.
        let (t1, _) = mgr
            .send_message(session_id.clone(), "u1".into(), "with usage".into())
            .unwrap();
        t1_id = t1.turn_id.clone();
        let t1_done = wait_for_turn_terminal(&mgr, &session_id, &t1_id);
        assert_eq!(t1_done["usage"]["total_tokens"], 140);

        // Turn 2: completes with usage: null (unknown).
        let (t2, _) = mgr
            .send_message(
                session_id.clone(),
                "u2".into(),
                "[SCENARIO:no_usage]".into(),
            )
            .unwrap();
        t2_id = t2.turn_id.clone();
        let t2_done = wait_for_turn_terminal(&mgr, &session_id, &t2_id);
        assert!(t2_done["usage"].is_null());

        // Turn 3: enters may_have_been_sent and blocks; simulate daemon crash by aborting the
        // service writer BEFORE the turn can finish (and killing the running process cleanly).
        let ready = dir.path().join("restart-ready.txt");
        let (t3, _) = mgr
            .send_message(
                session_id.clone(),
                "u3".into(),
                format!("[SCENARIO:sleep_restart:{}]", ready.display()),
            )
            .unwrap();
        t3_id = t3.turn_id.clone();
        let dl = Instant::now() + Duration::from_secs(5);
        while !ready.exists() && Instant::now() < dl {
            thread::sleep(Duration::from_millis(20));
        }
        assert!(ready.exists(), "turn 3 process must be running");
        // Shut down service FIRST so finish_turn cannot persist cancellation, simulating crash
        // while t3 is committed as `may_have_been_sent` in SQLite.
        let _ = svc.shutdown_bounded(Duration::from_secs(2));
        let _ = mgr.shutdown_bounded(Duration::from_secs(2));
    }

    // Reopen fresh daemon manager on the same live.db.
    let (svc2, mgr2) = open_manager(&state_dir);
    assert_eq!(
        mgr2.spawn_count(),
        0,
        "restart must never auto-retry may_have_been_sent turns"
    );
    let turns = mgr2.list_turns(&session_id).unwrap();
    let r1 = turns.iter().find(|t| t.turn_id == t1_id).unwrap();
    let r2 = turns.iter().find(|t| t.turn_id == t2_id).unwrap();
    let r3 = turns.iter().find(|t| t.turn_id == t3_id).unwrap();

    assert_eq!(r1.state, TurnState::Completed);
    let u1: Value = serde_json::from_str(r1.usage_json.as_deref().unwrap()).unwrap();
    assert_eq!(u1["total_tokens"], 140);

    assert_eq!(r2.state, TurnState::Completed);
    assert!(r2.usage_json.is_none());

    assert_eq!(r3.state, TurnState::Indeterminate);

    let _ = mgr2.shutdown_bounded(Duration::from_secs(2));
    let _ = svc2.shutdown_bounded(Duration::from_secs(2));
}

#[test]
fn p201d_a_06_env_isolation_no_daemon_secrets_no_prompt_in_argv_and_no_dangerous_flag() {
    let dir = TempDir::new("env-iso");
    let work_dir = dir.path().join("work");
    fs::create_dir_all(&work_dir).unwrap();
    let fake_exe = copy_fake_agy(dir.path(), "agy");

    // Set canary secret env vars in this test process; driver must NEVER pass them to child.
    unsafe {
        std::env::set_var("BATONLOOM_OPERATOR_SECRET", "super-secret-daemon-key");
        std::env::set_var("BATONLOOM_INVITE_TOKEN", "single-use-invite-secret");
        std::env::set_var("SECRET_TOKEN_LEAK_TEST", "must-not-leak");
    }

    let manifest = builtin_antigravity_manifest();
    // Reject --dangerously-skip-permissions in all forms.
    let mut bad_opt = BTreeMap::new();
    bad_opt.insert("dangerously-skip-permissions".into(), "true".into());
    assert!(plan_launch(&manifest, &bad_opt, None, &[]).is_err());

    let mut bad_mode = BTreeMap::new();
    bad_mode.insert("mode".into(), "--dangerously-skip-permissions".into());
    assert!(plan_launch(&manifest, &bad_mode, None, &[]).is_err());

    // Default options: sandbox ON, mode omitted.
    let plan = plan_launch(&manifest, &headless(), None, &[]).unwrap();
    assert!(plan.args.iter().any(|a| a == "--sandbox"));
    assert!(!plan.args.iter().any(|a| a == "--mode"));

    let prompt = "[SCENARIO:env_check] SECRET_PROMPT_MUST_NOT_BE_IN_ARGV_987654";
    let spawns = AtomicUsize::new(0);
    let out = AntigravityDriver::execute_streaming(
        ProcessRunRequest {
            manifest,
            plan,
            executable_path: fake_exe,
            working_dir: work_dir.clone(),
            context: TurnContext {
                instance_id: "i1".into(),
                session_id: "s1".into(),
                request_id: "r1".into(),
                turn_id: "t1".into(),
            },
            prompt_text: prompt.to_owned(),
            limits: DriverLimits::default(),
            timeout: Duration::from_secs(10),
            cancel: Arc::new(AtomicBool::new(false)),
        },
        None,
        Some(&spawns),
    )
    .unwrap();

    unsafe {
        std::env::remove_var("BATONLOOM_OPERATOR_SECRET");
        std::env::remove_var("BATONLOOM_INVITE_TOKEN");
        std::env::remove_var("SECRET_TOKEN_LEAK_TEST");
    }

    assert_eq!(spawns.load(Ordering::SeqCst), 1);
    assert!(out.final_text.starts_with("env-ok:"));

    let records = read_record_lines(&work_dir);
    assert_eq!(records.len(), 1);
    let argv: Vec<&str> = records[0]["argv"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert!(
        !argv
            .iter()
            .any(|a| a.contains("SECRET_PROMPT_MUST_NOT_BE_IN_ARGV_987654")),
        "prompt must never appear in argv"
    );
    let env_keys: Vec<String> = records[0]["env_keys"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_ascii_uppercase())
        .collect();
    assert!(!env_keys.iter().any(|k| k.starts_with("BATONLOOM_")));
    assert!(!env_keys.iter().any(|k| k == "SECRET_TOKEN_LEAK_TEST"));
    assert!(env_keys.iter().any(|k| k == "PATH"));
    #[cfg(windows)]
    {
        assert!(env_keys.iter().any(|k| k == "USERPROFILE"));
    }
    #[cfg(unix)]
    {
        assert!(env_keys.iter().any(|k| k == "HOME"));
    }
}

#[test]
fn p201d_a_07_trust_reverification_after_agy_update_blocks_with_zero_spawns() {
    let dir = TempDir::new("trust-update");
    let state_dir = dir.path().join("state");
    let work_dir = dir.path().join("work");
    fs::create_dir_all(&state_dir).unwrap();
    fs::create_dir_all(&work_dir).unwrap();
    let fake_exe = copy_fake_agy(dir.path(), "agy");

    // User format 1 manifest MUST NOT accept driver "antigravity" or override id "antigravity".
    let bad_driver_manifest = r#"{
        "version": 1,
        "id": "custom-agy",
        "label": "Custom",
        "driver": "antigravity",
        "program": "agy",
        "args": []
    }"#;
    assert!(parse_manifest_str(bad_driver_manifest).is_err());

    let bad_id_manifest = r#"{
        "version": 1,
        "id": "antigravity",
        "label": "Override",
        "driver": "process",
        "program": "agy",
        "args": [],
        "input": "stdin_text",
        "output": {"format": "text"}
    }"#;
    assert!(parse_manifest_str(bad_id_manifest).is_err());

    let (svc, mgr) = open_manager(&state_dir);
    let insp = mgr
        .inspect_trust_target(
            ANTIGRAVITY_ADAPTER_ID.to_owned(),
            fake_exe.clone(),
            work_dir.clone(),
            PermissionScope::ReadOnly,
        )
        .unwrap();
    let grant = mgr
        .grant_trust(
            ANTIGRAVITY_ADAPTER_ID.to_owned(),
            insp.manifest_digest,
            fake_exe.clone(),
            work_dir.clone(),
            PermissionScope::ReadOnly,
        )
        .unwrap();
    let prof = mgr
        .create_profile(
            "agy-t".into(),
            ANTIGRAVITY_ADAPTER_ID.into(),
            "Trust Test".into(),
            headless(),
        )
        .unwrap();
    let sess = mgr
        .create_managed_session(
            "p1".into(),
            "Trust Sess".into(),
            ANTIGRAVITY_ADAPTER_ID.into(),
            prof.profile_id,
            prof.version,
            grant.grant_id,
            work_dir,
            PermissionScope::ReadOnly,
        )
        .unwrap();

    // Turn 1 succeeds.
    let (t1, _) = mgr
        .send_message(sess.session_id.clone(), "t1".into(), "before update".into())
        .unwrap();
    let t1_done = wait_for_turn_terminal(&mgr, &sess.session_id, &t1.turn_id);
    assert_eq!(t1_done["state"], "completed");
    assert_eq!(mgr.spawn_count(), 1);

    // Simulate `agy` binary update by appending a trailing byte to the trusted executable.
    let mut bytes = fs::read(&fake_exe).unwrap();
    bytes.push(0x00);
    fs::write(&fake_exe, bytes).unwrap();

    // Turn 2 must fail with 0 new spawns and a clear re-confirmation error message.
    let (t2, _) = mgr
        .send_message(sess.session_id.clone(), "t2".into(), "after update".into())
        .unwrap();
    let t2_done = wait_for_turn_terminal(&mgr, &sess.session_id, &t2.turn_id);
    assert_eq!(t2_done["state"], "failed");
    assert_eq!(
        mgr.spawn_count(),
        1,
        "updated agy binary must produce zero new spawns before new consent"
    );
    let err_str = t2_done["error_json"].as_str().unwrap_or("");
    assert!(
        err_str.contains("SHA-256 changed") && err_str.contains("updated"),
        "error message must clearly explain binary update requires re-confirmation: {err_str}"
    );

    let _ = mgr.shutdown_bounded(Duration::from_secs(2));
    let _ = svc.shutdown_bounded(Duration::from_secs(2));
}

#[test]
fn p201d_a_08_sqlite_v5_to_v6_migration_adds_fields_and_keeps_old_turns_unknown() {
    const { assert!(SCHEMA_VERSION >= 7) };
    let dir = TempDir::new("mig-v6");
    let db_path = dir.path().join("v5-live.db");

    // Seed a real SQLite v5 live database WITHOUT `usage_json` or `turn_timeout_secs`.
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "
            CREATE TABLE schema_meta (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                version INTEGER NOT NULL,
                db_mode TEXT NOT NULL DEFAULT 'demo'
            );
            INSERT INTO schema_meta (id, version, db_mode) VALUES (1, 5, 'live');
            CREATE TABLE adapter_profiles (
                profile_id TEXT NOT NULL,
                version INTEGER NOT NULL,
                adapter_id TEXT NOT NULL,
                label TEXT NOT NULL,
                options_json TEXT NOT NULL,
                created_at_utc_ms INTEGER NOT NULL,
                PRIMARY KEY (profile_id, version)
            );
            INSERT INTO adapter_profiles (profile_id, version, adapter_id, label, options_json, created_at_utc_ms)
                VALUES ('old-prof', 1, 'old-cli', 'Old Profile', '{\"model\":\"small\"}', 1000);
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
            INSERT INTO managed_sessions (
                session_id, project_id, label, kind, adapter_id, profile_id, profile_version,
                trust_grant_id, working_dir, requested_model, confirmed_model, native_session_id,
                status, json, created_at_utc_ms, updated_at_utc_ms
            ) VALUES (
                'old-sess', 'p1', 'Old Session', 'managed_process', 'old-cli', 'old-prof', 1,
                'grant-1', '/tmp/w', 'small', NULL, NULL, 'idle', '{}', 1000, 1000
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
            INSERT INTO managed_turns (
                turn_id, session_id, turn_seq, instance_id, client_msg_id, payload_digest,
                prompt_text, state, final_text, native_session_id, error_json, exit_code,
                process_tree_confirmed, created_at_utc_ms, updated_at_utc_ms
            ) VALUES (
                'old-turn-1', 'old-sess', 1, 'inst-1', 'cm-1', 'dig-1',
                'old prompt', 'completed', 'old answer', NULL, NULL, 0,
                1, 1000, 1001
            );
            ",
        )
        .unwrap();
    }

    // Demo mode must still be rejected.
    assert!(SqliteStore::open_with_mode(&db_path, 5_000, DbMode::Demo).is_err());

    // Live open migrates v5 through the chain to the current schema, adding only
    // additive nullable columns/tables and keeping old rows intact.
    let store = SqliteStore::open_live(&db_path).unwrap();
    assert_eq!(
        store.schema_version().unwrap(),
        batonloom::storage::SCHEMA_VERSION
    );

    let prof = batonloom::sessions::store::get_profile(&store, "old-prof", 1)
        .unwrap()
        .expect("old profile preserved");
    assert_eq!(prof.turn_timeout_secs, None);

    let turn = batonloom::sessions::store::get_managed_turn(&store, "old-turn-1")
        .unwrap()
        .expect("old turn preserved");
    assert_eq!(turn.final_text.as_deref(), Some("old answer"));
    assert_eq!(turn.usage_json, None);
    let summary = batonloom::sessions::manager::summarize_turn_json(&turn, 512);
    assert!(summary["usage"].is_null());
    assert_eq!(format_usage_summary(summary.get("usage")), "unknown");
}

#[test]
fn p201d_a_09_tui_modal_antigravity_found_and_missing_mouse_keyboard_parity_and_usage_display() {
    let dir = TempDir::new("tui-agy");
    let state_dir = dir.path().join("state");
    let work_dir = dir.path().join("work");
    fs::create_dir_all(&state_dir).unwrap();
    fs::create_dir_all(&work_dir).unwrap();
    let fake_exe = copy_fake_agy(dir.path(), "agy");

    let (svc, mgr) = open_manager(&state_dir);

    // Case 1: `agy` NOT found -> `+ Session` shows unavailable reason, zero spawns.
    mgr.set_antigravity_discovery_override(Some(AntigravityDiscovery {
        available: false,
        executable_path: None,
        reason: Some("Program 'agy' was not found on PATH.".to_owned()),
    }));
    let snap_missing = mgr.snapshot().unwrap();
    assert_eq!(mgr.spawn_count(), 0);
    let mut ui_missing = new_work_app_state(true);
    let mut meta_missing = SnapshotSyncMeta::default();
    apply_snapshot_with_meta(&mut ui_missing, &snap_missing, &mut meta_missing);
    let mut screen = Screen::new(100, 30);
    screen.enter(&mut ui_missing, "/new");
    let shown = screen.draw(&mut ui_missing);
    assert!(
        shown.contains("Antigravity") && shown.contains("not found on PATH"),
        "{shown}"
    );
    screen.click(&mut ui_missing, "Antigravity");
    assert!(
        ui_missing.new_agent.program.is_empty(),
        "it cannot be chosen"
    );
    assert_eq!(mgr.spawn_count(), 0);

    // Case 2: `agy` FOUND -> `+ Session` shows selectable Antigravity item; keyboard & mouse parity.
    mgr.set_antigravity_discovery_override(Some(AntigravityDiscovery {
        available: true,
        executable_path: Some(fake_exe.to_string_lossy().into_owned()),
        reason: None,
    }));
    let snap_found = mgr.snapshot().unwrap();
    assert_eq!(mgr.spawn_count(), 0);

    // The keyboard and the mouse choose the same thing at every size.
    for (w, h) in [(160, 45), (100, 30), (72, 20)] {
        for mouse in [false, true] {
            let mut ui = new_work_app_state(true);
            apply_snapshot_with_meta(&mut ui, &snap_found, &mut SnapshotSyncMeta::default());
            let mut screen = Screen::new(w, h);
            screen.enter(&mut ui, "/new");
            let kinds = &ui.agent_kinds;
            let at = kinds
                .iter()
                .position(|k| k.adapter_id == ANTIGRAVITY_ADAPTER_ID)
                .unwrap();
            if mouse {
                screen.click(&mut ui, "Antigravity");
            } else {
                for _ in 0..at {
                    screen.key(&mut ui, KeyCode::Down);
                }
                screen.key(&mut ui, KeyCode::Enter);
            }
            assert_eq!(ui.new_agent.kind, at);
            assert_eq!(ui.new_agent.program, fake_exe.to_string_lossy());
            assert!(screen.draw(&mut ui).contains("Project folder"));
        }
    }
    assert_eq!(
        mgr.spawn_count(),
        0,
        "discovery and modal rendering must never spawn a model"
    );

    // Case 3: Render usage vs unknown in Panels view without computing any cost.
    let insp = mgr
        .inspect_trust_target(
            ANTIGRAVITY_ADAPTER_ID.into(),
            fake_exe.clone(),
            work_dir.clone(),
            PermissionScope::ReadOnly,
        )
        .unwrap();
    let grant = mgr
        .grant_trust(
            ANTIGRAVITY_ADAPTER_ID.into(),
            insp.manifest_digest,
            fake_exe,
            work_dir.clone(),
            PermissionScope::ReadOnly,
        )
        .unwrap();
    let prof = mgr
        .create_profile(
            "agy-ui".into(),
            ANTIGRAVITY_ADAPTER_ID.into(),
            "UI".into(),
            headless(),
        )
        .unwrap();
    let sess = mgr
        .create_managed_session(
            "p1".into(),
            "Agy UI".into(),
            ANTIGRAVITY_ADAPTER_ID.into(),
            prof.profile_id,
            prof.version,
            grant.grant_id,
            work_dir,
            PermissionScope::ReadOnly,
        )
        .unwrap();
    let (t1, _) = mgr
        .send_message(sess.session_id.clone(), "ui-1".into(), "show usage".into())
        .unwrap();
    let _ = wait_for_turn_terminal(&mgr, &sess.session_id, &t1.turn_id);
    let snap_after = mgr.snapshot().unwrap();
    let mut ui_chat = new_work_app_state(true);
    let mut meta_chat = SnapshotSyncMeta::default();
    apply_snapshot_with_meta(&mut ui_chat, &snap_after, &mut meta_chat);
    let rendered = Screen::new(140, 40).draw(&mut ui_chat);
    assert!(
        rendered.contains("100 in") && rendered.contains("cost unknown"),
        "rendered screen must show usage counters and unknown cost: {rendered}"
    );
    assert!(
        !rendered.contains('$'),
        "TUI must never compute dollar costs"
    );

    let _ = mgr.shutdown_bounded(Duration::from_secs(2));
    let _ = svc.shutdown_bounded(Duration::from_secs(2));
}

struct DaemonGuard(Option<Child>);

impl DaemonGuard {
    fn new(child: Child) -> Self {
        Self(Some(child))
    }
}

impl Drop for DaemonGuard {
    fn drop(&mut self) {
        if let Some(mut c) = self.0.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

fn spawn_daemon_operator_ipc(state_dir: &Path) -> DaemonGuard {
    let bin = env!("CARGO_BIN_EXE_batonloom");
    let guard = DaemonGuard::new(
        Command::new(bin)
            .args([
                "daemon",
                "serve",
                "--state-dir",
                &state_dir.to_string_lossy(),
                "--operator-ipc",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn batonloom daemon serve --operator-ipc"),
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if let Ok(mut c) = OperatorClient::connect(state_dir)
            && c.call("status", json!({})).is_ok()
        {
            return guard;
        }
        thread::sleep(Duration::from_millis(50));
    }
    drop(guard);
    panic!("daemon operator IPC did not become ready in time");
}

/// End-to-end Named Pipe / Unix Socket test with real `batonloom daemon serve --operator-ipc`
/// and `WorkController`.
#[test]
fn p201d_a_10_ipc_e2e_daemon_work_controller_antigravity_stream_resume_and_usage() {
    let dir = TempDir::new("ipc-e2e");
    let state_dir = dir.path().join("state");
    let work_dir = dir.path().join("work");
    fs::create_dir_all(&state_dir).unwrap();
    fs::create_dir_all(&work_dir).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&state_dir, fs::Permissions::from_mode(0o700));
    }
    let fake_exe = copy_fake_agy(dir.path(), "agy");

    let _daemon = spawn_daemon_operator_ipc(&state_dir);
    let mut client = OperatorClient::connect(&state_dir).expect("connect operator IPC");

    let insp = client
        .call(
            "inspect_trust_target",
            json!({
                "adapter_id": ANTIGRAVITY_ADAPTER_ID,
                "executable_path": fake_exe.to_string_lossy(),
                "working_dir": work_dir.to_string_lossy(),
                "permission_scope": "read_only",
            }),
        )
        .unwrap();
    assert_eq!(insp["driver"], "antigravity");

    let grant = client
        .call(
            "grant_trust",
            json!({
                "adapter_id": ANTIGRAVITY_ADAPTER_ID,
                "manifest_digest": insp["manifest_digest"],
                "executable_path": fake_exe.to_string_lossy(),
                "working_dir": work_dir.to_string_lossy(),
                "permission_scope": "read_only",
            }),
        )
        .unwrap();

    let prof = client
        .call(
            "create_profile",
            json!({
                "profile_id": "agy-e2e",
                "adapter_id": ANTIGRAVITY_ADAPTER_ID,
                "label": "Agy E2E",
                "options": { "effort": "medium", "approvals": "cli-rules" },
                "turn_timeout_secs": 1800,
            }),
        )
        .unwrap();
    assert_eq!(prof["turn_timeout_secs"], 1800);

    let prev = client
        .call(
            "preview_plan",
            json!({
                "adapter_id": ANTIGRAVITY_ADAPTER_ID,
                "options": { "effort": "medium", "approvals": "cli-rules" },
                "working_dir": work_dir.to_string_lossy(),
                "permission_scope": "read_only",
                "trust_grant_id": grant["grant_id"],
            }),
        )
        .unwrap();
    assert_eq!(prev["trusted"], true);
    let prev_args: Vec<&str> = prev["plan"]["args"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert_eq!(
        prev_args,
        vec![
            "--input-format",
            "stream-json",
            "--output-format",
            "stream-json",
            "--effort",
            "medium",
            "--sandbox",
        ]
    );

    let sess = client
        .call(
            "create_session",
            json!({
                "project_id": "e2e",
                "label": "Agy Live",
                "adapter_id": ANTIGRAVITY_ADAPTER_ID,
                "profile_id": prof["profile_id"],
                "profile_version": prof["version"],
                "trust_grant_id": grant["grant_id"],
                "working_dir": work_dir.to_string_lossy(),
                "permission_scope": "read_only",
            }),
        )
        .unwrap();
    let sid = sess["session_id"].as_str().unwrap().to_owned();

    let mut ui = new_work_app_state(true);
    let mut ctrl = WorkController::connect(&state_dir, &mut ui).unwrap();
    ui.selected_chat = batonloom_core::SessionId::new(&sid);

    ctrl.handle_action(
        &mut ui,
        UiAction::SendHumanMessage {
            target: batonloom_core::SessionId::new(&sid),
            text: "first ipc turn".to_owned(),
        },
    );
    let dl1 = Instant::now() + Duration::from_secs(10);
    while Instant::now() < dl1 {
        ctrl.poll_events(&mut ui);
        if ui
            .chats
            .get(&batonloom_core::SessionId::new(&sid))
            .is_some_and(|c| c.iter().any(|e| e.text.contains("fresh(conv-agy-001)")))
        {
            break;
        }
        thread::sleep(Duration::from_millis(30));
    }

    ctrl.handle_action(
        &mut ui,
        UiAction::SendHumanMessage {
            target: batonloom_core::SessionId::new(&sid),
            text: "second ipc turn".to_owned(),
        },
    );
    let dl2 = Instant::now() + Duration::from_secs(10);
    while Instant::now() < dl2 {
        ctrl.poll_events(&mut ui);
        if ui
            .chats
            .get(&batonloom_core::SessionId::new(&sid))
            .is_some_and(|c| c.iter().any(|e| e.text.contains("resumed(conv-agy-001)")))
        {
            break;
        }
        thread::sleep(Duration::from_millis(30));
    }

    let rendered = Screen::new(140, 40).draw(&mut ui);
    assert!(rendered.contains("resumed(conv-agy-001): second ipc turn"));
    assert!(rendered.contains(" in, "), "{rendered}");
    assert!(rendered.contains("cost unknown"));

    // Disconnect and reconnect TUI: full history + usage without duplicates, spawn_count unchanged.
    drop(ctrl);
    let st = client.call("status", json!({})).unwrap();
    assert_eq!(st["spawn_count"], 2);
    let mut ui2 = new_work_app_state(true);
    let _ctrl2 = WorkController::connect(&state_dir, &mut ui2).unwrap();
    let entries = ui2
        .chats
        .get(&batonloom_core::SessionId::new(&sid))
        .unwrap();
    assert_eq!(entries.len(), 4);
    assert_eq!(client.call("status", json!({})).unwrap()["spawn_count"], 2);

    let _ = client.call("shutdown", json!({}));
}

fn compile_inline_agy_helper(dir: &Path, name: &str, source: &str) -> PathBuf {
    let src_path = dir.join(format!("{name}.rs"));
    let exe_name = if cfg!(windows) {
        format!("{name}.exe")
    } else {
        name.to_owned()
    };
    let out = dir.join(exe_name);
    fs::write(&src_path, source).expect("write helper source");
    let status = Command::new("rustc")
        .args(["--edition", "2024", "-o"])
        .arg(&out)
        .arg(&src_path)
        .status()
        .expect("rustc compile helper");
    assert!(status.success(), "failed to compile helper {name}");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&out, fs::Permissions::from_mode(0o755));
    }
    out
}

#[test]
fn p201d_a_r1_1_nested_official_event_format_and_rejects_flat() {
    let dir = TempDir::new("r1-nested");
    let work_dir = dir.path().join("work");
    fs::create_dir_all(&work_dir).unwrap();
    let nested_exe = compile_inline_agy_helper(
        dir.path(),
        "agy_nested",
        r##"
use std::io::{self, Read, Write};
fn main() {
    let mut s = Vec::new();
    let _ = io::stdin().read_to_end(&mut s);
    let mut out = io::stdout();
    let _ = writeln!(out, r#"{{"event":"init","conversation_id":"c3b66b04-872b-4fbe-a3a4-058a026ef20a","init":{{"model":"gemini-helium-low","cwd":"/home/user/project","tools":["run_command"],"permission_mode":"request-review"}}}}"#);
    let _ = writeln!(out, r#"{{"event":"step_update","step_update":{{"conversation_id":"c3b66b04-872b-4fbe-a3a4-058a026ef20a","step_index":3,"state":"ACTIVE","step_type":"agent_response","text_delta":"Git "}}}}"#);
    let _ = writeln!(out, r#"{{"event":"step_update","step_update":{{"conversation_id":"c3b66b04-872b-4fbe-a3a4-058a026ef20a","step_index":3,"state":"DONE","step_type":"agent_response","text_delta":"rebase\n","duration_seconds":6.28,"usage":{{"input_tokens":10302,"output_tokens":582,"thinking_tokens":551,"cache_read_tokens":8113,"total_tokens":10884}}}}}}"#);
    let _ = writeln!(out, r#"{{"event":"result","result":{{"conversation_id":"c3b66b04-872b-4fbe-a3a4-058a026ef20a","status":"SUCCESS","response":"Git rebase\n","duration_seconds":6.88,"num_turns":1,"usage":{{"input_tokens":10418,"output_tokens":589,"thinking_tokens":551,"cache_read_tokens":8113,"total_tokens":11007}}}}}}"#);
    let _ = out.flush();
}
"##,
    );

    let manifest = builtin_antigravity_manifest();
    let plan = plan_launch(&manifest, &headless(), None, &[]).unwrap();
    let out = AntigravityDriver::execute_streaming(
        ProcessRunRequest {
            manifest: manifest.clone(),
            plan: plan.clone(),
            executable_path: nested_exe,
            working_dir: work_dir.clone(),
            context: TurnContext {
                instance_id: "i1".into(),
                session_id: "s1".into(),
                request_id: "r1".into(),
                turn_id: "t1".into(),
            },
            prompt_text: "hello".into(),
            limits: batonloom::adapters::antigravity_driver_limits(),
            timeout: Duration::from_secs(10),
            cancel: Arc::new(AtomicBool::new(false)),
        },
        None,
        None,
    )
    .expect("official nested stream-json format must succeed");
    assert_eq!(out.final_text, "Git rebase\n");
    assert_eq!(
        out.native_session_id.as_deref(),
        Some("c3b66b04-872b-4fbe-a3a4-058a026ef20a")
    );
    assert_eq!(out.confirmed_model.as_deref(), Some("gemini-helium-low"));
    assert_eq!(out.usage.as_ref().unwrap()["total_tokens"], 11007);
    assert_eq!(out.ignored_unknown_events, 0);
    assert_eq!(out.ignored_unknown_fields, 0);

    // Without explicit `--model`, init has no model and confirmed_model stays None.
    let fake_exe = copy_fake_agy(dir.path(), "agy");
    let out_no_model = AntigravityDriver::execute_streaming(
        ProcessRunRequest {
            manifest: manifest.clone(),
            plan: plan.clone(),
            executable_path: fake_exe.clone(),
            working_dir: work_dir.clone(),
            context: TurnContext {
                instance_id: "i2".into(),
                session_id: "s1".into(),
                request_id: "r2".into(),
                turn_id: "t2".into(),
            },
            prompt_text: "no model flag".into(),
            limits: batonloom::adapters::antigravity_driver_limits(),
            timeout: Duration::from_secs(10),
            cancel: Arc::new(AtomicBool::new(false)),
        },
        None,
        None,
    )
    .unwrap();
    assert!(out_no_model.confirmed_model.is_none());

    // Flat result format is rejected as a protocol error.
    let err_flat = AntigravityDriver::execute_streaming(
        ProcessRunRequest {
            manifest,
            plan,
            executable_path: fake_exe,
            working_dir: work_dir,
            context: TurnContext {
                instance_id: "i3".into(),
                session_id: "s1".into(),
                request_id: "r3".into(),
                turn_id: "t3".into(),
            },
            prompt_text: "[SCENARIO:flat_result]".into(),
            limits: batonloom::adapters::antigravity_driver_limits(),
            timeout: Duration::from_secs(10),
            cancel: Arc::new(AtomicBool::new(false)),
        },
        None,
        None,
    )
    .unwrap_err();
    assert_eq!(err_flat.code, AdapterErrorCode::ProtocolError);
    assert_eq!(err_flat.field.as_deref(), Some("/result"));
}

#[test]
fn p201d_a_r1_2_documented_statuses_canceled_interrupted_waiting_invalid_running() {
    let dir = TempDir::new("r1-statuses");
    let work_dir = dir.path().join("work");
    fs::create_dir_all(&work_dir).unwrap();
    let fake_exe = copy_fake_agy(dir.path(), "agy");
    let manifest = builtin_antigravity_manifest();
    let plan = plan_launch(&manifest, &headless(), None, &[]).unwrap();

    let run = |scenario: &str| {
        AntigravityDriver::execute_streaming(
            ProcessRunRequest {
                manifest: manifest.clone(),
                plan: plan.clone(),
                executable_path: fake_exe.clone(),
                working_dir: work_dir.clone(),
                context: TurnContext {
                    instance_id: "i".into(),
                    session_id: "s".into(),
                    request_id: "r".into(),
                    turn_id: "t".into(),
                },
                prompt_text: scenario.to_owned(),
                limits: batonloom::adapters::antigravity_driver_limits(),
                timeout: Duration::from_secs(10),
                cancel: Arc::new(AtomicBool::new(false)),
            },
            None,
            None,
        )
    };

    let err_canceled = run("[SCENARIO:status_canceled]").unwrap_err();
    assert_eq!(err_canceled.code, AdapterErrorCode::Cancelled);

    let err_interrupted = run("[SCENARIO:status_interrupted]").unwrap_err();
    assert_eq!(err_interrupted.code, AdapterErrorCode::Cancelled);

    let err_waiting = run("[SCENARIO:status_waiting]").unwrap_err();
    assert_eq!(err_waiting.code, AdapterErrorCode::ProcessFailed);
    assert!(
        err_waiting.message.contains("waiting for permission")
            && err_waiting.message.contains("headless stream-json mode"),
        "unexpected WAITING message: {}",
        err_waiting.message
    );

    let err_invalid = run("[SCENARIO:status_invalid]").unwrap_err();
    assert_eq!(err_invalid.code, AdapterErrorCode::ProcessFailed);
    assert!(err_invalid.message.contains("INVALID"));

    let err_running = run("[SCENARIO:status_running]").unwrap_err();
    assert_eq!(err_running.code, AdapterErrorCode::ProcessFailed);
    assert!(err_running.message.contains("RUNNING"));
}

#[test]
fn p201d_a_r1_3_error_stop_and_restart_preserve_conversation_id_model_and_usage() {
    let dir = TempDir::new("r1-err-meta");
    let state_dir = dir.path().join("state");
    let work_dir = dir.path().join("work");
    fs::create_dir_all(&state_dir).unwrap();
    fs::create_dir_all(&work_dir).unwrap();
    let fake_exe = copy_fake_agy(dir.path(), "agy");

    let (svc, mgr) = open_manager(&state_dir);
    let insp = mgr
        .inspect_trust_target(
            ANTIGRAVITY_ADAPTER_ID.into(),
            fake_exe.clone(),
            work_dir.clone(),
            PermissionScope::ReadOnly,
        )
        .unwrap();
    let grant = mgr
        .grant_trust(
            ANTIGRAVITY_ADAPTER_ID.into(),
            insp.manifest_digest,
            fake_exe,
            work_dir.clone(),
            PermissionScope::ReadOnly,
        )
        .unwrap();
    let mut opts = headless();
    opts.insert("model".to_owned(), "gemini-helium-low".to_owned());
    let prof = mgr
        .create_profile(
            "agy-r1-3".into(),
            ANTIGRAVITY_ADAPTER_ID.into(),
            "R1-3".into(),
            opts,
        )
        .unwrap();

    // Case A: ERROR on turn 1 preserves conversation_id, confirmed_model, and usage;
    // turn 2 continues that SAME conversation via `--conversation`.
    let sess_err = mgr
        .create_managed_session(
            "p1".into(),
            "ErrMeta".into(),
            ANTIGRAVITY_ADAPTER_ID.into(),
            prof.profile_id.clone(),
            prof.version,
            grant.grant_id.clone(),
            work_dir.clone(),
            PermissionScope::ReadOnly,
        )
        .unwrap();
    let (t1, _) = mgr
        .send_message(
            sess_err.session_id.clone(),
            "e1".into(),
            "[SCENARIO:error_auth]".into(),
        )
        .unwrap();
    let t1_done = wait_for_turn_terminal(&mgr, &sess_err.session_id, &t1.turn_id);
    assert_eq!(t1_done["state"], "failed");
    assert_eq!(t1_done["native_session_id"], "conv-agy-001");
    assert_eq!(t1_done["usage"]["total_tokens"], 60);

    let s_after = mgr
        .list_sessions()
        .unwrap()
        .into_iter()
        .find(|s| s.session_id == sess_err.session_id)
        .unwrap();
    assert_eq!(s_after.native_session_id.as_deref(), Some("conv-agy-001"));
    assert_eq!(
        s_after.confirmed_model.as_deref(),
        Some("gemini-helium-low")
    );

    let (t2, _) = mgr
        .send_message(
            sess_err.session_id.clone(),
            "e2".into(),
            "continue after error".into(),
        )
        .unwrap();
    let t2_done = wait_for_turn_terminal(&mgr, &sess_err.session_id, &t2.turn_id);
    assert_eq!(t2_done["state"], "completed");
    assert_eq!(
        t2_done["final_text"],
        "resumed(conv-agy-001): continue after error"
    );

    // Case B: Stop during active turn after init preserves conversation_id and confirmed_model.
    let sess_stop = mgr
        .create_managed_session(
            "p1".into(),
            "StopMeta".into(),
            ANTIGRAVITY_ADAPTER_ID.into(),
            prof.profile_id.clone(),
            prof.version,
            grant.grant_id.clone(),
            work_dir.clone(),
            PermissionScope::ReadOnly,
        )
        .unwrap();
    let ready_stop = dir.path().join("r1-stop-ready.txt");
    let child_pid = dir.path().join("r1-stop-child.pid");
    let (ts, _) = mgr
        .send_message(
            sess_stop.session_id.clone(),
            "s1".into(),
            format!(
                "[SCENARIO:sleep_child:{}|{}]",
                ready_stop.display(),
                child_pid.display()
            ),
        )
        .unwrap();
    let dl_stop = Instant::now() + Duration::from_secs(5);
    while !ready_stop.exists() && Instant::now() < dl_stop {
        thread::sleep(Duration::from_millis(20));
    }
    assert!(ready_stop.exists());
    let _ = mgr
        .stop_session(&sess_stop.session_id, Duration::from_secs(3))
        .unwrap();
    let ts_done = wait_for_turn_terminal(&mgr, &sess_stop.session_id, &ts.turn_id);
    assert_eq!(ts_done["state"], "cancelled");
    assert_eq!(ts_done["native_session_id"], "conv-agy-001");
    let s_stop = mgr
        .list_sessions()
        .unwrap()
        .into_iter()
        .find(|s| s.session_id == sess_stop.session_id)
        .unwrap();
    assert_eq!(s_stop.native_session_id.as_deref(), Some("conv-agy-001"));
    assert_eq!(s_stop.confirmed_model.as_deref(), Some("gemini-helium-low"));

    // Case C: Hard daemon restart after `init` preserves conversation_id & confirmed_model
    // (persisted immediately on `init`, before turn completion), marks turn indeterminate, no retry.
    let sess_rst = mgr
        .create_managed_session(
            "p1".into(),
            "RestartMeta".into(),
            ANTIGRAVITY_ADAPTER_ID.into(),
            prof.profile_id,
            prof.version,
            grant.grant_id,
            work_dir,
            PermissionScope::ReadOnly,
        )
        .unwrap();
    let ready_rst = dir.path().join("r1-rst-ready.txt");
    let (tr, _) = mgr
        .send_message(
            sess_rst.session_id.clone(),
            "r1".into(),
            format!("[SCENARIO:sleep_restart:{}]", ready_rst.display()),
        )
        .unwrap();
    let dl_rst = Instant::now() + Duration::from_secs(5);
    while Instant::now() < dl_rst {
        let persisted = mgr
            .list_sessions()
            .unwrap()
            .into_iter()
            .find(|s| s.session_id == sess_rst.session_id)
            .is_some_and(|s| s.native_session_id.as_deref() == Some("conv-agy-001"));
        if ready_rst.exists() && persisted {
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    let _ = svc.shutdown_bounded(Duration::from_secs(2));
    let _ = mgr.shutdown_bounded(Duration::from_secs(2));

    let (svc2, mgr2) = open_manager(&state_dir);
    assert_eq!(mgr2.spawn_count(), 0);
    let s_rst = mgr2
        .list_sessions()
        .unwrap()
        .into_iter()
        .find(|s| s.session_id == sess_rst.session_id)
        .unwrap();
    assert_eq!(s_rst.native_session_id.as_deref(), Some("conv-agy-001"));
    assert_eq!(s_rst.confirmed_model.as_deref(), Some("gemini-helium-low"));
    let t_rst = mgr2
        .list_turns(&sess_rst.session_id)
        .unwrap()
        .into_iter()
        .find(|t| t.turn_id == tr.turn_id)
        .unwrap();
    assert_eq!(t_rst.state, TurnState::Indeterminate);
    assert_eq!(t_rst.native_session_id.as_deref(), Some("conv-agy-001"));

    let _ = mgr2.shutdown_bounded(Duration::from_secs(2));
    let _ = svc2.shutdown_bounded(Duration::from_secs(2));
}

#[test]
fn p201d_a_r1_4_temporary_error_notice_and_503_capacity_and_standalone_codes() {
    let dir = TempDir::new("r1-temp-err");
    let state_dir = dir.path().join("state");
    let work_dir = dir.path().join("work");
    fs::create_dir_all(&state_dir).unwrap();
    fs::create_dir_all(&work_dir).unwrap();
    let fake_exe = copy_fake_agy(dir.path(), "agy");

    let (svc, mgr) = open_manager(&state_dir);
    let insp = mgr
        .inspect_trust_target(
            ANTIGRAVITY_ADAPTER_ID.into(),
            fake_exe.clone(),
            work_dir.clone(),
            PermissionScope::ReadOnly,
        )
        .unwrap();
    let grant = mgr
        .grant_trust(
            ANTIGRAVITY_ADAPTER_ID.into(),
            insp.manifest_digest,
            fake_exe,
            work_dir.clone(),
            PermissionScope::ReadOnly,
        )
        .unwrap();
    let prof = mgr
        .create_profile(
            "agy-r1-4".into(),
            ANTIGRAVITY_ADAPTER_ID.into(),
            "R1-4".into(),
            headless(),
        )
        .unwrap();
    let sess = mgr
        .create_managed_session(
            "p1".into(),
            "TempErr".into(),
            ANTIGRAVITY_ADAPTER_ID.into(),
            prof.profile_id,
            prof.version,
            grant.grant_id,
            work_dir,
            PermissionScope::ReadOnly,
        )
        .unwrap();

    // 1. Live temporary error on step_type="error_message" without text shows message,
    //    then clears on next step / result with zero retries by BatonLoom.
    let gate = dir.path().join("temp-err-gate.txt");
    let (t1, _) = mgr
        .send_message(
            sess.session_id.clone(),
            "te1".into(),
            format!("[SCENARIO:temp_error_wait:{}]", gate.display()),
        )
        .unwrap();
    let dl = Instant::now() + Duration::from_secs(5);
    let mut saw_temp = false;
    while Instant::now() < dl {
        let snap = mgr.snapshot().unwrap();
        let entry = snap["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["session_id"] == sess.session_id);
        if entry.and_then(|e| e["temporary_error"].as_str())
            == Some(batonloom::adapters::ANTIGRAVITY_TEMPORARY_ERROR_MESSAGE)
        {
            let mut ui = new_work_app_state(true);
            let mut meta = SnapshotSyncMeta::default();
            apply_snapshot_with_meta(&mut ui, &snap, &mut meta);
            let rendered = Screen::new(140, 40).draw(&mut ui);
            assert!(
                rendered.contains(batonloom::adapters::ANTIGRAVITY_TEMPORARY_ERROR_MESSAGE),
                "TUI must display temporary error message while retrying: {rendered}"
            );
            saw_temp = true;
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    assert!(
        saw_temp,
        "snapshot must surface temporary_error for step_type=error_message"
    );
    fs::write(&gate, b"go").unwrap();
    let t1_done = wait_for_turn_terminal(&mgr, &sess.session_id, &t1.turn_id);
    assert_eq!(t1_done["state"], "completed");
    assert_eq!(t1_done["final_text"], "recovered after 503");
    assert_eq!(mgr.spawn_count(), 1, "BatonLoom itself must not retry");
    let snap_after = mgr.snapshot().unwrap();
    let after_entry = snap_after["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["session_id"] == sess.session_id)
        .unwrap();
    assert!(after_entry["temporary_error"].is_null());

    // 2. Final 503 "No capacity available" reports temporary unavailability (not "limit reached").
    let (t2, _) = mgr
        .send_message(
            sess.session_id.clone(),
            "te2".into(),
            "[SCENARIO:error_capacity]".into(),
        )
        .unwrap();
    let t2_done = wait_for_turn_terminal(&mgr, &sess.session_id, &t2.turn_id);
    assert_eq!(t2_done["state"], "failed");
    let e2 = t2_done["error_json"].as_str().unwrap_or("");
    assert!(e2.contains("temporarily unavailable") && !e2.contains("limit reached"));
    assert_eq!(t2_done["usage"]["total_tokens"], 25);

    let _ = mgr.shutdown_bounded(Duration::from_secs(2));
    let _ = svc.shutdown_bounded(Duration::from_secs(2));
}

#[test]
fn p201d_a_r1_5_antigravity_64mib_limit_and_streaming_over_8mib_without_unbounded_ram() {
    let agy_lim = batonloom::adapters::antigravity_driver_limits();
    assert_eq!(agy_lim.max_stdout_bytes, 64 * 1024 * 1024);
    assert_eq!(agy_lim.max_line_bytes, 1024 * 1024);
    assert_eq!(DriverLimits::default().max_stdout_bytes, 8 * 1024 * 1024);

    let dir = TempDir::new("r1-64mb");
    let work_dir = dir.path().join("work");
    fs::create_dir_all(&work_dir).unwrap();
    let fake_exe = copy_fake_agy(dir.path(), "agy");
    let manifest = builtin_antigravity_manifest();
    let plan = plan_launch(&manifest, &headless(), None, &[]).unwrap();
    assert_eq!(plan.limits.max_stdout_bytes, 64 * 1024 * 1024);

    let out = AntigravityDriver::execute_streaming(
        ProcessRunRequest {
            manifest,
            plan,
            executable_path: fake_exe,
            working_dir: work_dir,
            context: TurnContext {
                instance_id: "i".into(),
                session_id: "s".into(),
                request_id: "r".into(),
                turn_id: "t".into(),
            },
            prompt_text: "[SCENARIO:huge_stream_9mb]".into(),
            limits: agy_lim,
            timeout: Duration::from_secs(30),
            cancel: Arc::new(AtomicBool::new(false)),
        },
        None,
        None,
    )
    .expect("9+ MiB stream must succeed under 64 MiB Antigravity limit");
    assert_eq!(out.final_text, "stream-9mb-ok");
    assert!(
        out.deltas.is_empty(),
        "driver must not retain full streamed deltas in memory"
    );
    assert_eq!(out.usage.as_ref().unwrap()["total_tokens"], 1500);
}

#[test]
fn p201d_a_r2_1_hashing_does_not_block_lease_snapshot_or_second_operator_connection() {
    use batonloom::coordination::OperatorRunSpec;
    use batonloom_core::ProjectId;

    let dir = TempDir::new("r2-hash-nonblocking");
    let state_dir = dir.path().join("state");
    let work_dir = dir.path().join("work");
    fs::create_dir_all(&state_dir).unwrap();
    fs::create_dir_all(&work_dir).unwrap();

    // The deterministic hook below turns the first streamed chunk into a long hash operation.
    let big_exe = dir.path().join(if cfg!(windows) {
        "big_agy.exe"
    } else {
        "big_agy"
    });
    let f = fs::File::create(&big_exe).unwrap();
    f.set_len(4 * 1024 * 1024).unwrap();
    drop(f);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&big_exe, fs::Permissions::from_mode(0o755));
    }

    let (svc, mgr) = open_manager(&state_dir);
    let mut server = start_operator_ipc(&state_dir, &svc, &mgr);
    let mut client1 = OperatorClient::connect(&state_dir).expect("connect first operator client");
    let mut client2 = OperatorClient::connect(&state_dir).expect("connect second operator client");
    let run = svc
        .create_run(
            "r2-nonblocking-run".into(),
            OperatorRunSpec {
                project_id: "pr2".into(),
                goal: "Check lease renew not blocked by exe hashing".into(),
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
            ProjectId::new("pr2"),
            run.run_id.clone(),
            run.leader_session_id,
            false,
        )
        .unwrap();
    let w1 = svc
        .join_session(
            ProjectId::new("pr2"),
            run.run_id.clone(),
            w1_sid.clone(),
            false,
        )
        .unwrap();
    let t_id = svc
        .task_create(
            lead.clone(),
            "r2-tc".into(),
            1,
            "lease task".into(),
            vec![],
            vec![],
            vec![],
        )
        .unwrap()["task_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let _ = svc
        .task_assign(
            lead,
            "r2-ta".into(),
            1,
            t_id.clone(),
            1,
            w1_sid.as_str().to_owned(),
            None,
        )
        .unwrap();
    let waited = svc.inbox_wait(w1.clone(), "r2-w".into(), 0, 1000).unwrap();
    let batonloom::coordination::WaitResult::Event {
        event_id,
        delivery_seq,
        offer_id,
        revision,
        ..
    } = waited
    else {
        panic!("expected TaskOffer");
    };
    let claimed = svc
        .task_claim(
            w1.clone(),
            "r2-cl".into(),
            event_id.to_string(),
            delivery_seq,
            t_id.clone(),
            offer_id.unwrap().to_string(),
            revision,
        )
        .unwrap();
    let att_id = claimed["attempt_id"].as_str().unwrap().to_owned();
    let epoch = claimed["epoch"].as_u64().unwrap();

    let (point_rx, release_tx) = arm_blocking_hash_hook(&mgr);
    let big_bg = big_exe.clone();
    let wd_bg = work_dir.clone();
    let hash_thread = thread::spawn(move || {
        client1.call(
            "inspect_trust_target",
            json!({
                "adapter_id": ANTIGRAVITY_ADAPTER_ID,
                "executable_path": big_bg.to_string_lossy().into_owned(),
                "working_dir": wd_bg.to_string_lossy().into_owned(),
                "permission_scope": "read_only",
            }),
        )
    });
    wait_hook_point(&point_rx, "hash_chunk", Duration::from_secs(2));

    let (done_tx, done_rx) = mpsc::channel::<(bool, bool)>();
    let svc_bg = svc.clone();
    let ops_thread = thread::spawn(move || {
        let renew_ok = svc_bg.task_renew(w1, t_id, att_id, epoch).is_ok();
        let snapshot_ok = client2.call("snapshot", json!({})).is_ok();
        let _ = done_tx.send((renew_ok, snapshot_ok));
    });
    let first_done = done_rx.recv_timeout(Duration::from_secs(2));
    let completed_before_release = first_done.is_ok();
    let _ = release_tx.send(());
    let hash_res = hash_thread.join().unwrap();
    ops_thread.join().unwrap();
    let (renew_ok, snapshot_ok) = match first_done {
        Ok(v) => v,
        Err(_) => done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("renew/snapshot did not finish after hash release"),
    };
    mgr.set_test_sync_hook(None);
    assert!(hash_res.is_ok(), "inspect must complete after hook release");
    assert!(renew_ok, "task_renew must succeed while hashing");
    assert!(
        snapshot_ok,
        "snapshot on second connection must succeed while hashing"
    );
    assert!(
        completed_before_release,
        "lease renewal and second-connection snapshot waited for hashing"
    );

    server.shutdown();
    let _ = mgr.shutdown_bounded(Duration::from_secs(2));
    let _ = svc.shutdown_bounded(Duration::from_secs(2));
}

#[test]
fn p201d_a_r2_2_streaming_sha256_known_vectors_block_and_buffer_boundaries() {
    use batonloom::ipc::crypto::{STREAM_HASH_BUFFER_BYTES, sha256_file_hex_cancellable};

    let dir = TempDir::new("r2-sha-vectors");
    let cases: &[(usize, &str)] = &[
        (
            0,
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        ),
        (
            3,
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
        ),
        (
            55,
            "d643d8ca488d0db0668617a149d6fd5485e54f53726f9711b95c464ed252e43e",
        ),
        (
            56,
            "c1c8aa7589f4b1f5f6c31798938334105600796f00c7a250eed9d21697307010",
        ),
        (
            57,
            "db97915793582f05fbfbe0353807f15da4bb269b75e5514db0f951a617fdb483",
        ),
        (
            63,
            "29aedc46471a4185c66f4dc4de21bb2ff1d7cc079e55acecd048df754c248ab6",
        ),
        (
            64,
            "4eb13c2833fb1abb469f21b7e81763071474c2c2d0b8219c316c4c0af0ea587f",
        ),
        (
            65,
            "4fc7aade0732624e8380f1c9c37d6a277269e9beab232b1b33108f5f5446fb04",
        ),
        (
            127,
            "eacbfdbc9440ae0e4aaba1920e19f0be8dc8815a84e1d72243299039606fab19",
        ),
        (
            128,
            "bb5eb7b4ddfd6804dea38ff8d0fc7493d15cf875651edc3ef55c3350dc5b7d3c",
        ),
        (
            129,
            "4674808a6a74bd9e988e1241082b9212704590bbfdd3c1e24a7339cfb80ac8dd",
        ),
        (
            STREAM_HASH_BUFFER_BYTES - 1,
            "bc1662257f516b674642bb9f7be22b434d239b729daca452db6cb9187c3d196f",
        ),
        (
            STREAM_HASH_BUFFER_BYTES,
            "965da370a0a93761efa732b1bc252c02be96d9c54e21cfaab48dd22b8400b41d",
        ),
        (
            STREAM_HASH_BUFFER_BYTES + 1,
            "67ba40100e66426bd3348e27863dff295255149b84e5c4e648919d26eabb6c8b",
        ),
    ];
    for &(len, expected) in cases {
        let path = dir.path().join(format!("case-{len}"));
        let data: Vec<u8> = if len == 3 {
            b"abc".to_vec()
        } else {
            (0..len).map(|i| ((i * 37 + 11) % 251) as u8).collect()
        };
        fs::write(&path, data).unwrap();
        let got = sha256_file_hex_cancellable(&path, None, None).unwrap();
        assert_eq!(got, expected, "streaming SHA-256 mismatch at len {len}");
    }
}

#[test]
fn p201d_a_r2_3_revoke_during_hashing_is_rechecked_and_never_spawns() {
    let dir = TempDir::new("r2-revoke-hash");
    let state_dir = dir.path().join("state");
    let work_dir = dir.path().join("work");
    fs::create_dir_all(&state_dir).unwrap();
    fs::create_dir_all(&work_dir).unwrap();
    let fake_exe = copy_fake_agy(dir.path(), "agy");
    let (svc, mgr, grant, sess) = setup_agy_managed_session(&state_dir, &work_dir, &fake_exe);

    let (point_rx, release_tx) = arm_blocking_hash_hook(&mgr);
    let (turn, _) = mgr
        .send_message(sess.session_id.clone(), "r2-revoke".into(), "hello".into())
        .unwrap();
    wait_hook_point(&point_rx, "hash_chunk", Duration::from_secs(2));

    assert!(
        mgr.revoke_trust(&grant.grant_id).unwrap(),
        "revocation must complete in the DB thread while hashing is suspended outside it"
    );
    let _ = release_tx.send(());
    let done = wait_for_turn_terminal(&mgr, &sess.session_id, &turn.turn_id);
    assert_eq!(done["state"], "failed");
    assert_eq!(
        mgr.spawn_count(),
        0,
        "revoked trust must produce zero spawns"
    );
    let err = done["error_json"].as_str().unwrap_or("");
    assert!(
        err.contains("trust grant has been revoked"),
        "final trust re-check must report revocation: {err}"
    );

    mgr.set_test_sync_hook(None);
    let _ = mgr.shutdown_bounded(Duration::from_secs(2));
    let _ = svc.shutdown_bounded(Duration::from_secs(2));
}

#[test]
fn p201d_a_r2_4_cancel_during_hashing_interrupts_hash_and_never_spawns() {
    let dir = TempDir::new("r2-cancel-hash");
    let state_dir = dir.path().join("state");
    let work_dir = dir.path().join("work");
    fs::create_dir_all(&state_dir).unwrap();
    fs::create_dir_all(&work_dir).unwrap();
    let fake_exe = copy_fake_agy(dir.path(), "agy");
    let (svc, mgr, _grant, sess) = setup_agy_managed_session(&state_dir, &work_dir, &fake_exe);

    let (point_rx, release_tx) = arm_blocking_hash_hook(&mgr);
    let (turn, _) = mgr
        .send_message(sess.session_id.clone(), "r2-cancel".into(), "hello".into())
        .unwrap();
    wait_hook_point(&point_rx, "hash_chunk", Duration::from_secs(2));

    let mgr_cancel = mgr.clone();
    let sid_cancel = sess.session_id.clone();
    let tid_cancel = turn.turn_id.clone();
    let cancel_thread = thread::spawn(move || {
        mgr_cancel.cancel_turn(&sid_cancel, &tid_cancel, Duration::from_secs(5))
    });
    wait_hook_point(&point_rx, "cancel_turn_flag_set", Duration::from_secs(2));
    let _ = release_tx.send(());
    wait_hook_point(&point_rx, "hash_interrupted", Duration::from_secs(2));
    let cancel_result = cancel_thread.join().unwrap().unwrap();
    assert_eq!(cancel_result["cancelled"], true);

    let done = wait_for_turn_terminal(&mgr, &sess.session_id, &turn.turn_id);
    assert_eq!(done["state"], "cancelled");
    assert_eq!(
        mgr.spawn_count(),
        0,
        "cancel during hashing must produce zero spawns"
    );

    mgr.set_test_sync_hook(None);
    let _ = mgr.shutdown_bounded(Duration::from_secs(2));
    let _ = svc.shutdown_bounded(Duration::from_secs(2));
}

#[test]
fn p201d_a_r2_5_stop_during_hashing_interrupts_hash_and_never_spawns() {
    let dir = TempDir::new("r2-stop-hash");
    let state_dir = dir.path().join("state");
    let work_dir = dir.path().join("work");
    fs::create_dir_all(&state_dir).unwrap();
    fs::create_dir_all(&work_dir).unwrap();
    let fake_exe = copy_fake_agy(dir.path(), "agy");
    let (svc, mgr, _grant, sess) = setup_agy_managed_session(&state_dir, &work_dir, &fake_exe);

    let (point_rx, release_tx) = arm_blocking_hash_hook(&mgr);
    let (turn, _) = mgr
        .send_message(sess.session_id.clone(), "r2-stop".into(), "hello".into())
        .unwrap();
    wait_hook_point(&point_rx, "hash_chunk", Duration::from_secs(2));

    let mgr_stop = mgr.clone();
    let sid_stop = sess.session_id.clone();
    let stop_thread =
        thread::spawn(move || mgr_stop.stop_session(&sid_stop, Duration::from_secs(5)));
    wait_hook_point(
        &point_rx,
        "stop_session_cancel_flag_set",
        Duration::from_secs(2),
    );
    let _ = release_tx.send(());
    wait_hook_point(&point_rx, "hash_interrupted", Duration::from_secs(2));
    let stop_result = stop_thread.join().unwrap().unwrap();
    assert_eq!(stop_result["stopped"], true);

    let done = wait_for_turn_terminal(&mgr, &sess.session_id, &turn.turn_id);
    assert_eq!(done["state"], "cancelled");
    assert_eq!(
        mgr.spawn_count(),
        0,
        "stop during hashing must produce zero spawns"
    );

    mgr.set_test_sync_hook(None);
    let _ = mgr.shutdown_bounded(Duration::from_secs(2));
    let _ = svc.shutdown_bounded(Duration::from_secs(2));
}

#[test]
fn p201d_a_r2_6_exe_substitution_between_grant_and_turn_still_blocks_launch() {
    let dir = TempDir::new("r2-substitution");
    let state_dir = dir.path().join("state");
    let work_dir = dir.path().join("work");
    fs::create_dir_all(&state_dir).unwrap();
    fs::create_dir_all(&work_dir).unwrap();
    let fake_exe = copy_fake_agy(dir.path(), "agy");
    let (svc, mgr, _grant, sess) = setup_agy_managed_session(&state_dir, &work_dir, &fake_exe);

    let mut bytes = fs::read(&fake_exe).unwrap();
    bytes.push(0x55);
    fs::write(&fake_exe, bytes).unwrap();

    let (turn, _) = mgr
        .send_message(
            sess.session_id.clone(),
            "r2-substitute".into(),
            "hello".into(),
        )
        .unwrap();
    let done = wait_for_turn_terminal(&mgr, &sess.session_id, &turn.turn_id);
    assert_eq!(done["state"], "failed");
    assert_eq!(
        mgr.spawn_count(),
        0,
        "substituted executable must never spawn"
    );
    let err = done["error_json"].as_str().unwrap_or("");
    assert!(
        err.contains("SHA-256 changed") && err.contains("updated"),
        "substitution error must require new operator confirmation: {err}"
    );

    let _ = mgr.shutdown_bounded(Duration::from_secs(2));
    let _ = svc.shutdown_bounded(Duration::from_secs(2));
}

#[test]
fn p201d_a_r2_7_large_sparse_exe_operator_calls_fit_debug_client_timeout() {
    const AGY_SIZE: u64 = 335_365_632;

    let dir = TempDir::new("r2-large-sparse");
    let state_dir = dir.path().join("state");
    let work_dir = dir.path().join("work");
    fs::create_dir_all(&state_dir).unwrap();
    fs::create_dir_all(&work_dir).unwrap();
    let big_exe = dir.path().join(if cfg!(windows) {
        "agy-large.exe"
    } else {
        "agy-large"
    });
    let f = fs::File::create(&big_exe).unwrap();
    f.set_len(AGY_SIZE).unwrap();
    drop(f);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&big_exe, fs::Permissions::from_mode(0o755));
    }
    assert_eq!(fs::metadata(&big_exe).unwrap().len(), AGY_SIZE);

    let (svc, mgr) = open_manager(&state_dir);
    let mut server = start_operator_ipc(&state_dir, &svc, &mgr);
    let mut client = OperatorClient::connect(&state_dir).expect("connect operator client");

    let start = Instant::now();
    let insp = client
        .call(
            "inspect_trust_target",
            json!({
                "adapter_id": ANTIGRAVITY_ADAPTER_ID,
                "executable_path": big_exe.to_string_lossy().into_owned(),
                "working_dir": work_dir.to_string_lossy().into_owned(),
                "permission_scope": "read_only",
            }),
        )
        .expect("inspect large sparse executable");
    let inspect_elapsed = start.elapsed();
    assert!(
        inspect_elapsed < Duration::from_secs(10),
        "inspect exceeded client limit: {inspect_elapsed:?}"
    );

    let start = Instant::now();
    let grant = client
        .call(
            "grant_trust",
            json!({
                "adapter_id": ANTIGRAVITY_ADAPTER_ID,
                "manifest_digest": insp["manifest_digest"].as_str().unwrap(),
                "executable_path": big_exe.to_string_lossy().into_owned(),
                "working_dir": work_dir.to_string_lossy().into_owned(),
                "permission_scope": "read_only",
            }),
        )
        .expect("grant large sparse executable");
    let grant_elapsed = start.elapsed();
    assert!(
        grant_elapsed < Duration::from_secs(10),
        "grant exceeded client limit: {grant_elapsed:?}"
    );
    assert_eq!(
        grant["executable_sha256"].as_str().unwrap(),
        insp["executable_sha256"].as_str().unwrap()
    );

    let prof = client
        .call(
            "create_profile",
            json!({
                "adapter_id": ANTIGRAVITY_ADAPTER_ID,
                "profile_id": "agy-large",
                "label": "Agy Large",
                "options": { "approvals": "cli-rules" },
            }),
        )
        .expect("create profile");

    let start = Instant::now();
    client
        .call(
            "create_session",
            json!({
                "project_id": "proj-large",
                "label": "Large exe session",
                "adapter_id": ANTIGRAVITY_ADAPTER_ID,
                "profile_id": prof["profile_id"].as_str().unwrap(),
                "profile_version": prof["version"].as_u64().unwrap(),
                "trust_grant_id": grant["grant_id"].as_str().unwrap(),
                "working_dir": work_dir.to_string_lossy().into_owned(),
                "permission_scope": "read_only",
            }),
        )
        .expect("create session for large sparse executable");
    let create_elapsed = start.elapsed();
    assert!(
        create_elapsed < Duration::from_secs(10),
        "create_session exceeded client limit: {create_elapsed:?}"
    );

    server.shutdown();
    let _ = mgr.shutdown_bounded(Duration::from_secs(2));
    let _ = svc.shutdown_bounded(Duration::from_secs(2));
}
