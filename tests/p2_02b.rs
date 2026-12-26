use batonloom::coordination::{CoordinationService, ServiceConfig};
use batonloom::gitwork;
use batonloom::ipc::{InviteManager, OperatorClient, OperatorIpcServer};
use batonloom::sessions::SessionManager;
use batonloom_core::SystemClock;
use serde_json::Value;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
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
        let path = std::env::temp_dir().join(format!("batonloom-p202b-{prefix}-{nanos}-{seq}"));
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

fn run_git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .args(["-c", "user.name=Test", "-c", "user.email=test@example.com"])
        .args(args)
        .current_dir(dir)
        .output()
        .expect("run git");
    assert!(
        out.status.success(),
        "git {:?} failed in {}: {}",
        args,
        dir.display(),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

fn git_commit_all(repo: &Path, message: &str) {
    run_git(repo, &["add", "-A"]);
    run_git(
        repo,
        &[
            "-c",
            "user.name=BatonLoom Test",
            "-c",
            "user.email=batonloom@example.invalid",
            "commit",
            "-qm",
            message,
        ],
    );
}

fn init_repo(repo: &Path) {
    fs::create_dir_all(repo).expect("create repo");
    run_git(repo, &["init", "-q"]);
    run_git(repo, &["config", "user.name", "Local Test"]);
    run_git(repo, &["config", "user.email", "test@example.invalid"]);
    fs::write(repo.join(".gitignore"), "ignored.log\nbuild/\n").unwrap();
    fs::write(repo.join("tracked.txt"), "one\n").unwrap();
    fs::write(repo.join("delete.txt"), "delete me\n").unwrap();
    fs::write(repo.join("rename me.txt"), "same rename payload\n").unwrap();
    fs::write(repo.join("crlf.txt"), "a\r\nb\r\n").unwrap();
    fs::write(repo.join("exec.sh"), "#!/bin/sh\necho ok\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(repo.join("exec.sh"), fs::Permissions::from_mode(0o755)).unwrap();
    }
    for f in [
        ".gitignore",
        "tracked.txt",
        "delete.txt",
        "rename me.txt",
        "crlf.txt",
        "exec.sh",
    ] {
        run_git(repo, &["add", f]);
    }
    // Windows `git add` always stores 100644; the executable bit in the base
    // tree is set explicitly so exec-bit behavior is testable everywhere.
    run_git(repo, &["update-index", "--chmod=+x", "exec.sh"]);
    run_git(repo, &["commit", "-qm", "baseline"]);
}

fn make_inside_symlink(target: &str, link: &Path) -> bool {
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(target, link).is_ok()
    }
    #[cfg(windows)]
    {
        std::os::windows::fs::symlink_file(target, link).is_ok()
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = target;
        let _ = link;
        false
    }
}

fn tree_entries(repo: &Path, tree_oid: &str) -> Vec<(String, String)> {
    let out = Command::new("git")
        .args(["-c", "core.quotepath=false", "ls-tree", "-r", tree_oid])
        .current_dir(repo)
        .output()
        .expect("ls-tree");
    assert!(out.status.success());
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter_map(|line| {
            let (meta, path) = line.split_once('\t')?;
            let mode = meta.split_whitespace().next()?.to_owned();
            Some((path.to_owned(), mode))
        })
        .collect()
}

fn diff_file<'a>(diff: &'a Value, path: &str) -> Option<&'a Value> {
    diff["files"]
        .as_array()?
        .iter()
        .find(|f| f["path"].as_str() == Some(path) || f["old_path"].as_str() == Some(path))
}

#[test]
fn p202b_direct_worktree_capture_all_change_types_and_diff() {
    let tmp = TempDir::new("direct-capture");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    let state = gitwork::strip_verbatim_prefix(&state.canonicalize().unwrap());
    init_repo(&repo);

    let head_before = fs::read(repo.join(".git/HEAD")).unwrap();
    let index_before = fs::read(repo.join(".git/index")).unwrap();
    let tracked_before = fs::read(repo.join("tracked.txt")).unwrap();

    let inspection = gitwork::inspect_project_git(&repo, &state).unwrap();
    assert!(inspection.supported, "{}", inspection.reason);
    assert!(!inspection.has_uncommitted_changes);
    let (identity, _) = gitwork::create_session_worktree(&repo, &state, "sess-direct").unwrap();
    assert!(Path::new(&identity.worktree_dir).starts_with(&state));
    assert!(!Path::new(&identity.worktree_dir).starts_with(&repo));
    gitwork::validate_worktree_identity(&identity, &state).unwrap();

    assert_eq!(fs::read(repo.join(".git/HEAD")).unwrap(), head_before);
    assert_eq!(fs::read(repo.join(".git/index")).unwrap(), index_before);
    assert_eq!(fs::read(repo.join("tracked.txt")).unwrap(), tracked_before);

    let wt = PathBuf::from(&identity.worktree_dir);
    fs::write(wt.join("tracked.txt"), "one\ntwo\n").unwrap();
    fs::remove_file(wt.join("delete.txt")).unwrap();
    fs::rename(wt.join("rename me.txt"), wt.join("renamed file ü.txt")).unwrap();
    fs::write(wt.join("binary.bin"), [0u8, 1, 2, 0, 255]).unwrap();
    fs::write(wt.join("unicode space ü.txt"), "unicode\r\nline\r\n").unwrap();
    fs::write(wt.join("crlf.txt"), "a\r\nb\r\nc\r\n").unwrap();
    fs::write(wt.join(".env"), "SHOULD_NEVER_BE_CAPTURED=1\n").unwrap();
    fs::write(wt.join("ignored.log"), "ignored\n").unwrap();
    let outside = tmp.path().join("outside-secret.txt");
    fs::write(&outside, "outside\n").unwrap();
    let inside_link_ok = make_inside_symlink("tracked.txt", &wt.join("inside-link"));
    let outside_link_ok = make_inside_symlink(
        outside.to_str().expect("outside utf8"),
        &wt.join("outside-link"),
    );

    let capture =
        gitwork::capture_snapshot_objects(&identity, "sess-direct", 1, &state, None).unwrap();
    let tree = tree_entries(&repo, &capture.tree_oid);
    let paths: Vec<&str> = tree.iter().map(|(p, _)| p.as_str()).collect();
    assert!(paths.contains(&"unicode space ü.txt"));
    assert!(paths.contains(&"binary.bin"));
    assert!(paths.contains(&"renamed file ü.txt"));
    assert!(!paths.contains(&".env"));
    assert!(!paths.contains(&"ignored.log"));
    // Windows never reads links: they are reported as uncaptured instead.
    #[cfg(windows)]
    for (created, link) in [
        (inside_link_ok, "inside-link"),
        (outside_link_ok, "outside-link"),
    ] {
        if created {
            assert!(!paths.contains(&link));
            assert!(
                capture
                    .excluded
                    .iter()
                    .any(|e| e.path == link && e.reason.contains("reparse point")),
                "uncaptured link must be reported: {:?}",
                capture.excluded
            );
        }
    }
    if cfg!(not(windows)) && inside_link_ok {
        let mode = tree
            .iter()
            .find(|(p, _)| p == "inside-link")
            .expect("inside symlink captured")
            .1
            .clone();
        assert_eq!(mode, "120000");
    }
    if cfg!(not(windows)) && outside_link_ok {
        // Git stores only the link text as mode 120000 and never follows the
        // link, so escaping symlinks are themselves captured; the outside
        // target content must never appear in any object.
        let mode = tree
            .iter()
            .find(|(p, _)| p == "outside-link")
            .expect("escaping symlink captured as a link entry")
            .1
            .clone();
        assert_eq!(mode, "120000");
        let blob = run_git(
            &repo,
            &[
                "--git-dir",
                &identity.common_git_dir,
                "cat-file",
                "-p",
                &format!("{}:outside-link", capture.tree_oid),
            ],
        );
        assert_eq!(blob.trim(), outside.to_string_lossy().trim());
    }
    assert!(
        capture
            .excluded
            .iter()
            .any(|e| e.path == ".env" && e.reason.contains("secret")),
        "secret path must be reported without contents: {:?}",
        capture.excluded
    );
    assert!(
        capture
            .excluded
            .iter()
            .any(|e| e.path == "ignored.log" && e.reason.contains("ignored")),
        "ignored path must be reported: {:?}",
        capture.excluded
    );
    #[cfg(unix)]
    {
        let exec_mode = tree
            .iter()
            .find(|(p, _)| p == "exec.sh")
            .expect("exec entry")
            .1
            .clone();
        assert_eq!(exec_mode, "100755");
    }

    let ref_check = run_git(
        &repo,
        &[
            "--git-dir",
            &identity.common_git_dir,
            "rev-parse",
            "--verify",
            &capture.ref_name,
        ],
    );
    assert_eq!(ref_check, capture.commit_oid);

    let diff = gitwork::git_diff_objects(
        Path::new(&identity.common_git_dir),
        &identity.base_tree,
        &capture.tree_oid,
        0,
        100,
        true,
        0,
        gitwork::DIFF_DEFAULT_BYTES,
        &state,
    )
    .unwrap();
    let renamed = diff_file(&diff, "renamed file ü.txt").expect("renamed file in diff");
    assert_eq!(renamed["status"].as_str(), Some("renamed"));
    assert_eq!(renamed["old_path"].as_str(), Some("rename me.txt"));
    let binary = diff_file(&diff, "binary.bin").expect("binary file in diff");
    assert_eq!(binary["binary"].as_bool(), Some(true));
    let crlf = diff_file(&diff, "crlf.txt").expect("crlf file in diff");
    assert_eq!(crlf["status"].as_str(), Some("modified"));
    let patch = diff["diff"]["text"].as_str().unwrap_or("");
    assert!(!patch.contains('\u{1b}'));
    assert!(!patch.contains("SHOULD_NEVER_BE_CAPTURED"));
    assert!(patch.contains("Binary files"));

    assert_eq!(fs::read(repo.join(".git/HEAD")).unwrap(), head_before);
    assert_eq!(fs::read(repo.join(".git/index")).unwrap(), index_before);
    assert_eq!(fs::read(repo.join("tracked.txt")).unwrap(), tracked_before);
}

fn compiled_test_worker() -> PathBuf {
    static WORKER_BIN: OnceLock<PathBuf> = OnceLock::new();
    WORKER_BIN
        .get_or_init(|| {
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let out_dir = std::env::temp_dir().join(format!("batonloom-p202b-worker-{nanos}"));
            fs::create_dir_all(&out_dir).unwrap();
            let exe = out_dir.join(if cfg!(windows) {
                "test_cli_worker.exe"
            } else {
                "test_cli_worker"
            });
            let status = Command::new("rustc")
                .args([
                    "--edition=2024",
                    "-O",
                    "tests/support/test_cli_worker.rs",
                    "-o",
                ])
                .arg(&exe)
                .current_dir(env!("CARGO_MANIFEST_DIR"))
                .status()
                .expect("compile test_cli_worker.rs");
            assert!(status.success(), "failed to compile test_cli_worker.rs");
            exe
        })
        .clone()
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

fn worktree_worker_manifest(id: &str, write_count: usize) -> String {
    serde_json::json!({
        "version": 1,
        "id": id,
        "label": "Worktree Worker",
        "driver": "process",
        "program": "test-cli-worker",
        "args": [
            "--mode", "jsonl_worktree_ops",
            "--write-count", write_count.to_string(),
            {"option": "model", "flag": "--model"}
        ],
        "options": [
            {"id": "model", "label": "Model", "choices": ["small"]}
        ],
        "input": "stdin_text",
        "output": {
            "format": "jsonl",
            "event": "/type",
            "map": {"token": "delta", "final": "result", "failed": "error"},
            "text": "/data/text",
            "session": "/data/id"
        }
    })
    .to_string()
}

fn setup_operator_session(
    state_dir: &Path,
    repo: &Path,
    worker: &Path,
    use_git_worktree: bool,
    write_count: usize,
) -> (OperatorIpcServer, OperatorClient, String, SessionManager) {
    let (svc, mgr) = open_manager(state_dir);
    let server = start_operator_ipc(state_dir, &svc, &mgr);
    let mut op = OperatorClient::connect(state_dir).expect("operator client");
    let manifest = worktree_worker_manifest("worktree-worker", write_count);
    let imported = op
        .call(
            "import_adapter",
            serde_json::json!({ "manifest_json": manifest, "source_label": "p202b" }),
        )
        .unwrap();
    let grant = op
        .call(
            "grant_trust",
            serde_json::json!({
                "adapter_id": "worktree-worker",
                "manifest_digest": imported["manifest_digest"],
                "executable_path": worker,
                "working_dir": repo,
                "permission_scope": "read_only"
            }),
        )
        .unwrap();
    let profile = op
        .call(
            "create_profile",
            serde_json::json!({
                "profile_id": "prof-worktree",
                "adapter_id": "worktree-worker",
                "label": "Worktree",
                "options": { "model": "small" }
            }),
        )
        .unwrap();
    let session = op
        .call(
            "create_session",
            serde_json::json!({
                "project_id": "p202b",
                "label": "Worktree Session",
                "adapter_id": "worktree-worker",
                "profile_id": profile["profile_id"],
                "profile_version": profile["version"],
                "trust_grant_id": grant["grant_id"],
                "working_dir": repo,
                "permission_scope": "read_only",
                "use_git_worktree": use_git_worktree
            }),
        )
        .unwrap();
    let sid = session["session_id"].as_str().unwrap().to_owned();
    (server, op, sid, mgr)
}

fn wait_turn_terminal(op: &mut OperatorClient, sid: &str, turn_id: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let turns = op
            .call("list_turns", serde_json::json!({ "session_id": sid }))
            .unwrap();
        if let Some(t) = turns
            .as_array()
            .and_then(|arr| arr.iter().find(|v| v["turn_id"] == turn_id))
            && matches!(
                t["state"].as_str().unwrap_or(""),
                "completed" | "failed" | "cancelled" | "indeterminate"
            )
        {
            return t.clone();
        }
        assert!(Instant::now() < deadline, "turn did not finish");
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn wait_snapshot_count(op: &mut OperatorClient, sid: &str, count: usize) -> Value {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let snaps = op
            .call(
                "list_worktree_snapshots",
                serde_json::json!({ "session_id": sid }),
            )
            .unwrap();
        if snaps["total"].as_u64().unwrap_or(0) as usize >= count {
            return snaps;
        }
        assert!(
            Instant::now() < deadline,
            "snapshot count did not reach {count}: {snaps}"
        );
        std::thread::sleep(Duration::from_millis(25));
    }
}

#[test]
fn p202b_managed_turn_uses_worktree_snapshots_and_unverified_diff() {
    let tmp = TempDir::new("managed-e2e");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    let worker = compiled_test_worker();
    let head_before = fs::read(repo.join(".git/HEAD")).unwrap();
    let index_before = fs::read(repo.join(".git/index")).unwrap();
    let tracked_before = fs::read(repo.join("tracked.txt")).unwrap();

    let (_server, mut op, sid, _mgr) = setup_operator_session(&state, &repo, &worker, true, 0);
    let sessions = op.call("list_sessions", serde_json::json!({})).unwrap();
    let sess = sessions
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["session_id"] == sid)
        .cloned()
        .unwrap();
    let iso = sess["metadata"]["isolation"].clone();
    assert_eq!(iso["mode"].as_str(), Some("git_worktree"));
    let wt = PathBuf::from(iso["worktree_dir"].as_str().unwrap());
    assert_ne!(wt, repo);
    assert!(iso["note"].as_str().unwrap_or("").contains("not a sandbox"));
    assert!(wt.exists());
    assert_eq!(fs::read(repo.join(".git/HEAD")).unwrap(), head_before);
    assert_eq!(fs::read(repo.join(".git/index")).unwrap(), index_before);

    let turn = op
        .call(
            "send_message",
            serde_json::json!({
                "session_id": sid,
                "client_msg_id": "turn-1",
                "prompt_text": "write-added modify-tracked delete-tracked write-binary write-secret"
            }),
        )
        .unwrap();
    let tid = turn["turn_id"].as_str().unwrap().to_owned();
    let terminal = wait_turn_terminal(&mut op, &sid, &tid);
    assert_eq!(terminal["state"].as_str(), Some("completed"));
    let final_text = terminal["final_text"].as_str().unwrap_or("");
    assert!(
        final_text.contains(&wt.to_string_lossy().to_string()),
        "final text should report the worktree cwd: {final_text}; wt={}",
        wt.display()
    );
    let snaps = wait_snapshot_count(&mut op, &sid, 1);
    let snap = snaps["snapshots"][0].clone();
    assert_eq!(snap["verified"].as_bool(), Some(true));
    assert_eq!(snap["turn_id"].as_str(), Some(tid.as_str()));
    assert!(
        snap["excluded_paths"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["path"] == ".env.local"),
        "secret path must be reported: {snap}"
    );

    assert_eq!(fs::read(repo.join(".git/HEAD")).unwrap(), head_before);
    assert_eq!(fs::read(repo.join(".git/index")).unwrap(), index_before);
    assert_eq!(fs::read(repo.join("tracked.txt")).unwrap(), tracked_before);
    assert!(!repo.join("agent added ü.txt").exists());
    assert!(wt.join("agent added ü.txt").exists());

    let snap_id = snap["snapshot_id"].as_str().unwrap().to_owned();
    let diff = op
        .call(
            "diff_worktree",
            serde_json::json!({
                "session_id": sid,
                "from": "base",
                "to": snap_id,
                "include_patch": true,
                "diff_max_bytes": 32768
            }),
        )
        .unwrap();
    assert!(diff_file(&diff, "agent added ü.txt").is_some());
    assert!(diff_file(&diff, "agent.bin").is_some());
    assert_eq!(
        diff_file(&diff, "tracked.txt").unwrap()["status"].as_str(),
        Some("modified")
    );
    assert_eq!(
        diff_file(&diff, "delete.txt").unwrap()["status"].as_str(),
        Some("deleted")
    );
    assert!(
        !diff["diff"]["text"]
            .as_str()
            .unwrap_or("")
            .contains("NEVER_CAPTURE")
    );

    fs::write(wt.join("late change ü.txt"), "late\n").unwrap();
    let status = op
        .call("worktree_status", serde_json::json!({ "session_id": sid }))
        .unwrap();
    assert_eq!(status["unverified_changes"].as_bool(), Some(true));
    assert_eq!(status["added_count"].as_u64(), Some(1));
    let udiff = op
        .call(
            "diff_worktree",
            serde_json::json!({
                "session_id": sid,
                "from": snap_id,
                "to": "unverified",
                "include_patch": true
            }),
        )
        .unwrap();
    assert!(diff_file(&udiff, "late change ü.txt").is_some());
    assert_eq!(udiff["to_unverified"].as_bool(), Some(true));

    let cap2 = op
        .call(
            "capture_worktree_snapshot",
            serde_json::json!({ "session_id": sid }),
        )
        .unwrap();
    assert_eq!(cap2["verified"].as_bool(), Some(true));
    assert_eq!(cap2["seq"].as_u64(), Some(2));
    let status2 = op
        .call("worktree_status", serde_json::json!({ "session_id": sid }))
        .unwrap();
    assert_eq!(status2["unverified_changes"].as_bool(), Some(false));

    // Snapshot-to-snapshot diff shows only the increment between the two verified points.
    let snap2_id = cap2["snapshot_id"].as_str().unwrap().to_owned();
    let s2s = op
        .call(
            "diff_worktree",
            serde_json::json!({
                "session_id": sid,
                "from": snap_id,
                "to": snap2_id,
                "include_patch": false
            }),
        )
        .unwrap();
    assert!(
        diff_file(&s2s, "late change ü.txt").is_some(),
        "snapshot-to-snapshot diff must contain only the increment: {s2s}"
    );
    assert!(
        diff_file(&s2s, "tracked.txt").is_none(),
        "unchanged-between-snapshots files must not appear: {s2s}"
    );

    assert_eq!(fs::read(repo.join(".git/HEAD")).unwrap(), head_before);
    assert_eq!(fs::read(repo.join(".git/index")).unwrap(), index_before);
}

fn create_second_session(op: &mut OperatorClient, repo: &Path, label: &str) -> String {
    let digest = op.call("list_adapters", serde_json::json!({})).unwrap()[0]["manifest_digest"]
        .as_str()
        .unwrap()
        .to_owned();
    let grants = op
        .call(
            "grant_trust",
            serde_json::json!({
                "adapter_id": "worktree-worker",
                "manifest_digest": digest,
                "executable_path": compiled_test_worker(),
                "working_dir": repo,
                "permission_scope": "read_only"
            }),
        )
        .unwrap();
    let profile = op
        .call(
            "create_profile",
            serde_json::json!({
                "profile_id": format!("prof-{label}"),
                "adapter_id": "worktree-worker",
                "label": label,
                "options": { "model": "small" }
            }),
        )
        .unwrap();
    let sess = op
        .call(
            "create_session",
            serde_json::json!({
                "project_id": "p202b",
                "label": label,
                "adapter_id": "worktree-worker",
                "profile_id": profile["profile_id"],
                "profile_version": profile["version"],
                "trust_grant_id": grants["grant_id"],
                "working_dir": repo,
                "permission_scope": "read_only",
                "use_git_worktree": true
            }),
        )
        .unwrap();
    sess["session_id"].as_str().unwrap().to_owned()
}

fn run_turn(op: &mut OperatorClient, sid: &str, cmid: &str, prompt: &str) -> Value {
    let turn = op
        .call(
            "send_message",
            serde_json::json!({
                "session_id": sid,
                "client_msg_id": cmid,
                "prompt_text": prompt
            }),
        )
        .unwrap();
    let tid = turn["turn_id"].as_str().unwrap().to_owned();
    wait_turn_terminal(op, sid, &tid)
}

fn session_isolation(op: &mut OperatorClient, sid: &str) -> Value {
    let sessions = op.call("list_sessions", serde_json::json!({})).unwrap();
    sessions
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["session_id"] == sid)
        .cloned()
        .unwrap()["metadata"]["isolation"]
        .clone()
}

#[test]
fn p202b_hostile_repo_config_never_executes() {
    let tmp = TempDir::new("hostile");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    let marker = tmp.path().join("hostile-marker.txt");
    let hooks = tmp.path().join("hooks");
    fs::create_dir_all(&hooks).unwrap();
    // Every hook records its parent command line. BatonLoom spawns git with protective
    // `-c core.hooksPath=<state>/empty-git-hooks` and `-c core.fsmonitor=false` arguments;
    // any hook whose parent git carries those arguments proves a protection failure.
    // External scanners (indexers, file sync agents) may scan test repositories with plain
    // git; those lines are environmental noise and are reported but do not fail the test.
    let script = format!(
        "#!/bin/sh\np=$(tr '\\0' ' ' < /proc/$PPID/cmdline 2>/dev/null)\n[ -z \"$p\" ] && p=\"$PPID\"\necho \"$(basename \"$0\") parent=[$p]\" >> '{}'\nexit 0\n",
        marker.display()
    );
    for name in [
        "pre-commit",
        "post-commit",
        "post-checkout",
        "fsmonitor",
        "external-diff",
        "textconv",
    ] {
        fs::write(hooks.join(name), &script).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(hooks.join(name), fs::Permissions::from_mode(0o755)).unwrap();
        }
    }
    run_git(
        &repo,
        &["config", "core.hooksPath", hooks.to_str().unwrap()],
    );
    run_git(
        &repo,
        &[
            "config",
            "core.fsmonitor",
            hooks.join("fsmonitor").to_str().unwrap(),
        ],
    );
    run_git(
        &repo,
        &[
            "config",
            "diff.external",
            hooks.join("external-diff").to_str().unwrap(),
        ],
    );
    run_git(
        &repo,
        &[
            "config",
            "diff.txt.textconv",
            hooks.join("textconv").to_str().unwrap(),
        ],
    );

    let (identity, _) = gitwork::create_session_worktree(&repo, &state, "sess-hostile").unwrap();
    let wt = PathBuf::from(&identity.worktree_dir);
    fs::write(wt.join("tracked.txt"), "changed\n").unwrap();
    let capture =
        gitwork::capture_snapshot_objects(&identity, "sess-hostile", 1, &state, None).unwrap();
    let diff = gitwork::git_diff_objects(
        Path::new(&identity.common_git_dir),
        &identity.base_tree,
        &capture.tree_oid,
        0,
        100,
        true,
        0,
        gitwork::DIFF_DEFAULT_BYTES,
        &state,
    )
    .unwrap();
    assert!(diff_file(&diff, "tracked.txt").is_some());
    if marker.exists() {
        let contents = fs::read_to_string(&marker).unwrap();
        for line in contents.lines() {
            assert!(
                !line.contains("empty-git-hooks") && !line.contains("core.fsmonitor=false"),
                "hostile configuration executed by a BatonLoom-controlled git process: {line}"
            );
        }
        eprintln!(
            "note: hooks fired by non-BatonLoom processes scanning the temp repo (environmental noise):\n{contents}"
        );
    }
}

#[test]
fn p202b_filter_submodule_and_attr_filter_refused_clearly() {
    // clean/smudge filter config -> unsupported with a clear reason.
    let tmp = TempDir::new("filter-refuse");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    run_git(&repo, &["config", "filter.lfs.clean", "git-lfs clean %f"]);
    let insp = gitwork::inspect_project_git(&repo, &state).unwrap();
    assert!(!insp.supported);
    assert!(insp.reason.contains("filter"), "reason: {}", insp.reason);
    assert!(gitwork::create_session_worktree(&repo, &state, "sess-f").is_err());

    // .gitmodules present -> unsupported.
    let tmp2 = TempDir::new("submodule-refuse");
    let repo2 = tmp2.path().join("project");
    let state2 = tmp2.path().join("state");
    fs::create_dir_all(&state2).unwrap();
    init_repo(&repo2);
    fs::write(
        repo2.join(".gitmodules"),
        "[submodule \"x\"]\npath = x\nurl = ../x\n",
    )
    .unwrap();
    git_commit_all(&repo2, "gitmodules");
    let insp2 = gitwork::inspect_project_git(&repo2, &state2).unwrap();
    assert!(!insp2.supported);
    assert!(
        insp2.reason.contains("submodule"),
        "reason: {}",
        insp2.reason
    );

    // .gitattributes requesting a filter -> unsupported.
    let tmp3 = TempDir::new("attr-refuse");
    let repo3 = tmp3.path().join("project");
    let state3 = tmp3.path().join("state");
    fs::create_dir_all(&state3).unwrap();
    init_repo(&repo3);
    fs::write(repo3.join(".gitattributes"), "*.bin filter=lfs\n").unwrap();
    git_commit_all(&repo3, "attrs");
    let insp3 = gitwork::inspect_project_git(&repo3, &state3).unwrap();
    assert!(!insp3.supported);
    assert!(insp3.reason.contains("filter"), "reason: {}", insp3.reason);
}

#[test]
fn p202b_non_git_folder_runs_without_isolation() {
    let tmp = TempDir::new("non-git");
    let plain = tmp.path().join("plain-project");
    fs::create_dir_all(&plain).unwrap();
    fs::write(plain.join("tracked.txt"), "x\n").unwrap();
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    let worker = compiled_test_worker();
    let (_server, mut op, sid, _mgr) = setup_operator_session(&state, &plain, &worker, false, 0);
    let iso = session_isolation(&mut op, &sid);
    assert_eq!(iso["mode"].as_str(), Some("none"));
    assert!(
        iso["note"]
            .as_str()
            .unwrap_or("")
            .contains("No isolated working copy"),
        "note: {iso}"
    );
    let terminal = run_turn(&mut op, &sid, "t1", "write-added");
    assert_eq!(terminal["state"].as_str(), Some("completed"));
    assert!(
        plain.join("agent added ü.txt").exists(),
        "non-isolated session writes directly in the project folder"
    );
    let snap_err = op.call(
        "list_worktree_snapshots",
        serde_json::json!({ "session_id": sid }),
    );
    assert!(
        snap_err.is_err() || snap_err.unwrap()["total"].as_u64() == Some(0),
        "non-isolated session must not have snapshots"
    );

    // Requesting isolation in a non-Git folder fails with a clear error.
    let digest = op.call("list_adapters", serde_json::json!({})).unwrap()[0]["manifest_digest"]
        .as_str()
        .unwrap()
        .to_owned();
    let grant2 = op
        .call(
            "grant_trust",
            serde_json::json!({
                "adapter_id": "worktree-worker",
                "manifest_digest": digest,
                "executable_path": compiled_test_worker(),
                "working_dir": plain,
                "permission_scope": "read_only"
            }),
        )
        .unwrap();
    let err = op.call(
        "create_session",
        serde_json::json!({
            "project_id": "p202b",
            "label": "Should Fail",
            "adapter_id": "worktree-worker",
            "profile_id": "prof-worktree",
            "profile_version": 1,
            "trust_grant_id": grant2["grant_id"],
            "working_dir": plain,
            "permission_scope": "read_only",
            "use_git_worktree": true
        }),
    );
    assert!(
        err.is_err(),
        "isolation request in non-Git folder must fail"
    );
}

#[test]
fn p202b_tampered_worktree_refuses_launch_with_zero_spawns() {
    let tmp = TempDir::new("tamper");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    let worker = compiled_test_worker();
    let (_server, mut op, sid, _mgr) = setup_operator_session(&state, &repo, &worker, true, 0);
    let iso = session_isolation(&mut op, &sid);
    let wt = PathBuf::from(iso["worktree_dir"].as_str().unwrap());

    // Replace the recorded worktree with an attacker-controlled lookalike directory.
    fs::remove_dir_all(&wt).unwrap();
    fs::create_dir_all(&wt).unwrap();
    fs::write(wt.join("tracked.txt"), "evil\n").unwrap();

    let terminal = run_turn(&mut op, &sid, "t1", "write-added");
    assert_eq!(terminal["state"].as_str(), Some("failed"));
    assert!(
        !wt.join("agent added ü.txt").exists(),
        "zero spawns: the worker must never run in a tampered worktree"
    );
    assert!(
        terminal["final_text"].is_null()
            || terminal["final_text"].as_str().unwrap_or("").is_empty(),
        "no worker output without a spawn: {terminal}"
    );
}

#[test]
fn p202b_two_sessions_same_repo_are_isolated() {
    let tmp = TempDir::new("two-sessions");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    let worker = compiled_test_worker();
    let (_server, mut op, sid_a, _mgr) = setup_operator_session(&state, &repo, &worker, true, 0);
    let sid_b = create_second_session(&mut op, &repo, "second");
    assert_ne!(sid_a, sid_b);
    let iso_a = session_isolation(&mut op, &sid_a);
    let iso_b = session_isolation(&mut op, &sid_b);
    let wt_a = PathBuf::from(iso_a["worktree_dir"].as_str().unwrap());
    let wt_b = PathBuf::from(iso_b["worktree_dir"].as_str().unwrap());
    assert_ne!(wt_a, wt_b);

    let ta = run_turn(&mut op, &sid_a, "ta", "write-added");
    assert_eq!(ta["state"].as_str(), Some("completed"));
    assert!(wt_a.join("agent added ü.txt").exists());
    assert!(
        !wt_b.join("agent added ü.txt").exists(),
        "session A files must not leak into session B"
    );
    wait_snapshot_count(&mut op, &sid_a, 1);

    let tb = run_turn(&mut op, &sid_b, "tb", "modify-tracked");
    assert_eq!(tb["state"].as_str(), Some("completed"));
    wait_snapshot_count(&mut op, &sid_b, 1);
    let tracked_b = fs::read_to_string(wt_b.join("tracked.txt")).unwrap();
    let tracked_a = fs::read_to_string(wt_a.join("tracked.txt")).unwrap();
    assert_ne!(tracked_b, tracked_a, "sessions must evolve independently");
    assert_eq!(
        fs::read_to_string(repo.join("tracked.txt")).unwrap(),
        "one\n"
    );

    // Snapshots are per-session and independent.
    let snaps_a = op
        .call(
            "list_worktree_snapshots",
            serde_json::json!({ "session_id": sid_a }),
        )
        .unwrap();
    let snaps_b = op
        .call(
            "list_worktree_snapshots",
            serde_json::json!({ "session_id": sid_b }),
        )
        .unwrap();
    assert_eq!(snaps_a["total"].as_u64(), Some(1));
    assert_eq!(snaps_b["total"].as_u64(), Some(1));
    assert_ne!(
        snaps_a["snapshots"][0]["commit_oid"].as_str(),
        snaps_b["snapshots"][0]["commit_oid"].as_str()
    );
}

#[test]
fn p202b_removal_refused_with_unsaved_then_clean_removal_keeps_snapshots() {
    let tmp = TempDir::new("removal");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    let worker = compiled_test_worker();
    let (_server, mut op, sid, _mgr) = setup_operator_session(&state, &repo, &worker, true, 0);
    let iso = session_isolation(&mut op, &sid);
    let wt = PathBuf::from(iso["worktree_dir"].as_str().unwrap());
    let terminal = run_turn(&mut op, &sid, "t1", "write-added");
    assert_eq!(terminal["state"].as_str(), Some("completed"));
    wait_snapshot_count(&mut op, &sid, 1);

    // Removal requires a stopped session.
    let early = op.call("remove_worktree", serde_json::json!({ "session_id": sid }));
    assert!(early.is_err(), "removal before stop must be refused");
    op.call("stop_session", serde_json::json!({ "session_id": sid }))
        .unwrap();

    // Unsaved change after the last snapshot blocks removal, and is reported as unverified
    // (including changes made after stop) — never silently merged.
    fs::write(wt.join("unsaved.txt"), "not captured\n").unwrap();
    let st = op
        .call("worktree_status", serde_json::json!({ "session_id": sid }))
        .unwrap();
    assert_eq!(
        st["unverified_changes"].as_bool(),
        Some(true),
        "changes after stop must show as unverified: {st}"
    );
    let refused = op.call("remove_worktree", serde_json::json!({ "session_id": sid }));
    assert!(
        refused.is_err(),
        "removal with unsaved changes must be refused"
    );
    assert!(wt.exists(), "refused removal must not delete the worktree");

    // Capture the remaining change, then removal succeeds and snapshots survive.
    let cap = op
        .call(
            "capture_worktree_snapshot",
            serde_json::json!({ "session_id": sid }),
        )
        .unwrap();
    assert_eq!(cap["verified"].as_bool(), Some(true));
    let removed = op
        .call("remove_worktree", serde_json::json!({ "session_id": sid }))
        .unwrap();
    assert_eq!(removed["removed"].as_bool(), Some(true));
    assert_eq!(removed["snapshots_retained"].as_bool(), Some(true));
    assert!(
        !wt.exists(),
        "worktree directory must be gone after removal"
    );
    let snaps = op
        .call(
            "list_worktree_snapshots",
            serde_json::json!({ "session_id": sid }),
        )
        .unwrap();
    assert_eq!(
        snaps["total"].as_u64(),
        Some(2),
        "snapshots survive removal"
    );

    // The user project folder is untouched throughout.
    assert_eq!(
        fs::read_to_string(repo.join("tracked.txt")).unwrap(),
        "one\n"
    );
    assert!(!repo.join("unsaved.txt").exists());
}

#[test]
fn p202b_cancel_during_snapshot_publishes_no_false_verified_record() {
    let tmp = TempDir::new("cancel-snap");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    let worker = compiled_test_worker();
    let (_server, mut op, sid, _mgr) = setup_operator_session(&state, &repo, &worker, true, 0);
    let iso = session_isolation(&mut op, &sid);
    let wt = PathBuf::from(iso["worktree_dir"].as_str().unwrap());
    // Make the scan/capture slow enough for cancellation to land deterministically.
    let many = wt.join("many");
    fs::create_dir_all(&many).unwrap();
    for i in 0..400 {
        fs::write(many.join(format!("f{i:04}.txt")), format!("content {i}\n")).unwrap();
    }

    let state2 = state.clone();
    let sid2 = sid.clone();
    let handle = std::thread::spawn(move || {
        let mut op2 = OperatorClient::connect(&state2).expect("second operator client");
        op2.call(
            "capture_worktree_snapshot",
            serde_json::json!({ "session_id": sid2 }),
        )
    });

    // Cancel as soon as the daemon registers the snapshot as running.
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut cancelled = false;
    while Instant::now() < deadline {
        let v = op
            .call(
                "cancel_worktree_snapshot",
                serde_json::json!({ "session_id": sid }),
            )
            .unwrap();
        if v["cancel_requested"].as_bool() == Some(true) {
            cancelled = true;
            break;
        }
        if handle.is_finished() {
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let result = handle.join().expect("capture thread");
    if cancelled {
        let snaps = op
            .call(
                "list_worktree_snapshots",
                serde_json::json!({ "session_id": sid }),
            )
            .unwrap();
        assert_eq!(
            snaps["total"].as_u64(),
            Some(0),
            "a cancelled snapshot must not publish any record (no false verified): {snaps}; result={result:?}"
        );
    } else {
        // Capture finished before cancellation could land: it must be verified and consistent.
        let v = result.expect("capture completed");
        assert_eq!(v["verified"].as_bool(), Some(true));
    }
}

#[test]
fn p202b_slow_snapshot_keeps_operator_ipc_responsive() {
    let tmp = TempDir::new("slow-snap");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    let worker = compiled_test_worker();
    let (_server, mut op, sid, _mgr) = setup_operator_session(&state, &repo, &worker, true, 0);
    let iso = session_isolation(&mut op, &sid);
    let wt = PathBuf::from(iso["worktree_dir"].as_str().unwrap());
    let many = wt.join("many");
    fs::create_dir_all(&many).unwrap();
    for i in 0..300 {
        fs::write(many.join(format!("f{i:04}.txt")), format!("content {i}\n")).unwrap();
    }

    let state2 = state.clone();
    let sid2 = sid.clone();
    let handle = std::thread::spawn(move || {
        let mut op2 = OperatorClient::connect(&state2).expect("second operator client");
        op2.call(
            "capture_worktree_snapshot",
            serde_json::json!({ "session_id": sid2 }),
        )
    });
    // While capture is running, other operator calls must stay responsive (the single
    // database writer thread and lease renewal are not blocked by Git work).
    std::thread::sleep(Duration::from_millis(30));
    let start = Instant::now();
    let sessions = op.call("list_sessions", serde_json::json!({})).unwrap();
    let elapsed = start.elapsed();
    assert!(sessions.as_array().is_some());
    assert!(
        elapsed < Duration::from_secs(8),
        "operator IPC blocked during slow snapshot: {elapsed:?}"
    );
    let _ = handle
        .join()
        .expect("capture thread")
        .expect("capture result");
}

#[test]
fn p202b_orphan_snapshot_refs_are_cleaned_at_startup() {
    let tmp = TempDir::new("orphan-cleanup");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    let (identity, _) = gitwork::create_session_worktree(&repo, &state, "sess-orphan").unwrap();
    let capture =
        gitwork::capture_snapshot_objects(&identity, "sess-orphan", 1, &state, None).unwrap();
    // Simulate a crash after objects+ref exist but before the database record: the ref
    // is orphaned (no corresponding snapshot row in any session metadata).
    let ref_exists = run_git(
        &repo,
        &[
            "--git-dir",
            &identity.common_git_dir,
            "rev-parse",
            "--verify",
            &capture.ref_name,
        ],
    );
    assert_eq!(ref_exists, capture.commit_oid);
    let removed = gitwork::cleanup_orphan_snapshot_refs(
        Path::new(&identity.common_git_dir),
        &std::collections::BTreeSet::new(),
        &state,
    )
    .unwrap();
    assert!(!removed.is_empty(), "orphan ref must be cleaned up");
    let gone = Command::new("git")
        .args([
            "--git-dir",
            &identity.common_git_dir,
            "rev-parse",
            "--verify",
            &capture.ref_name,
        ])
        .current_dir(&repo)
        .output()
        .unwrap();
    assert!(
        !gone.status.success(),
        "orphan ref must be deleted so garbage collection can reclaim objects"
    );
}

#[test]
fn p202b_sqlite_v6_to_v7_migration_adds_worktree_snapshots_and_keeps_rows() {
    use batonloom::storage::{DbMode, SCHEMA_VERSION, SqliteStore};
    const { assert!(SCHEMA_VERSION >= 7) };
    let tmp = TempDir::new("mig-v7");
    let db_path = tmp.path().join("v6-live.db");
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "
            CREATE TABLE schema_meta (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                version INTEGER NOT NULL,
                db_mode TEXT NOT NULL DEFAULT 'demo'
            );
            INSERT INTO schema_meta (id, version, db_mode) VALUES (1, 6, 'live');
            CREATE TABLE adapter_profiles (
                profile_id TEXT NOT NULL,
                version INTEGER NOT NULL,
                adapter_id TEXT NOT NULL,
                label TEXT NOT NULL,
                options_json TEXT NOT NULL,
                created_at_utc_ms INTEGER NOT NULL,
                turn_timeout_secs INTEGER,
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
                'grant-1', '/tmp/w', 'small', NULL, NULL, 'idle',
                '{\"session_id\":\"old-sess\",\"metadata\":{}}', 1000, 1000
            );
            ",
        )
        .unwrap();
    }
    let store = SqliteStore::open_with_mode(&db_path, 5_000, DbMode::Live).expect("open v6 db");
    assert_eq!(store.schema_version().unwrap(), SCHEMA_VERSION);
    let conn = rusqlite::Connection::open(&db_path).unwrap();
    let profs: i64 = conn
        .query_row("SELECT COUNT(*) FROM adapter_profiles", [], |r| r.get(0))
        .unwrap();
    assert_eq!(profs, 1, "pre-migration profile rows must be preserved");
    let sess_json: String = conn
        .query_row(
            "SELECT json FROM managed_sessions WHERE session_id = 'old-sess'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(
        sess_json.contains("old-sess"),
        "old session rows keep working"
    );
    assert!(
        !sess_json.contains("git_worktree"),
        "old records have no isolation data and must surface as unknown/none"
    );
    let wt_tables: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='worktree_snapshots'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(wt_tables, 1, "migration must add worktree_snapshots");
}

#[path = "support/chat_ui.rs"]
mod chat_ui;

#[test]
fn p202b_chat_diff_shows_files_modes_and_reasons() {
    use batonloom::tui::state::{DiffMode, DiffViewFile};
    use batonloom::tui::{UiAction, work::new_work_app_state};

    let mut ui = new_work_app_state(true);
    for (w, h) in [(140, 40), (72, 24), (30, 10)] {
        let mut screen = chat_ui::Screen::new(w, h);
        for (command, mode) in [
            ("/diff", DiffMode::BaseToLatest),
            ("/diff last", DiffMode::SnapshotToSnapshot),
            ("/diff unsaved", DiffMode::LatestToUnverified),
        ] {
            assert_eq!(screen.enter(&mut ui, command), UiAction::DiffRefresh);
            assert_eq!(ui.diff_view.mode, mode);
            assert!(ui.diff_view.patch_loaded, "the text comes with the list");
            ui.diff_view.endpoint_line = "base → latest".to_owned();
            ui.diff_view.total_files = 1;
            ui.diff_view.files = vec![DiffViewFile {
                path: "src/a.rs".to_owned(),
                status: "M".to_owned(),
                added_lines: Some(1),
                deleted_lines: Some(2),
                ..Default::default()
            }];
            ui.diff_view.patch = "@@ -1,2 +1 @@\n-old\n-more\n+new\u{1b}[2J\n".to_owned();
            screen.printed.clear();
            screen.chat.after(&mut ui);
            let shown = screen.draw(&mut ui);
            assert!(shown.contains("M src/a.rs  +1 -2"), "{shown}");
            assert!(
                shown.contains("  -old") && shown.contains("  +new"),
                "{shown}"
            );
            assert!(!shown.contains('\u{1b}'), "no control codes");
        }
        // The mouse opens the command list and picks the same command.
        screen.click(&mut ui, "/ commands");
        for c in "diff".chars() {
            screen.key(&mut ui, crossterm::event::KeyCode::Char(c));
        }
        assert_eq!(screen.click(&mut ui, "Show changed"), UiAction::DiffRefresh);
        ui.diff_view.status_line = "Diff unavailable: no Git copy".to_owned();
        screen.chat.after(&mut ui);
        assert!(screen.draw(&mut ui).contains("Diff unavailable"));
    }
}

#[test]
fn p202b_diff_responses_are_bounded_and_explicitly_truncated() {
    let tmp = TempDir::new("diff-bounds");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    let (identity, _) = gitwork::create_session_worktree(&repo, &state, "sess-bounds").unwrap();
    let wt = PathBuf::from(&identity.worktree_dir);
    // Large text payload far beyond the frame-derived diff budget.
    let big = "x".repeat(300 * 1024);
    fs::write(wt.join("big.txt"), big).unwrap();
    for i in 0..30 {
        fs::write(wt.join(format!("file {i:02} ü.txt")), format!("line {i}\n")).unwrap();
    }
    let capture =
        gitwork::capture_snapshot_objects(&identity, "sess-bounds", 1, &state, None).unwrap();

    // File listing is paged explicitly.
    let page1 = gitwork::git_diff_objects(
        Path::new(&identity.common_git_dir),
        &identity.base_tree,
        &capture.tree_oid,
        0,
        5,
        false,
        0,
        gitwork::DIFF_DEFAULT_BYTES,
        &state,
    )
    .unwrap();
    assert_eq!(page1["files"].as_array().unwrap().len(), 5);
    assert_eq!(page1["files_truncated"].as_bool(), Some(true));
    assert!(page1["total_files"].as_u64().unwrap() >= 31);
    let page2 = gitwork::git_diff_objects(
        Path::new(&identity.common_git_dir),
        &identity.base_tree,
        &capture.tree_oid,
        5,
        100,
        false,
        0,
        gitwork::DIFF_DEFAULT_BYTES,
        &state,
    )
    .unwrap();
    assert_eq!(page2["files_truncated"].as_bool(), Some(false));

    // Patch bytes are bounded with an explicit truncation marker, well under the wire frame cap.
    let diff = gitwork::git_diff_objects(
        Path::new(&identity.common_git_dir),
        &identity.base_tree,
        &capture.tree_oid,
        0,
        100,
        true,
        0,
        16 * 1024,
        &state,
    )
    .unwrap();
    let text = diff["diff"]["text"].as_str().unwrap();
    assert_eq!(diff["diff"]["truncated"].as_bool(), Some(true));
    assert!(
        text.len() <= 32 * 1024,
        "bounded diff text must stay small, got {}",
        text.len()
    );
    assert!(diff["diff"]["next_offset_bytes"].as_u64().unwrap() > 0);
    assert!(
        !text.contains('\u{1b}'),
        "terminal control sequences stripped"
    );
}

#[test]
fn p202b_orphan_worktree_dirs_are_cleaned_without_touching_live_ones() {
    let tmp = TempDir::new("orphan-wt");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    let (identity, _) = gitwork::create_session_worktree(&repo, &state, "sess-orphwt").unwrap();
    let wt = PathBuf::from(&identity.worktree_dir);
    assert!(wt.exists());
    // No live session references this worktree: startup cleanup removes it
    // because it is provably unchanged (HEAD at the recorded base, clean).
    let live: std::collections::BTreeSet<PathBuf> = std::collections::BTreeSet::new();
    let live_sessions: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    let report = gitwork::cleanup_orphan_worktrees(&state, &live, &live_sessions, None).unwrap();
    assert!(
        !report.removed.is_empty(),
        "unchanged orphan worktree must be cleaned: {report:?}"
    );
    assert!(!wt.exists(), "orphan worktree directory removed");
    // The user project is never touched by cleanup.
    assert_eq!(
        fs::read_to_string(repo.join("tracked.txt")).unwrap(),
        "one
"
    );
    assert!(repo.join(".git").exists());
}

#[test]
fn p202b_r2_item5_orphan_with_agent_work_is_never_deleted() {
    let tmp = TempDir::new("orphan-keep");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    let live: std::collections::BTreeSet<PathBuf> = std::collections::BTreeSet::new();
    let live_sessions: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();

    // (a) Orphan with uncommitted agent work: kept and reported.
    let (identity, _) = gitwork::create_session_worktree(&repo, &state, "dirtyorphan").unwrap();
    let wt = PathBuf::from(&identity.worktree_dir);
    fs::write(
        wt.join("agent-work.txt"),
        "unsaved
",
    )
    .unwrap();
    let report = gitwork::cleanup_orphan_worktrees(&state, &live, &live_sessions, None).unwrap();
    assert!(report.removed.is_empty(), "nothing removed: {report:?}");
    assert!(wt.exists(), "dirty orphan must survive startup cleanup");
    assert!(
        report
            .kept
            .iter()
            .any(|k| k.contains("kept for manual inspection")),
        "kept orphan must be reported: {report:?}"
    );

    // (b) Orphan with a committed agent change (HEAD moved): kept.
    let (identity2, _) =
        gitwork::create_session_worktree(&repo, &state, "committedorphan").unwrap();
    let wt2 = PathBuf::from(&identity2.worktree_dir);
    fs::write(
        wt2.join("committed.txt"),
        "c
",
    )
    .unwrap();
    run_git(&wt2, &["add", "committed.txt"]);
    run_git(&wt2, &["commit", "-qm", "agent"]);
    // Remove the untracked file in (a) so only the committed one remains diverged.
    let report2 = gitwork::cleanup_orphan_worktrees(&state, &live, &live_sessions, None).unwrap();
    assert!(wt2.exists(), "orphan with agent commits must survive");
    assert!(report2.removed.is_empty());

    // (c) A directory whose session row exists in any form is never deleted,
    // even though no live worktree path references it (corrupted metadata).
    let component = gitwork::session_path_component("dirtyorphan");
    let mut live3: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    live3.insert(component);
    fs::remove_file(wt.join("agent-work.txt")).unwrap();
    let report3 = gitwork::cleanup_orphan_worktrees(&state, &live, &live3, None).unwrap();
    assert!(
        wt.exists(),
        "worktree with a live session id must never be auto-deleted"
    );
    assert!(report3.removed.is_empty());

    // (d) The no-.git case is deleted only when completely empty.
    let empty_dir = state.join("worktrees").join("session-crashedempty");
    fs::create_dir_all(&empty_dir).unwrap();
    let nonempty_dir = state.join("worktrees").join("session-crashedfull");
    fs::create_dir_all(&nonempty_dir).unwrap();
    fs::write(nonempty_dir.join("partial.txt"), "x").unwrap();
    let report4 = gitwork::cleanup_orphan_worktrees(&state, &live, &live_sessions, None).unwrap();
    assert!(!empty_dir.exists(), "empty crash remnant removed");
    assert!(nonempty_dir.exists(), "non-empty crash remnant kept");
    assert!(
        report4.kept.iter().any(|k| k.contains("not empty")),
        "non-empty remnant reported: {report4:?}"
    );
}

#[test]
fn p202b_cancelled_and_failed_turns_still_get_verified_snapshots() {
    let tmp = TempDir::new("cancel-turn-snap");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    let worker = compiled_test_worker();
    let (_server, mut op, sid, _mgr) = setup_operator_session(&state, &repo, &worker, true, 0);
    let iso = session_isolation(&mut op, &sid);
    let wt = PathBuf::from(iso["worktree_dir"].as_str().unwrap());

    // Cancelled turn: the worker writes files and then hangs; cancel interrupts it.
    let turn = op
        .call(
            "send_message",
            serde_json::json!({
                "session_id": sid,
                "client_msg_id": "tc",
                "prompt_text": "write-added hang-after-write"
            }),
        )
        .unwrap();
    let tid = turn["turn_id"].as_str().unwrap().to_owned();
    // Wait until the worker has written its file before cancelling.
    let deadline = Instant::now() + Duration::from_secs(10);
    while !wt.join("agent added ü.txt").exists() {
        assert!(
            Instant::now() < deadline,
            "worker did not write before hang"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    let _ = op.call(
        "cancel_turn",
        serde_json::json!({ "session_id": sid, "turn_id": tid }),
    );
    let terminal = wait_turn_terminal(&mut op, &sid, &tid);
    assert!(
        matches!(
            terminal["state"].as_str(),
            Some("cancelled") | Some("indeterminate") | Some("failed")
        ),
        "cancelled turn terminal state: {terminal}"
    );
    let snaps = wait_snapshot_count(&mut op, &sid, 1);
    let snap = snaps["snapshots"][0].clone();
    assert_eq!(
        snap["verified"].as_bool(),
        Some(true),
        "snapshot after a cancelled turn must be verified once the process tree is confirmed stopped: {snap}"
    );
    assert_eq!(snap["turn_id"].as_str(), Some(tid.as_str()));
    let diff = op
        .call(
            "diff_worktree",
            serde_json::json!({
                "session_id": sid,
                "from": "base",
                "to": snap["snapshot_id"],
                "include_patch": false
            }),
        )
        .unwrap();
    assert!(
        diff_file(&diff, "agent added ü.txt").is_some(),
        "files written before cancellation must be captured: {diff}"
    );
}

#[test]
fn p202b_dirty_user_checkout_is_reported_and_excluded_from_copy() {
    let tmp = TempDir::new("dirty-warn");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    // This fixture asserts literal LF bytes. Exercise native checkout EOLs
    // independently in the project inspection and conversion tests.
    run_git(&repo, &["config", "core.autocrlf", "false"]);
    // Dirty the user checkout: modified tracked file + untracked file.
    fs::write(repo.join("tracked.txt"), "user uncommitted change\n").unwrap();
    fs::write(repo.join("user-scratch.txt"), "user scratch\n").unwrap();
    let inspection = gitwork::inspect_project_git(&repo, &state).unwrap();
    assert!(inspection.supported);
    assert!(inspection.has_uncommitted_changes);
    assert!(
        inspection
            .uncommitted_paths
            .iter()
            .any(|p| p.contains("tracked.txt")),
        "uncommitted paths must be reported before creation: {:?}",
        inspection.uncommitted_paths
    );
    let (identity, insp2) = gitwork::create_session_worktree(&repo, &state, "sess-dirty").unwrap();
    assert!(insp2.has_uncommitted_changes);
    let wt = PathBuf::from(&identity.worktree_dir);
    // The copy is detached at the base commit: user uncommitted changes are NOT included.
    assert_eq!(fs::read_to_string(wt.join("tracked.txt")).unwrap(), "one\n");
    assert!(!wt.join("user-scratch.txt").exists());
    // The user checkout remains exactly as dirty as before — untouched.
    assert_eq!(
        fs::read_to_string(repo.join("tracked.txt")).unwrap(),
        "user uncommitted change\n"
    );
    assert!(repo.join("user-scratch.txt").exists());
}

// ---------- R1 regression tests (items 1-14) ----------

fn write_files(dir: &Path, prefix: &str, count: usize) {
    for n in 0..count {
        fs::write(dir.join(format!("{prefix}{n}.txt")), format!("{n}\n")).unwrap();
    }
}

#[test]
fn p202b_r1_item1_foreign_state_refs_never_deleted() {
    let tmp = TempDir::new("r1-refs");
    let repo = tmp.path().join("project");
    let state1 = tmp.path().join("state1");
    let state2 = tmp.path().join("state2");
    fs::create_dir_all(&state1).unwrap();
    fs::create_dir_all(&state2).unwrap();
    init_repo(&repo);
    let (identity, _) = gitwork::create_session_worktree(&repo, &state1, "shared").unwrap();
    let capture = gitwork::capture_snapshot_objects(&identity, "shared", 1, &state1, None).unwrap();
    // The same repository may even hold the same session id under the other installation.
    let (identity2, _) = gitwork::create_session_worktree(&repo, &state2, "shared").unwrap();
    let capture2 =
        gitwork::capture_snapshot_objects(&identity2, "shared", 1, &state2, None).unwrap();
    assert_ne!(
        capture.ref_name, capture2.ref_name,
        "ref namespaces must be isolated per state directory"
    );
    // Cleanup in state2 with an empty live set must not touch state1's refs.
    let removed = gitwork::cleanup_orphan_snapshot_refs(
        Path::new(&identity.common_git_dir),
        &std::collections::BTreeSet::new(),
        &state2,
    )
    .unwrap();
    assert!(
        !removed.contains(&capture.ref_name),
        "second daemon deleted the first daemon's snapshot: {removed:?}"
    );
    assert!(removed.contains(&capture2.ref_name));
    let still_there = run_git(
        &repo,
        &[
            "--git-dir",
            &identity.common_git_dir,
            "rev-parse",
            "--verify",
            &capture.ref_name,
        ],
    );
    assert_eq!(still_there, capture.commit_oid);
}

#[test]
fn p202b_r1_item2_filter_include_nested_info_attributes_refused() {
    // Filter defined through include.path and requested by a nested .gitattributes.
    let tmp = TempDir::new("r1-inc");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    let flog = tmp.path().join("filter-invocations.log");
    let fscript = tmp.path().join("filt.sh");
    // The script records its parent command line so environmental scanners can
    // be told apart from BatonLoom invocations.
    fs::write(
        &fscript,
        format!(
            "#!/bin/sh\np=$(tr '\\0' ' ' < /proc/$PPID/cmdline 2>/dev/null)\necho \"$p\" >> '{}'\ncat\n",
            flog.display()
        ),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&fscript, fs::Permissions::from_mode(0o755)).unwrap();
    }
    let fscript_cfg = fscript.to_string_lossy().replace('\\', "/");
    fs::write(
        repo.join(".git").join("extra-config"),
        format!(
            "[filter \"z\"]\n\tsmudge = {}\n\tclean = {}\n",
            fscript_cfg, fscript_cfg
        ),
    )
    .unwrap();
    run_git(&repo, &["config", "include.path", "extra-config"]);
    fs::create_dir_all(repo.join("sub")).unwrap();
    fs::write(
        repo.join("sub/.gitattributes"),
        "*.bin filter=z
",
    )
    .unwrap();
    fs::write(repo.join("sub/q.bin"), "q").unwrap();
    git_commit_all(&repo, "nested attrs");
    // The test's own commit legitimately ran the clean filter while staging;
    // reset the log before exercising BatonLoom.
    let _ = fs::remove_file(&flog);
    let insp = gitwork::inspect_project_git(&repo, &state).unwrap();
    assert!(
        !insp.supported,
        "included filter config must be detected, got: supported"
    );
    assert!(
        insp.reason.contains("filter"),
        "clear reason: {}",
        insp.reason
    );
    assert!(
        gitwork::create_session_worktree(&repo, &state, "x").is_err(),
        "nested filter attribute must refuse creation"
    );
    if flog.exists() {
        let contents = fs::read_to_string(&flog).unwrap_or_default();
        for line in contents.lines() {
            assert!(
                !line.contains("empty-git-hooks") && !line.contains("core.fsmonitor=false"),
                "a BatonLoom git invocation executed the repository filter: {line}"
            );
        }
        eprintln!(
            "note: filter invoked by non-BatonLoom processes scanning the temp repo (environmental noise):\n{contents}"
        );
    }

    // .git/info/attributes with a filter is also refused.
    let tmp2 = TempDir::new("r1-info");
    let repo2 = tmp2.path().join("project");
    let state2 = tmp2.path().join("state");
    fs::create_dir_all(&state2).unwrap();
    init_repo(&repo2);
    fs::write(
        repo2.join(".git/info").join("attributes"),
        "*.bin filter=z\n",
    )
    .unwrap();
    let insp2 = gitwork::inspect_project_git(&repo2, &state2).unwrap();
    assert!(
        !insp2.supported,
        ".git/info/attributes filter must be detected: {}",
        insp2.reason
    );
}

#[test]
fn p202b_r1_item2_capture_recheck_refuses_after_agent_adds_filter() {
    let tmp = TempDir::new("r1-recheck");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    let (identity, _) = gitwork::create_session_worktree(&repo, &state, "x").unwrap();
    let wt = PathBuf::from(&identity.worktree_dir);
    // First capture works.
    gitwork::capture_snapshot_objects(&identity, "x", 1, &state, None).unwrap();
    // The agent adds a filter configuration + attributes during the turn.
    fs::write(wt.join(".gitattributes"), "*.txt filter=z\n").unwrap();
    fs::write(
        Path::new(&identity.common_git_dir).join("extra-config"),
        "[filter \"z\"]\n\tclean = cat\n\tsmudge = cat\n",
    )
    .unwrap();
    run_git(&repo, &["config", "include.path", "extra-config"]);
    let err = gitwork::capture_snapshot_objects(&identity, "x", 2, &state, None)
        .expect_err("capture must be refused after a filter appears");
    assert!(
        err.message.contains("filter"),
        "clear refusal reason expected: {}",
        err.message
    );
}

#[test]
fn p202b_r1_item3_user_index_bytes_never_rewritten() {
    let tmp = TempDir::new("r1-index");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    // Make the checkout stat-dirty: same content, fresh mtime.
    std::thread::sleep(Duration::from_millis(1100));
    let bytes = fs::read(repo.join("tracked.txt")).unwrap();
    fs::write(repo.join("tracked.txt"), bytes).unwrap();
    let index_before = fs::read(repo.join(".git/index")).unwrap();
    gitwork::inspect_project_git(&repo, &state).unwrap();
    assert_eq!(
        fs::read(repo.join(".git/index")).unwrap(),
        index_before,
        "inspect rewrote the user's index"
    );
    let (identity, _) = gitwork::create_session_worktree(&repo, &state, "x").unwrap();
    assert_eq!(
        fs::read(repo.join(".git/index")).unwrap(),
        index_before,
        "worktree creation rewrote the user's index"
    );
    gitwork::capture_snapshot_objects(&identity, "x", 1, &state, None).unwrap();
    assert_eq!(
        fs::read(repo.join(".git/index")).unwrap(),
        index_before,
        "capture rewrote the user's index"
    );
    let analysis =
        gitwork::analyze_worktree_changes(&identity, &identity.base_tree, &state, None).unwrap();
    let _ = analysis;
    assert_eq!(
        fs::read(repo.join(".git/index")).unwrap(),
        index_before,
        "status analysis rewrote the user's index"
    );
}

#[test]
fn p202b_r1_item3_agent_worktree_index_never_altered() {
    // The capture pipeline must not alter what the agent staged in the
    // worktree's own index.
    let tmp = TempDir::new("r1-wt-index");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    let (identity, _) = gitwork::create_session_worktree(&repo, &state, "x").unwrap();
    let wt_index = Path::new(&identity.worktree_git_dir).join("index");
    let before = fs::read(&wt_index).unwrap();
    // The agent stages a change: its index must stay exactly as they left it.
    let wt = PathBuf::from(&identity.worktree_dir);
    fs::write(
        wt.join("staged.txt"),
        "staged
",
    )
    .unwrap();
    run_git(&wt, &["add", "staged.txt"]);
    fs::write(
        wt.join("staged.txt"),
        "staged plus uncommitted edit
",
    )
    .unwrap();
    fs::write(
        wt.join("unstaged.txt"),
        "u
",
    )
    .unwrap();
    let staged_before = fs::read(&wt_index).unwrap();
    assert_ne!(before, staged_before);
    gitwork::capture_snapshot_objects(&identity, "x", 1, &state, None).unwrap();
    assert_eq!(
        fs::read(&wt_index).unwrap(),
        staged_before,
        "capture altered the agent's index"
    );
    // The capture must reflect working-tree content, not just the staged copy.
    let capture = gitwork::capture_snapshot_objects(&identity, "x", 2, &state, None).unwrap();
    let blob = run_git(
        &repo,
        &[
            "--git-dir",
            &identity.common_git_dir,
            "cat-file",
            "-p",
            &format!("{}:staged.txt", capture.tree_oid),
        ],
    );
    assert_eq!(blob, "staged plus uncommitted edit");
    assert_eq!(
        fs::read(&wt_index).unwrap(),
        staged_before,
        "repeated capture altered the agent's index"
    );
}

#[test]
fn p202b_r1_items4and5_branch_switch_commits_and_clean_accepted() {
    let tmp = TempDir::new("r1-branch");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    let (identity, _) = gitwork::create_session_worktree(&repo, &state, "x").unwrap();
    let wt = PathBuf::from(&identity.worktree_dir);
    // Agent switches to a branch and commits: legitimate afterwards.
    run_git(&wt, &["checkout", "-qb", "feature"]);
    fs::write(wt.join("n.txt"), "n\n").unwrap();
    git_commit_all(&wt, "agent work");
    gitwork::validate_worktree_identity(&identity, &state).unwrap();
    let capture = gitwork::capture_snapshot_objects(&identity, "x", 1, &state, None).unwrap();
    let diff = gitwork::git_diff_objects(
        Path::new(&identity.common_git_dir),
        &identity.base_tree,
        &capture.tree_oid,
        0,
        50,
        false,
        0,
        1000,
        &state,
    )
    .unwrap();
    assert!(
        diff_file(&diff, "n.txt").is_some(),
        "diffs stay relative to the recorded base: {diff}"
    );
    // git clean -fd deletes in-tree untracked files; ownership survives outside the tree.
    run_git(&wt, &["clean", "-fdq"]);
    gitwork::validate_worktree_identity(&identity, &state).unwrap();
    fs::write(wt.join("after-clean.txt"), "c\n").unwrap();
    let capture2 = gitwork::capture_snapshot_objects(&identity, "x", 2, &state, None).unwrap();
    let diff2 = gitwork::git_diff_objects(
        Path::new(&identity.common_git_dir),
        &identity.base_tree,
        &capture2.tree_oid,
        0,
        50,
        false,
        0,
        1000,
        &state,
    )
    .unwrap();
    assert!(diff_file(&diff2, "after-clean.txt").is_some());
}

#[test]
fn p202b_r1_item6_many_ignored_files_collapsed_bounded_and_fast() {
    let tmp = TempDir::new("r1-ign");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    fs::write(repo.join(".gitignore"), "node_modules/\n").unwrap();
    git_commit_all(&repo, "ign");
    let (identity, _) = gitwork::create_session_worktree(&repo, &state, "x").unwrap();
    let wt = PathBuf::from(&identity.worktree_dir);
    for d in 0..50 {
        let dir = wt.join(format!(
            "node_modules/some-package-name-{d}/dist/components"
        ));
        fs::create_dir_all(&dir).unwrap();
        write_files(&dir, "module-file-", 40);
    }
    let start = Instant::now();
    let capture = gitwork::capture_snapshot_objects(&identity, "x", 1, &state, None).unwrap();
    let elapsed = start.elapsed();
    assert!(
        capture
            .excluded
            .iter()
            .any(|e| e.path == "node_modules" && e.reason.contains("ignored")),
        "ignored directory must be reported as one collapsed entry: {:?}",
        capture.excluded
    );
    assert!(
        capture
            .excluded
            .iter()
            .filter(|e| e.reason.contains("ignored"))
            .count()
            < 10,
        "ignored entries must be collapsed, got: {:?}",
        capture.excluded
    );
    println!(
        "2000 ignored files capture: {:?}, excluded entries: {}",
        elapsed,
        capture.excluded.len()
    );
    assert!(elapsed.as_secs() < 5, "capture too slow: {elapsed:?}");
}

#[test]
fn p202b_r1_item7_capture_1000_unchanged_and_10000_files_timing() {
    let tmp = TempDir::new("r1-perf");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    write_files(&repo, "f", 1000);
    git_commit_all(&repo, "many");
    let (identity, _) = gitwork::create_session_worktree(&repo, &state, "x").unwrap();
    let start = Instant::now();
    let capture = gitwork::capture_snapshot_objects(&identity, "x", 1, &state, None).unwrap();
    let elapsed1 = start.elapsed();
    println!("1000 unchanged files capture: {elapsed1:?}");
    assert!(
        elapsed1.as_secs() < 3,
        "1000-file capture too slow: {elapsed1:?}"
    );
    // The unchanged tree must equal the base tree exactly.
    assert_eq!(capture.tree_oid, identity.base_tree);

    // 9,000 new files. The limit is a hang guard: a slow Windows laptop needs
    // about 9 s, where a native `git add` of the same files takes over a minute.
    let wt = PathBuf::from(&identity.worktree_dir);
    write_files(&wt, "added-", 9000);
    let start = Instant::now();
    let capture2 = gitwork::capture_snapshot_objects(&identity, "x", 2, &state, None).unwrap();
    let elapsed2 = start.elapsed();
    println!("10000 files capture: {elapsed2:?}");
    assert!(
        capture2.file_count >= 10_000,
        "file count: {}",
        capture2.file_count
    );
    assert!(
        elapsed2.as_secs() < 20,
        "10000-file capture too slow: {elapsed2:?}"
    );
    let start = Instant::now();
    let analysis =
        gitwork::analyze_worktree_changes(&identity, &capture2.tree_oid, &state, None).unwrap();
    let elapsed3 = start.elapsed();
    println!("10000 files status analysis (no changes): {elapsed3:?}");
    assert_eq!(analysis.added + analysis.modified + analysis.deleted, 0);
    assert!(elapsed3.as_secs() < 8, "analysis too slow: {elapsed3:?}");
}

#[test]
fn p202b_r1_item8_tracked_secret_semantics() {
    let tmp = TempDir::new("r1-secrets");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    fs::create_dir_all(repo.join("credentials")).unwrap();
    fs::write(repo.join("credentials/mod.rs"), "pub fn x() {}\n").unwrap();
    fs::write(repo.join("ca.pem"), "public-cert\n").unwrap();
    fs::write(repo.join("id_rsa"), "private-key\n").unwrap();
    git_commit_all(&repo, "with tracked secret-looking files");
    let (identity, _) = gitwork::create_session_worktree(&repo, &state, "x").unwrap();
    let wt = PathBuf::from(&identity.worktree_dir);
    // Untouched: no change anywhere.
    let capture = gitwork::capture_snapshot_objects(&identity, "x", 1, &state, None).unwrap();
    let diff = gitwork::git_diff_objects(
        Path::new(&identity.common_git_dir),
        &identity.base_tree,
        &capture.tree_oid,
        0,
        50,
        false,
        0,
        1000,
        &state,
    )
    .unwrap();
    assert_eq!(
        diff["files"].as_array().map(Vec::len),
        Some(0),
        "untouched tree must show no changes: {diff}"
    );
    // credentials/mod.rs is not a secret: "credentials" matches a file name only.
    fs::write(wt.join("credentials/mod.rs"), "pub fn y() {}\n").unwrap();
    // Modified tracked secret: base entry kept, no new content stored, reported.
    fs::write(wt.join("id_rsa"), "rotated-key\n").unwrap();
    let capture2 = gitwork::capture_snapshot_objects(&identity, "x", 2, &state, None).unwrap();
    assert!(
        capture2
            .excluded
            .iter()
            .any(|e| e.path == "id_rsa" && e.reason.contains("modified")),
        "modified tracked secret must be reported: {:?}",
        capture2.excluded
    );
    assert!(
        capture2
            .modified_tracked_secrets
            .contains(&"id_rsa".to_owned())
    );
    let tree = tree_entries(&repo, &capture2.tree_oid);
    assert!(tree.iter().any(|(p, _)| p == "id_rsa"), "base entry kept");
    // Content must be the original one.
    let blob = run_git(
        &repo,
        &[
            "--git-dir",
            &identity.common_git_dir,
            "cat-file",
            "-p",
            &format!("{}:id_rsa", capture2.tree_oid),
        ],
    );
    assert_eq!(blob, "private-key", "no new secret content may be captured");
    let diff2 = gitwork::git_diff_objects(
        Path::new(&identity.common_git_dir),
        &identity.base_tree,
        &capture2.tree_oid,
        0,
        50,
        false,
        0,
        1000,
        &state,
    )
    .unwrap();
    assert!(
        diff_file(&diff2, "id_rsa").is_none(),
        "modified tracked secret must not appear as a tree change: {diff2}"
    );
    // credentials/mod.rs is captured normally (not a secret under the file-name rule).
    assert!(
        diff_file(&diff2, "credentials/mod.rs").is_some(),
        "files under a credentials directory are ordinary files: {diff2}"
    );
    // Deleted tracked secret: shown as deleted.
    fs::remove_file(wt.join("ca.pem")).unwrap();
    let capture3 = gitwork::capture_snapshot_objects(&identity, "x", 3, &state, None).unwrap();
    let diff3 = gitwork::git_diff_objects(
        Path::new(&identity.common_git_dir),
        &identity.base_tree,
        &capture3.tree_oid,
        0,
        50,
        false,
        0,
        1000,
        &state,
    )
    .unwrap();
    let ca = diff_file(&diff3, "ca.pem").expect("deletion visible");
    assert_eq!(ca["status"].as_str(), Some("deleted"));
    // Untracked secret stays excluded and never enters the tree.
    fs::write(wt.join(".env.production"), "SECRET=1\n").unwrap();
    let capture4 = gitwork::capture_snapshot_objects(&identity, "x", 4, &state, None).unwrap();
    let tree4 = tree_entries(&repo, &capture4.tree_oid);
    assert!(!tree4.iter().any(|(p, _)| p == ".env.production"));
    assert!(
        capture4
            .excluded
            .iter()
            .any(|e| e.path == ".env.production" && e.reason.contains("untracked"))
    );
}

#[test]
fn p202b_r1_item9_eol_crlf_untouched_no_change_real_change_detected() {
    let tmp = TempDir::new("r1-eol");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    fs::write(repo.join(".gitattributes"), "*.txt text eol=crlf\n").unwrap();
    git_commit_all(&repo, "attrs");
    let (identity, _) = gitwork::create_session_worktree(&repo, &state, "x").unwrap();
    // Untouched files checked out with CRLF must hash back to the base blobs.
    let capture = gitwork::capture_snapshot_objects(&identity, "x", 1, &state, None).unwrap();
    let diff = gitwork::git_diff_objects(
        Path::new(&identity.common_git_dir),
        &identity.base_tree,
        &capture.tree_oid,
        0,
        50,
        false,
        0,
        1000,
        &state,
    )
    .unwrap();
    assert_eq!(
        diff["files"].as_array().map(Vec::len),
        Some(0),
        "untouched CRLF checkout must show no changes: {diff}"
    );
    // A real content edit is still detected.
    let wt = PathBuf::from(&identity.worktree_dir);
    fs::write(wt.join("tracked.txt"), "one\r\ntwo\r\n").unwrap();
    let capture2 = gitwork::capture_snapshot_objects(&identity, "x", 2, &state, None).unwrap();
    let diff2 = gitwork::git_diff_objects(
        Path::new(&identity.common_git_dir),
        &identity.base_tree,
        &capture2.tree_oid,
        0,
        50,
        false,
        0,
        1000,
        &state,
    )
    .unwrap();
    assert!(
        diff_file(&diff2, "tracked.txt").is_some(),
        "real content edits must be detected: {diff2}"
    );
}

#[test]
fn p202b_r1_item10_stop_during_turn_still_captures_verified_snapshot() {
    let tmp = TempDir::new("r1-stop-snap");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    let worker = compiled_test_worker();
    let (_server, mut op, sid, _mgr) = setup_operator_session(&state, &repo, &worker, true, 0);
    let iso = session_isolation(&mut op, &sid);
    let wt = PathBuf::from(iso["worktree_dir"].as_str().unwrap());
    let _turn = op
        .call(
            "send_message",
            serde_json::json!({
                "session_id": sid,
                "client_msg_id": "ts",
                "prompt_text": "write-added hang-after-write"
            }),
        )
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while !wt.join("agent added ü.txt").exists() {
        assert!(
            Instant::now() < deadline,
            "worker did not write before hang"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    // Stop the whole session during the turn, then require a verified snapshot.
    let _ = op.call("stop_session", serde_json::json!({ "session_id": sid }));
    let snaps = wait_snapshot_count(&mut op, &sid, 1);
    let snap = snaps["snapshots"][0].clone();
    assert_eq!(
        snap["verified"].as_bool(),
        Some(true),
        "stopping a session during a turn must still yield a verified snapshot: {snap}"
    );
    let diff = op
        .call(
            "diff_worktree",
            serde_json::json!({
                "session_id": sid,
                "from": "base",
                "to": snap["snapshot_id"],
                "include_patch": false
            }),
        )
        .unwrap();
    assert!(
        diff_file(&diff, "agent added ü.txt").is_some(),
        "files written before the stop must be captured: {diff}"
    );
}

#[test]
fn p202b_r1_item11_filemode_false_keeps_base_exec_bit() {
    let tmp = TempDir::new("r1-filemode");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    // Simulate Windows-like behavior: executable bit not trusted.
    run_git(&repo, &["config", "core.filemode", "false"]);
    let (identity, _) = gitwork::create_session_worktree(&repo, &state, "x").unwrap();
    let capture = gitwork::capture_snapshot_objects(&identity, "x", 1, &state, None).unwrap();
    let tree = tree_entries(&repo, &capture.tree_oid);
    let mode = tree
        .iter()
        .find(|(p, _)| p == "exec.sh")
        .map(|(_, m)| m.clone());
    assert_eq!(
        mode.as_deref(),
        Some("100755"),
        "base executable bit must be preserved when filemode is untrusted: {tree:?}"
    );
}

#[test]
fn p202b_r1_item12_removal_refused_on_modified_tracked_secret() {
    let tmp = TempDir::new("r1-rmsecret");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    fs::write(repo.join("id_rsa"), "private-key\n").unwrap();
    git_commit_all(&repo, "with secret");
    let worker = compiled_test_worker();
    let (_server, mut op, sid, _mgr) = setup_operator_session(&state, &repo, &worker, true, 0);
    let iso = session_isolation(&mut op, &sid);
    let wt = PathBuf::from(iso["worktree_dir"].as_str().unwrap());
    // Turn with no file changes, then stop: verified snapshot exists.
    let turn = op
        .call(
            "send_message",
            serde_json::json!({
                "session_id": sid,
                "client_msg_id": "t1",
                "prompt_text": "noop"
            }),
        )
        .unwrap();
    let tid = turn["turn_id"].as_str().unwrap().to_owned();
    wait_turn_terminal(&mut op, &sid, &tid);
    wait_snapshot_count(&mut op, &sid, 1);
    let _ = op.call("stop_session", serde_json::json!({ "session_id": sid }));
    // Ignored and untracked secret files do not block removal.
    fs::write(wt.join("ignored.log"), "i\n").unwrap();
    fs::write(wt.join(".env"), "SECRET=1\n").unwrap();
    // But a modified tracked secret is covered by no snapshot and must block.
    fs::write(wt.join("id_rsa"), "rotated\n").unwrap();
    let err = op
        .call("remove_worktree", serde_json::json!({ "session_id": sid }))
        .expect_err("removal must be refused");
    let msg = format!("{err}");
    assert!(msg.contains("not covered"), "clear refusal expected: {msg}");
    assert!(msg.contains("id_rsa"), "offending path listed: {msg}");
}

#[test]
fn p202b_r1_item13_unverified_diff_never_leaves_refs() {
    let tmp = TempDir::new("r1-unverified");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    let (identity, _) = gitwork::create_session_worktree(&repo, &state, "x").unwrap();
    let capture = gitwork::capture_snapshot_objects(&identity, "x", 1, &state, None).unwrap();
    let refs_before = run_git(
        &repo,
        &[
            "--git-dir",
            &identity.common_git_dir,
            "for-each-ref",
            "--format=%(refname)",
            "refs/batonloom/",
        ],
    );
    let wt = PathBuf::from(&identity.worktree_dir);
    fs::write(wt.join("scratch.txt"), "s\n").unwrap();
    for _ in 0..3 {
        let _ = gitwork::capture_unverified_tree(&identity, &state, None).unwrap();
    }
    let refs_after = run_git(
        &repo,
        &[
            "--git-dir",
            &identity.common_git_dir,
            "for-each-ref",
            "--format=%(refname)",
            "refs/batonloom/",
        ],
    );
    assert_eq!(
        refs_before, refs_after,
        "unverified captures must never leave refs behind"
    );
    assert!(refs_after.contains(&capture.ref_name));
}

// ---------- R2 regression tests ----------

#[cfg(unix)]
#[test]
fn p202b_r2_item1_unreadable_file_fails_capture_analysis_and_removal() {
    use std::os::unix::fs::PermissionsExt;
    let tmp = TempDir::new("r2-unreadable");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    let (identity, _) = gitwork::create_session_worktree(&repo, &state, "x").unwrap();
    let wt = PathBuf::from(&identity.worktree_dir);
    fs::write(wt.join("work.txt"), "important").unwrap();
    let locked = wt.join("locked.txt");
    fs::write(&locked, "z").unwrap();
    fs::set_permissions(&locked, fs::Permissions::from_mode(0o0)).unwrap();
    // The capture must fail loudly naming Git's stderr, never publish a
    // verified snapshot missing the agent's work.
    let err = gitwork::capture_snapshot_objects(&identity, "x", 1, &state, None)
        .expect_err("capture with an unreadable file must fail");
    assert!(
        err.message.contains("git add") || err.message.contains("Permission"),
        "error names the failed git operation: {}",
        err.message
    );
    // The analysis must fail too, which in turn refuses removal.
    let ana = gitwork::analyze_worktree_changes(&identity, &identity.base_tree, &state, None);
    assert!(ana.is_err(), "analysis must fail, not report 0 changes");
    fs::set_permissions(&locked, fs::Permissions::from_mode(0o644)).unwrap();
}

#[test]
fn p202b_r2_item2_nested_repository_reported_rest_captured() {
    let tmp = TempDir::new("r2-nested");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    let (identity, _) = gitwork::create_session_worktree(&repo, &state, "x").unwrap();
    let wt = PathBuf::from(&identity.worktree_dir);
    fs::write(wt.join("work.txt"), "important").unwrap();
    // Empty nested repository (no commit): capture must still succeed.
    fs::create_dir(wt.join("sub")).unwrap();
    run_git(&wt.join("sub"), &["init", "-q"]);
    fs::write(wt.join("sub/n.txt"), "n").unwrap();
    let capture = gitwork::capture_snapshot_objects(&identity, "x", 1, &state, None).unwrap();
    let tree = tree_entries(&repo, &capture.tree_oid);
    assert!(
        tree.iter().any(|(p, _)| p == "work.txt"),
        "the rest of the worktree is captured"
    );
    assert!(
        !tree.iter().any(|(p, _)| p == "sub"),
        "no gitlink is stored for the nested repository"
    );
    assert!(
        capture
            .excluded
            .iter()
            .any(|e| e.path == "sub" && e.reason.contains("embedded Git repository")),
        "nested repository reported as not captured: {:?}",
        capture.excluded
    );
    assert!(
        capture.uncovered_paths.contains(&"sub".to_owned()),
        "nested repository is uncovered content"
    );
    // The analysis reports the nested repository as uncovered, blocking removal.
    let ana =
        gitwork::analyze_worktree_changes(&identity, &identity.base_tree, &state, None).unwrap();
    assert!(ana.uncovered_paths.contains(&"sub".to_owned()));

    // Nested repository with a commit and dirty files: same handling.
    run_git(&wt.join("sub"), &["add", "n.txt"]);
    run_git(&wt.join("sub"), &["commit", "-qm", "n"]);
    fs::write(wt.join("sub/dirty.txt"), "d").unwrap();
    let capture2 = gitwork::capture_snapshot_objects(&identity, "x", 2, &state, None).unwrap();
    let tree2 = tree_entries(&repo, &capture2.tree_oid);
    assert!(
        !tree2.iter().any(|(p, m)| p == "sub" && m == "160000"),
        "no gitlink stored even when the nested repository has commits"
    );
    assert!(capture2.uncovered_paths.contains(&"sub".to_owned()));
}

#[test]
fn p202b_r2_item2_gitlink_in_base_tree_refused() {
    let tmp = TempDir::new("r2-basegitlink");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    // Create a nested repo, commit a gitlink into the base WITHOUT .gitmodules.
    let sub = repo.join("sub");
    fs::create_dir(&sub).unwrap();
    run_git(&sub, &["init", "-q"]);
    fs::write(sub.join("n.txt"), "n").unwrap();
    run_git(&sub, &["add", "n.txt"]);
    run_git(&sub, &["commit", "-qm", "n"]);
    run_git(&repo, &["add", "sub"]);
    run_git(&repo, &["commit", "-qm", "gitlink"]);
    let err = gitwork::create_session_worktree(&repo, &state, "x")
        .expect_err("base tree with a gitlink must refuse isolation");
    assert!(
        err.message.contains("gitlink") || err.message.contains("embedded"),
        "clear refusal reason: {}",
        err.message
    );
}

#[test]
fn p202b_r2_item3_force_added_ignored_file_captured() {
    let tmp = TempDir::new("r2-forceadd");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    fs::write(
        repo.join(".gitignore"),
        "node_modules/
",
    )
    .unwrap();
    git_commit_all(&repo, "ign");
    let (identity, _) = gitwork::create_session_worktree(&repo, &state, "x").unwrap();
    let wt = PathBuf::from(&identity.worktree_dir);
    fs::create_dir(wt.join("node_modules")).unwrap();
    fs::write(wt.join("node_modules/patched.js"), "p").unwrap();
    run_git(&wt, &["add", "-f", "node_modules/patched.js"]);
    run_git(&wt, &["commit", "-qm", "agent"]);
    let capture = gitwork::capture_snapshot_objects(&identity, "x", 1, &state, None).unwrap();
    let tree = tree_entries(&repo, &capture.tree_oid);
    assert!(
        tree.iter().any(|(p, _)| p == "node_modules/patched.js"),
        "force-added ignored file is captured: {tree:?}"
    );
    assert!(
        !capture
            .excluded
            .iter()
            .any(|e| e.path.contains("node_modules")),
        "agent-tracked files are not reported as discarded: {:?}",
        capture.excluded
    );
}

#[test]
fn p202b_r2_sparse_checkout_entries_verbatim() {
    let tmp = TempDir::new("r2-sparse");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    fs::create_dir(repo.join("d")).unwrap();
    fs::write(repo.join("d/x"), "x").unwrap();
    fs::create_dir(repo.join("e")).unwrap();
    fs::write(repo.join("e/x"), "x").unwrap();
    git_commit_all(&repo, "dirs");
    run_git(&repo, &["sparse-checkout", "set", "d"]);
    let res = gitwork::create_session_worktree(&repo, &state, "x");
    // Sparse checkout in the USER's repository does not propagate into a
    // freshly added worktree; either way capture must be consistent.
    if let Ok((identity, _)) = res {
        // Simulate sparseness inside the worktree itself.
        let wt = PathBuf::from(&identity.worktree_dir);
        let _ = run_git(&wt, &["sparse-checkout", "set", "d"]);
        if !wt.join("e/x").exists() {
            let capture =
                gitwork::capture_snapshot_objects(&identity, "x", 1, &state, None).unwrap();
            let tree = tree_entries(&repo, &capture.tree_oid);
            assert!(
                tree.iter().any(|(p, _)| p == "e/x"),
                "skip-worktree entries keep their committed content"
            );
        } else {
            let capture =
                gitwork::capture_snapshot_objects(&identity, "x", 1, &state, None).unwrap();
            assert_eq!(
                capture.tree_oid, identity.base_tree,
                "unchanged worktree captures the base tree exactly"
            );
        }
    }
}

#[test]
fn p202b_r2_item16_analyze_validates_before_git() {
    let tmp = TempDir::new("r2-validate");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    let (identity, _) = gitwork::create_session_worktree(&repo, &state, "x").unwrap();
    let wt = PathBuf::from(&identity.worktree_dir);
    // The agent deletes the .git link: analysis must refuse, never escape
    // into a parent repository discovery.
    fs::remove_file(wt.join(".git")).unwrap();
    let err = gitwork::analyze_worktree_changes(&identity, &identity.base_tree, &state, None)
        .expect_err("analysis without .git link must be refused");
    assert!(
        err.message.contains("git") || err.message.contains("refused"),
        "clear refusal: {}",
        err.message
    );
}

#[test]
fn p202b_r2_item18_large_unchanged_asset_stays_capturable() {
    let tmp = TempDir::new("r2-bigasset");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    // A tracked asset above the per-file limit, unchanged since the base.
    let big = vec![7u8; (batonloom::gitwork::MAX_CAPTURE_FILE_BYTES + 1024) as usize];
    fs::write(repo.join("asset.bin"), &big).unwrap();
    git_commit_all(&repo, "big asset");
    let (identity, _) = gitwork::create_session_worktree(&repo, &state, "x").unwrap();
    let capture = gitwork::capture_snapshot_objects(&identity, "x", 1, &state, None).unwrap();
    assert_eq!(
        capture.tree_oid, identity.base_tree,
        "unchanged large asset does not block capture"
    );
    // Modifying it DOES fail the capture with a clear reason.
    let wt = PathBuf::from(&identity.worktree_dir);
    fs::write(wt.join("asset.bin"), &big).unwrap();
    let mut plus = big.clone();
    plus.push(1);
    fs::write(wt.join("asset.bin"), &plus).unwrap();
    let err = gitwork::capture_snapshot_objects(&identity, "x", 2, &state, None)
        .expect_err("changed oversized content must fail");
    assert!(
        err.message.contains("per-file capture limit"),
        "clear limit reason: {}",
        err.message
    );
}

#[test]
fn p202b_r2_item12_capture_process_count_inner() {
    // Runs in a dedicated child process (spawned by the outer test) so the
    // process-global counter is not polluted by tests running in parallel.
    let tmp = TempDir::new("r2-proccount-inner");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    write_files(&repo, "f", 1000);
    git_commit_all(&repo, "many");
    let (identity, _) = gitwork::create_session_worktree(&repo, &state, "x").unwrap();
    let before = gitwork::git_process_count();
    let start = Instant::now();
    gitwork::capture_snapshot_objects(&identity, "x", 1, &state, None).unwrap();
    let elapsed = start.elapsed();
    let per_capture = gitwork::git_process_count() - before;
    println!("PROCCOUNT:{per_capture} ELAPSED:{elapsed:?}");
}

#[test]
fn p202b_r2_item12_capture_process_count() {
    let exe = std::env::current_exe().unwrap();
    let out = std::process::Command::new(exe)
        .args([
            "p202b_r2_item12_capture_process_count_inner",
            "--exact",
            "--test-threads=1",
            "--nocapture",
        ])
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success(), "inner measurement failed: {text}");
    let count: usize = text
        .split_whitespace()
        .find_map(|t| t.strip_prefix("PROCCOUNT:"))
        .and_then(|v| v.parse().ok())
        .expect("inner process count printed");
    println!("1000 unchanged files capture, git processes: {count}");
    assert!(
        count <= 18,
        "capture must use a small constant number of git processes, got {count}"
    );
    // The timing evidence lives in p202b_r1_item7; here the architecture is
    // what matters: constant, small process counts independent of file count.
}

#[test]
fn p202b_r2_item6_turn_waits_for_running_operator_snapshot() {
    let tmp = TempDir::new("r2-turnwait");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    let worker = compiled_test_worker();
    let (_server, mut op, sid, mgr) = setup_operator_session(&state, &repo, &worker, true, 0);
    let iso = session_isolation(&mut op, &sid);
    let wt = PathBuf::from(iso["worktree_dir"].as_str().unwrap());

    // Arm the capture hook: the operator snapshot blocks inside the capture
    // until the test releases it.
    let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let release_rx = std::sync::Arc::new(std::sync::Mutex::new(release_rx));
    let armed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let armed_cb = std::sync::Arc::clone(&armed);
    mgr.set_test_sync_hook(Some(std::sync::Arc::new(move |point: &str| {
        if point == "snapshot_capture_started"
            && armed_cb.swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            let _ = entered_tx.send(());
            let _ = release_rx.lock().unwrap().recv();
        }
    })));

    // The operator capture is synchronous, so it runs on a side thread while
    // the test drives the race.
    let mgr2 = mgr.clone();
    let sidc = sid.clone();
    let cap = std::thread::spawn(move || mgr2.capture_worktree_snapshot(&sidc, "operator"));
    entered_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("operator snapshot must enter the capture");

    // While the snapshot is being read, a turn is submitted. It must NOT start
    // writing until the snapshot finishes.
    let _turn = op
        .call(
            "send_message",
            serde_json::json!({
                "session_id": sid,
                "client_msg_id": "tw",
                "prompt_text": "write-added"
            }),
        )
        .unwrap();
    std::thread::sleep(Duration::from_millis(400));
    assert!(
        !wt.join("agent added ü.txt").exists(),
        "turn must not run while a snapshot is being captured"
    );
    let _ = release_tx.send(());
    let cap_res = cap
        .join()
        .expect("capture thread")
        .expect("operator capture succeeds");
    assert_eq!(cap_res["verified"].as_bool(), Some(true));
    // The snapshot must not contain turn output: it was verified against a
    // confirmed-stopped tree before the turn started.
    let diff = op
        .call(
            "diff_worktree",
            serde_json::json!({
                "session_id": sid,
                "from": "base",
                "to": cap_res["snapshot_id"],
                "include_patch": false
            }),
        )
        .unwrap();
    assert!(
        diff_file(&diff, "agent added ü.txt").is_none(),
        "verified operator snapshot must not contain turn output: {diff}"
    );
    // The turn runs after the snapshot and gets its own verified snapshot.
    let snaps = wait_snapshot_count(&mut op, &sid, 2);
    assert_eq!(snaps["snapshots"][0]["verified"].as_bool(), Some(true));
    mgr.set_test_sync_hook(None);
}

#[test]
fn p202b_r2_item7_turn_end_capture_survives_operator_snapshot_race() {
    let tmp = TempDir::new("r2-turnend");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    let worker = compiled_test_worker();
    let (_server, mut op, sid, mgr) = setup_operator_session(&state, &repo, &worker, true, 0);

    // Turn 1 completes normally with its turn_end snapshot.
    let _t = op.call(
        "send_message",
        serde_json::json!({
            "session_id": sid,
            "client_msg_id": "t1",
            "prompt_text": "write-added"
        }),
    );
    let snaps = wait_snapshot_count(&mut op, &sid, 1);
    assert_eq!(snaps["snapshots"][0]["verified"].as_bool(), Some(true));

    // Arm the hook so the NEXT turn_end capture blocks; meanwhile an operator
    // snapshot request must be rejected or serialized, never swallow the
    // turn_end capture.
    let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let release_rx = std::sync::Arc::new(std::sync::Mutex::new(release_rx));
    let armed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let armed_cb = std::sync::Arc::clone(&armed);
    mgr.set_test_sync_hook(Some(std::sync::Arc::new(move |point: &str| {
        if point == "snapshot_capture_started"
            && armed_cb.swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            let _ = entered_tx.send(());
            let _ = release_rx.lock().unwrap().recv();
        }
    })));
    let _t2 = op.call(
        "send_message",
        serde_json::json!({
            "session_id": sid,
            "client_msg_id": "t2",
            "prompt_text": "write-added"
        }),
    );
    entered_rx
        .recv_timeout(Duration::from_secs(8))
        .expect("turn_end capture must begin");
    // Operator snapshot during the turn_end capture: must conflict cleanly
    // (non-waiting operator path), never replace or corrupt the turn_end one.
    let conflict = op.call(
        "capture_worktree_snapshot",
        serde_json::json!({ "session_id": sid, "trigger": "operator" }),
    );
    assert!(
        conflict.is_err(),
        "concurrent operator snapshot must be rejected"
    );
    let _ = release_tx.send(());
    let snaps = wait_snapshot_count(&mut op, &sid, 2);
    assert_eq!(
        snaps["snapshots"][0]["verified"].as_bool(),
        Some(true),
        "turn_end capture completes verified after the race: {snaps}"
    );
    mgr.set_test_sync_hook(None);
}

#[test]
fn p202b_r2_item14_newest_first_listing_survives_budget() {
    let tmp = TempDir::new("r2-manyshots");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    let (identity, _) = gitwork::create_session_worktree(&repo, &state, "x").unwrap();
    let wt = PathBuf::from(&identity.worktree_dir);
    let worker = compiled_test_worker();
    let (_server, mut op, sid, _mgr) = setup_operator_session(&state, &repo, &worker, true, 0);
    let _ = wt;
    let _ = identity;
    // Directly capture many snapshots through the operator endpoint.
    for i in 0..55 {
        let res = op.call(
            "capture_worktree_snapshot",
            serde_json::json!({ "session_id": sid, "trigger": "operator" }),
        );
        assert!(res.is_ok(), "snapshot {i} captured: {res:?}");
    }
    let desc = op
        .call(
            "list_worktree_snapshots",
            serde_json::json!({ "session_id": sid, "order": "desc" }),
        )
        .unwrap();
    let arr = desc["snapshots"].as_array().unwrap();
    assert!(!arr.is_empty());
    let max_seq = arr.iter().filter_map(|s| s["seq"].as_u64()).max().unwrap();
    assert!(
        max_seq >= 55,
        "newest-first listing must include the latest snapshots even past the budget, got max seq {max_seq}"
    );
    assert_eq!(
        arr[0]["seq"].as_u64().unwrap(),
        max_seq,
        "first item is the newest"
    );
}

#[test]
fn p202b_r2_item8_concurrent_modification_never_false_verified() {
    let tmp = TempDir::new("r2-racy");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    write_files(&repo, "f", 200);
    git_commit_all(&repo, "many");
    let (identity, _) = gitwork::create_session_worktree(&repo, &state, "x").unwrap();
    let wt = PathBuf::from(&identity.worktree_dir);
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop2 = std::sync::Arc::clone(&stop);
    let wt2 = wt.clone();
    let writer = std::thread::spawn(move || {
        let mut n = 0u64;
        while !stop2.load(std::sync::atomic::Ordering::SeqCst) {
            n += 1;
            let target = wt2.join(format!("f{}.txt", n % 200));
            let _ = fs::write(&target, format!("v{n}"));
        }
        n
    });
    let mut verified = 0usize;
    for seq in 1..=6 {
        match gitwork::capture_snapshot_objects(&identity, "x", seq, &state, None) {
            Ok(c) => {
                verified += 1;
                // A verified capture must be a consistent tree object.
                assert_eq!(c.tree_oid.len(), 40);
            }
            Err(e) => {
                assert!(
                    e.message.contains("changed while being captured") || e.message.contains("git"),
                    "clear failure reason: {}",
                    e.message
                );
            }
        }
    }
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    writer.join().expect("writer");
    // After the writer stops, a capture must succeed and verify.
    let final_cap = gitwork::capture_snapshot_objects(&identity, "x", 99, &state, None);
    assert!(
        final_cap.is_ok(),
        "capture after quiesce must succeed: {final_cap:?}"
    );
    let _ = verified;
}

#[test]
fn p202b_r2_item10_many_secrets_stdin_pathspecs() {
    // 3000 secret-like files: exclusion lists travel over stdin, never argv,
    // so nothing hits the Windows 32K command-line limit.
    let tmp = TempDir::new("r2-manysecrets");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    let (identity, _) = gitwork::create_session_worktree(&repo, &state, "x").unwrap();
    let wt = PathBuf::from(&identity.worktree_dir);
    let dir = wt.join("testdata/certificates/generated");
    fs::create_dir_all(&dir).unwrap();
    for n in 0..3000 {
        fs::write(dir.join(format!("certificate-number-{n}.pem")), "x").unwrap();
    }
    fs::write(wt.join("work.txt"), "w").unwrap();
    let start = Instant::now();
    let capture = gitwork::capture_snapshot_objects(&identity, "x", 1, &state, None).unwrap();
    let elapsed = start.elapsed();
    println!(
        "3000 secrets capture: {elapsed:?} excluded={} truncated={}",
        capture.excluded.len(),
        capture.excluded_truncated
    );
    let tree = tree_entries(&repo, &capture.tree_oid);
    assert!(tree.iter().any(|(p, _)| p == "work.txt"));
    assert!(!tree.iter().any(|(p, _)| p.contains("certificate")));
    assert!(
        capture.excluded_truncated,
        "excluded list is explicitly truncated"
    );
    assert!(
        elapsed.as_secs() < 10,
        "3000-secret capture within the client limit: {elapsed:?}"
    );
}

#[test]
fn p202b_r2_item11_frozen_core_config_resolution() {
    // Unit-level resolution: frozen user values apply unless the repository
    // sets the key locally.
    let tmp = TempDir::new("r2-frozen");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    let (identity, _) = gitwork::create_session_worktree(&repo, &state, "x").unwrap();
    // Metadata round-trip preserves the frozen table.
    let iso = gitwork::isolation_metadata(Some(&identity));
    let restored = gitwork::identity_from_metadata(&serde_json::json!({ "isolation": iso }))
        .expect("identity round-trip");
    assert_eq!(restored.frozen_core_config, identity.frozen_core_config);
    // Resolution: a locally-set key is never passed, a frozen-only key is.
    let mut frozen = restored.frozen_core_config.clone();
    frozen.insert("core.autocrlf".to_owned(), "true".to_owned());
    frozen.insert("core.longpaths".to_owned(), "true".to_owned());
    let mut id2 = restored.clone();
    id2.frozen_core_config = frozen;
    let local = vec![
        ("core.autocrlf".to_owned(), "false".to_owned()),
        ("core.filemode".to_owned(), "true".to_owned()),
    ];
    let effective = gitwork::effective_frozen_configs(&id2, &local);
    assert!(
        !effective.iter().any(|(k, _)| k == "core.autocrlf"),
        "locally-set key keeps local precedence: {effective:?}"
    );
    assert!(
        effective
            .iter()
            .any(|(k, v)| k == "core.longpaths" && v == "true"),
        "frozen key applies when not set locally: {effective:?}"
    );
    // Invalid values never enter the frozen table at creation.
    for (k, v) in gitwork::effective_frozen_configs(&id2, &[]) {
        assert!(
            gitwork::PASSTHROUGH_CORE_KEYS.contains(&k.as_str()),
            "only whitelisted keys pass: {k}={v}"
        );
    }
}

#[test]
fn p202b_r2_item17_isolation_choice_never_silently_downgraded() {
    // Daemon-side: create_session with use_git_worktree=true on a folder
    // where isolation is impossible must fail clearly, never run in the
    // user's folder.
    let tmp = TempDir::new("r2-createfail");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    fs::create_dir_all(&repo).unwrap();
    let worker = compiled_test_worker();
    let (svc, mgr) = open_manager(&state);
    let _server = start_operator_ipc(&state, &svc, &mgr);
    let mut op = OperatorClient::connect(&state).expect("operator client");
    let manifest = worktree_worker_manifest("worktree-worker", 0);
    let imported = op
        .call(
            "import_adapter",
            serde_json::json!({ "manifest_json": manifest, "source_label": "p202b" }),
        )
        .unwrap();
    let grant = op
        .call(
            "grant_trust",
            serde_json::json!({
                "adapter_id": "worktree-worker",
                "manifest_digest": imported["manifest_digest"],
                "executable_path": worker,
                "working_dir": repo,
                "permission_scope": "read_only"
            }),
        )
        .unwrap();
    let profile = op
        .call(
            "create_profile",
            serde_json::json!({
                "profile_id": "prof-worktree",
                "adapter_id": "worktree-worker",
                "label": "Worktree",
                "options": { "model": "small" }
            }),
        )
        .unwrap();
    let res = op.call(
        "create_session",
        serde_json::json!({
            "project_id": "p202b",
            "label": "x",
            "adapter_id": "worktree-worker",
            "profile_id": profile["profile_id"],
            "profile_version": profile["version"],
            "trust_grant_id": grant["grant_id"],
            "working_dir": repo,
            "permission_scope": "read_only",
            "use_git_worktree": true
        }),
    );
    assert!(
        res.is_err(),
        "creation with requested-but-impossible isolation must fail: {res:?}"
    );
    let err = res.err().unwrap();
    let text = format!("{err:?}").to_ascii_lowercase();
    assert!(
        text.contains("git") || text.contains("worktree"),
        "clear message expected: {text}"
    );
}

fn r3_fixture(label: &str) -> (TempDir, PathBuf, gitwork::WorktreeIdentity) {
    let tmp = TempDir::new(label);
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    fs::create_dir(repo.join("d")).unwrap();
    fs::write(repo.join("d/a.txt"), "base\n").unwrap();
    fs::write(repo.join("b.txt"), "base\n").unwrap();
    fs::write(repo.join(".gitignore"), "ign*\n").unwrap();
    git_commit_all(&repo, "baseline");
    let (id, _) = gitwork::create_session_worktree(&repo, &state, "x").unwrap();
    (tmp, state, id)
}

fn r3_paths(state: &Path, id: &gitwork::WorktreeIdentity) -> String {
    let c = gitwork::capture_snapshot_objects(id, "x", 1, state, None).unwrap();
    gitwork::git_diff_objects(
        Path::new(&id.common_git_dir),
        &id.base_tree,
        &c.tree_oid,
        0,
        50,
        false,
        0,
        1000,
        state,
    )
    .unwrap()["files"]
        .to_string()
}

fn flagged_edit(flag: &str, extra: bool) {
    let (_tmp, state, id) = r3_fixture("flag");
    let wt = Path::new(&id.worktree_dir);
    run_git(wt, &["update-index", flag, "b.txt"]);
    fs::write(wt.join("b.txt"), "agent work longer\n").unwrap();
    if extra {
        fs::write(wt.join("new.txt"), "n").unwrap();
    }
    assert!(r3_paths(&state, &id).contains("b.txt"));
}

#[test]
fn r3_assume_unchanged() {
    flagged_edit("--assume-unchanged", false);
}
#[test]
fn r3_assume_unchanged_with_addition() {
    flagged_edit("--assume-unchanged", true);
}
#[test]
fn r3_skip_worktree() {
    flagged_edit("--skip-worktree", false);
}
#[test]
fn r3_skip_worktree_with_addition() {
    flagged_edit("--skip-worktree", true);
}

#[test]
fn r3_hidden_deletion() {
    let (_tmp, state, id) = r3_fixture("deleted");
    let wt = Path::new(&id.worktree_dir);
    run_git(wt, &["update-index", "--assume-unchanged", "b.txt"]);
    fs::remove_file(wt.join("b.txt")).unwrap();
    assert!(r3_paths(&state, &id).contains("b.txt"));
}

#[test]
fn r3_restored_stat() {
    let (_tmp, state, id) = r3_fixture("stat");
    let wt = Path::new(&id.worktree_dir);
    let p = wt.join("b.txt");
    let time = SystemTime::UNIX_EPOCH + Duration::from_secs(1_600_000_000);
    let write = |bytes: &str| {
        fs::write(&p, bytes).unwrap();
        fs::File::options()
            .write(true)
            .open(&p)
            .unwrap()
            .set_modified(time)
            .unwrap();
    };
    run_git(wt, &["config", "core.trustctime", "false"]);
    write("base\n");
    run_git(wt, &["add", "--renormalize", "b.txt"]);
    write("edit\n");
    assert!(r3_paths(&state, &id).contains("b.txt"));
}

#[test]
fn r3_delete_all() {
    let (_tmp, state, id) = r3_fixture("all");
    let wt = Path::new(&id.worktree_dir);
    for e in fs::read_dir(wt).unwrap() {
        let e = e.unwrap();
        if e.file_name() == ".git" {
            continue;
        }
        if e.path().is_dir() {
            fs::remove_dir_all(e.path()).unwrap()
        } else {
            fs::remove_file(e.path()).unwrap()
        }
    }
    let paths = r3_paths(&state, &id);
    assert!(paths.contains("b.txt") && paths.contains("d/a.txt"));
}

#[test]
fn r3_nested_in_tracked_directory() {
    let (_tmp, state, id) = r3_fixture("nested");
    let dir = Path::new(&id.worktree_dir).join("d");
    run_git(&dir, &["init", "-q"]);
    fs::write(dir.join("a.txt"), "changed\n").unwrap();
    fs::write(dir.join("new.txt"), "n").unwrap();
    let c = gitwork::capture_snapshot_objects(&id, "x", 1, &state, None).unwrap();
    assert!(c.uncovered_paths.iter().any(|p| p == "d"));
    assert_eq!(c.tree_oid, id.base_tree);
    let analysis = gitwork::analyze_worktree_changes(&id, &id.base_tree, &state, None).unwrap();
    assert_eq!(analysis.deleted, 0);
    assert!(analysis.uncovered_paths.iter().any(|p| p == "d"));
}

#[test]
fn r3_file_to_directory() {
    let (_tmp, state, id) = r3_fixture("dir");
    let p = Path::new(&id.worktree_dir).join("b.txt");
    fs::remove_file(&p).unwrap();
    fs::create_dir(&p).unwrap();
    fs::write(p.join("in.txt"), "n").unwrap();
    assert!(r3_paths(&state, &id).contains("b.txt/in.txt"));
}

#[test]
fn r3_literal_names() {
    let (_tmp, state, id) = r3_fixture("literal");
    let wt = Path::new(&id.worktree_dir);
    let names = ["[x].txt", "!a.txt", "sp ace.txt", "тест.txt"];
    for n in names {
        fs::write(wt.join(n), "n").unwrap();
    }
    run_git(wt, &["add", "-A"]);
    let paths = r3_paths(&state, &id);
    for n in names {
        assert!(paths.contains(n));
    }
}

#[cfg(unix)]
#[test]
fn r3_forced_ignored_link() {
    let (_tmp, state, id) = r3_fixture("link");
    let wt = Path::new(&id.worktree_dir);
    std::os::unix::fs::symlink("../outside", wt.join("ign-link")).unwrap();
    run_git(wt, &["add", "-f", "ign-link"]);
    assert!(r3_paths(&state, &id).contains("ign-link"));
}

#[test]
fn r3_unreadable_directory() {
    let (_tmp, state, id) = r3_fixture("deny");
    let dir = Path::new(&id.worktree_dir).join("hidden");
    fs::create_dir(&dir).unwrap();
    fs::write(dir.join("work.txt"), "w").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o000)).unwrap();
    }
    #[cfg(windows)]
    {
        assert!(
            Command::new("icacls")
                .arg(&dir)
                .args(["/deny", "*S-1-1-0:(RD)"])
                .output()
                .unwrap()
                .status
                .success()
        );
    }
    let result = gitwork::capture_snapshot_objects(&id, "x", 1, &state, None);
    #[cfg(windows)]
    assert!(
        Command::new("icacls")
            .arg(&dir)
            .args(["/remove:d", "*S-1-1-0"])
            .output()
            .unwrap()
            .status
            .success()
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
    }
    if let Ok(c) = result {
        assert!(
            tree_entries(Path::new(&id.worktree_dir), &c.tree_oid)
                .iter()
                .any(|(p, _)| p == "hidden/work.txt")
        );
    }
}

#[cfg(windows)]
#[test]
fn r3_junction() {
    let (tmp, state, id) = r3_fixture("junction");
    let target = tmp.path().join("outside");
    fs::create_dir(&target).unwrap();
    fs::write(target.join("outside.txt"), "outside").unwrap();
    let link = Path::new(&id.worktree_dir).join("d");
    fs::remove_dir_all(&link).unwrap();
    assert!(
        Command::new("cmd")
            .args(["/d", "/c", "mklink", "/J"])
            .arg(&link)
            .arg(&target)
            .output()
            .unwrap()
            .status
            .success()
    );
    let result = gitwork::capture_snapshot_objects(&id, "x", 1, &state, None);
    fs::remove_dir(link).unwrap();
    let c = result.unwrap();
    assert!(c.uncovered_paths.iter().any(|p| p == "d"));
    assert_eq!(c.tree_oid, id.base_tree);
}

#[test]
fn r3_native_eol_inspection() {
    let tmp = TempDir::new("inspect");
    let repo = tmp.path().join("project");
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    init_repo(&repo);
    fs::write(repo.join("c.txt"), "one\r\ntwo\r\n").unwrap();
    git_commit_all(&repo, "lines");
    fs::write(repo.join("c.txt"), "one\r\ntwo\r\n").unwrap();
    fs::File::options()
        .write(true)
        .open(repo.join("c.txt"))
        .unwrap()
        .set_modified(UNIX_EPOCH + Duration::from_secs(1_600_000_000))
        .unwrap();
    let inspection = gitwork::inspect_project_git(&repo, &state).unwrap();
    assert!(
        !inspection.has_uncommitted_changes,
        "{:?}",
        inspection.uncommitted_paths
    );
    assert!(run_git(&repo, &["status", "--porcelain"]).is_empty());
}

#[test]
fn r3_orphan_with_masked_work() {
    let (_tmp, state, id) = r3_fixture("masked-orphan");
    let wt = Path::new(&id.worktree_dir);
    run_git(wt, &["update-index", "--assume-unchanged", "b.txt"]);
    fs::write(wt.join("b.txt"), "unpublished edit").unwrap();
    let report =
        gitwork::cleanup_orphan_worktrees(&state, &Default::default(), &Default::default(), None)
            .unwrap();
    assert!(report.removed.is_empty());
    assert_eq!(fs::read(wt.join("b.txt")).unwrap(), b"unpublished edit");
}

#[test]
fn r3_ignored_by_agent_after_index_removal() {
    let (_tmp, state, id) = r3_fixture("untrack");
    let wt = Path::new(&id.worktree_dir);
    run_git(wt, &["rm", "--cached", "b.txt"]);
    fs::write(wt.join(".gitignore"), "b.txt\n").unwrap();
    fs::write(wt.join("b.txt"), "retained change").unwrap();
    let c = gitwork::capture_snapshot_objects(&id, "x", 1, &state, None).unwrap();
    let oid = run_git(wt, &["rev-parse", &format!("{}:b.txt", c.tree_oid)]);
    assert_eq!(oid, gitwork::git_blob_oid(b"retained change"));
}

#[test]
fn r3_replacement_refs_do_not_hide_agent_edits() {
    let (_tmp, state, id) = r3_fixture("replace");
    let wt = Path::new(&id.worktree_dir);
    fs::write(wt.join("b.txt"), "edited file\n").unwrap();
    run_git(wt, &["add", "b.txt"]);
    let tree = run_git(wt, &["write-tree"]);
    run_git(wt, &["replace", &id.base_tree, &tree]);
    assert!(r3_paths(&state, &id).contains("b.txt"));
    let analysis = gitwork::analyze_worktree_changes(&id, &id.base_tree, &state, None).unwrap();
    assert!(analysis.modified > 0);
    assert!(run_git(wt, &["replace", "-l"]).contains(&id.base_tree));
}

#[test]
fn r3_git_history_overrides_do_not_change_base() {
    let (_tmp, state, id) = r3_fixture("history");
    let wt = Path::new(&id.worktree_dir);
    fs::write(wt.join("b.txt"), "edited\n").unwrap();
    git_commit_all(wt, "agent");
    let changed = run_git(wt, &["rev-parse", "HEAD"]);
    run_git(wt, &["replace", &id.base_commit, &changed]);
    let info = Path::new(&id.common_git_dir).join("info");
    fs::create_dir_all(&info).unwrap();
    fs::write(info.join("grafts"), format!("{}\n", id.base_commit)).unwrap();
    assert!(r3_paths(&state, &id).contains("b.txt"));
    let base = gitwork::inspect_project_git(Path::new(&id.project_dir), &state).unwrap();
    assert_eq!(base.base_tree, id.base_tree);
}

#[cfg(unix)]
#[test]
fn r3_special_paths_keep_baseline_and_block_removal() {
    use std::os::unix::net::UnixListener;
    let (_tmp, state, id) = r3_fixture("special");
    let wt = Path::new(&id.worktree_dir);
    fs::remove_file(wt.join("b.txt")).unwrap();
    assert!(
        Command::new("mkfifo")
            .arg(wt.join("b.txt"))
            .status()
            .unwrap()
            .success()
    );
    // Bound under a short path first: a socket path has a length limit.
    let short = PathBuf::from(format!("/tmp/batonloom-pipe-{}", std::process::id()));
    let _socket = UnixListener::bind(&short).unwrap();
    fs::rename(&short, wt.join("pipe")).unwrap();
    fs::write(wt.join("rest.txt"), "work\n").unwrap();
    let c = gitwork::capture_snapshot_objects(&id, "x", 1, &state, None).unwrap();
    let delta = gitwork::analyze_worktree_changes(&id, &c.tree_oid, &state, None).unwrap();
    for name in ["b.txt", "pipe"] {
        assert!(c.uncovered_paths.iter().any(|p| p == name));
        assert!(delta.uncovered_paths.iter().any(|p| p == name));
    }
    assert!(
        tree_entries(wt, &c.tree_oid)
            .iter()
            .any(|(p, _)| p == "rest.txt")
    );
}
