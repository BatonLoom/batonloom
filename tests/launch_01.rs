use batonloom::ipc::operator::OperatorClient;
use batonloom::ipc::transport::{read_verified_owner_only_file, write_owner_only_file};
use batonloom::launch::ensure_daemon;
use serde_json::json;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("bl-launch-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn work_starts_one_background_daemon_and_reuses_it() {
    let tmp = TempDir::new("start");
    let state = tmp.0.join("new").join("state");
    let exe = Path::new(env!("CARGO_BIN_EXE_batonloom"));
    assert!(ensure_daemon(exe, &state).unwrap(), "first start");
    assert!(!ensure_daemon(exe, &state).unwrap(), "already running");
    let mut op = OperatorClient::connect(&state).unwrap();
    op.call("shutdown", json!({})).unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while OperatorClient::connect(&state).is_ok() {
        assert!(Instant::now() < deadline, "daemon did not stop");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// In an elevated Windows terminal new files belong to the Administrators group by default.
#[test]
fn private_files_belong_to_the_user_even_when_replaced() {
    let tmp = TempDir::new("owner");
    let path = tmp.0.join("secret");
    write_owner_only_file(&path, b"one", false).unwrap();
    assert_eq!(read_verified_owner_only_file(&path).unwrap(), b"one");
    #[cfg(windows)]
    {
        // Works only when elevated; otherwise the file simply stays ours.
        let _ = std::process::Command::new("icacls")
            .arg(&path)
            .args(["/setowner", "*S-1-5-32-544"])
            .output();
    }
    write_owner_only_file(&path, b"two", true).unwrap();
    assert_eq!(read_verified_owner_only_file(&path).unwrap(), b"two");
}
