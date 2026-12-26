//! One-command start of the working mode: default state folder and a background daemon.

use anyhow::{Context, Result, bail};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const START_TIMEOUT: Duration = Duration::from_secs(20);

/// Per-user folder for the daemon state, outside any project.
pub fn default_state_dir() -> Result<PathBuf> {
    let var = |name: &str| {
        std::env::var_os(name)
            .map(PathBuf::from)
            .filter(|p| p.is_absolute())
    };
    let dir = if cfg!(windows) {
        var("LOCALAPPDATA").map(|p| p.join("BatonLoom").join("state"))
    } else if cfg!(target_os = "macos") {
        var("HOME").map(|p| p.join("Library/Application Support/BatonLoom/state"))
    } else {
        var("XDG_STATE_HOME")
            .or_else(|| var("HOME").map(|p| p.join(".local/state")))
            .map(|p| p.join("batonloom"))
    };
    dir.context("cannot find your user folder; pass --state-dir")
}

/// Starts the daemon in the background unless one already answers. Returns true if it did.
pub fn ensure_daemon(program: &Path, state_dir: &Path) -> Result<bool> {
    let ready = || crate::ipc::operator::OperatorClient::connect(state_dir).is_ok();
    if ready() {
        return Ok(false);
    }
    if let Some(parent) = state_dir.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("cannot create '{}'", parent.display()))?;
    }
    crate::ipc::transport::validate_private_state_dir(state_dir)
        .with_context(|| format!("cannot use '{}'", state_dir.display()))?;
    let log_path = state_dir.join("daemon.log");
    let log = fs::File::options()
        .create(true)
        .append(true)
        .open(&log_path)
        .with_context(|| format!("cannot write '{}'", log_path.display()))?;
    let log_start = log.metadata()?.len() as usize;
    let mut cmd = Command::new(program);
    cmd.args(["daemon", "serve", "--operator-ipc", "--state-dir"])
        .arg(state_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(log);
    // The daemon must outlive this terminal and must not receive its Ctrl+C.
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        cmd.creation_flags(CREATE_NEW_PROCESS_GROUP | CREATE_NO_WINDOW);
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }
    let mut child = cmd.spawn().context("cannot start the BatonLoom daemon")?;
    let deadline = Instant::now() + START_TIMEOUT;
    while Instant::now() < deadline {
        if ready() {
            return Ok(true);
        }
        if let Some(status) = child.try_wait()? {
            // Another terminal may have started the daemon at the same moment.
            if ready() {
                return Ok(false);
            }
            let bytes = fs::read(&log_path).unwrap_or_default();
            let text = String::from_utf8_lossy(bytes.get(log_start..).unwrap_or_default());
            bail!(
                "the BatonLoom daemon stopped at once ({status}): {}",
                text.trim()
            );
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let _ = child.kill();
    bail!(
        "the BatonLoom daemon did not start in time; see '{}'",
        log_path.display()
    )
}
