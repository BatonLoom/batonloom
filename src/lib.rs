pub mod adapters;
pub mod coordination;
pub mod demo;
pub mod gitwork;
pub mod ipc;
pub mod launch;
pub mod mcp;
pub mod runtime;
pub mod sessions;
pub mod storage;
pub mod tui;

/// Creates a child process without a console window. A daemon that has no console would
/// otherwise make Windows open one for every `git` or CLI call.
pub(crate) fn background_command(program: impl AsRef<std::ffi::OsStr>) -> std::process::Command {
    #[allow(unused_mut)]
    let mut cmd = std::process::Command::new(program);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }
    cmd
}
