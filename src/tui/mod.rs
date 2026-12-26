pub mod action;
pub mod approval_view;
pub mod chat;
pub mod inline;
pub mod run_view;
pub mod state;
pub mod team_view;
pub mod work;

pub use action::UiAction;
pub use state::{AppState, ChatEntry, PersistState, SessionDisplayMeta};
pub use work::{daemon_start_hint, run_work};

use anyhow::Result;
use crossterm::event::{
    DisableBracketedPaste, DisableMouseCapture, EnableBracketedPaste, EnableMouseCapture,
};
use crossterm::execute;
use crossterm::terminal::{disable_raw_mode, enable_raw_mode};
use std::io;

/// RAII guard that restores terminal state on normal exit, error, or panic.
pub struct TerminalGuard {
    mouse_enabled: bool,
}

impl TerminalGuard {
    pub fn enter() -> Result<Self> {
        enable_raw_mode()?;
        execute!(io::stdout(), EnableBracketedPaste)?;
        Ok(Self {
            mouse_enabled: false,
        })
    }

    pub fn set_mouse(&mut self, enabled: bool) -> Result<()> {
        if self.mouse_enabled == enabled {
            return Ok(());
        }
        let mut stdout = io::stdout();
        if enabled {
            execute!(stdout, EnableMouseCapture)?;
        } else {
            execute!(stdout, DisableMouseCapture)?;
        }
        self.mouse_enabled = enabled;
        Ok(())
    }
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        let _ = restore_terminal_best_effort();
    }
}

pub fn restore_terminal_best_effort() -> io::Result<()> {
    let mut stdout = io::stdout();
    let _ = disable_raw_mode();
    let _ = execute!(
        stdout,
        DisableMouseCapture,
        DisableBracketedPaste,
        crossterm::style::ResetColor,
        crossterm::cursor::Show
    );
    Ok(())
}
