//! Drives the chat the way a terminal does and reads what it shows.
#![allow(dead_code)]

use batonloom::tui::chat::{Chat, draw::Look};
use batonloom::tui::work::{WorkController, new_work_app_state};
use batonloom::tui::{AppState, UiAction};
use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers, MouseButton, MouseEventKind};
use std::path::Path;

pub struct Screen {
    pub chat: Chat,
    pub width: u16,
    pub height: u16,
    /// Rows printed above the live block.
    pub printed: String,
    pub live: Vec<String>,
}

impl Screen {
    pub fn new(width: u16, height: u16) -> Self {
        Self {
            chat: Chat::new(None, Some(Look::NoColor), false),
            width,
            height,
            printed: String::new(),
            live: Vec::new(),
        }
    }

    /// Draws a frame and returns everything visible, including the history.
    pub fn draw(&mut self, ui: &mut AppState) -> String {
        let (rows, live) = self.chat.view(ui, self.width, self.height);
        for row in rows.iter().chain(&live.lines) {
            assert!(row.width() <= usize::from(self.width), "too wide: {row}");
        }
        for row in rows {
            self.printed.push_str(&format!("{row}\n"));
        }
        self.live = live.lines.iter().map(ToString::to_string).collect();
        format!("{}{}", self.printed, self.live.join("\n"))
    }

    pub fn event(&mut self, ui: &mut AppState, event: Event) -> UiAction {
        self.draw(ui);
        self.chat.event(ui, &event)
    }

    pub fn key(&mut self, ui: &mut AppState, code: KeyCode) -> UiAction {
        self.event(ui, Event::Key(KeyEvent::new(code, KeyModifiers::NONE)))
    }

    pub fn paste(&mut self, ui: &mut AppState, text: &str) -> UiAction {
        self.event(ui, Event::Paste(text.to_owned()))
    }

    /// Types a line and presses Enter.
    pub fn enter(&mut self, ui: &mut AppState, line: &str) -> UiAction {
        for c in line.chars() {
            let action = self.key(ui, KeyCode::Char(c));
            assert_eq!(action, UiAction::None, "typing must not act");
        }
        self.key(ui, KeyCode::Enter)
    }

    /// Clicks the first live row that contains `text`.
    pub fn click(&mut self, ui: &mut AppState, text: &str) -> UiAction {
        let shown = self.draw(ui);
        let row = self.live.iter().position(|l| l.contains(text));
        let row = row.unwrap_or_else(|| panic!("no '{text}' in:\n{shown}"));
        self.chat
            .mouse(ui, MouseEventKind::Down(MouseButton::Left), Some(row))
    }
}

/// The chat connected to a real daemon.
pub struct Live {
    pub ui: AppState,
    pub ctrl: WorkController,
    pub screen: Screen,
}

impl Live {
    pub fn new(state: &Path, width: u16, height: u16) -> Self {
        let mut ui = new_work_app_state(true);
        let ctrl = WorkController::connect(state, &mut ui).unwrap();
        Self {
            ui,
            ctrl,
            screen: Screen::new(width, height),
        }
    }

    pub fn run(&mut self, action: UiAction) -> UiAction {
        self.ctrl.handle_action(&mut self.ui, action.clone());
        self.screen.chat.after(&mut self.ui);
        action
    }

    pub fn key(&mut self, code: KeyCode) -> UiAction {
        let action = self.screen.key(&mut self.ui, code);
        self.run(action)
    }

    pub fn enter(&mut self, line: &str) -> UiAction {
        let action = self.screen.enter(&mut self.ui, line);
        self.run(action)
    }

    pub fn click(&mut self, text: &str) -> UiAction {
        let action = self.screen.click(&mut self.ui, text);
        self.run(action)
    }

    pub fn text(&mut self) -> String {
        self.screen.draw(&mut self.ui)
    }

    /// Reads daemon events until `text` is visible.
    pub fn wait_for(&mut self, text: &str) -> String {
        let end = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            self.ctrl.poll_events(&mut self.ui);
            let shown = self.text();
            if shown.contains(text) {
                return shown;
            }
            assert!(std::time::Instant::now() < end, "no '{text}' in:\n{shown}");
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
    }

    /// Replaces the text of an open form field and presses Enter.
    pub fn fill(&mut self, text: &str) -> UiAction {
        let clear = KeyEvent::new(KeyCode::Char('u'), KeyModifiers::CONTROL);
        self.screen.event(&mut self.ui, Event::Key(clear));
        self.screen.paste(&mut self.ui, text);
        self.key(KeyCode::Enter)
    }

    pub fn select(&mut self, sid: &str) {
        self.ui.select_chat(batonloom_core::SessionId::new(sid));
    }
}
