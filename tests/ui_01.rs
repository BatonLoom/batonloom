use batonloom::runtime::{CODEX_ID, DEEPSEEK_ID, DemoRuntime, DemoRuntimeOptions};
use batonloom::tui::chat::{Chat, draw::Look, handle};
use batonloom::tui::state::TurnInfo;
use batonloom::tui::{AppState, UiAction};
use batonloom_core::{Clock, ManualClock, SessionId, SessionStatus};
use crossterm::event::{Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use rusqlite::Connection;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[path = "support/chat_ui.rs"]
mod chat_ui;
use chat_ui::Screen;

fn temp_db_path(label: &str) -> std::path::PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!("batonloom-ui01-{label}-{nanos}.db"))
}

fn cleanup_db(path: &std::path::Path) {
    let _ = std::fs::remove_file(path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
    let _ = std::fs::remove_file(batonloom::storage::lock_path_for_db(path));
}

fn demo() -> (DemoRuntime, AppState, ManualClock) {
    let clock = ManualClock::new(1_700_000_000_000);
    let rt = DemoRuntime::open(None, clock.now()).unwrap();
    let ui = rt.build_initial_ui_state(true);
    (rt, ui, clock)
}

#[test]
fn every_look_fits_every_size_and_marks_the_demo() {
    for look in Look::ALL {
        for ascii in [false, true] {
            for (w, h) in [(160, 45), (100, 30), (72, 20), (40, 10), (20, 5)] {
                let (_rt, mut ui, _) = demo();
                let mut screen = Screen::new(w, h);
                screen.chat = Chat::new(None, Some(look), ascii);
                let shown = screen.draw(&mut ui);
                assert!(shown.contains("DEMO"), "{shown}");
                if ascii {
                    let own = screen.live.join("");
                    assert!(own.is_ascii(), "{own}");
                }
                for command in ["/", "/settings", "/agents", "/help", "@"] {
                    screen.enter(&mut ui, command);
                    screen.draw(&mut ui);
                    screen.key(&mut ui, KeyCode::Esc);
                }
            }
        }
    }
}

#[test]
fn the_first_start_asks_for_a_look_once_and_settings_change_it() {
    let dir = std::env::temp_dir().join(format!("bl-look-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("ui.json");
    let (_rt, mut ui, _) = demo();
    let mut screen = Screen::new(100, 40);
    screen.chat = Chat::new(Some(file.clone()), None, false);
    if std::env::var_os("NO_COLOR").is_some_and(|v| !v.is_empty()) {
        return;
    }
    let shown = screen.draw(&mut ui);
    assert!(shown.contains("How should BatonLoom look?"), "{shown}");
    screen.key(&mut ui, KeyCode::Down);
    screen.draw(&mut ui);
    assert_eq!(screen.chat.paint.look, Look::ColorLight, "a preview");
    assert!(!file.exists(), "nothing is saved before the choice");
    screen.key(&mut ui, KeyCode::Enter);

    screen.chat = Chat::new(Some(file.clone()), None, false);
    assert!(!screen.draw(&mut ui).contains("How should"));
    assert_eq!(screen.chat.paint.look, Look::ColorLight);

    screen.enter(&mut ui, "/settings");
    screen.click(&mut ui, "Appearance");
    screen.click(&mut ui, "Minimal");
    screen.chat = Chat::new(Some(file.clone()), None, false);
    assert_eq!(screen.chat.paint.look, Look::Minimal);

    // An appearance from the command line is not saved.
    let saved = std::fs::read(&file).unwrap();
    screen.chat = Chat::new(Some(file.clone()), Some(Look::NoColor), false);
    screen.enter(&mut ui, "/settings");
    screen.click(&mut ui, "Mouse");
    assert_eq!(std::fs::read(&file).unwrap(), saved);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn only_an_explicit_enter_sends_and_only_to_the_shown_agent() {
    let (mut rt, mut ui, clock) = demo();
    let (codex, deepseek) = (SessionId::new(CODEX_ID), SessionId::new(DEEPSEEK_ID));
    let mut screen = Screen::new(100, 30);
    ui.select_chat(codex.clone());
    assert_eq!(screen.key(&mut ui, KeyCode::Enter), UiAction::None);

    // Pasted text, repeated keys, and unknown commands send nothing.
    screen.paste(&mut ui, "two\nlines");
    for kind in [KeyEventKind::Repeat, KeyEventKind::Release] {
        let key = KeyEvent::new_with_kind(KeyCode::Enter, KeyModifiers::NONE, kind);
        assert_eq!(screen.event(&mut ui, Event::Key(key)), UiAction::None);
    }
    assert!(ui.drafts[&codex].text.starts_with("two\nlines"));
    let clear = KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL);
    assert_eq!(screen.event(&mut ui, Event::Key(clear)), UiAction::None);
    assert!(ui.drafts[&codex].text.is_empty());
    assert!(!ui.should_quit);
    assert_eq!(screen.enter(&mut ui, "/plan it"), UiAction::None);
    assert!(screen.draw(&mut ui).contains("There is no command /plan"));

    // `@name` chooses the agent, with the keyboard or the mouse.
    let name = handle(&ui, &deepseek);
    screen.enter(&mut ui, &format!("@{name}"));
    assert_eq!(ui.selected_chat, deepseek);
    screen.enter(&mut ui, "/agents");
    let row = format!("@{}", handle(&ui, &codex));
    assert_eq!(screen.click(&mut ui, &row), UiAction::None);
    assert_eq!(ui.selected_chat, codex);
    assert_eq!(rt.metrics.total_dispatches(), 0);

    let send = screen.enter(&mut ui, &format!("@{name} for you"));
    let wanted = UiAction::SendHumanMessage {
        target: deepseek.clone(),
        text: "for you".to_owned(),
    };
    assert_eq!(send, wanted);
    rt.dispatch_ui_action(&mut ui, send, clock.now());
    assert_eq!(rt.metrics.dispatches_for(&deepseek), 1);
    assert_eq!(rt.metrics.dispatches_for(&codex), 0);

    // Ctrl+C asks for a second press before it quits.
    screen.event(&mut ui, Event::Key(clear));
    assert!(!ui.should_quit);
    assert_eq!(screen.event(&mut ui, Event::Key(clear)), UiAction::Quit);
}

#[test]
fn wide_text_wraps_and_the_cursor_stays_on_screen() {
    let (_rt, mut ui, _) = demo();
    let mut screen = Screen::new(40, 12);
    let wide = "Длинная кириллица こんにちは 🚀 ".repeat(4);
    screen.paste(&mut ui, &wide);
    for code in [KeyCode::End, KeyCode::Home, KeyCode::Right, KeyCode::Down] {
        for width in [40, 21, 100] {
            screen.width = width;
            screen.draw(&mut ui);
            let (_, live) = screen.chat.view(&mut ui, width, 12);
            let (line, column) = live.cursor.expect("a cursor");
            assert!(line < live.lines.len() && column < width);
        }
        screen.key(&mut ui, code);
    }
}

#[test]
fn a_storage_error_is_visible_and_retry_does_not_send_again() {
    let path = temp_db_path("storage-err");
    let clock = ManualClock::new(1_700_000_000_000);
    let options = DemoRuntimeOptions {
        queue_capacity: 8,
        busy_timeout_ms: 60,
        writer_gate: None,
    };
    let mut rt = DemoRuntime::open_with_options(Some(&path), clock.now(), options).unwrap();
    let mut ui = rt.build_initial_ui_state(true);
    let mut screen = Screen::new(100, 30);
    let locker = Connection::open(&path).unwrap();
    locker.execute_batch("BEGIN EXCLUSIVE;").unwrap();
    let send = screen.enter(&mut ui, "error-message");
    rt.dispatch_ui_action(&mut ui, send, clock.now());
    let end = std::time::Instant::now() + Duration::from_secs(3);
    while ui.storage_error.is_none() && std::time::Instant::now() < end {
        rt.drain_storage_acks(&mut ui);
        std::thread::sleep(Duration::from_millis(15));
    }
    let error = ui.storage_error.clone().expect("a storage error");
    screen.draw(&mut ui);
    let live = screen.live.join(" ");
    assert!(live.contains(&error[..20.min(error.len())]), "{live}");

    locker.execute_batch("ROLLBACK;").unwrap();
    drop(locker);
    let retry = screen.enter(&mut ui, "/retry");
    assert_eq!(retry, UiAction::RetryStorageWrites);
    let metrics = rt.metrics.clone();
    rt.dispatch_ui_action(&mut ui, retry, clock.now());
    let summary = rt.shutdown(&mut ui);
    assert_eq!((summary.pending_remaining, summary.failed_count), (0, 0));
    assert_eq!(metrics.total_dispatches(), 1);
    cleanup_db(&path);
}

#[test]
fn a_name_stays_with_its_agent_when_the_list_changes() {
    let (_rt, mut ui, _) = demo();
    let mut screen = Screen::new(100, 30);
    let mut agent = ui.sessions[0].clone();
    ui.sessions.clear();
    for (id, name) in [("a", "bob"), ("b", "bob"), ("c", "bob-2")] {
        agent.id = SessionId::new(id);
        agent.display_name = name.to_owned();
        ui.sessions.push(agent.clone());
    }
    screen.draw(&mut ui);
    let name = |ui: &AppState, id: &str| handle(ui, &SessionId::new(id));
    let before: Vec<_> = ["a", "b", "c"].map(|id| name(&ui, id)).to_vec();
    assert_eq!(before, ["bob", "bob-2", "bob-2-2"], "no name is used twice");

    ui.sessions.remove(0);
    ui.sessions.reverse();
    agent.id = SessionId::new("d");
    agent.display_name = "bob".to_owned();
    ui.sessions.insert(0, agent);
    screen.draw(&mut ui);
    assert_eq!(name(&ui, "b"), "bob-2");
    assert_eq!(name(&ui, "d"), "bob-3", "an old name is not given again");
    for to in ["bob-2", "b"] {
        let wanted = UiAction::SendHumanMessage {
            target: SessionId::new("b"),
            text: "hi".to_owned(),
        };
        assert_eq!(screen.enter(&mut ui, &format!("@{to} hi")), wanted);
    }
}

#[test]
fn escape_stops_a_turn_that_is_still_starting() {
    let (_rt, mut ui, _) = demo();
    ui.work_mode = true;
    ui.sessions.truncate(1);
    let id = ui.sessions[0].id.clone();
    ui.selected_chat = id.clone();
    let mut screen = Screen::new(100, 30);
    for (turn, created) in [("a", 2), ("b", 1)] {
        let info = TurnInfo {
            session_id: id.clone(),
            state: "queued".to_owned(),
            created,
        };
        ui.turns.insert(turn.to_owned(), info);
    }
    let stop = |turn: &str| UiAction::CancelTurn {
        session_id: id.as_str().to_owned(),
        turn_id: turn.to_owned(),
    };
    ui.sessions[0].status = SessionStatus::Idle;
    assert_eq!(screen.key(&mut ui, KeyCode::Esc), UiAction::None);
    ui.sessions[0].status = SessionStatus::Working;
    assert_eq!(screen.key(&mut ui, KeyCode::Esc), stop("b"));
    ui.turns.get_mut("a").unwrap().state = "may_have_been_sent".to_owned();
    assert_eq!(screen.key(&mut ui, KeyCode::Esc), stop("a"));
}
