use batonloom::runtime::{CODEX_ID, DEEPSEEK_ID, DemoRuntime, DemoRuntimeOptions};
use batonloom::storage::{SqliteStore, WriterGate};
use batonloom::tui::{AppState, PersistState, UiAction};
use batonloom_core::{
    AttemptId, Clock, CommandEnvelope, LeasePolicy, ManualClock, OfferId, RequestId, SessionId,
    TaskCommand, TaskId, TaskState,
};
use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers, MouseButton, MouseEventKind};
use rusqlite::Connection;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn temp_db_path(label: &str) -> std::path::PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!("batonloom-p1-integ-{label}-{nanos}.db"))
}

fn cleanup_db(path: &std::path::Path) {
    let _ = std::fs::remove_file(path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
    let _ = std::fs::remove_file(batonloom::storage::lock_path_for_db(path));
}

/// Checks a single passive action through the exact same dispatch path as the live loop.
#[path = "support/chat_ui.rs"]
mod chat_ui;

/// One terminal event in a chat that shares only the application state.
fn dispatch_terminal_event(ui: &mut AppState, event: Event) -> UiAction {
    chat_ui::Screen::new(100, 30).event(ui, event)
}

fn assert_passive_action(
    rt: &mut DemoRuntime,
    ui: &mut batonloom::tui::AppState,
    action: UiAction,
    expected_dispatches: usize,
    now: batonloom_core::ServerTime,
) -> Result<(), String> {
    if matches!(action, UiAction::SendHumanMessage { .. }) {
        return Err(format!("passive event unexpectedly returned {action:?}"));
    }
    rt.dispatch_ui_action(ui, action, now);
    let actual = rt.metrics.total_dispatches();
    if actual != expected_dispatches {
        return Err(format!(
            "dispatch count changed from {expected_dispatches} to {actual}"
        ));
    }
    Ok(())
}

fn apply_passive_event(
    rt: &mut DemoRuntime,
    ui: &mut batonloom::tui::AppState,
    event: Event,
    expected_dispatches: usize,
    now: batonloom_core::ServerTime,
) -> Result<(), String> {
    let action = dispatch_terminal_event(ui, event);
    assert_passive_action(rt, ui, action, expected_dispatches, now)
}

#[test]
fn r2_reopen_demo_db_restores_chat_without_duplicating_journal_or_dispatching() {
    let path = temp_db_path("r2-reopen");
    let clock = ManualClock::new(1_700_000_000_000);
    let deepseek_id = SessionId::new(DEEPSEEK_ID);
    let unique_phrase = "УНИКАЛЬНАЯ-ФРАЗА-R2-7391";

    let (events_first, ds_msgs_first, codex_msgs_first) = {
        let mut rt = DemoRuntime::open(Some(&path), clock.now()).unwrap();
        assert!(!rt.restored_from_existing_db);
        let mut ui = rt.build_initial_ui_state(true);
        let evs = rt.event_count_snapshot();

        ui.select_chat(deepseek_id.clone());
        let paste = dispatch_terminal_event(&mut ui, Event::Paste(unique_phrase.to_owned()));
        assert_eq!(paste, UiAction::None);
        let enter = dispatch_terminal_event(
            &mut ui,
            Event::Key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)),
        );
        rt.dispatch_ui_action(&mut ui, enter, clock.now());
        clock.advance_ms(1_000);
        rt.tick(&mut ui, clock.now());

        let summary = rt.shutdown(&mut ui);
        assert_eq!(summary.pending_remaining, 0);
        assert_eq!(summary.failed_count, 0);
        (
            evs,
            ui.chats[&deepseek_id].len(),
            ui.chats[&SessionId::new(CODEX_ID)].len(),
        )
    };

    // Reopen the SAME DB through DemoRuntime::open + build_initial_ui_state.
    {
        let rt2 = DemoRuntime::open(Some(&path), clock.advance_ms(5_000)).unwrap();
        assert!(rt2.restored_from_existing_db);
        assert_eq!(
            rt2.event_count_snapshot(),
            events_first,
            "journal must not duplicate"
        );
        assert_eq!(
            rt2.metrics.total_dispatches(),
            0,
            "reopen must not dispatch"
        );

        let mut ui2 = rt2.build_initial_ui_state(true);
        let ds_msgs = &ui2.chats[&deepseek_id];
        assert_eq!(
            ds_msgs.len(),
            ds_msgs_first,
            "deepseek chat history must match exactly"
        );
        assert_eq!(
            ui2.chats[&SessionId::new(CODEX_ID)].len(),
            codex_msgs_first,
            "codex chat history must not duplicate"
        );
        let hits: Vec<_> = ds_msgs
            .iter()
            .filter(|m| m.text.contains(unique_phrase))
            .collect();
        assert_eq!(
            hits.len(),
            2,
            "expected user msg + 1 simulator reply exactly once"
        );
        assert!(
            ds_msgs
                .iter()
                .all(|m| m.persist_state == PersistState::Confirmed)
        );

        let task = rt2.engine.task(&TaskId::new("task-demo-1")).unwrap();
        assert_eq!(task.state, TaskState::Done);
        let summary = rt2.shutdown(&mut ui2);
        assert_eq!(summary.pending_remaining, 0);
    }

    cleanup_db(&path);
}

#[test]
fn r2_reopen_demo_db_revokes_previous_running_lease() {
    let path = temp_db_path("r2-revoke");
    let clock = ManualClock::new(1_700_000_000_000);
    let proj = batonloom_core::ProjectId::new("demo-project");
    let run = batonloom_core::RunId::new("demo-run-1");
    let leader = SessionId::new(CODEX_ID);
    let worker = SessionId::new(DEEPSEEK_ID);

    {
        let rt = DemoRuntime::open(Some(&path), clock.now()).unwrap();
        let mut ui = rt.build_initial_ui_state(true);
        let _ = rt.shutdown(&mut ui);

        let mut store = SqliteStore::open(&path).unwrap();
        let mut eng = store
            .load_after_restart(LeasePolicy::default(), clock.now())
            .unwrap();
        store
            .execute_command(
                &mut eng,
                CommandEnvelope {
                    project_id: proj.clone(),
                    run_id: run.clone(),
                    sender: leader.clone(),
                    request_id: RequestId::new("r2-c"),
                    command: TaskCommand::CreateTask {
                        task_id: TaskId::new("task-live-2"),
                        leader_epoch: 1,
                        goal: "Active before crash".to_owned(),
                        acceptance: vec![],
                        scope: vec![],
                        dependencies: vec![],
                    },
                },
                clock.now(),
            )
            .unwrap();
        store
            .execute_command(
                &mut eng,
                CommandEnvelope {
                    project_id: proj.clone(),
                    run_id: run.clone(),
                    sender: leader,
                    request_id: RequestId::new("r2-a"),
                    command: TaskCommand::AssignTask {
                        task_id: TaskId::new("task-live-2"),
                        leader_epoch: 1,
                        expected_revision: 1,
                        target: worker.clone(),
                        offer_id: OfferId::new("off-live-2"),
                        reason: None,
                    },
                },
                clock.now(),
            )
            .unwrap();
        store
            .execute_command(
                &mut eng,
                CommandEnvelope {
                    project_id: proj,
                    run_id: run,
                    sender: worker,
                    request_id: RequestId::new("r2-cl"),
                    command: TaskCommand::ClaimTask {
                        task_id: TaskId::new("task-live-2"),
                        offer_id: OfferId::new("off-live-2"),
                        expected_revision: 2,
                        attempt_id: AttemptId::new("att-live-2"),
                    },
                },
                clock.now(),
            )
            .unwrap();
    }

    let rt2 = DemoRuntime::open(Some(&path), clock.advance_ms(2_000)).unwrap();
    assert!(rt2.restored_from_existing_db);
    let task = rt2.engine.task(&TaskId::new("task-live-2")).unwrap();
    assert_eq!(task.state, TaskState::Recovering);
    assert_eq!(task.owner_session_id, None);
    let mut ui2 = rt2.build_initial_ui_state(true);
    let _ = rt2.shutdown(&mut ui2);

    cleanup_db(&path);
}

#[test]
fn r3_writer_delay_keeps_ui_responsive_and_flushes_on_shutdown() {
    let path = temp_db_path("r3-delay");
    let clock = ManualClock::new(1_700_000_000_000);
    let gate = WriterGate::paused();

    let mut rt = DemoRuntime::open_with_options(
        Some(&path),
        clock.now(),
        DemoRuntimeOptions {
            queue_capacity: 8,
            busy_timeout_ms: 150,
            writer_gate: Some(gate.clone()),
        },
    )
    .unwrap();
    let mut ui = rt.build_initial_ui_state(true);
    let target = SessionId::new(DEEPSEEK_ID);
    ui.select_chat(target.clone());

    // Enqueue a message while the writer thread is paused — UI must NOT block!
    rt.dispatch_ui_action(
        &mut ui,
        UiAction::SendHumanMessage {
            target: target.clone(),
            text: "Message during DB delay".to_owned(),
        },
        clock.now(),
    );
    assert_eq!(ui.unconfirmed_writes, 1);
    assert_eq!(
        ui.chats[&target].back().unwrap().persist_state,
        PersistState::Pending
    );

    // Focus switching and rendering stay completely responsive while paused.
    apply_passive_event(
        &mut rt,
        &mut ui,
        Event::Key(KeyEvent::new(KeyCode::Tab, KeyModifiers::NONE)),
        1,
        clock.now(),
    )
    .unwrap();
    chat_ui::Screen::new(120, 30).draw(&mut ui);

    // Release writer, flush on shutdown, and confirm message is readable on reopen.
    gate.release();
    let summary = rt.shutdown(&mut ui);
    assert_eq!(summary.pending_remaining, 0);
    assert_eq!(summary.failed_count, 0);

    let store = SqliteStore::open(&path).unwrap();
    let msgs = store.load_chat_messages(&target).unwrap();
    assert!(msgs.iter().any(|m| m.text == "Message during DB delay"));
    drop(store);
    cleanup_db(&path);
}

#[test]
fn r3_busy_locked_db_surfaces_error_and_retry_does_not_redispatch_agent() {
    let path = temp_db_path("r3-busy");
    let clock = ManualClock::new(1_700_000_000_000);
    let target = SessionId::new(DEEPSEEK_ID);

    let mut rt = DemoRuntime::open_with_options(
        Some(&path),
        clock.now(),
        DemoRuntimeOptions {
            queue_capacity: 8,
            busy_timeout_ms: 80,
            writer_gate: None,
        },
    )
    .unwrap();
    let mut ui = rt.build_initial_ui_state(true);
    ui.select_chat(target.clone());

    // Hold an external EXCLUSIVE write lock on the DB file.
    let locker = Connection::open(&path).unwrap();
    locker.execute_batch("BEGIN EXCLUSIVE;").unwrap();

    rt.dispatch_ui_action(
        &mut ui,
        UiAction::SendHumanMessage {
            target: target.clone(),
            text: "Write while DB is busy".to_owned(),
        },
        clock.now(),
    );
    assert_eq!(rt.metrics.total_dispatches(), 1);

    // Wait briefly for the background writer's short busy_timeout to emit Failed ack.
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while std::time::Instant::now() < deadline && ui.storage_error.is_none() {
        rt.drain_storage_acks(&mut ui);
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(
        ui.storage_error.is_some(),
        "expected visible storage error while DB is locked"
    );
    assert!(matches!(
        ui.chats[&target].back().unwrap().persist_state,
        PersistState::Failed(_)
    ));

    // Focus switching still works while error is active.
    apply_passive_event(
        &mut rt,
        &mut ui,
        Event::Key(KeyEvent::new(KeyCode::Tab, KeyModifiers::NONE)),
        1,
        clock.now(),
    )
    .unwrap();

    // Release external lock and retry ONLY the DB write.
    locker.execute_batch("ROLLBACK;").unwrap();
    drop(locker);

    let metrics = rt.metrics.clone();
    rt.retry_unconfirmed_writes(&mut ui);
    let summary = rt.shutdown(&mut ui);
    assert_eq!(summary.pending_remaining, 0);
    assert_eq!(summary.failed_count, 0);
    assert_eq!(
        metrics.total_dispatches(),
        1,
        "retrying DB save must NEVER re-dispatch to the agent"
    );

    let store = SqliteStore::open(&path).unwrap();
    let msgs = store.load_chat_messages(&target).unwrap();
    assert!(msgs.iter().any(|m| m.text == "Write while DB is busy"));
    drop(store);
    cleanup_db(&path);
}

#[test]
fn r3_bounded_queue_overflow_reports_explicit_error_without_silent_drop() {
    let clock = ManualClock::new(1_700_000_000_000);
    let gate = WriterGate::paused();
    let mut rt = DemoRuntime::open_with_options(
        None,
        clock.now(),
        DemoRuntimeOptions {
            queue_capacity: 1,
            busy_timeout_ms: 100,
            writer_gate: Some(gate.clone()),
        },
    )
    .unwrap();
    let mut ui = rt.build_initial_ui_state(true);
    let target = SessionId::new(DEEPSEEK_ID);
    ui.select_chat(target.clone());

    // Push enough writes to overflow capacity=1 while the writer is paused.
    for i in 0..4 {
        rt.dispatch_ui_action(
            &mut ui,
            UiAction::SendHumanMessage {
                target: target.clone(),
                text: format!("overflow-{i}"),
            },
            clock.now(),
        );
    }
    assert!(ui.storage_error.is_some());
    assert!(
        ui.storage_error
            .as_deref()
            .unwrap()
            .contains("queue is full")
    );
    assert!(rt.storage.failed_count() >= 1);

    // After releasing the gate, retrying drains the bounded queue (capacity=1)
    // without losing any message and without re-dispatching to the agent.
    let metrics = rt.metrics.clone();
    gate.release();
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while std::time::Instant::now() < deadline && rt.storage.unconfirmed_count() > 0 {
        rt.drain_storage_acks(&mut ui);
        if rt.storage.failed_count() > 0 {
            rt.retry_unconfirmed_writes(&mut ui);
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let summary = rt.shutdown(&mut ui);
    assert_eq!(summary.pending_remaining, 0);
    assert_eq!(summary.failed_count, 0);
    assert_eq!(metrics.total_dispatches(), 4);
}

#[test]
fn r4_one_explicit_send_and_strict_passive_guard_on_same_dispatch_path() {
    let clock = ManualClock::new(1_700_000_000_000);
    let mut rt = DemoRuntime::open(None, clock.now()).unwrap();
    let mut ui = rt.build_initial_ui_state(true);
    let codex_id = SessionId::new(CODEX_ID);
    let deepseek_id = SessionId::new(DEEPSEEK_ID);
    let mut screen = chat_ui::Screen::new(100, 30);

    ui.select_chat(deepseek_id.clone());
    assert_eq!(
        screen.paste(&mut ui, "One explicit request"),
        UiAction::None
    );
    assert_eq!(ui.drafts[&deepseek_id].text, "One explicit request");
    assert_eq!(rt.metrics.total_dispatches(), 0);
    let send = screen.key(&mut ui, KeyCode::Enter);
    assert_eq!(
        send,
        UiAction::SendHumanMessage {
            target: deepseek_id.clone(),
            text: "One explicit request".to_owned(),
        }
    );
    rt.dispatch_ui_action(&mut ui, send, clock.now());
    assert_eq!(rt.metrics.total_dispatches(), 1);

    // Moving around, opening lists, choosing agents, and drawing send nothing.
    let mut passive = |screen: &mut chat_ui::Screen, ui: &mut AppState, action: UiAction| {
        assert_passive_action(&mut rt, ui, action, 1, clock.now()).unwrap();
        screen.draw(ui);
    };
    for code in [
        KeyCode::Tab,
        KeyCode::Up,
        KeyCode::Down,
        KeyCode::Esc,
        KeyCode::Home,
        KeyCode::PageUp,
        KeyCode::F(1),
    ] {
        let action = screen.key(&mut ui, code);
        passive(&mut screen, &mut ui, action);
    }
    for command in ["/settings", "/agents", "/help", "@"] {
        let action = screen.enter(&mut ui, command);
        passive(&mut screen, &mut ui, action);
        let action = screen.key(&mut ui, KeyCode::Esc);
        passive(&mut screen, &mut ui, action);
    }
    for kind in [
        MouseEventKind::Moved,
        MouseEventKind::ScrollUp,
        MouseEventKind::ScrollDown,
        MouseEventKind::Down(MouseButton::Left),
    ] {
        for line in 0..6 {
            let action = screen.chat.mouse(&mut ui, kind, Some(line));
            passive(&mut screen, &mut ui, action);
        }
    }
    for (w, h) in [(100, 30), (72, 20), (30, 8), (160, 45)] {
        (screen.width, screen.height) = (w, h);
        screen.draw(&mut ui);
    }
    for _ in 0..18 {
        clock.advance_ms(10_000);
        rt.tick(&mut ui, clock.now());
    }
    assert_eq!(rt.metrics.total_dispatches(), 1);
    assert_eq!(rt.metrics.dispatches_for(&deepseek_id), 1);
    assert_eq!(rt.metrics.dispatches_for(&codex_id), 0);
}

#[test]
fn r4_passive_guard_fails_on_unexpected_dispatch() {
    let clock = ManualClock::new(1_700_000_000_000);
    let mut rt = DemoRuntime::open(None, clock.now()).unwrap();
    let mut ui = rt.build_initial_ui_state(true);

    let fake_regression = UiAction::SendHumanMessage {
        target: SessionId::new(DEEPSEEK_ID),
        text: "accidental".to_owned(),
    };
    let result = assert_passive_action(&mut rt, &mut ui, fake_regression, 0, clock.now());
    assert!(
        result.is_err(),
        "passive guard MUST turn red if a passive step emits SendHumanMessage"
    );
}
#[test]
fn reply_routes_to_original_recipient_after_focus_switch_and_treats_text_as_inert() {
    let clock = ManualClock::new(1_700_000_000_000);
    let mut rt = DemoRuntime::open(None, clock.now()).unwrap();
    let mut ui = rt.build_initial_ui_state(true);

    let codex_id = SessionId::new(CODEX_ID);
    let deepseek_id = SessionId::new(DEEPSEEK_ID);
    let codex_initial = ui.chats[&codex_id].len();
    let deepseek_initial = ui.chats[&deepseek_id].len();

    ui.select_chat(deepseek_id.clone());
    let payload = "Привет $(whoami); rm -rf / && echo hacked".to_owned();
    let paste = dispatch_terminal_event(&mut ui, Event::Paste(payload));
    assert_eq!(paste, UiAction::None);
    let enter = dispatch_terminal_event(
        &mut ui,
        Event::Key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)),
    );
    rt.dispatch_ui_action(&mut ui, enter, clock.now());

    // Switch focus and active chat to Codex BEFORE reply arrives.
    ui.select_chat(codex_id.clone());
    apply_passive_event(
        &mut rt,
        &mut ui,
        Event::Key(KeyEvent::new(KeyCode::Tab, KeyModifiers::NONE)),
        1,
        clock.now(),
    )
    .unwrap();

    clock.advance_ms(1_000);
    rt.tick(&mut ui, clock.now());

    assert_eq!(ui.chats[&codex_id].len(), codex_initial);
    assert_eq!(ui.chats[&deepseek_id].len(), deepseek_initial + 2);
    let reply = ui.chats[&deepseek_id].back().unwrap();
    assert!(
        reply
            .text
            .contains("External commands and the network were not called")
    );
    assert!(reply.text.contains("$(whoami)"));

    let summary = rt.shutdown(&mut ui);
    assert_eq!(summary.pending_remaining, 0);
    assert_eq!(summary.failed_count, 0);
}

#[test]
fn r6_retry_after_db_lock_preserves_chronology_across_reopen_and_utc_rollback() {
    let path = temp_db_path("r6-chronology");
    let clock = ManualClock::new(1_700_000_000_000);
    let deepseek_id = SessionId::new(DEEPSEEK_ID);

    // 1. Open demo with a new temp DB and hold an EXCLUSIVE write lock in a second connection.
    {
        let mut rt = DemoRuntime::open_with_options(
            Some(&path),
            clock.now(),
            DemoRuntimeOptions {
                queue_capacity: 16,
                busy_timeout_ms: 60,
                writer_gate: None,
            },
        )
        .unwrap();
        let mut ui = rt.build_initial_ui_state(true);
        ui.select_chat(deepseek_id.clone());

        let locker = Connection::open(&path).unwrap();
        locker.execute_batch("BEGIN EXCLUSIVE;").unwrap();

        // 2. Send Earlier1, advance for reply, and wait until BOTH writes fail due to DB lock.
        let p1 = dispatch_terminal_event(&mut ui, Event::Paste("Earlier1".to_owned()));
        assert_eq!(p1, UiAction::None);
        let e1 = dispatch_terminal_event(
            &mut ui,
            Event::Key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)),
        );
        rt.dispatch_ui_action(&mut ui, e1, clock.now());
        clock.advance_ms(1_000);
        rt.tick(&mut ui, clock.now());

        let fail_deadline = std::time::Instant::now() + Duration::from_secs(3);
        while std::time::Instant::now() < fail_deadline && rt.storage.failed_count() < 2 {
            rt.drain_storage_acks(&mut ui);
            std::thread::sleep(Duration::from_millis(15));
        }
        assert_eq!(
            rt.storage.failed_count(),
            2,
            "both Earlier1 and its reply must fail while DB is locked"
        );

        // 3. Release lock, jump UTC backward by 1 hour to prove ordering does not rely on UTC.
        locker.execute_batch("ROLLBACK;").unwrap();
        drop(locker);
        clock.jump_utc_only(-3_600_000);

        // 4. Send Later2 and wait until BOTH Later2 and its reply are committed BEFORE retry.
        let p2 = dispatch_terminal_event(&mut ui, Event::Paste("Later2".to_owned()));
        assert_eq!(p2, UiAction::None);
        let e2 = dispatch_terminal_event(
            &mut ui,
            Event::Key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)),
        );
        rt.dispatch_ui_action(&mut ui, e2, clock.now());
        clock.advance_ms(1_000);
        rt.tick(&mut ui, clock.now());

        let commit_deadline = std::time::Instant::now() + Duration::from_secs(3);
        while std::time::Instant::now() < commit_deadline && rt.storage.unconfirmed_count() > 2 {
            rt.drain_storage_acks(&mut ui);
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(
            rt.storage.unconfirmed_count(),
            2,
            "Later2 and its reply should commit while Earlier1 pair awaits retry"
        );

        // 5. Retry failed writes via the exact RetryStorageWrites action; no extra agent dispatch.
        rt.dispatch_ui_action(&mut ui, UiAction::RetryStorageWrites, clock.now());
        let retry_deadline = std::time::Instant::now() + Duration::from_secs(3);
        while std::time::Instant::now() < retry_deadline && rt.storage.unconfirmed_count() > 0 {
            rt.drain_storage_acks(&mut ui);
            std::thread::sleep(Duration::from_millis(10));
        }
        let metrics = rt.metrics.clone();
        let summary = rt.shutdown(&mut ui);
        assert!(!summary.timed_out);
        assert_eq!(summary.pending_remaining, 0);
        assert_eq!(summary.failed_count, 0);
        assert_eq!(
            metrics.total_dispatches(),
            2,
            "retry must never re-dispatch to simulator"
        );
    }

    // 6. Reopen through DemoRuntime::open and verify displayed chronology and continued numbering.
    {
        let mut rt2 = DemoRuntime::open(Some(&path), clock.now()).unwrap();
        assert!(rt2.restored_from_existing_db);
        assert_eq!(rt2.metrics.total_dispatches(), 0);
        let mut ui2 = rt2.build_initial_ui_state(true);
        let msgs = &ui2.chats[&deepseek_id];
        assert_eq!(
            msgs.len(),
            5,
            "expected seed + Earlier1 + reply + Later2 + reply"
        );
        assert!(msgs[0].text.contains("DEMO mode"));
        assert_eq!(msgs[1].text, "Earlier1");
        assert!(msgs[2].text.contains("Earlier1"));
        assert!(!msgs[2].is_user);
        assert_eq!(msgs[3].text, "Later2");
        assert!(msgs[4].text.contains("Later2"));
        assert!(!msgs[4].is_user);

        // Send AfterReopen3 with identical UTC timestamp and verify sequence continues at end.
        ui2.select_chat(deepseek_id.clone());
        let p3 = dispatch_terminal_event(&mut ui2, Event::Paste("AfterReopen3".to_owned()));
        assert_eq!(p3, UiAction::None);
        let e3 = dispatch_terminal_event(
            &mut ui2,
            Event::Key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)),
        );
        rt2.dispatch_ui_action(&mut ui2, e3, clock.now());
        let s2 = rt2.shutdown(&mut ui2);
        assert!(!s2.timed_out);
        assert_eq!(s2.pending_remaining, 0);
    }

    let store = SqliteStore::open(&path).unwrap();
    let final_msgs = store.load_chat_messages(&deepseek_id).unwrap();
    assert_eq!(final_msgs.len(), 6);
    assert_eq!(final_msgs[1].text, "Earlier1");
    assert_eq!(final_msgs[3].text, "Later2");
    assert_eq!(final_msgs[5].text, "AfterReopen3");
    assert!(final_msgs[1].chat_seq < final_msgs[2].chat_seq);
    assert!(final_msgs[2].chat_seq < final_msgs[3].chat_seq);
    assert!(final_msgs[3].chat_seq < final_msgs[4].chat_seq);
    assert!(final_msgs[4].chat_seq < final_msgs[5].chat_seq);
    drop(store);
    cleanup_db(&path);
}

#[test]
fn r7_runtime_shutdown_and_drop_bounded_with_full_queue_and_paused_writer() {
    let clock = ManualClock::new(1_700_000_000_000);
    let target = SessionId::new(DEEPSEEK_ID);

    // Case A: explicit shutdown_with_timeout with capacity=1 and paused writer.
    {
        let gate = WriterGate::paused();
        let mut rt = DemoRuntime::open_with_options(
            None,
            clock.now(),
            DemoRuntimeOptions {
                queue_capacity: 1,
                busy_timeout_ms: 80,
                writer_gate: Some(gate.clone()),
            },
        )
        .unwrap();
        let mut ui = rt.build_initial_ui_state(true);
        let exit = rt.storage.exit_signal();
        let metrics = rt.metrics.clone();
        ui.select_chat(target.clone());
        for i in 0..3 {
            rt.dispatch_ui_action(
                &mut ui,
                UiAction::SendHumanMessage {
                    target: target.clone(),
                    text: format!("shut-{i}"),
                },
                clock.now(),
            );
        }

        let start = std::time::Instant::now();
        let summary = rt.shutdown_with_timeout(&mut ui, Duration::from_millis(120));
        assert!(start.elapsed() < Duration::from_millis(600));
        assert!(summary.timed_out);
        assert!(summary.pending_remaining >= 2);
        assert_eq!(metrics.total_dispatches(), 3);

        gate.release();
        assert!(exit.wait_until_exited(Duration::from_secs(2)));
    }

    // Case B: Drop with capacity=1 and paused writer.
    {
        let gate = WriterGate::paused();
        let mut rt = DemoRuntime::open_with_options(
            None,
            clock.now(),
            DemoRuntimeOptions {
                queue_capacity: 1,
                busy_timeout_ms: 80,
                writer_gate: Some(gate.clone()),
            },
        )
        .unwrap();
        let mut ui = rt.build_initial_ui_state(true);
        let exit = rt.storage.exit_signal();
        let metrics = rt.metrics.clone();
        ui.select_chat(target.clone());
        for i in 0..3 {
            rt.dispatch_ui_action(
                &mut ui,
                UiAction::SendHumanMessage {
                    target: target.clone(),
                    text: format!("drop-{i}"),
                },
                clock.now(),
            );
        }

        let start = std::time::Instant::now();
        drop(rt);
        assert!(start.elapsed() < Duration::from_millis(600));
        assert_eq!(metrics.total_dispatches(), 3);

        gate.release();
        assert!(exit.wait_until_exited(Duration::from_secs(2)));
    }
}

#[test]
fn r8_two_processes_same_db_rejected_before_init_and_reopen_works_after_release() {
    let path = temp_db_path("r8-two-proc");
    let other_path = temp_db_path("r8-other-proc");
    let clock = ManualClock::new(1_700_000_000_000);
    let deepseek_id = SessionId::new(DEEPSEEK_ID);
    let bin = env!("CARGO_BIN_EXE_batonloom");

    {
        let mut rt = DemoRuntime::open(Some(&path), clock.now()).unwrap();
        let mut ui = rt.build_initial_ui_state(true);
        ui.select_chat(deepseek_id.clone());
        let p = dispatch_terminal_event(&mut ui, Event::Paste("window1".to_owned()));
        assert_eq!(p, UiAction::None);
        let e = dispatch_terminal_event(
            &mut ui,
            Event::Key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)),
        );
        rt.dispatch_ui_action(&mut ui, e, clock.now());
        clock.advance_ms(1_000);
        rt.tick(&mut ui, clock.now());

        let wait_dl = std::time::Instant::now() + Duration::from_secs(3);
        while std::time::Instant::now() < wait_dl && rt.storage.unconfirmed_count() > 0 {
            rt.drain_storage_acks(&mut ui);
            std::thread::sleep(Duration::from_millis(10));
        }

        // Competing check --db with ABSOLUTE path must fail with non-zero exit & clear error.
        let out_abs = std::process::Command::new(bin)
            .args(["check", "--db", path.to_str().unwrap()])
            .output()
            .unwrap();
        assert!(!out_abs.status.success(), "competing check (abs) must fail");
        let stderr_abs = String::from_utf8_lossy(&out_abs.stderr);
        assert!(
            stderr_abs.contains("already in use"),
            "unexpected stderr (abs): {stderr_abs}"
        );

        // Competing check --db with RELATIVE path must also fail.
        let parent = path.parent().unwrap();
        let fname = path.file_name().unwrap().to_str().unwrap();
        let out_rel = std::process::Command::new(bin)
            .current_dir(parent)
            .args(["check", "--db", fname])
            .output()
            .unwrap();
        assert!(!out_rel.status.success(), "competing check (rel) must fail");
        let stderr_rel = String::from_utf8_lossy(&out_rel.stderr);
        assert!(
            stderr_rel.contains("already in use"),
            "unexpected stderr (rel): {stderr_rel}"
        );

        // Competing demo --db must fail with the lock error (even without TTY).
        let out_demo = std::process::Command::new(bin)
            .args(["demo", "--db", path.to_str().unwrap()])
            .output()
            .unwrap();
        assert!(!out_demo.status.success(), "competing demo must fail");
        let stderr_demo = String::from_utf8_lossy(&out_demo.stderr);
        assert!(
            stderr_demo.contains("already in use"),
            "unexpected stderr (demo): {stderr_demo}"
        );

        // Distinct DB file works concurrently without interference.
        let out_other = std::process::Command::new(bin)
            .args(["check", "--db", other_path.to_str().unwrap()])
            .output()
            .unwrap();
        assert!(
            out_other.status.success(),
            "distinct DB should succeed concurrently: {}",
            String::from_utf8_lossy(&out_other.stderr)
        );

        let summary = rt.shutdown(&mut ui);
        assert!(!summary.timed_out);
        assert_eq!(summary.pending_remaining, 0);
        assert_eq!(summary.failed_count, 0);
    }

    // After owner exits, reopening works cleanly and preserves window1.
    {
        let rt2 = DemoRuntime::open(Some(&path), clock.advance_ms(1_000)).unwrap();
        assert!(rt2.restored_from_existing_db);
        let mut ui2 = rt2.build_initial_ui_state(true);
        let msgs = &ui2.chats[&deepseek_id];
        assert!(msgs.iter().any(|m| m.text == "window1"));
        let summary = rt2.shutdown(&mut ui2);
        assert!(!summary.timed_out);
    }

    // And a second OS process can now run check --db cleanly after release.
    let out_after = std::process::Command::new(bin)
        .args(["check", "--db", path.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(
        out_after.status.success(),
        "check after release should succeed: {}",
        String::from_utf8_lossy(&out_after.stderr)
    );

    cleanup_db(&path);
    cleanup_db(&other_path);
}

#[test]
fn r8_lock_held_until_delayed_writer_actually_exits() {
    let path = temp_db_path("r8-delayed-lock");
    let clock = ManualClock::new(1_700_000_000_000);
    let gate = WriterGate::paused();
    let target = SessionId::new(DEEPSEEK_ID);
    let bin = env!("CARGO_BIN_EXE_batonloom");

    let mut rt = DemoRuntime::open_with_options(
        Some(&path),
        clock.now(),
        DemoRuntimeOptions {
            queue_capacity: 4,
            busy_timeout_ms: 80,
            writer_gate: Some(gate.clone()),
        },
    )
    .unwrap();
    let mut ui = rt.build_initial_ui_state(true);
    let exit = rt.storage.exit_signal();
    ui.select_chat(target.clone());
    rt.dispatch_ui_action(
        &mut ui,
        UiAction::SendHumanMessage {
            target: target.clone(),
            text: "held-until-exit".to_owned(),
        },
        clock.now(),
    );

    // Shutdown times out while the writer is still paused on the gate.
    let summary = rt.shutdown_with_timeout(&mut ui, Duration::from_millis(100));
    assert!(summary.timed_out);
    assert!(!exit.is_exited());

    // While the delayed writer thread is still alive, lock MUST remain held
    // for BOTH in-process open and a competing OS process.
    assert!(DemoRuntime::open(Some(&path), clock.now()).is_err());
    let out = std::process::Command::new(bin)
        .args(["check", "--db", path.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("already in use"));

    // Release gate and wait until the worker truly exits; lock must now be free.
    gate.release();
    assert!(exit.wait_until_exited(Duration::from_secs(2)));

    let rt2 = DemoRuntime::open(Some(&path), clock.now()).unwrap();
    let mut ui2 = rt2.build_initial_ui_state(true);
    let _ = rt2.shutdown(&mut ui2);
    cleanup_db(&path);
}

#[test]
fn r8_conflicting_client_msg_id_through_actor_surfaces_visible_error() {
    let store = SqliteStore::open_in_memory().unwrap();
    let s1 = SessionId::new(DEEPSEEK_ID);
    store
        .append_chat_message_ordered(&s1, "You", true, "window1", 100, 3, "u-3")
        .unwrap();

    let mut actor = batonloom::storage::StorageActor::spawn(store);
    let (_pid, enq_err) = actor.try_append_chat(s1.clone(), "You", true, "window2", 200, 3, "u-3");
    assert!(enq_err.is_none());

    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while std::time::Instant::now() < deadline && actor.failed_count() == 0 {
        let _ = actor.poll_acks();
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(actor.failed_count(), 1);
    assert!(
        actor
            .last_error()
            .is_some_and(|e| e.contains("client_msg_id conflict"))
    );
    let summary = actor.flush_and_shutdown(Duration::from_secs(1));
    assert_eq!(summary.failed_count, 1);
}

#[test]
fn sec01_sqlite_denies_switch_leader_and_preserves_state_and_restart_semantics() {
    use batonloom::storage::StorageError;
    use batonloom_core::{
        CommandReceipt, CoreEngine, ErrorCode, IdempotencyKey, IdempotencyRecord, ProjectId,
        QuotaSignal, Run, RunId, RunStatus, SessionCapabilities, SessionInfo, SessionStatus,
        engine::canonical_payload_digest,
    };

    let path = temp_db_path("sec01");
    cleanup_db(&path);
    let clock = ManualClock::new(1_700_000_000_000);

    let proj = ProjectId::new("proj-sec01");
    let run1 = RunId::new("run-1");
    let run2 = RunId::new("run-2");
    let leader1 = SessionId::new("sim-codex");
    let worker1 = SessionId::new("sim-deepseek");
    let leader2 = SessionId::new("sim-run2-leader");

    let mut engine = CoreEngine::new(LeasePolicy::default());
    engine.register_run(Run {
        id: run1.clone(),
        project_id: proj.clone(),
        goal: "Run 1".to_owned(),
        leader_session_id: Some(leader1.clone()),
        leader_epoch: 1,
        next_seq: 1,
        status: RunStatus::Active,
    });
    engine.register_run(Run {
        id: run2.clone(),
        project_id: proj.clone(),
        goal: "Run 2".to_owned(),
        leader_session_id: Some(leader2.clone()),
        leader_epoch: 4,
        next_seq: 1,
        status: RunStatus::Active,
    });
    for (id, is_leader) in [(&leader1, true), (&worker1, false), (&leader2, true)] {
        engine.register_session(SessionInfo {
            id: id.clone(),
            display_name: id.as_str().to_owned(),
            client_kind: "sim".to_owned(),
            model_label: "local-sim".to_owned(),
            is_leader,
            status: SessionStatus::Idle,
            capabilities: SessionCapabilities::simulator(),
            quota: QuotaSignal::Unknown {
                reason: "none".to_owned(),
            },
        });
    }

    // Create, assign, and claim an unrelated task to confirm restart lease revocation stays intact.
    engine
        .apply(
            CommandEnvelope {
                project_id: proj.clone(),
                run_id: run1.clone(),
                sender: leader1.clone(),
                request_id: RequestId::new("req-create"),
                command: TaskCommand::CreateTask {
                    task_id: TaskId::new("t-sec01"),
                    leader_epoch: 1,
                    goal: "Keep restart semantics".to_owned(),
                    acceptance: vec!["ok".to_owned()],
                    scope: vec!["src/".to_owned()],
                    dependencies: vec![],
                },
            },
            clock.now(),
        )
        .unwrap();
    engine
        .apply(
            CommandEnvelope {
                project_id: proj.clone(),
                run_id: run1.clone(),
                sender: leader1.clone(),
                request_id: RequestId::new("req-assign"),
                command: TaskCommand::AssignTask {
                    task_id: TaskId::new("t-sec01"),
                    leader_epoch: 1,
                    expected_revision: 1,
                    target: worker1.clone(),
                    offer_id: OfferId::new("off-sec01"),
                    reason: None,
                },
            },
            clock.now(),
        )
        .unwrap();
    engine
        .apply(
            CommandEnvelope {
                project_id: proj.clone(),
                run_id: run1.clone(),
                sender: worker1.clone(),
                request_id: RequestId::new("req-claim"),
                command: TaskCommand::ClaimTask {
                    task_id: TaskId::new("t-sec01"),
                    offer_id: OfferId::new("off-sec01"),
                    expected_revision: 2,
                    attempt_id: AttemptId::new("att-sec01"),
                },
            },
            clock.now(),
        )
        .unwrap();

    // Inject a legacy SwitchLeader idempotency record into the initial snapshot.
    let legacy_cmd = TaskCommand::SwitchLeader {
        expected_leader_epoch: 1,
        new_leader: Some(worker1.clone()),
    };
    let legacy_req = RequestId::new("req-legacy-switch");
    let mut snap = engine.export_snapshot();
    let legacy_key = IdempotencyKey {
        project_id: proj.clone(),
        run_id: run1.clone(),
        sender: leader1.clone(),
        request_id: legacy_req.clone(),
    };
    snap.idempotency.insert(
        legacy_key.clone(),
        IdempotencyRecord {
            key: legacy_key,
            payload_digest: canonical_payload_digest(&legacy_cmd),
            receipt: CommandReceipt {
                task_id: None,
                state: None,
                revision: None,
                epoch: None,
                leader_epoch: 2,
                offer_id: None,
                attempt_id: None,
                lease_expires_at_utc_ms: None,
                replayed: false,
            },
            recorded_at_utc_ms: clock.now().utc_ms,
        },
    );
    engine = CoreEngine::from_snapshot(snap);

    let mut store = SqliteStore::open(&path).unwrap();
    store.persist_snapshot(&engine.export_snapshot()).unwrap();

    let raw_before = store.read_raw_snapshot(LeasePolicy::default()).unwrap();
    let events_before = raw_before.events.len();
    let idem_before = raw_before.idempotency.len();

    let attempts = vec![
        (
            worker1.clone(),
            RequestId::new("r1"),
            1,
            Some(worker1.clone()),
        ),
        (
            leader1.clone(),
            RequestId::new("r2"),
            1,
            Some(worker1.clone()),
        ),
        (leader1.clone(), RequestId::new("r3"), 1, None),
        (
            leader1.clone(),
            RequestId::new("r4"),
            1,
            Some(SessionId::new("sim-ghost")),
        ),
        (
            leader1.clone(),
            RequestId::new("r5"),
            999,
            Some(worker1.clone()),
        ),
        (leader1.clone(), legacy_req, 1, Some(worker1)),
    ];
    for (sender, request_id, expected_leader_epoch, new_leader) in attempts {
        let env = CommandEnvelope {
            project_id: proj.clone(),
            run_id: run1.clone(),
            sender,
            request_id,
            command: TaskCommand::SwitchLeader {
                expected_leader_epoch,
                new_leader,
            },
        };
        match store.execute_command(&mut engine, env, clock.now()) {
            Err(StorageError::Core(err)) => assert_eq!(err.code, ErrorCode::PolicyDenied),
            other => panic!("expected PolicyDenied from SQLite path, got {other:?}"),
        }
    }

    let raw_after = store.read_raw_snapshot(LeasePolicy::default()).unwrap();
    assert_eq!(raw_after.events.len(), events_before);
    assert_eq!(raw_after.idempotency.len(), idem_before);
    assert_eq!(
        raw_after.runs[&run1].leader_session_id,
        Some(leader1.clone())
    );
    assert_eq!(raw_after.runs[&run1].leader_epoch, 1);
    assert_eq!(raw_after.runs[&run1].status, RunStatus::Active);
    assert_eq!(
        raw_after.runs[&run2].leader_session_id,
        Some(leader2.clone())
    );
    assert_eq!(raw_after.runs[&run2].leader_epoch, 4);
    assert!(raw_after.sessions[&leader1].is_leader);
    assert!(raw_after.sessions[&leader2].is_leader);
    drop(store);

    // Reopen and verify leadership persists unchanged while unrelated running lease recovers.
    let mut reopened = SqliteStore::open(&path).unwrap();
    let restored = reopened
        .load_after_restart(LeasePolicy::default(), clock.now())
        .unwrap();
    let restored_snap = restored.export_snapshot();
    assert_eq!(
        restored_snap.runs[&run1].leader_session_id,
        Some(leader1.clone())
    );
    assert_eq!(restored_snap.runs[&run1].leader_epoch, 1);
    assert_eq!(
        restored_snap.runs[&run2].leader_session_id,
        Some(leader2.clone())
    );
    assert_eq!(restored_snap.runs[&run2].leader_epoch, 4);
    assert!(restored_snap.sessions[&leader1].is_leader);
    assert!(restored_snap.sessions[&leader2].is_leader);
    assert_eq!(
        restored.task(&TaskId::new("t-sec01")).unwrap().state,
        TaskState::Recovering
    );

    drop(reopened);
    cleanup_db(&path);
}
