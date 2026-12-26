use anyhow::Result;
use batonloom::adapters::{
    AdapterError, ValidationSummary, load_manifest_from_path, parse_set_assignments, plan_launch,
};
use batonloom::demo::TeamDemo;
use batonloom::ipc::{DaemonConfig, run_daemon_serve, run_daemon_status};
use batonloom::mcp::run_mcp_bridge;
use batonloom::runtime::{CODEX_ID, DEEPSEEK_ID, DemoRuntime};
use batonloom::storage::DbExclusiveLock;
use batonloom::tui::chat::{self, Chat, draw::Look};
use batonloom::tui::{UiAction, restore_terminal_best_effort};
use batonloom_core::{Clock, ManualClock, SessionId, SystemClock, TaskId, TaskState};
use clap::{Parser, Subcommand, ValueEnum};
use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers, MouseButton, MouseEventKind};
use std::io::IsTerminal;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, Parser)]
#[command(
    name = "batonloom",
    version,
    about = "BatonLoom — terminal manager for AI sessions (alpha)"
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CliTheme {
    Dark,
    Light,
    Minimal,
    Mono,
    Ascii,
}

#[derive(Debug, Clone, Default, clap::Args)]
struct LookArgs {
    /// Never use the mouse
    #[arg(long)]
    no_mouse: bool,
    /// Use plain ASCII symbols and no color
    #[arg(long)]
    ascii: bool,
    /// Use no color
    #[arg(long)]
    mono: bool,
    /// Appearance for this run only. The saved one is in /settings
    #[arg(long, value_enum)]
    theme: Option<CliTheme>,
}

impl LookArgs {
    fn ascii(&self) -> bool {
        self.ascii || matches!(self.theme, Some(CliTheme::Ascii))
    }

    fn look(&self) -> Option<Look> {
        if self.ascii() || self.mono {
            return Some(Look::NoColor);
        }
        self.theme.map(|t| match t {
            CliTheme::Dark => Look::ColorDark,
            CliTheme::Light => Look::ColorLight,
            CliTheme::Minimal => Look::Minimal,
            CliTheme::Mono | CliTheme::Ascii => Look::NoColor,
        })
    }
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Try the chat with two local simulators. No AI model is used
    Demo {
        /// Path to the SQLite file (a temporary database is created by default)
        #[arg(long)]
        db: Option<PathBuf>,
        /// Play a team task with scripted agents: a stuck worker, a handoff, and a review
        #[arg(long, conflicts_with = "db")]
        team: bool,
        #[command(flatten)]
        look: LookArgs,
    },
    /// Run a non-interactive end-to-end check of the core, SQLite, simulators, and TUI layouts
    Check {
        /// Path to the SQLite file (an in-memory DB is used by default)
        #[arg(long)]
        db: Option<PathBuf>,
        /// Play the whole team demo and print each step and the final diff
        #[arg(long, conflicts_with = "db")]
        team: bool,
    },
    /// Validate and plan a CLI adapter manifest (format 1) without launching programs
    Adapter {
        #[command(subcommand)]
        command: AdapterCommands,
    },
    /// Run or query the private local coordination daemon
    Daemon {
        #[command(subcommand)]
        command: DaemonCommands,
    },
    /// Run the standalone MCP stdio bridge connected to a local daemon via a single-use invite file
    Mcp {
        /// Private owner-only daemon state directory
        #[arg(long)]
        state_dir: PathBuf,
        /// Path to the single-use invite file issued by the operator
        #[arg(long)]
        invite_file: PathBuf,
    },
    /// The scripted agent of the team demo. BatonLoom starts it itself
    #[command(hide = true)]
    DemoAgent,
    /// Work with your own AI CLIs. Starts the local daemon in the background if it is not running
    Work {
        /// Private daemon state directory [default: a per-user folder]
        #[arg(long)]
        state_dir: Option<PathBuf>,
        #[command(flatten)]
        look: LookArgs,
    },
}

#[derive(Debug, Subcommand)]
enum DaemonCommands {
    /// Run the foreground local coordination daemon with a private operator control stream
    Serve {
        /// Private owner-only directory for daemon state and live SQLite database
        #[arg(long)]
        state_dir: PathBuf,
        /// Accept operator control JSON frames on stdin and write replies on stdout
        #[arg(long)]
        control_stdio: bool,
        /// Start a separate private operator IPC endpoint authenticated by owner-only operator.secret
        #[arg(long)]
        operator_ipc: bool,
        /// Offer TTL in milliseconds (minimum 50)
        #[arg(long, default_value_t = batonloom::coordination::DEFAULT_OFFER_TTL_MS)]
        offer_ttl_ms: u64,
        /// Lease TTL in milliseconds (minimum 50)
        #[arg(long, default_value_t = batonloom::coordination::DEFAULT_LEASE_TTL_MS)]
        lease_ttl_ms: u64,
        /// Optional background lease renewal interval in milliseconds (defaults to lease_ttl_ms / 4, 15s for 60s lease)
        #[arg(long)]
        heartbeat_interval_ms: Option<u64>,
        /// Single-use invite TTL in milliseconds (minimum 50)
        #[arg(long, default_value_t = batonloom::ipc::invite::DEFAULT_INVITE_TTL_MS)]
        invite_ttl_ms: u64,
        /// Pre-join IPC handshake timeout in milliseconds (minimum 50)
        #[arg(long, default_value_t = batonloom::ipc::daemon::DEFAULT_IPC_HANDSHAKE_TIMEOUT_MS)]
        ipc_handshake_timeout_ms: u64,
        /// IPC incomplete-frame and write timeout in milliseconds (minimum 50)
        #[arg(long, default_value_t = batonloom::ipc::daemon::DEFAULT_IPC_IO_TIMEOUT_MS)]
        ipc_io_timeout_ms: u64,
    },
    /// Query readiness and queue counts of a running local daemon without opening SQLite
    Status {
        /// Private owner-only daemon state directory
        #[arg(long)]
        state_dir: PathBuf,
    },
}

#[derive(Debug, Subcommand)]
enum AdapterCommands {
    /// Strictly validate an adapter manifest file without launching the executable
    Validate {
        /// Path to the adapter JSON manifest
        manifest: PathBuf,
    },
    /// Build a launch plan with selected options without launching the executable
    Plan {
        /// Path to the adapter JSON manifest
        manifest: PathBuf,
        /// Explicit option value in KEY=VALUE format (a key cannot be repeated)
        #[arg(long = "set", value_name = "KEY=VALUE")]
        set: Vec<String>,
    },
}

fn default_temp_db_path() -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    std::env::temp_dir().join(format!("batonloom-demo-{nanos}.db"))
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Some(Commands::Demo {
            team: true, look, ..
        }) => run_team_demo(&look),
        Some(Commands::Demo { db, look, .. }) => run_demo(db, &look),
        Some(Commands::Check { team: true, .. }) => {
            TeamDemo::start(&std::env::current_exe()?)?.play(&mut std::io::stdout())
        }
        Some(Commands::Check { db, .. }) => run_check(db),
        Some(Commands::DemoAgent) => batonloom::demo::run_agent(),
        Some(Commands::Adapter { command }) => run_adapter_command(command),
        Some(Commands::Daemon { command }) => run_daemon_command(command),
        Some(Commands::Mcp {
            state_dir,
            invite_file,
        }) => run_mcp_bridge(&state_dir, &invite_file),
        Some(Commands::Work { state_dir, look }) => run_work(state_dir, &look),
        None => run_work(None, &LookArgs::default()),
    }
}

fn restore_terminal_on_panic() {
    let prev_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let _ = restore_terminal_best_effort();
        prev_hook(info);
    }));
}

fn run_work(state_dir: Option<PathBuf>, look: &LookArgs) -> Result<()> {
    if !std::io::stdin().is_terminal() || !std::io::stdout().is_terminal() {
        anyhow::bail!("`batonloom work` requires an interactive terminal");
    }
    let state_dir = match state_dir {
        Some(dir) => dir,
        None => batonloom::launch::default_state_dir()?,
    };
    batonloom::launch::ensure_daemon(&std::env::current_exe()?, &state_dir)?;
    restore_terminal_on_panic();
    batonloom::tui::run_work(&state_dir, !look.no_mouse, look.look(), look.ascii(), true)
}

fn run_team_demo(look: &LookArgs) -> Result<()> {
    if !std::io::stdin().is_terminal() || !std::io::stdout().is_terminal() {
        anyhow::bail!(
            "`batonloom demo --team` requires an interactive terminal. Use `batonloom check --team` without one"
        );
    }
    let demo = TeamDemo::start(&std::env::current_exe()?)?;
    restore_terminal_on_panic();
    batonloom::tui::run_work(
        &demo.state,
        !look.no_mouse,
        look.look(),
        look.ascii(),
        false,
    )
}

fn run_daemon_command(command: DaemonCommands) -> Result<()> {
    match command {
        DaemonCommands::Serve {
            state_dir,
            control_stdio,
            operator_ipc,
            offer_ttl_ms,
            lease_ttl_ms,
            heartbeat_interval_ms,
            invite_ttl_ms,
            ipc_handshake_timeout_ms,
            ipc_io_timeout_ms,
        } => {
            let cfg = DaemonConfig {
                state_dir,
                offer_ttl_ms,
                lease_ttl_ms,
                heartbeat_interval_ms,
                invite_ttl_ms,
                ipc_handshake_timeout_ms,
                ipc_io_timeout_ms,
                control_stdio,
                operator_ipc,
            };
            run_daemon_serve(cfg)
        }
        DaemonCommands::Status { state_dir } => {
            let status = run_daemon_status(&state_dir)?;
            println!("{}", serde_json::to_string(&status)?);
            Ok(())
        }
    }
}

fn emit_adapter_error_and_exit(err: AdapterError) -> ! {
    let exit_code = err.cli_exit_code();
    let json_err = serde_json::to_string(&err).unwrap_or_else(|_| {
        r#"{"code":"io_error","message":"failed to serialize error"}"#.to_owned()
    });
    eprintln!("{json_err}");
    std::process::exit(exit_code);
}

fn run_adapter_command(command: AdapterCommands) -> Result<()> {
    match command {
        AdapterCommands::Validate { manifest } => {
            let parsed = load_manifest_from_path(&manifest)
                .unwrap_or_else(|err| emit_adapter_error_and_exit(err));
            let summary = ValidationSummary::from_manifest(&parsed);
            println!("{}", serde_json::to_string(&summary)?);
            Ok(())
        }
        AdapterCommands::Plan { manifest, set } => {
            let parsed = load_manifest_from_path(&manifest)
                .unwrap_or_else(|err| emit_adapter_error_and_exit(err));
            let selected =
                parse_set_assignments(&set).unwrap_or_else(|err| emit_adapter_error_and_exit(err));
            let plan = plan_launch(&parsed, &selected, None, &[])
                .unwrap_or_else(|err| emit_adapter_error_and_exit(err));
            println!("{}", serde_json::to_string(&plan)?);
            Ok(())
        }
    }
}

fn run_demo(db: Option<PathBuf>, look: &LookArgs) -> Result<()> {
    if let Some(ref db_path) = db {
        DbExclusiveLock::check_available_if_exists(db_path)?;
    }
    if !std::io::stdin().is_terminal() || !std::io::stdout().is_terminal() {
        eprintln!(
            "BatonLoom demo requires an interactive terminal (TTY).\n\
             For a non-interactive check, run: cargo run --locked -- check"
        );
        std::process::exit(2);
    }

    let db_path = db.unwrap_or_else(default_temp_db_path);
    let clock = SystemClock::new();
    let mut runtime = DemoRuntime::open(Some(&db_path), clock.now())?;
    let event_count = runtime.event_count_snapshot();

    let mut ui = runtime.build_initial_ui_state(!look.no_mouse);
    // The demo shares the saved appearance with the working mode.
    let settings = batonloom::launch::default_state_dir()
        .ok()
        .filter(|d| d.is_dir())
        .map(|d| d.join("ui.json"));
    let mut chat = Chat::new(settings, look.look(), look.ascii());
    restore_terminal_on_panic();
    let res = chat::run(&mut ui, &mut chat, |state, action| {
        let now = clock.now();
        let finished = action.is_some();
        if let Some(act) = action {
            runtime.dispatch_ui_action(state, act, now);
        }
        runtime.tick(state, now);
        chat::Step {
            finished,
            busy: false,
        }
    });

    let total_dispatches = runtime.metrics.total_dispatches();
    let shutdown = runtime.shutdown(&mut ui);
    res?;

    println!(
        "BatonLoom demo finished. DB: {} · events in SQLite: {} · explicit sends: {}",
        db_path.display(),
        event_count,
        total_dispatches
    );
    if shutdown.pending_remaining > 0 || shutdown.failed_count > 0 || shutdown.timed_out {
        eprintln!(
            "Warning: unconfirmed database writes: {} (errors: {}, last: {})",
            shutdown.pending_remaining,
            shutdown.failed_count,
            shutdown.last_error.as_deref().unwrap_or("—")
        );
    }
    Ok(())
}

fn run_check(db: Option<PathBuf>) -> Result<()> {
    let clock = ManualClock::new(1_700_000_000_000);
    let mut runtime = DemoRuntime::open(db.as_deref(), clock.now())?;
    let task = runtime
        .engine
        .task(&TaskId::new("task-demo-1"))
        .cloned()
        .expect("seed task exists");
    assert_eq!(task.state, TaskState::Done);
    let event_count = runtime.event_count_snapshot();

    let mut ui = runtime.build_initial_ui_state(true);
    assert_eq!(runtime.metrics.total_dispatches(), 0);

    let mut chat = Chat::new(None, Some(Look::NoColor), false);
    for (w, h) in [(160, 45), (72, 20), (30, 8)] {
        let (_, live) = chat.view(&mut ui, w, h);
        assert!(live.lines.iter().all(|l| l.width() <= usize::from(w)));
    }

    // The same event path as in the live interface.
    let key = |code| Event::Key(KeyEvent::new(code, KeyModifiers::NONE));
    ui.select_chat(SessionId::new(DEEPSEEK_ID));
    let paste = chat.event(&mut ui, &Event::Paste("Test message".to_owned()));
    assert_eq!(paste, UiAction::None, "paste must not send");
    let send = chat.event(&mut ui, &key(KeyCode::Enter));
    assert!(
        matches!(send, UiAction::SendHumanMessage { ref target, .. } if target.as_str() == DEEPSEEK_ID),
        "Enter must send to the chosen agent only"
    );
    runtime.dispatch_ui_action(&mut ui, send, clock.now());

    // Opening lists, choosing an agent, and drawing never send anything.
    let typed = "/settings".chars().map(KeyCode::Char);
    let keys = [KeyCode::Tab, KeyCode::Up, KeyCode::Down, KeyCode::Esc]
        .into_iter()
        .chain(typed)
        .chain([KeyCode::Enter, KeyCode::Down, KeyCode::Enter, KeyCode::Esc])
        .chain([KeyCode::Char('@'), KeyCode::Enter]);
    for code in keys {
        assert_eq!(chat.event(&mut ui, &key(code)), UiAction::None);
        chat.view(&mut ui, 100, 30);
    }
    for kind in [
        MouseEventKind::Moved,
        MouseEventKind::ScrollUp,
        MouseEventKind::Down(MouseButton::Left),
    ] {
        assert_eq!(chat.mouse(&mut ui, kind, Some(0)), UiAction::None);
    }

    clock.advance_ms(60_000);
    runtime.tick(&mut ui, clock.now());

    let total = runtime.metrics.total_dispatches();
    let ds = runtime.metrics.dispatches_for(&SessionId::new(DEEPSEEK_ID));
    let cx = runtime.metrics.dispatches_for(&SessionId::new(CODEX_ID));
    assert_eq!(total, 1);
    assert_eq!(ds, 1);
    assert_eq!(cx, 0);

    let shutdown = runtime.shutdown(&mut ui);
    assert_eq!(shutdown.pending_remaining, 0);
    assert_eq!(shutdown.failed_count, 0);
    assert!(!shutdown.timed_out);

    println!("BatonLoom P1 check: OK");
    println!(
        "  task task-demo-1: {:?} (rev={}, epoch={})",
        task.state, task.revision, task.epoch
    );
    println!("  events in SQLite: {event_count}");
    println!("  sends (adapter boundary): total={total} (sim-deepseek={ds}, sim-codex={cx})");
    println!("  chat layouts: 160x45, 72x20, 30x8: OK");
    Ok(())
}
