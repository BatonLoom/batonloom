use std::fs::OpenOptions;
use std::io::{self, Read, Write};
use std::path::PathBuf;
use std::thread;
use std::time::Duration;

fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

/// All string literals of a JSON document in order; enough to read a small config.
fn json_strings(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut chars = text.chars();
    while let Some(ch) = chars.next() {
        if ch != '"' {
            continue;
        }
        let mut s = String::new();
        while let Some(c) = chars.next() {
            match c {
                '"' => break,
                '\\' => s.extend(chars.next()),
                c => s.push(c),
            }
        }
        out.push(s);
    }
    out
}

/// Starts the MCP server described by `config` and relays lines until `done` appears.
fn run_relay(relay: &std::path::Path, config: &str) {
    let strings = json_strings(config);
    let Some(pos) = strings.iter().position(|s| s == "command") else {
        return;
    };
    let args_at = strings.iter().position(|s| s == "args").unwrap() + 1;
    let args_end = if args_at < pos { pos } else { strings.len() };
    let mut child = std::process::Command::new(&strings[pos + 1])
        .args(&strings[args_at..args_end])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
        .expect("spawn configured MCP server");
    let mut to = child.stdin.take().unwrap();
    let mut from = io::BufReader::new(child.stdout.take().unwrap());
    let mut n = 1;
    while !relay.join("done").exists() {
        if let Ok(line) = std::fs::read_to_string(relay.join(format!("req-{n}"))) {
            let _ = writeln!(to, "{line}");
            let mut reply = String::new();
            let _ = io::BufRead::read_line(&mut from, &mut reply);
            let _ = std::fs::write(relay.join("tmp"), reply);
            let _ = std::fs::rename(relay.join("tmp"), relay.join(format!("resp-{n}")));
            n += 1;
        }
        thread::sleep(Duration::from_millis(10));
    }
}

/// Imitates `codex exec --json`. The prompt selects the behavior.
fn fake_codex(args: &[String]) {
    // A file next to the program selects the sign-in state.
    let here = std::env::current_exe().unwrap_or_default();
    let signed_out = here.with_file_name("signed-out").exists();
    match args.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["login", "status"] if signed_out => {
            eprintln!("Not logged in");
            std::process::exit(1);
        }
        ["login", "status"] => return eprintln!("Logged in using ChatGPT"),
        ["debug", "models"] => {
            return println!(
                "{{\"models\":[{{\"slug\":\"future-1\",\"display_name\":\"Future One\",\"visibility\":\"list\",\"supported_reasoning_levels\":[{{\"effort\":\"tiny\"}},{{\"effort\":\"huge\"}}]}}]}}"
            );
        }
        _ => {}
    }
    let mut prompt = String::new();
    let _ = io::stdin().read_to_string(&mut prompt);
    let thread_id = args
        .iter()
        .position(|a| a == "resume")
        .map_or("thread-new", |i| args[i + 1].as_str());
    println!("{{\"type\":\"thread.started\",\"thread_id\":\"{thread_id}\"}}");
    println!("{{\"type\":\"turn.started\"}}");
    let say = |phase: &str, text: &str| {
        println!(
            "{{\"type\":\"item.completed\",\"item\":{{\"id\":\"i\",\"type\":\"agent_message\",\"text\":\"{}\",\"phase\":\"{phase}\"}}}}",
            json_escape(text)
        );
    };
    say("commentary", "looking");
    if prompt == "hang" {
        thread::sleep(Duration::from_secs(60));
    }
    if prompt == "limit" {
        println!("{{\"type\":\"error\",\"message\":\"You have hit your usage limit.\"}}");
        println!(
            "{{\"type\":\"turn.failed\",\"error\":{{\"message\":\"You have hit your usage limit.\"}}}}"
        );
        std::process::exit(1);
    }
    if prompt == "cut" {
        return;
    }
    if let Some(dir) = prompt.strip_prefix("relay ") {
        let value = |key: &str| {
            let prefix = format!("mcp_servers.batonloom.{key}=");
            args.iter()
                .find_map(|a| a.strip_prefix(&prefix))
                .unwrap_or("\"\"")
                .to_owned()
        };
        let config = format!(
            "{{\"mcpServers\":{{\"batonloom\":{{\"command\":{},\"args\":{}}}}}}}",
            value("command"),
            value("args")
        );
        let relay = PathBuf::from(dir);
        let _ = std::fs::write(relay.join("config"), &config);
        run_relay(&relay, &config);
    }
    println!("{{\"type\":\"error\",\"message\":\"Reconnecting... 1/5\"}}");
    say("final_answer", &format!("ARGS={}", args.join("|")));
    println!(
        "{{\"type\":\"turn.completed\",\"usage\":{{\"input_tokens\":7,\"output_tokens\":3}}}}"
    );
}

fn read_message() -> Option<String> {
    let mut line = String::new();
    (io::stdin().read_line(&mut line).ok()? > 0).then_some(line)
}

/// The raw JSON value after the first `"key":`, up to the next delimiter.
fn raw_field<'a>(line: &'a str, key: &str) -> &'a str {
    let Some(at) = line.find(&format!("\"{key}\":")) else {
        return "";
    };
    let rest = &line[at + key.len() + 3..];
    if let Some(quoted) = rest.strip_prefix('"') {
        return &rest[..quoted.find('"').map_or(rest.len(), |i| i + 2)];
    }
    rest.split([',', '}']).next().unwrap_or("")
}

/// Imitates `codex app-server`. The prompt selects the behavior.
fn fake_app_server(args: &[String]) {
    let mut resumed = false;
    let mut opened = String::new();
    while let Some(line) = read_message() {
        let id = raw_field(&line, "id");
        match raw_field(&line, "method") {
            "\"initialize\"" => println!("{{\"id\":{id},\"result\":{{}}}}"),
            m @ ("\"thread/start\"" | "\"thread/resume\"") => {
                resumed = m == "\"thread/resume\"";
                opened = line.trim().replace('"', "'");
                // Model "auto" imitates a Codex that reviews requests by itself.
                let reviewer = if raw_field(&line, "model") == "\"auto\"" {
                    "auto_review"
                } else {
                    "user"
                };
                println!(
                    "{{\"id\":{id},\"result\":{{\"thread\":{{\"id\":\"thread-live\"}},\"model\":\"m-live\",\"approvalPolicy\":\"on-request\",\"approvalsReviewer\":\"{reviewer}\"}}}}"
                );
            }
            "\"turn/interrupt\"" => {
                println!("{{\"id\":{id},\"result\":{{}}}}");
                return;
            }
            "\"turn/start\"" => {
                println!("{{\"id\":{id},\"result\":{{\"turn\":{{\"id\":\"t1\"}}}}}}");
                let prompt = raw_field(&line, "text").trim_matches('"').to_owned();
                let decision = if prompt.starts_with("ask") {
                    println!(
                        "{{\"method\":\"item/commandExecution/requestApproval\",\"id\":0,\"params\":{{\"threadId\":\"thread-live\",\"turnId\":\"t1\",\"itemId\":\"i\",\"reason\":\"needs network\",\"command\":\"curl https://example.com\",\"cwd\":\"/work\",\"availableDecisions\":[\"accept\"{}]}}}}",
                        if prompt == "ask-session" { ",\"acceptForSession\"" } else { "" }
                    );
                    if prompt == "ask-withdraw" {
                        thread::sleep(Duration::from_millis(400));
                        println!("{{\"method\":\"serverRequest/resolved\",\"params\":{{\"threadId\":\"thread-live\",\"requestId\":0}}}}");
                        "withdrawn".to_owned()
                    } else {
                        let reply = read_message().unwrap_or_default();
                        raw_field(&reply, "decision").trim_matches('"').to_owned()
                    }
                } else {
                    "none".to_owned()
                };
                let answer = json_escape(&format!(
                    "DECISION={decision} RESUMED={resumed} ARGS={} WRITE={} OPEN={opened}",
                    args.join("|"),
                    line.contains("workspaceWrite")
                ));
                println!("{{\"method\":\"thread/tokenUsage/updated\",\"params\":{{\"threadId\":\"thread-live\",\"turnId\":\"t1\",\"tokenUsage\":{{\"last\":{{\"inputTokens\":7,\"outputTokens\":3}},\"total\":{{\"inputTokens\":107,\"outputTokens\":53}}}}}}}}");
                println!("{{\"method\":\"item/completed\",\"params\":{{\"threadId\":\"thread-live\",\"turnId\":\"t1\",\"item\":{{\"id\":\"m\",\"type\":\"agentMessage\",\"text\":\"{answer}\"}}}}}}");
                println!("{{\"method\":\"turn/completed\",\"params\":{{\"threadId\":\"thread-live\",\"turn\":{{\"id\":\"t1\",\"status\":\"completed\",\"error\":null}}}}}}");
            }
            _ => {}
        }
    }
}

/// Imitates `agy acp`. The prompt selects the behavior.
fn fake_acp(args: &[String]) {
    let mut log = String::new();
    while let Some(line) = read_message() {
        let id = raw_field(&line, "id");
        let reply = |body: &str| println!("{{\"jsonrpc\":\"2.0\",\"id\":{id},\"result\":{body}}}");
        match raw_field(&line, "method") {
            "\"initialize\"" => reply("{\"protocolVersion\":1}"),
            m @ ("\"session/new\"" | "\"session/resume\"") => {
                log = format!("{m} {}", line.trim());
                reply(
                    "{\"sessionId\":\"acp-1\",\"configOptions\":[{\"id\":\"model\",\"options\":[{\"value\":\"g-new\"}]},{\"id\":\"thought_level\",\"options\":[{\"value\":\"low\"}]}]}",
                );
            }
            "\"session/set_config_option\"" => {
                log.push_str(&format!(
                    " {}={}",
                    raw_field(&line, "configId"),
                    raw_field(&line, "value")
                ));
                reply("{}");
            }
            "\"session/prompt\"" => {
                let prompt = raw_field(&line, "text").trim_matches('"').to_owned();
                let mut decision = "none".to_owned();
                if prompt.starts_with("ask") {
                    let server = if prompt == "ask-team" { "batonloom" } else { "other" };
                    println!(
                        "{{\"jsonrpc\":\"2.0\",\"id\":\"front:2\",\"method\":\"session/request_permission\",\"params\":{{\"sessionId\":\"acp-1\",\"toolCall\":{{\"toolCallId\":\"c\",\"name\":\"call_mcp_tool\",\"kind\":\"execute\",\"title\":\"MCP Tool task\",\"rawInput\":{{\"ServerName\":\"{server}\",\"ToolName\":\"task\"}}}},\"options\":[{{\"optionId\":\"allow\",\"name\":\"Allow\",\"kind\":\"allow_once\"}},{{\"optionId\":\"deny\",\"name\":\"Deny\",\"kind\":\"reject_once\"}}]}}}}"
                    );
                    let answer = read_message().unwrap_or_default();
                    decision = raw_field(&answer, "optionId").trim_matches('"').to_owned();
                }
                let text = json_escape(&format!("DECISION={decision} ARGS={} LOG={log}", args.join("|")));
                let text = if prompt == "ask-silent" { String::new() } else { text };
                println!("{{\"jsonrpc\":\"2.0\",\"method\":\"session/update\",\"params\":{{\"sessionId\":\"acp-1\",\"update\":{{\"sessionUpdate\":\"agent_message_chunk\",\"content\":{{\"type\":\"text\",\"text\":\"{text}\"}}}}}}}}");
                reply("{\"stopReason\":\"end_turn\",\"usage\":{\"inputTokens\":5,\"outputTokens\":2}}");
            }
            _ => {}
        }
    }
}

fn main() {
    let raw_args: Vec<String> = std::env::args().skip(1).collect();
    if raw_args == ["models"] {
        println!("g-new-high\tGemini Helium (High)\ng-new-low\tGemini Helium (Low)\ng-other-low\tGemini Hydrogen (Low)\ng-other-high\tGemini Hydrogen (High)");
        return;
    }
    if raw_args.iter().any(|a| a == "app-server") {
        fake_app_server(&raw_args);
        return;
    }
    if raw_args.first().is_some_and(|a| a == "acp") {
        fake_acp(&raw_args);
        return;
    }
    if (raw_args.first().is_some_and(|a| a == "exec")) || matches!(raw_args.first().map(String::as_str), Some("login" | "debug")) {
        fake_codex(&raw_args);
        return;
    }
    let mut mode = "jsonl_a".to_owned();
    let mut marker: Option<PathBuf> = None;
    let mut count_file: Option<PathBuf> = None;
    let mut ready_file: Option<PathBuf> = None;
    let mut gate_file: Option<PathBuf> = None;
    let mut delta_delay_ms: u64 = 0;
    let mut resume_id: Option<String> = None;
    let mut model_val: Option<String> = None;
    let mut sleep_ms: u64 = 0;
    let mut write_count: usize = 0;

    let mut i = 0;
    while i < raw_args.len() {
        match raw_args[i].as_str() {
            "--mode" if i + 1 < raw_args.len() => {
                mode = raw_args[i + 1].clone();
                i += 2;
            }
            "--marker" if i + 1 < raw_args.len() => {
                marker = Some(PathBuf::from(&raw_args[i + 1]));
                i += 2;
            }
            "--count-file" if i + 1 < raw_args.len() => {
                count_file = Some(PathBuf::from(&raw_args[i + 1]));
                i += 2;
            }
            "--ready-file" if i + 1 < raw_args.len() => {
                ready_file = Some(PathBuf::from(&raw_args[i + 1]));
                i += 2;
            }
            "--gate-file" if i + 1 < raw_args.len() => {
                gate_file = Some(PathBuf::from(&raw_args[i + 1]));
                i += 2;
            }
            "--delta-delay-ms" if i + 1 < raw_args.len() => {
                delta_delay_ms = raw_args[i + 1].parse().unwrap_or(0);
                i += 2;
            }
            "--resume" if i + 1 < raw_args.len() => {
                resume_id = Some(raw_args[i + 1].clone());
                i += 2;
            }
            "--model" if i + 1 < raw_args.len() => {
                model_val = Some(raw_args[i + 1].clone());
                i += 2;
            }
            "--sleep-ms" if i + 1 < raw_args.len() => {
                sleep_ms = raw_args[i + 1].parse().unwrap_or(0);
                i += 2;
            }
            "--write-count" if i + 1 < raw_args.len() => {
                write_count = raw_args[i + 1].parse().unwrap_or(0);
                i += 2;
            }
            _ => {
                i += 1;
            }
        }
    }

    if let Some(c) = count_file
        && let Ok(mut f) = OpenOptions::new().create(true).append(true).open(c)
    {
        let _ = f.write_all(b"1\n");
    }

    if let Some(m) = marker {
        let _ = std::fs::write(m, b"started");
    }

    if mode == "hang_unread_stdin" {
        thread::sleep(Duration::from_secs(30));
        return;
    }

    if mode == "wait_after_input" {
        let mut byte = [0u8; 1];
        let mut received = false;
        loop {
            match io::stdin().read(&mut byte) {
                Ok(0) => break,
                Ok(_) => {
                    received = true;
                    break;
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => break,
            }
        }
        if received && let Some(ref ready_path) = ready_file {
            // Write atomically via temp file + rename so readiness is visible only after input arrives.
            let tmp = ready_path.with_extension("tmp");
            if std::fs::write(&tmp, b"ready").is_ok() {
                let _ = std::fs::rename(&tmp, ready_path);
            }
        }
        thread::sleep(Duration::from_secs(30));
        return;
    }

    if mode == "early_close_stdin_jsonl" {
        let mut prefix = [0u8; 64];
        let _ = io::stdin().read_exact(&mut prefix);
        let mut stdout = io::stdout();
        let _ = writeln!(
            stdout,
            "{{\"type\":\"final\",\"data\":{{\"text\":\"partial-ok\",\"id\":\"nat-early\"}}}}"
        );
        let _ = stdout.flush();
        return;
    }

    if mode == "early_close_stdin_text" {
        let mut prefix = [0u8; 64];
        let _ = io::stdin().read_exact(&mut prefix);
        let mut stdout = io::stdout();
        let _ = write!(stdout, "PARTIAL_TEXT_OK");
        let _ = stdout.flush();
        return;
    }

    if mode == "jsonl_stream_argv" {
        let mut stdin_bytes = Vec::new();
        let _ = io::stdin().read_to_end(&mut stdin_bytes);
        let stdin_text = String::from_utf8_lossy(&stdin_bytes).into_owned();
        if let Some(ref ready_path) = ready_file {
            let tmp = ready_path.with_extension("tmp");
            if std::fs::write(&tmp, format!("pid={}", std::process::id())).is_ok() {
                let _ = std::fs::rename(&tmp, ready_path);
            }
        }
        let mut stdout = io::stdout();
        let _ = writeln!(
            stdout,
            "{{\"type\":\"token\",\"data\":{{\"text\":\"part1-\"}}}}"
        );
        let _ = stdout.flush();
        if delta_delay_ms > 0 {
            thread::sleep(Duration::from_millis(delta_delay_ms));
        }
        if let Some(ref g) = gate_file {
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            while !g.exists() && std::time::Instant::now() < deadline {
                thread::sleep(Duration::from_millis(10));
            }
        }
        let _ = writeln!(
            stdout,
            "{{\"type\":\"token\",\"data\":{{\"text\":\"part2\"}}}}"
        );
        let _ = stdout.flush();
        if sleep_ms > 0 {
            thread::sleep(Duration::from_millis(sleep_ms));
        }
        let argv_joined = raw_args.join(" ");
        let nat = resume_id.clone().unwrap_or_else(|| {
            format!(
                "nat-{}-{}",
                model_val.as_deref().unwrap_or("default"),
                std::process::id()
            )
        });
        let final_text = format!(
            "ARGV=[{argv_joined}]|INPUT={stdin_text}|RESUME={}|PID={}",
            resume_id.as_deref().unwrap_or("none"),
            std::process::id()
        );
        let _ = writeln!(
            stdout,
            "{{\"type\":\"final\",\"data\":{{\"text\":\"{}\",\"id\":\"{}\"}}}}",
            json_escape(&final_text),
            json_escape(&nat)
        );
        let _ = stdout.flush();
        return;
    }

    if mode == "jsonl_malformed_hang" {
        let mut stdout = io::stdout();
        let _ = writeln!(stdout, "{{not valid json");
        let _ = stdout.flush();
        thread::sleep(Duration::from_secs(30));
        return;
    }

    let mut stdin_bytes = Vec::new();
    let _ = io::stdin().read_to_end(&mut stdin_bytes);
    let stdin_text = String::from_utf8_lossy(&stdin_bytes).into_owned();

    if sleep_ms > 0 {
        thread::sleep(Duration::from_millis(sleep_ms));
    }

    let mut stdout = io::stdout();
    let mut stderr = io::stderr();

    // Relays MCP lines between the test (files in the directory given by the prompt) and the
    // server configured in `.agents/mcp_config.json`, the way a real CLI would start it.
    if mode == "jsonl_team_relay" {
        // A file in the working folder replaces the prompt when the team writes the prompt.
        let named = std::fs::read_to_string("relay-dir").unwrap_or_default();
        let relay = PathBuf::from(if named.is_empty() {
            stdin_text.trim()
        } else {
            named.trim()
        });
        let config = std::fs::read_to_string(".agents/mcp_config.json").unwrap_or_default();
        let _ = std::fs::write(relay.join("config"), &config);
        run_relay(&relay, &config);
        let _ = std::fs::write("team-work.txt", "written during the task\n");
        let _ = writeln!(
            stdout,
            "{{\"type\":\"final\",\"data\":{{\"text\":\"relay done\",\"id\":\"nat-team\"}}}}"
        );
        let _ = stdout.flush();
        return;
    }

    if mode == "jsonl_worktree_ops" {
        let cwd = std::env::current_dir().expect("current dir");
        if stdin_text.contains("write-added") {
            let _ = std::fs::write(
                cwd.join("agent added ü.txt"),
                "agent
line
",
            );
        }
        if stdin_text.contains("modify-tracked") {
            let _ = std::fs::write(
                cwd.join("tracked.txt"),
                "modified by agent
",
            );
        }
        if stdin_text.contains("delete-tracked") {
            let _ = std::fs::remove_file(cwd.join("delete.txt"));
        }
        if stdin_text.contains("write-binary") {
            let _ = std::fs::write(cwd.join("agent.bin"), [0u8, 1, 2, 0, 255]);
        }
        if stdin_text.contains("write-secret") {
            let _ = std::fs::write(cwd.join(".env.local"), "NEVER_CAPTURE=1\n");
        }
        if write_count > 0 {
            let dir = cwd.join("many-files");
            let _ = std::fs::create_dir_all(&dir);
            for idx in 0..write_count {
                let _ = std::fs::write(
                    dir.join(format!("f{idx:04}.txt")),
                    format!("deterministic content {idx}\n"),
                );
            }
        }
        if stdin_text.contains("hang-after-write") {
            std::thread::sleep(std::time::Duration::from_secs(30));
        }
        let final_text = format!("CWD={}|INPUT={stdin_text}", cwd.to_string_lossy());
        let _ = writeln!(
            stdout,
            "{{\"type\":\"final\",\"data\":{{\"text\":\"{}\",\"id\":\"nat-worktree-1\"}}}}",
            json_escape(&final_text)
        );
        let _ = stdout.flush();
        return;
    }

    match mode.as_str() {
        "text" => {
            let _ = write!(stdout, "ECHO_TEXT:{stdin_text}");
            let _ = stdout.flush();
        }
        "text_empty" => {}
        "text_ansi" => {
            let _ = write!(stdout, "\x1b[31mOK\x1b[0m\x07:{stdin_text}");
            let _ = stdout.flush();
        }
        "text_stderr_flood" => {
            let chunk = vec![b'E'; 4096];
            for _ in 0..80 {
                let _ = stderr.write_all(&chunk);
            }
            let _ = stderr.write_all(b"TAIL_MARKER");
            let _ = stderr.flush();
            let _ = write!(stdout, "OK_AFTER_STDERR");
            let _ = stdout.flush();
        }
        "jsonl_a" => {
            let argv_json = raw_args
                .iter()
                .map(|a| format!("\"{}\"", json_escape(a)))
                .collect::<Vec<_>>()
                .join(",");
            let payload = format!(
                "{{\"type\":\"token\",\"data\":{{\"text\":\"delta-part\"}}}}\n\
                 {{\"type\":\"unknown_evt\",\"data\":{{}}}}\n\
                 {{\"type\":\"final\",\"data\":{{\"text\":\"{}\",\"id\":\"nat-a-1\"}},\"wake\":true,\"role\":\"leader\",\"recipient\":\"other\"}}\n",
                json_escape(&format!("ARGV=[{argv_json}]|STDIN={stdin_text}"))
            );
            let _ = stdout.write_all(payload.as_bytes());
            let _ = stdout.flush();
        }
        "jsonl_b_split_crlf" => {
            // Multiple lines, unknown event, CRLF, split mid-UTF-8 Cyrillic & emoji, no final LF.
            let line1 = "{\"kind\":\"chunk\",\"payload\":{\"body\":\"д-\"}}\r\n\r\n";
            let line2 = "{\"kind\":\"telemetry\",\"payload\":{}}\r\n";
            let line3 = "{\"kind\":\"done\",\"payload\":{\"body\":\"Привет 🚀\"},\"meta\":{\"sid\":\"nat-b-42\"}}";
            let full = format!("{line1}{line2}{line3}");
            let bytes = full.as_bytes();
            let split1 = bytes.len() / 2;
            let split2 = bytes.len().saturating_sub(14);
            let _ = stdout.write_all(&bytes[..split1]);
            let _ = stdout.flush();
            thread::sleep(Duration::from_millis(5));
            let _ = stdout.write_all(&bytes[split1..split2]);
            let _ = stdout.flush();
            thread::sleep(Duration::from_millis(5));
            let _ = stdout.write_all(&bytes[split2..]);
            let _ = stdout.flush();
        }
        "jsonl_error" => {
            let _ = writeln!(
                stdout,
                "{{\"type\":\"failed\",\"data\":{{\"text\":\"boom\"}}}}"
            );
            let _ = stdout.flush();
        }
        "jsonl_double_final" => {
            let _ = writeln!(
                stdout,
                "{{\"type\":\"final\",\"data\":{{\"text\":\"one\",\"id\":\"s1\"}}}}"
            );
            let _ = writeln!(
                stdout,
                "{{\"type\":\"final\",\"data\":{{\"text\":\"two\",\"id\":\"s1\"}}}}"
            );
            let _ = stdout.flush();
        }
        "jsonl_eof_no_final" => {
            let _ = writeln!(
                stdout,
                "{{\"type\":\"token\",\"data\":{{\"text\":\"partial\"}}}}"
            );
            let _ = stdout.flush();
        }
        "jsonl_nonzero_after_result" => {
            let _ = writeln!(
                stdout,
                "{{\"type\":\"final\",\"data\":{{\"text\":\"ok\",\"id\":\"s1\"}}}}"
            );
            let _ = stdout.flush();
            std::process::exit(7);
        }
        "jsonl_malformed" => {
            let _ = writeln!(stdout, "{{not valid json");
            let _ = stdout.flush();
        }
        "jsonl_missing_field" => {
            let _ = writeln!(stdout, "{{\"type\":\"final\",\"data\":{{}}}}");
            let _ = stdout.flush();
        }
        "jsonl_huge_line_no_nl" => {
            let chunk = vec![b'x'; 8192];
            for _ in 0..40 {
                if stdout.write_all(&chunk).is_err() {
                    break;
                }
                let _ = stdout.flush();
            }
        }
        "sleep_marker" => {
            // marker was already written on entry; sleep_ms was already elapsed above.
            let _ = writeln!(
                stdout,
                "{{\"type\":\"final\",\"data\":{{\"text\":\"slept\",\"id\":\"nat-sleep\"}}}}"
            );
            let _ = stdout.flush();
        }
        "spawn_child_shared_stdout" | "spawn_child_detached_stdout" => {
            let shared = mode == "spawn_child_shared_stdout";
            let child_marker = ready_file
                .clone()
                .unwrap_or_else(|| PathBuf::from("child.marker"));
            let exe = std::env::current_exe().expect("current_exe");
            let mut cmd = std::process::Command::new(exe);
            cmd.args(["--mode", "sleep_marker", "--marker"])
                .arg(&child_marker)
                .args(["--sleep-ms", "25000"])
                .stdin(std::process::Stdio::null())
                .stderr(std::process::Stdio::null());
            if shared {
                cmd.stdout(std::process::Stdio::inherit());
            } else {
                cmd.stdout(std::process::Stdio::null());
            }
            let child = cmd.spawn().expect("spawn descendant sleep_marker");
            let child_pid = child.id();
            let pid_file = gate_file
                .clone()
                .unwrap_or_else(|| child_marker.with_extension("pid"));
            let _ = std::fs::write(&pid_file, child_pid.to_string());
            let _ = writeln!(
                stdout,
                "{{\"type\":\"final\",\"data\":{{\"text\":\"parent_done:{}\",\"id\":\"nat-desc-1\"}}}}",
                child_pid
            );
            let _ = stdout.flush();
            // Exit immediately while descendant stays alive.
            std::mem::forget(child);
        }
        "jsonl_long_reply" => {
            let reply = format!("FINAL-START {}END-OF-ANSWER", "x ".repeat(400));
            let _ = writeln!(
                stdout,
                "{{\"type\":\"final\",\"data\":{{\"text\":\"{}\",\"id\":\"nat-long-1\"}}}}",
                json_escape(&reply)
            );
            let _ = stdout.flush();
        }
        "jsonl_huge_stdout" => {
            for _ in 0..400 {
                if writeln!(
                    stdout,
                    "{{\"type\":\"token\",\"data\":{{\"text\":\"{}\"}}}}",
                    "y".repeat(1024)
                )
                .is_err()
                {
                    break;
                }
            }
        }
        _ => {
            let _ = writeln!(stderr, "unknown mode: {mode}");
            std::process::exit(3);
        }
    }
}
