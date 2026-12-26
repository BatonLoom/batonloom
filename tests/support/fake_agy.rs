use std::fs::{self, OpenOptions};
use std::io::{self, Read, Write};
use std::path::PathBuf;
use std::process::{Command, Stdio};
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

/// Minimal extractor for `"content":"..."` from `{"event":"user","message":{"content":"..."}}`.
fn extract_content_field(stdin_str: &str) -> Option<String> {
    if !stdin_str.contains("\"event\":\"user\"") && !stdin_str.contains("\"event\": \"user\"") {
        return None;
    }
    let needle = "\"content\":\"";
    let start = stdin_str.find(needle)? + needle.len();
    let bytes = stdin_str.as_bytes();
    let mut out = String::new();
    let mut i = start;
    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 1 < bytes.len() {
            match bytes[i + 1] {
                b'"' => out.push('"'),
                b'\\' => out.push('\\'),
                b'n' => out.push('\n'),
                b'r' => out.push('\r'),
                b't' => out.push('\t'),
                other => out.push(other as char),
            }
            i += 2;
        } else if bytes[i] == b'"' {
            return Some(out);
        } else {
            let ch = stdin_str[i..].chars().next()?;
            out.push(ch);
            i += ch.len_utf8();
        }
    }
    None
}

fn write_atomic(path: &PathBuf, data: &str) {
    let tmp = path.with_extension("tmp");
    if fs::write(&tmp, data.as_bytes()).is_ok() {
        let _ = fs::rename(&tmp, path);
    }
}

fn emit_init(stdout: &mut io::Stdout, conv_id: &str, model: Option<&str>) {
    let model_part = match model {
        Some(m) => format!("\"model\":\"{}\",", json_escape(m)),
        None => String::new(),
    };
    let _ = writeln!(
        stdout,
        "{{\"event\":\"init\",\"conversation_id\":\"{}\",\"init\":{{{model_part}\"cwd\":\"/work\",\"tools\":[\"run_command\"],\"permission_mode\":\"request-review\"}}}}",
        json_escape(conv_id),
    );
    let _ = stdout.flush();
}

fn emit_step_delta(stdout: &mut io::Stdout, conv_id: &str, step_index: u64, state: &str, text: &str) {
    let _ = writeln!(
        stdout,
        "{{\"event\":\"step_update\",\"step_update\":{{\"conversation_id\":\"{}\",\"step_index\":{step_index},\"state\":\"{state}\",\"step_type\":\"agent_response\",\"text_delta\":\"{}\"}}}}",
        json_escape(conv_id),
        json_escape(text),
    );
    let _ = stdout.flush();
}

fn emit_result(
    stdout: &mut io::Stdout,
    conv_id: &str,
    status: &str,
    response: Option<&str>,
    error_json: Option<&str>,
    usage_json: Option<&str>,
) {
    let mut fields = vec![
        format!("\"conversation_id\":\"{}\"", json_escape(conv_id)),
        format!("\"status\":\"{}\"", json_escape(status)),
        "\"duration_seconds\":0.12".to_owned(),
        "\"num_turns\":1".to_owned(),
    ];
    if let Some(r) = response {
        fields.push(format!("\"response\":\"{}\"", json_escape(r)));
    }
    if let Some(e) = error_json {
        fields.push(format!("\"error\":{e}"));
    }
    if let Some(u) = usage_json {
        fields.push(format!("\"usage\":{u}"));
    }
    let _ = writeln!(
        stdout,
        "{{\"event\":\"result\",\"result\":{{{}}}}}",
        fields.join(",")
    );
    let _ = stdout.flush();
}

fn main() {
    let raw_args: Vec<String> = std::env::args().skip(1).collect();

    // Helper child mode for testing full process-tree termination.
    if raw_args.len() >= 2 && raw_args[0] == "--child-sleep" {
        let secs: u64 = raw_args[1].parse().unwrap_or(30);
        thread::sleep(Duration::from_secs(secs));
        return;
    }

    // Parse official agy flags.
    let mut input_fmt: Option<String> = None;
    let mut output_fmt: Option<String> = None;
    let mut conversation: Option<String> = None;
    let mut model: Option<String> = None;
    let mut effort: Option<String> = None;
    let mut mode: Option<String> = None;
    let mut sandbox = false;

    let mut i = 0;
    while i < raw_args.len() {
        match raw_args[i].as_str() {
            "--input-format" if i + 1 < raw_args.len() => {
                input_fmt = Some(raw_args[i + 1].clone());
                i += 2;
            }
            "--output-format" if i + 1 < raw_args.len() => {
                output_fmt = Some(raw_args[i + 1].clone());
                i += 2;
            }
            "--conversation" if i + 1 < raw_args.len() => {
                conversation = Some(raw_args[i + 1].clone());
                i += 2;
            }
            "--model" if i + 1 < raw_args.len() => {
                model = Some(raw_args[i + 1].clone());
                i += 2;
            }
            "--effort" if i + 1 < raw_args.len() => {
                effort = Some(raw_args[i + 1].clone());
                i += 2;
            }
            "--mode" if i + 1 < raw_args.len() => {
                mode = Some(raw_args[i + 1].clone());
                i += 2;
            }
            "--sandbox" => {
                sandbox = true;
                i += 1;
            }
            "-p" | "--print" | "--prompt" => {
                eprintln!("unexpected -p/--print/--prompt flag in stream-json mode");
                std::process::exit(2);
            }
            "--dangerously-skip-permissions" => {
                eprintln!("forbidden flag --dangerously-skip-permissions");
                std::process::exit(2);
            }
            _ => {
                i += 1;
            }
        }
    }

    if input_fmt.as_deref() != Some("stream-json") || output_fmt.as_deref() != Some("stream-json") {
        eprintln!("fake-agy requires --input-format stream-json --output-format stream-json");
        std::process::exit(2);
    }

    let mut stdin_bytes = Vec::new();
    let _ = io::stdin().read_to_end(&mut stdin_bytes);
    let stdin_str = String::from_utf8_lossy(&stdin_bytes).into_owned();
    let content = match extract_content_field(&stdin_str) {
        Some(c) => c,
        None => {
            eprintln!("fake-agy expected stream-json user message on stdin");
            std::process::exit(2);
        }
    };

    // Record invocation metadata (argv + env key names ONLY, never values) in working dir.
    let mut env_keys: Vec<String> = std::env::vars().map(|(k, _)| k).collect();
    env_keys.sort();
    let argv_json: Vec<String> = raw_args
        .iter()
        .map(|a| format!("\"{}\"", json_escape(a)))
        .collect();
    let env_json: Vec<String> = env_keys
        .iter()
        .map(|k| format!("\"{}\"", json_escape(k)))
        .collect();
    if let Ok(mut f) = OpenOptions::new()
        .create(true)
        .append(true)
        .open(".fake-agy-record.jsonl")
    {
        let _ = writeln!(
            f,
            "{{\"argv\":[{}],\"env_keys\":[{}],\"sandbox\":{},\"model\":\"{}\",\"effort\":\"{}\",\"mode\":\"{}\",\"conversation\":\"{}\"}}",
            argv_json.join(","),
            env_json.join(","),
            sandbox,
            json_escape(model.as_deref().unwrap_or("")),
            json_escape(effort.as_deref().unwrap_or("")),
            json_escape(mode.as_deref().unwrap_or("")),
            json_escape(conversation.as_deref().unwrap_or("")),
        );
    }

    let conv_id = conversation
        .clone()
        .unwrap_or_else(|| "conv-agy-001".to_owned());
    let model_ref = model.as_deref();
    let mut stdout = io::stdout();

    if content.starts_with("[SCENARIO:split_utf8]") {
        let model_part = match model_ref {
            Some(m) => format!("\"model\":\"{}\",", json_escape(m)),
            None => String::new(),
        };
        let line1 = format!(
            "{{\"event\":\"init\",\"conversation_id\":\"{conv_id}\",\"init\":{{{model_part}\"cwd\":\"/work\",\"tools\":[\"run_command\"],\"permission_mode\":\"request-review\"}}}}\n"
        );
        let line2 = format!(
            "{{\"event\":\"step_update\",\"step_update\":{{\"conversation_id\":\"{conv_id}\",\"step_index\":1,\"state\":\"ACTIVE\",\"step_type\":\"agent_response\",\"text_delta\":\"Привет 🚀 \"}}}}\n"
        );
        let line3 = format!(
            "{{\"event\":\"step_update\",\"step_update\":{{\"conversation_id\":\"{conv_id}\",\"step_index\":1,\"state\":\"DONE\",\"step_type\":\"agent_response\",\"text_delta\":\"世界!\"}}}}\n"
        );
        let line4 = format!(
            "{{\"event\":\"result\",\"result\":{{\"conversation_id\":\"{conv_id}\",\"status\":\"SUCCESS\",\"response\":\"Привет 🚀 世界!\",\"duration_seconds\":0.5,\"num_turns\":1,\"usage\":{{\"input_tokens\":12,\"output_tokens\":8}}}}}}\n"
        );
        for line in [
            line1.as_bytes(),
            line2.as_bytes(),
            line3.as_bytes(),
            line4.as_bytes(),
        ] {
            // Flush byte-by-byte to guarantee splits in the middle of multi-byte UTF-8 chars.
            for &b in line {
                let _ = stdout.write_all(&[b]);
                let _ = stdout.flush();
            }
        }
        return;
    }

    if content.starts_with("[SCENARIO:unknown_events]") {
        let model_part = match model_ref {
            Some(m) => format!("\"model\":\"{}\",", json_escape(m)),
            None => String::new(),
        };
        let _ = writeln!(
            stdout,
            "{{\"event\":\"init\",\"conversation_id\":\"{conv_id}\",\"init\":{{{model_part}\"cwd\":\"/work\",\"tools\":[\"run_command\"],\"permission_mode\":\"request-review\",\"extra_init\":true}}}}"
        );
        let _ = writeln!(stdout, "{{\"event\":\"telemetry_heartbeat\",\"seq\":1}}");
        let _ = writeln!(stdout, "{{\"event\":\"tool_trace\",\"step\":2}}");
        let _ = writeln!(
            stdout,
            "{{\"event\":\"step_update\",\"step_update\":{{\"conversation_id\":\"{conv_id}\",\"step_index\":1,\"state\":\"ACTIVE\",\"step_type\":\"thinking\",\"extra_su\":123}}}}"
        );
        emit_step_delta(&mut stdout, &conv_id, 2, "DONE", "ok-delta");
        let _ = writeln!(
            stdout,
            "{{\"event\":\"result\",\"result\":{{\"conversation_id\":\"{conv_id}\",\"status\":\"SUCCESS\",\"response\":\"unknown-handled\",\"duration_seconds\":0.2,\"num_turns\":1,\"usage\":{{\"input_tokens\":5,\"output_tokens\":3}},\"extra_res\":\"ignored\"}}}}"
        );
        let _ = stdout.flush();
        return;
    }

    if content.starts_with("[SCENARIO:error_auth]") {
        emit_init(&mut stdout, &conv_id, model_ref);
        emit_result(
            &mut stdout,
            &conv_id,
            "ERROR",
            Some(""),
            Some("\"User is not logged in; run agy login\""),
            Some("{\"input_tokens\":50,\"output_tokens\":10,\"total_tokens\":60}"),
        );
        std::process::exit(1);
    }

    if content.starts_with("[SCENARIO:error_limit]") {
        emit_init(&mut stdout, &conv_id, model_ref);
        emit_result(
            &mut stdout,
            &conv_id,
            "ERROR",
            Some(""),
            Some("{\"code\":\"429\",\"message\":\"rate limit exceeded\"}"),
            None,
        );
        std::process::exit(1);
    }

    if content.starts_with("[SCENARIO:error_capacity]") {
        emit_init(&mut stdout, &conv_id, model_ref);
        emit_result(
            &mut stdout,
            &conv_id,
            "ERROR",
            Some(""),
            Some("{\"code\":\"503\",\"message\":\"No capacity available for model\"}"),
            Some("{\"input_tokens\":25,\"output_tokens\":0,\"total_tokens\":25}"),
        );
        std::process::exit(1);
    }

    if content.starts_with("[SCENARIO:error_permission]") {
        emit_init(&mut stdout, &conv_id, model_ref);
        emit_result(
            &mut stdout,
            &conv_id,
            "ERROR",
            Some(""),
            Some("\"permission denied for write operation\""),
            None,
        );
        std::process::exit(1);
    }

    if content.starts_with("[SCENARIO:error_generic]") {
        emit_init(&mut stdout, &conv_id, model_ref);
        emit_result(
            &mut stdout,
            &conv_id,
            "ERROR",
            Some(""),
            Some("\"backend execution crashed\""),
            None,
        );
        std::process::exit(1);
    }

    if content.starts_with("[SCENARIO:status_canceled]") {
        emit_init(&mut stdout, &conv_id, model_ref);
        emit_result(
            &mut stdout,
            &conv_id,
            "CANCELED",
            None,
            Some("\"canceled by user\""),
            Some("{\"input_tokens\":10,\"output_tokens\":2,\"total_tokens\":12}"),
        );
        std::process::exit(1);
    }

    if content.starts_with("[SCENARIO:status_interrupted]") {
        emit_init(&mut stdout, &conv_id, model_ref);
        emit_result(
            &mut stdout,
            &conv_id,
            "INTERRUPTED",
            None,
            Some("\"interrupted by signal\""),
            None,
        );
        std::process::exit(1);
    }

    if content.starts_with("[SCENARIO:status_waiting]") {
        emit_init(&mut stdout, &conv_id, model_ref);
        emit_result(
            &mut stdout,
            &conv_id,
            "WAITING",
            None,
            Some("\"waiting for tool permission approval\""),
            None,
        );
        std::process::exit(1);
    }

    if content.starts_with("[SCENARIO:status_invalid]") {
        emit_init(&mut stdout, &conv_id, model_ref);
        emit_result(
            &mut stdout,
            &conv_id,
            "INVALID",
            None,
            Some("\"invalid request\""),
            None,
        );
        std::process::exit(1);
    }

    if content.starts_with("[SCENARIO:status_running]") {
        emit_init(&mut stdout, &conv_id, model_ref);
        emit_result(&mut stdout, &conv_id, "RUNNING", None, None, None);
        std::process::exit(1);
    }

    if content.starts_with("[SCENARIO:flat_result]") {
        emit_init(&mut stdout, &conv_id, model_ref);
        let _ = writeln!(
            stdout,
            "{{\"event\":\"result\",\"conversation_id\":\"{conv_id}\",\"status\":\"SUCCESS\",\"response\":\"flat-should-fail\"}}"
        );
        let _ = stdout.flush();
        return;
    }

    if content.starts_with("[SCENARIO:success_nonzero_exit]") {
        emit_init(&mut stdout, &conv_id, model_ref);
        emit_result(
            &mut stdout,
            &conv_id,
            "SUCCESS",
            Some("should-fail-nonzero"),
            None,
            Some("{\"input_tokens\":33,\"output_tokens\":11,\"total_tokens\":44}"),
        );
        std::process::exit(7);
    }

    if content.starts_with("[SCENARIO:eof_no_result]") {
        emit_init(&mut stdout, &conv_id, model_ref);
        emit_step_delta(&mut stdout, &conv_id, 1, "ACTIVE", "partial");
        return;
    }

    if content.starts_with("[SCENARIO:two_results]") {
        emit_init(&mut stdout, &conv_id, model_ref);
        emit_result(&mut stdout, &conv_id, "SUCCESS", Some("first"), None, None);
        emit_result(&mut stdout, &conv_id, "SUCCESS", Some("second"), None, None);
        thread::sleep(Duration::from_secs(10));
        return;
    }

    if let Some(rest) = content.strip_prefix("[SCENARIO:temp_error_wait:") {
        let gate_path = PathBuf::from(rest.trim_end_matches(']'));
        emit_init(&mut stdout, &conv_id, model_ref);
        let _ = writeln!(
            stdout,
            "{{\"event\":\"step_update\",\"step_update\":{{\"conversation_id\":\"{conv_id}\",\"step_index\":1,\"state\":\"ACTIVE\",\"step_type\":\"error_message\"}}}}"
        );
        let _ = stdout.flush();
        let dl = std::time::Instant::now() + Duration::from_secs(5);
        while !gate_path.exists() && std::time::Instant::now() < dl {
            thread::sleep(Duration::from_millis(15));
        }
        emit_step_delta(&mut stdout, &conv_id, 2, "DONE", "recovered after 503");
        emit_result(
            &mut stdout,
            &conv_id,
            "SUCCESS",
            Some("recovered after 503"),
            None,
            Some("{\"input_tokens\":10,\"output_tokens\":5,\"total_tokens\":15}"),
        );
        return;
    }

    if content.starts_with("[SCENARIO:huge_stream_9mb]") {
        emit_init(&mut stdout, &conv_id, model_ref);
        let chunk = "a".repeat(4096);
        // Emit ~9.2 MiB of step_update lines (exceeds 8 MiB default, stays well under 64 MiB limit).
        for idx in 0..2350u64 {
            emit_step_delta(&mut stdout, &conv_id, idx, "ACTIVE", &chunk);
        }
        emit_result(
            &mut stdout,
            &conv_id,
            "SUCCESS",
            Some("stream-9mb-ok"),
            None,
            Some("{\"input_tokens\":1000,\"output_tokens\":500,\"total_tokens\":1500}"),
        );
        return;
    }

    if let Some(rest) = content.strip_prefix("[SCENARIO:sleep_child:") {
        let parts: Vec<&str> = rest.trim_end_matches(']').split('|').collect();
        if parts.len() == 2 {
            let ready_path = PathBuf::from(parts[0]);
            let child_pid_path = PathBuf::from(parts[1]);
            if let Ok(exe) = std::env::current_exe()
                && let Ok(child) = Command::new(exe)
                    .args(["--child-sleep", "30"])
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .spawn()
            {
                emit_init(&mut stdout, &conv_id, model_ref);
                emit_step_delta(&mut stdout, &conv_id, 1, "ACTIVE", "working...");
                write_atomic(&child_pid_path, &child.id().to_string());
                write_atomic(&ready_path, &std::process::id().to_string());
                thread::sleep(Duration::from_secs(30));
                return;
            }
        }
    }

    if let Some(rest) = content.strip_prefix("[SCENARIO:sleep_restart:") {
        let ready_path = PathBuf::from(rest.trim_end_matches(']'));
        emit_init(&mut stdout, &conv_id, model_ref);
        write_atomic(&ready_path, &std::process::id().to_string());
        thread::sleep(Duration::from_secs(30));
        return;
    }

    if content.starts_with("[SCENARIO:env_check]") {
        let leaked: Vec<String> = env_keys
            .iter()
            .filter(|k| {
                k.to_ascii_uppercase().starts_with("BATONLOOM_")
                    || k.eq_ignore_ascii_case("SECRET_TOKEN_LEAK_TEST")
                    || k.eq_ignore_ascii_case("OPENAI_API_KEY")
            })
            .cloned()
            .collect();
        emit_init(&mut stdout, &conv_id, model_ref);
        if !leaked.is_empty() {
            emit_result(
                &mut stdout,
                &conv_id,
                "ERROR",
                Some(""),
                Some(&format!("\"leaked env keys: {}\"", json_escape(&leaked.join(",")))),
                None,
            );
            std::process::exit(1);
        }
        let resp = format!("env-ok:{}", env_keys.join(","));
        emit_result(
            &mut stdout,
            &conv_id,
            "SUCCESS",
            Some(&resp),
            None,
            Some("{\"input_tokens\":10,\"output_tokens\":4}"),
        );
        return;
    }

    if content.starts_with("[SCENARIO:no_usage]") {
        emit_init(&mut stdout, &conv_id, model_ref);
        emit_result(
            &mut stdout,
            &conv_id,
            "SUCCESS",
            Some("reply-without-usage"),
            None,
            None,
        );
        return;
    }

    // Default normal streaming + result (and conversation resume echo).
    emit_init(&mut stdout, &conv_id, model_ref);
    emit_step_delta(&mut stdout, &conv_id, 1, "ACTIVE", "chunk-1 ");
    thread::sleep(Duration::from_millis(20));
    emit_step_delta(&mut stdout, &conv_id, 1, "DONE", "chunk-2");
    let final_resp = if let Some(ref resumed) = conversation {
        format!("resumed({resumed}): {content}")
    } else {
        format!("fresh({conv_id}): {content}")
    };
    let usage = if conversation.is_some() {
        "{\"input_tokens\":240,\"output_tokens\":95,\"total_tokens\":335}"
    } else {
        "{\"input_tokens\":100,\"output_tokens\":40,\"total_tokens\":140}"
    };
    emit_result(
        &mut stdout,
        &conv_id,
        "SUCCESS",
        Some(&final_resp),
        None,
        Some(usage),
    );
}
