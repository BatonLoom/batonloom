//! Models and sign-in state, read from the installed CLI. Nothing here is a list of our own:
//! a CLI update changes the answer. These commands start no model turn.

use super::{ANTIGRAVITY_ADAPTER_ID, CODEX_ADAPTER_ID};
use crate::adapters::antigravity::is_allowed_antigravity_env_key;
use crate::adapters::codex::is_allowed_codex_env_key;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::io::Read;
use std::path::Path;
use std::process::Stdio;
use std::sync::mpsc;
use std::time::{Duration, Instant};

const TIMEOUT: Duration = Duration::from_secs(40);
const MAX_OUTPUT_BYTES: u64 = 8 * 1024 * 1024;
const MAX_MODELS: usize = 64;
const MAX_NAME_BYTES: usize = 128;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentModel {
    pub id: String,
    pub name: String,
    /// Reasoning levels of this model; empty when the CLI does not report them.
    pub efforts: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentInfo {
    pub models: Vec<AgentModel>,
    /// `None` when the CLI did not say.
    pub signed_in: Option<bool>,
    pub account: String,
    /// Why there is no model list.
    pub problem: String,
}

/// The CLIs that `read` knows.
pub fn supported(adapter_id: &str) -> bool {
    [CODEX_ADAPTER_ID, ANTIGRAVITY_ADAPTER_ID].contains(&adapter_id)
}

pub fn read(adapter_id: &str, program: &Path) -> Option<AgentInfo> {
    match adapter_id {
        CODEX_ADAPTER_ID => Some(std::thread::scope(|s| {
            let login = s.spawn(|| run(program, &["login", "status"], is_allowed_codex_env_key));
            let models = run(program, &["debug", "models"], is_allowed_codex_env_key);
            let login = login.join().unwrap_or_else(|_| Err(String::new()));
            codex_info(models, login)
        })),
        ANTIGRAVITY_ADAPTER_ID => Some(antigravity_info(run(
            program,
            &["models"],
            is_allowed_antigravity_env_key,
        ))),
        _ => None,
    }
}

struct Output {
    ok: bool,
    stdout: String,
    stderr: String,
}

fn run(program: &Path, args: &[&str], env: fn(&str) -> bool) -> Result<Output, String> {
    let mut child = crate::background_command(program)
        .args(args)
        .env_clear()
        .envs(std::env::vars_os().filter(|(k, _)| k.to_str().is_some_and(env)))
        // Outside the project, so project settings cannot change the answer.
        .current_dir(std::env::temp_dir())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("cannot start the CLI: {e}"))?;
    let read = |pipe: Option<Box<dyn Read + Send>>| {
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let mut buf = Vec::new();
            if let Some(pipe) = pipe {
                let _ = pipe.take(MAX_OUTPUT_BYTES).read_to_end(&mut buf);
            }
            let _ = tx.send(String::from_utf8_lossy(&buf).into_owned());
        });
        rx
    };
    let out = read(child.stdout.take().map(|p| Box::new(p) as _));
    let err = read(child.stderr.take().map(|p| Box::new(p) as _));
    let end = Instant::now() + TIMEOUT;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if Instant::now() < end => std::thread::sleep(Duration::from_millis(20)),
            other => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(match other {
                    Err(e) => format!("cannot wait for the CLI: {e}"),
                    _ => "the CLI did not answer in time".to_owned(),
                });
            }
        }
    };
    let text = |rx: mpsc::Receiver<String>| {
        rx.recv_timeout(Duration::from_secs(5))
            .map_err(|_| "the CLI did not finish its answer".to_owned())
    };
    Ok(Output {
        ok: status.success(),
        stdout: text(out)?,
        stderr: text(err)?,
    })
}

fn usable(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= MAX_NAME_BYTES
        && !text.starts_with('-')
        && !text.chars().any(char::is_control)
}

fn codex_info(models: Result<Output, String>, login: Result<Output, String>) -> AgentInfo {
    let mut info = AgentInfo::default();
    if let Ok(out) = login {
        let text = format!("{}\n{}", out.stdout, out.stderr);
        let line = |start: &str| text.lines().find(|l| l.trim().starts_with(start));
        if let Some(l) = line("Logged in") {
            info.signed_in = Some(true);
            // With an API key, a part of the key follows the dash.
            let l = l.split(" - ").next().unwrap_or(l).trim();
            info.account = l.chars().take(MAX_NAME_BYTES).collect();
        } else if line("Not logged in").is_some() {
            info.signed_in = Some(false);
        }
    }
    let list = models.and_then(|out| {
        serde_json::from_str::<Value>(&out.stdout)
            .map_err(|_| "this Codex version did not return a model list".to_owned())
    });
    match list {
        Ok(v) => {
            info.models = v["models"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|m| m["visibility"].as_str().is_none_or(|v| v == "list"))
                .filter_map(|m| {
                    let id = m["slug"].as_str().filter(|s| usable(s))?.to_owned();
                    let name = m["display_name"].as_str().filter(|s| usable(s));
                    let levels = m["supported_reasoning_levels"].as_array();
                    Some(AgentModel {
                        name: name.unwrap_or(&id).to_owned(),
                        efforts: levels
                            .into_iter()
                            .flatten()
                            .filter_map(|l| l["effort"].as_str().filter(|s| usable(s)))
                            .map(str::to_owned)
                            .collect(),
                        id,
                    })
                })
                .take(MAX_MODELS)
                .collect();
            if info.models.is_empty() {
                info.problem = "Codex returned an empty model list".to_owned();
            }
        }
        Err(why) => info.problem = why,
    }
    info
}

/// Only split a variant when both the ID and the CLI's display label agree.
pub fn agy_variant(model: &AgentModel) -> Option<(&str, &str, &str)> {
    let (base, level) = model.id.rsplit_once('-')?;
    let (name, suffix) = model.name.strip_suffix(')')?.rsplit_once(" (")?;
    (!base.is_empty()
        && !name.is_empty()
        && suffix.eq_ignore_ascii_case(level)
        && matches!(level, "none" | "low" | "medium" | "high" | "xhigh" | "max"))
    .then_some((base, name, level))
}

fn antigravity_info(models: Result<Output, String>) -> AgentInfo {
    let mut info = AgentInfo::default();
    let out = match models {
        Ok(out) => out,
        Err(why) => {
            info.problem = why;
            return info;
        }
    };
    if out.ok {
        info.models = out
            .stdout
            .lines()
            .filter_map(|l| l.trim_end().split_once('\t'))
            .map(|(id, name)| (id.trim(), name.trim()))
            .filter(|(id, name)| usable(id) && usable(name) && !id.contains(' '))
            .map(|(id, name)| AgentModel {
                id: id.to_owned(),
                name: name.to_owned(),
                efforts: Vec::new(),
            })
            .take(MAX_MODELS)
            .collect();
    }
    if !info.models.is_empty() {
        info.signed_in = Some(true);
        return info;
    }
    let text = format!("{}\n{}", out.stdout, out.stderr).to_lowercase();
    let signed_out = ["sign in", "signed in", "log in", "logged in", "login"];
    if signed_out.iter().any(|s| text.contains(s)) {
        info.signed_in = Some(false);
    }
    info.problem = "Antigravity did not return a model list".to_owned();
    info
}

#[cfg(test)]
mod tests {
    use super::*;

    fn out(stdout: &str, stderr: &str) -> Result<Output, String> {
        Ok(Output {
            ok: true,
            stdout: stdout.to_owned(),
            stderr: stderr.to_owned(),
        })
    }

    #[test]
    fn codex_models_and_login_come_from_its_answer() {
        let models = r#"{"models":[
            {"slug":"new-model","display_name":"New Model","visibility":"list",
             "supported_reasoning_levels":[{"effort":"low"},{"effort":"ultra"}]},
            {"slug":"secret","display_name":"Secret","visibility":"hide"},
            {"slug":"--bad","visibility":"list"}]}"#;
        let info = codex_info(out(models, ""), out("", "Logged in using ChatGPT\n"));
        assert_eq!(info.models.len(), 1);
        assert_eq!(info.models[0].id, "new-model");
        assert_eq!(info.models[0].efforts, ["low", "ultra"]);
        assert_eq!(info.signed_in, Some(true));
        let info = codex_info(
            out("error: unrecognized subcommand", ""),
            out("", "Logged in using an API key - sk-proj-***ABCDE"),
        );
        assert_eq!(info.account, "Logged in using an API key");
        assert!(info.models.is_empty() && !info.problem.is_empty());
        let info = codex_info(Err("x".to_owned()), out("", "Not logged in\n"));
        assert_eq!(info.signed_in, Some(false));
    }

    #[test]
    fn antigravity_models_come_from_its_answer() {
        let text = "Fetching available models...\nnew-high\tNew (High)\r\nnew-low\tNew (Low)\n";
        let info = antigravity_info(out(text, ""));
        assert_eq!(info.signed_in, Some(true));
        assert_eq!(info.models[1].id, "new-low");
        assert_eq!(info.models[0].name, "New (High)");
        assert_eq!(agy_variant(&info.models[0]), Some(("new", "New", "high")));
        let m = antigravity_info(out(
            "gemini-4-hydrogen-xhigh\tGemini Hydrogen (XHigh)\nfoo-low\tFoo\n",
            "",
        ));
        assert_eq!(
            agy_variant(&m.models[0]),
            Some(("gemini-4-hydrogen", "Gemini Hydrogen", "xhigh"))
        );
        assert!(agy_variant(&m.models[1]).is_none());
        let info = antigravity_info(out("", "Please sign in first"));
        assert_eq!(info.signed_in, Some(false));
    }
}
