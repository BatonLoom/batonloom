//! Turns raw action lines of a CLI into short ones. Nothing is added: lines are only cut,
//! grouped, or left out when they are BatonLoom's own team tool.

const SHOWN_SEARCHES: usize = 3;
const SHELLS: &[&str] = &["pwsh", "powershell", "bash", "zsh", "sh", "cmd"];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Action {
    pub verb: &'static str,
    pub text: String,
    /// Exit code or refusal, shown apart from the command.
    pub problem: String,
}

pub fn tidy(lines: &[String]) -> Vec<Action> {
    let mut out: Vec<Action> = Vec::new();
    let mut searches = 0;
    let mut team = false;
    let mut last_search = None;
    for line in lines {
        let a = action(line);
        match a.verb {
            "team" => {
                if !std::mem::replace(&mut team, true) {
                    out.push(a);
                }
                continue;
            }
            "" => continue,
            "search" => {
                searches += 1;
                if searches > SHOWN_SEARCHES {
                    last_search = Some(last_search.unwrap_or(out.len()));
                    continue;
                }
            }
            _ => {}
        }
        if out.last() != Some(&a) {
            out.push(a);
        }
    }
    if let Some(at) = last_search {
        out.insert(
            at,
            Action {
                verb: "search",
                text: format!("and {} more", searches - SHOWN_SEARCHES),
                problem: String::new(),
            },
        );
    }
    out
}

fn action(line: &str) -> Action {
    let new = |verb: &'static str, text: &str, problem: &str| Action {
        verb,
        text: text.to_owned(),
        problem: problem.to_owned(),
    };
    let line = line.trim();
    if line == "MCP Tool task" || line.starts_with("Used batonloom ") {
        return new("team", "used the task board", "");
    }
    if let Some(text) = line.strip_suffix(" on Web") {
        return new("search", unquote(text), "");
    }
    for (start, verb) in [
        ("Searched ", "search"),
        ("Used ", "tool"),
        ("MCP Tool ", "tool"),
        ("Added ", "add"),
        ("Edited ", "edit"),
        ("Deleted ", "delete"),
        ("File ", "file"),
    ] {
        if let Some(text) = line.strip_prefix(start) {
            // Antigravity reads the description of BatonLoom's tool as a file.
            if verb == "file" && text.replace('\\', "/").contains("/mcp/batonloom/") {
                return new("", "", "");
            }
            return new(verb, text, "");
        }
    }
    if let Some(text) = line.strip_prefix("Did not run ") {
        return new("run", &command(text), "not run");
    }
    if let Some(text) = line.strip_prefix("Did not change ") {
        return new("edit", text, "not changed");
    }
    let text = line.strip_prefix("Ran ").unwrap_or(line);
    match text.rsplit_once(" (exit ") {
        Some((text, code)) => new(
            "run",
            &command(text),
            &format!("exit {}", code.trim_end_matches(')')),
        ),
        None => new("run", &command(text), ""),
    }
}

/// Removes the shell that a CLI puts around a command: `pwsh.exe -Command '...'`.
fn command(raw: &str) -> String {
    let inner = [" -Command ", " -lc ", " -c ", " /c "]
        .iter()
        .find_map(|flag| {
            let (shell, rest) = raw.split_once(flag)?;
            let program = shell.trim_matches(['"', '\'']);
            let name = program.rsplit(['/', '\\']).next()?.to_lowercase();
            let name = name.split([' ', '"']).next()?;
            let name = name.strip_suffix(".exe").unwrap_or(name);
            SHELLS.contains(&name).then_some(rest)
        });
    let Some(inner) = inner else {
        return raw.to_owned();
    };
    let inner = inner.trim();
    let open = inner.chars().next().filter(|c| matches!(c, '"' | '\''));
    let text = match open {
        Some(q) => {
            let rest = &inner[1..];
            rest.strip_suffix(q).unwrap_or(rest)
        }
        None => inner,
    };
    // Quotes inside a quoted command, and separators written twice.
    text.replace("'\"'\"'", "'")
        .replace("'\"'", "'")
        .replace("\"'\"", "'")
        .replace("\\\\", "\\")
}

fn unquote(text: &str) -> &str {
    text.strip_prefix('"')
        .and_then(|t| t.strip_suffix('"'))
        .unwrap_or(text)
}

/// One line for a message that BatonLoom wrote to move a team. `None` for other messages.
pub fn own_message(text: &str) -> Option<String> {
    if text.starts_with("You lead a team in BatonLoom.") {
        let goal = text.split_once("Goal:\n").map_or("", |(_, t)| t);
        let goal = goal.split("\n\nWorkers").next().unwrap_or(goal);
        return Some(format!("plans the work: {}", goal.trim()));
    }
    if text.starts_with("A task is waiting for you in BatonLoom.") {
        return Some("works on the task".to_owned());
    }
    if text.starts_with("Tasks of your BatonLoom team are waiting") {
        return Some("checks the result".to_owned());
    }
    let rest = text.strip_prefix("Continue task ")?;
    let (task, rest) = rest.split_once(',')?;
    rest.starts_with(" which another attempt left unfinished")
        .then(|| format!("continues task {task}"))
}

/// `input_tokens=153723` and the rest of a usage line as `154k in, 14k out`.
pub fn usage(raw: &str) -> String {
    let value = |name: &str| {
        raw.split_whitespace()
            .filter_map(|p| p.split_once('='))
            .find(|(k, _)| *k == name)
            .and_then(|(_, v)| v.parse::<u64>().ok())
    };
    match (value("input_tokens"), value("output_tokens")) {
        (Some(i), Some(o)) => format!("{} in, {} out", short(i), short(o)),
        _ => format!("tokens: {}", raw.replace("_tokens=", " ")),
    }
}

fn short(n: u64) -> String {
    match n {
        0..1000 => n.to_string(),
        1000..10_000 => format!("{}.{}k", n / 1000, n % 1000 / 100),
        10_000..1_000_000 => format!("{}k", (n + 500) / 1000),
        _ => format!("{}.{}M", n / 1_000_000, n % 1_000_000 / 100_000),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn all(lines: &[&str]) -> Vec<String> {
        let lines: Vec<String> = lines.iter().map(|l| (*l).to_owned()).collect();
        tidy(&lines)
            .iter()
            .map(|a| {
                format!("{} {} {}", a.verb, a.text, a.problem)
                    .trim()
                    .to_owned()
            })
            .collect()
    }

    #[test]
    fn shell_wrappers_are_removed() {
        let shell = r#"Ran "C:\\Users\\me\\WindowsApps\\pwsh.exe" -Command "#;
        assert_eq!(
            all(&[
                &format!(r#"{shell}"rg -n -g '"'!.git'"' '\\bagy\\b'" (exit -1)"#),
                &format!("{shell}'agy --help'"),
                "Ran /bin/bash -lc 'cargo test'",
                "Ran python -c 'print(1)'",
                "cargo check",
            ]),
            [
                r"run rg -n -g '!.git' '\bagy\b' exit -1",
                "run agy --help",
                "run cargo test",
                "run python -c 'print(1)'",
                "run cargo check",
            ]
        );
    }

    #[test]
    fn searches_and_team_tools_are_grouped() {
        assert_eq!(
            all(&[
                "File /C:/Users/me/.gemini/antigravity-cli/mcp/batonloom/task.json",
                "MCP Tool task",
                "MCP Tool task",
                "\"a\" on Web",
                "\"b\" on Web",
                "Searched c",
                "\"d\" on Web",
                "\"e\" on Web",
                "File job.txt",
                "Used batonloom dispatch",
            ]),
            [
                "team used the task board",
                "search a",
                "search b",
                "search c",
                "search and 2 more",
                "file job.txt",
            ]
        );
    }

    #[test]
    fn own_messages_and_usage_are_short() {
        let plan = "You lead a team in BatonLoom.\n\nGoal:\nship it\n\nWorkers (use";
        assert_eq!(own_message(plan).unwrap(), "plans the work: ship it");
        assert_eq!(own_message("Continue task list, please"), None);
        assert_eq!(
            usage("cached_input_tokens=9 input_tokens=153723 output_tokens=1420"),
            "154k in, 1.4k out"
        );
    }
}
