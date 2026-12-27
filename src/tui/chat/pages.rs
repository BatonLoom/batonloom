//! Lists and short forms that open below the chat.

use super::activity;
use super::draw::{self, Look, Paint, Row};
use super::{COMMANDS, Chat, Wait, draft, handle, handles, select, stopped};
use crate::adapters::info;
use crate::tui::action::UiAction;
use crate::tui::approval_view;
use crate::tui::run_view::Part;
use crate::tui::state::{AppState, DraftBuffer, NewAgent};
use crate::tui::team_view::HandoffStep;
use batonloom_core::{SessionId, SessionStatus};
use ratatui::style::Style;

const DETAIL_ROWS: usize = 12;
const CLI_DEFAULT: &str = "CLI default";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Page {
    Chat,
    FirstLook,
    Look,
    Settings,
    Label,
    Agents,
    Sessions,
    Remove,
    Shutdown,
    Goal,
    Team,
    Together,
    Start,
    Handoff,
    Role,
    Attach,
    NewKind,
    NewFolder,
    NewProgram,
    NewOptions,
    NewModelList,
    NewEffort,
    NewModel,
    NewTrust,
}

impl Page {
    pub fn has_text(self) -> bool {
        matches!(
            self,
            Self::Label | Self::Goal | Self::NewFolder | Self::NewProgram | Self::NewModel
        )
    }

    pub fn text_title(self) -> (&'static str, &'static str) {
        match self {
            Self::Label => (
                "Local agent label (up to 32 characters)",
                "enter save, empty clears, esc cancel",
            ),
            Self::Goal => ("Goal for the team", "enter next, esc cancel"),
            Self::NewFolder => ("Project folder", "enter next, esc cancel"),
            Self::NewProgram => ("Path of the program", "enter next, esc cancel"),
            Self::NewModel => (
                "Model name",
                "enter save, empty means the CLI default, esc back",
            ),
            _ => ("", ""),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Pick {
    Command(&'static str),
    Agent(SessionId),
    Session(SessionId),
    Look(Look),
    Go(Page),
    Mouse,
    EditModel,
    Decide(char),
    HandoffTo(usize),
    Unverified(&'static str),
    Join(usize),
    Leave,
    Member(usize),
    StartTeam,
    SendAlone,
    StartWork,
    Attach(usize),
    Kind(usize),
    Access,
    Option(String),
    Inspect,
    Allow,
    Trust,
    Model(Option<String>),
    Remove,
    Shutdown,
    Back,
}

pub(super) struct Item {
    pub label: String,
    pub hint: String,
    pub pick: Pick,
}

fn item(label: impl Into<String>, hint: impl Into<String>, pick: Pick) -> Item {
    Item {
        label: label.into(),
        hint: hint.into(),
        pick,
    }
}

pub(super) struct Menu {
    pub title: Vec<(String, Style)>,
    pub sample: Vec<Row>,
    pub items: Vec<Item>,
    pub foot: &'static str,
}

fn sample(p: Paint) -> Vec<Row> {
    let mut rows = draw::mine("add a --json flag to status", "codex", p, 62);
    rows.push(Row::default());
    let text = "**codex** Done: `status --json` works.\n```rust\nlet json = args.contains(\"--json\"); // new flag\n```\n```diff\n+ println!(\"{status}\");\n- print_table();\n```";
    rows.extend(draw::markdown(
        text,
        p,
        &[ratatui::text::Span::raw("  ")],
        62,
    ));
    rows
}

impl Chat {
    pub(super) fn menu(&self, ui: &AppState) -> Option<Menu> {
        let p = self.paint;
        let mut title: Vec<(String, Style)> = Vec::new();
        let mut items = Vec::new();
        let mut foot = "enter choose, esc cancel";
        let mut rows = Vec::new();
        let head = |t: &str| (t.to_owned(), p.bold());
        let note = |t: String| (t, p.dim());
        match self.page {
            page if page.has_text() => return None,
            Page::Chat if self.request_open(ui) => {
                let view = &ui.approval_view;
                let r = view.current_item()?;
                let who = handle(ui, &SessionId::new(r.session_id.as_str()));
                title.push((
                    format!("{who} asks for permission: {}", r.title),
                    p.question(),
                ));
                title.push((String::new(), p.dim()));
                let detail: Vec<&str> = r.detail.split('\n').collect();
                let last = detail.len().saturating_sub(DETAIL_ROWS);
                let from = view.scroll.min(last);
                for l in detail.iter().skip(from).take(DETAIL_ROWS) {
                    title.push((format!("  {l}"), Style::default()));
                }
                if last > 0 {
                    title.push(note(format!(
                        "  lines {}-{} of {}, PageUp and PageDown scroll",
                        from + 1,
                        from + DETAIL_ROWS.min(detail.len()),
                        detail.len()
                    )));
                }
                title.push(note(format!("  in {}", r.cwd)));
                if !r.reason.is_empty() {
                    title.push(note(format!("  Reason given by the CLI: {}", r.reason)));
                }
                let key = |k: &'static str| if self.letters { k } else { "" };
                items.push(item("Allow once", key("a"), Pick::Decide('a')));
                if r.allow_session {
                    items.push(item("Allow for this session", key("s"), Pick::Decide('s')));
                }
                items.push(item("Deny", key("d"), Pick::Decide('d')));
                if view.items.len() > 1 {
                    items.push(item("Next request", key("n"), Pick::Decide('n')));
                }
                foot = if self.letters {
                    "enter choose, esc answer later"
                } else if self.armed {
                    "enter choose, esc answer later. Typing goes to your message"
                } else {
                    "press Tab to answer"
                };
            }
            Page::Chat => {
                let text = &ui.drafts.get(&ui.selected_chat)?.text;
                if let Some(name) = super::inline_mention(ui) {
                    let name = name.to_lowercase();
                    items = self.agents(ui);
                    items.retain(|i| i.label[1..].starts_with(&name));
                    if items.is_empty() || (items.len() == 1 && items[0].label[1..] == name) {
                        return None;
                    }
                    foot = "tab insert agent, esc remove mention";
                } else if text.contains(char::is_whitespace) {
                    return None;
                } else if text.starts_with('/') {
                    items.extend(
                        COMMANDS
                            .iter()
                            .filter(|c| c.name.starts_with(text.as_str()))
                            .filter(|c| c.shown(ui))
                            .map(|c| item(c.name, c.hint, Pick::Command(c.name))),
                    );
                } else if let Some(name) = text.strip_prefix('@') {
                    let name = name.to_lowercase();
                    items = self.agents(ui);
                    items.retain(|i| i.label[1..].starts_with(&name));
                }
                if items.is_empty() {
                    return None;
                }
                if super::inline_mention(ui).is_none() {
                    foot = "enter choose, tab complete, esc close";
                }
            }
            Page::FirstLook | Page::Look => {
                title.push(head("How should BatonLoom look?"));
                if self.page == Page::FirstLook {
                    title.push(note("You can change it later in /settings.".to_owned()));
                }
                rows = sample(p);
                for look in Look::ALL {
                    items.push(item(look.label(), "", Pick::Look(look)));
                }
                foot = "up and down preview, enter choose";
            }
            Page::Settings => {
                title.push(head("Settings"));
                if ui.work_mode
                    && ui
                        .sessions
                        .iter()
                        .any(|s| s.id == ui.selected_chat && !stopped(ui, &s.id))
                {
                    items.push(item(
                        format!("Label for @{}", handle(ui, &ui.selected_chat)),
                        self.settings
                            .labels
                            .get(ui.selected_chat.as_str())
                            .cloned()
                            .unwrap_or_else(|| "local only".into()),
                        Pick::Command("/label"),
                    ));
                }
                if ui.work_mode
                    && ui.sessions.iter().any(|s| {
                        s.id == ui.selected_chat
                            && info::supported(&s.client_kind)
                            && !stopped(ui, &s.id)
                    })
                {
                    items.push(item(
                        format!("Model for @{}", handle(ui, &ui.selected_chat)),
                        "Change this agent only",
                        Pick::EditModel,
                    ));
                }
                items.push(item("Appearance", p.look.label(), Pick::Go(Page::Look)));
                items.push(item(
                    "Mouse",
                    if self.settings.mouse_always {
                        "always on. Hold Shift to select text"
                    } else {
                        "only in lists, so scrolling and copying work as usual"
                    },
                    Pick::Mouse,
                ));
                foot = "enter change, esc close";
            }
            Page::Agents => {
                title.push(head("Agents"));
                items = self.agents(ui);
                if ui.work_mode || items.is_empty() {
                    items.push(item(
                        "Add an agent",
                        "Reuse a CLI or choose another",
                        Pick::Command("/new"),
                    ));
                }
            }
            Page::Remove => {
                let who = handle(ui, &ui.selected_chat);
                title.push(head(&format!("Stop {who} for good?")));
                title.push(note(
                    "Its messages and files stay. It cannot get new messages.".to_owned(),
                ));
                items.push(item("Cancel", "", Pick::Back));
                items.push(item(format!("Stop {who}"), "", Pick::Remove));
            }
            Page::Sessions => {
                title.push(head("Conversations"));
                items = self.sessions(ui);
                foot = "enter open and show the last messages, esc cancel";
            }
            Page::Shutdown => {
                title.push(head("Stop the background daemon?"));
                title.push(note("Running turns stop too. BatonLoom closes.".to_owned()));
                items.push(item("Cancel", "", Pick::Back));
                items.push(item("Stop everything", "", Pick::Shutdown));
            }
            Page::Together => {
                let name = |id: &str| handle(ui, &SessionId::new(id));
                let leader = ui.run_view.leader()?;
                let lead = name(&leader.session_id);
                let workers: Vec<_> = ui
                    .run_view
                    .members()
                    .filter(|r| r.part == Part::Worker)
                    .map(|r| name(&r.session_id))
                    .collect();
                title.push(head("Work on this together?"));
                title.push(note(ui.run_view.goal.clone()));
                title.push(note(format!(
                    "{lead} plans and checks, {} does the work. No more questions until the end, except permission requests. Uses all their models.",
                    workers.join(", ")
                )));
                let bound = |r: &crate::tui::run_view::RunRow| {
                    let meta = ui.session_meta.get(&SessionId::new(r.session_id.as_str()));
                    meta.is_some_and(|m| m.team.is_some())
                };
                if ui.run_view.members().any(bound) {
                    title.push(note("They leave their earlier team.".to_owned()));
                }
                items.push(item("Start together", "", Pick::StartTeam));
                items.push(item(format!("Send only to {lead}"), "", Pick::SendAlone));
            }
            Page::Team => {
                title.push(head("New team"));
                title.push(note(format!("Goal: {}", ui.run_view.goal)));
                for (n, r) in ui.run_view.rows.iter().enumerate() {
                    let part = match r.part {
                        Part::Leader => "leader",
                        Part::Worker => "worker",
                        Part::Out => "not in the team",
                    };
                    let who = handle(ui, &SessionId::new(r.session_id.as_str()));
                    let mut details = vec![part.to_owned()];
                    details.extend(self.agent_details(
                        ui,
                        &SessionId::new(r.session_id.as_str()),
                        false,
                    ));
                    items.push(item(who, details.join(p.dot()), Pick::Member(n)));
                }
                let leader = ui.run_view.leader().map_or_else(
                    || "the leader".to_owned(),
                    |r| handle(ui, &SessionId::new(r.session_id.as_str())),
                );
                items.push(item(
                    "Start",
                    format!("send the goal to {leader}. Uses the model"),
                    Pick::StartTeam,
                ));
                foot = "enter change the role or start, esc cancel";
            }
            Page::Start => {
                title.push(head("Start the waiting work?"));
                title.push(note(format!("{}. Uses the model.", ui.team_view.waiting)));
                items.push(item("Start", "", Pick::StartWork));
                items.push(item("Cancel", "", Pick::Back));
            }
            Page::Handoff if ui.team_view.step == HandoffStep::Unverified => {
                title.push(head("Some files changed outside a turn"));
                items.push(item("Pass them too", "", Pick::Unverified("include")));
                items.push(item("Leave them out", "", Pick::Unverified("leave")));
                items.push(item("Cancel", "", Pick::Back));
            }
            Page::Handoff => {
                let own = ui.team_view.session_id.as_str();
                let who = handle(ui, &SessionId::new(own));
                let task = ui.team_view.unfinished.as_ref().map_or("", |(_, t)| t);
                title.push(head(&format!("Who continues the task of {who}?")));
                title.push(note(task.to_owned()));
                let mut last = None;
                for (n, c) in ui.team_view.candidates.iter().enumerate() {
                    let Some((id, _)) = &c.session else {
                        continue;
                    };
                    let id = SessionId::new(id.as_str());
                    // The leader gives out tasks and cannot take one.
                    if stopped(ui, &id) || (c.role == "leader" && id.as_str() != own) {
                        continue;
                    }
                    let hint = if id.as_str() == own {
                        "continue in a new turn. Uses the model".to_owned()
                    } else {
                        format!("{who} stops. Uses the model")
                    };
                    let entry = item(handle(ui, &id), hint, Pick::HandoffTo(n));
                    if id.as_str() == own {
                        last = Some(entry);
                    } else {
                        items.push(entry);
                    }
                }
                items.extend(last);
                items.push(item("Cancel", "", Pick::Back));
            }
            Page::Role => {
                let who = handle(ui, &ui.selected_chat);
                title.push(head(&format!("Team role of {who}")));
                let team = ui
                    .session_meta
                    .get(&ui.selected_chat)
                    .and_then(|m| m.team.as_ref());
                title.push(note(match team {
                    Some(t) => format!("{} in {}", t.role, t.run_id),
                    None => "No team. The agent has no team tools.".to_owned(),
                }));
                for (n, c) in ui.team_view.candidates.iter().enumerate() {
                    if c.session.is_none() {
                        items.push(item(
                            format!("Join as {}", c.role),
                            format!("{} in {}", c.participant_id, c.run_id),
                            Pick::Join(n),
                        ));
                    }
                }
                if team.is_some() {
                    items.push(item("Leave the team", "", Pick::Leave));
                }
                items.push(item("Close", "", Pick::Back));
            }
            Page::Attach => {
                title.push(head("Connect a CLI that you run yourself"));
                title.push(note(
                    "BatonLoom writes a one-time invite. It does not start or control the CLI."
                        .to_owned(),
                ));
                for (n, a) in ui.participants.iter().enumerate() {
                    items.push(item(
                        a.alias.clone(),
                        format!("{} in {}", a.session_id, a.run_id),
                        Pick::Attach(n),
                    ));
                }
                items.push(item("Cancel", "", Pick::Back));
            }
            Page::NewKind => {
                title.push(head("Which agent do you want to add?"));
                title.push(note(
                    "Reuse any CLI for a separate agent, chat and working copy.".into(),
                ));
                for (n, k) in ui.agent_kinds.iter().enumerate() {
                    let hint = match (&k.missing, &k.program) {
                        (Some(why), _) => format!("not available: {why}"),
                        (None, Some(path)) => path.clone(),
                        (None, None) => "from your manifest".to_owned(),
                    };
                    items.push(item(k.label.clone(), hint, Pick::Kind(n)));
                }
                items.push(item(
                    "Another CLI",
                    "import a manifest file",
                    Pick::Command("/import"),
                ));
            }
            Page::NewOptions => {
                let a = &ui.new_agent;
                let kind = ui.agent_kinds.get(a.kind)?;
                if let Some((sid, _, _)) = &a.editing {
                    title.push(head(&format!(
                        "Settings for @{}",
                        handle(ui, &SessionId::new(sid.as_str()))
                    )));
                } else {
                    title.push(head(&format!("New agent: {}", kind.label)));
                    title.push(note(a.folder.clone()));
                }
                let asks = info::supported(&kind.adapter_id);
                if let Some(info) = &a.info {
                    match info.signed_in {
                        Some(true) if !info.account.is_empty() => {
                            title.push(note(info.account.clone()));
                        }
                        Some(false) => {
                            title.push((
                                format!(
                                    "{} is not signed in. Run this in another terminal:",
                                    kind.label
                                ),
                                p.warn(),
                            ));
                            title.push((login_command(&a.program), Style::default()));
                            items.push(item("Check again", "after you signed in", Pick::Allow));
                        }
                        _ => {}
                    }
                    if !info.problem.is_empty() && info.signed_in != Some(false) {
                        title.push((
                            format!("No model list: {}. You can type a name.", info.problem),
                            p.warn(),
                        ));
                    }
                    items.push(item(
                        if a.editing.is_some() {
                            "Save settings"
                        } else {
                            "Add agent"
                        },
                        "",
                        Pick::Trust,
                    ));
                    if kind.adapter_id == crate::adapters::ANTIGRAVITY_ADAPTER_ID {
                        title.push(note(
                            "Select a model to see the reasoning levels offered by the CLI."
                                .to_owned(),
                        ));
                    }
                } else {
                    items.push(item("Continue", "", Pick::Inspect));
                    items.push(item(
                        "Files",
                        if a.edit { "can edit" } else { "read only" },
                        Pick::Access,
                    ));
                    if asks {
                        return Some(Menu {
                            title,
                            sample: Vec::new(),
                            items,
                            foot: "enter change or continue, esc cancel",
                        });
                    }
                }
                for o in &kind.options {
                    if a.editing.is_some() && !matches!(o.id.as_str(), "model" | "effort") {
                        continue;
                    }
                    if o.id == "effort"
                        && kind.adapter_id == crate::adapters::ANTIGRAVITY_ADAPTER_ID
                    {
                        continue;
                    }
                    // The Codex sandbox follows the choice about files.
                    if o.id == "sandbox" && kind.adapter_id == crate::adapters::CODEX_ADAPTER_ID {
                        continue;
                    }
                    if o.choices.is_empty() && o.id != "model" {
                        continue;
                    }
                    if kind.adapter_id == crate::adapters::ANTIGRAVITY_ADAPTER_ID
                        && o.id == "model"
                        && let Some((_, label, level)) = variant_choice(a)
                    {
                        items.push(item("Model", label, Pick::Go(Page::NewModelList)));
                        items.push(item("Reasoning", level, Pick::Go(Page::NewEffort)));
                        continue;
                    }
                    let value = a.options.get(&o.id).map_or(CLI_DEFAULT, String::as_str);
                    let listed = a.info.as_ref().is_some_and(|i| !i.models.is_empty());
                    let pick = if o.choices.is_empty() && listed {
                        Pick::Go(Page::NewModelList)
                    } else if o.choices.is_empty() {
                        Pick::Go(Page::NewModel)
                    } else {
                        Pick::Option(o.id.clone())
                    };
                    items.push(item(o.label.clone(), value, pick));
                }
                foot = "enter change or continue, esc cancel";
            }
            Page::NewEffort => {
                let a = &ui.new_agent;
                let (base, label, current) = variant_choice(a)?;
                title.push(head(&format!("Reasoning for {label}")));
                let mut levels: Vec<_> = a
                    .info
                    .as_ref()?
                    .models
                    .iter()
                    .filter_map(|m| {
                        let (family, _, level) = info::agy_variant(m)?;
                        (family == base).then_some((level, &m.id))
                    })
                    .collect();
                levels.sort_by_key(|(level, _)| {
                    ["none", "low", "medium", "high", "xhigh", "max"]
                        .iter()
                        .position(|v| v == level)
                });
                for (level, id) in levels {
                    items.push(item(
                        level,
                        if current == level { "selected" } else { "" },
                        Pick::Model(Some(id.clone())),
                    ));
                }
                foot = "enter choose, esc back";
            }
            Page::NewModelList => {
                let a = &ui.new_agent;
                let now = a.options.get("model");
                title.push(head("Model"));
                title.push(note("This list comes from the CLI itself.".to_owned()));
                let mark = |on: bool| if on { "selected" } else { "" };
                items.push(item(CLI_DEFAULT, mark(now.is_none()), Pick::Model(None)));
                let mut seen = std::collections::BTreeSet::new();
                let models = a.info.iter().flat_map(|i| &i.models);
                for m in models.clone() {
                    if ui.agent_kinds[a.kind].adapter_id == crate::adapters::ANTIGRAVITY_ADAPTER_ID
                        && let Some((base, name, _)) = info::agy_variant(m)
                    {
                        if !seen.insert(base) {
                            continue;
                        }
                        let selected = models.clone().find(|v| {
                            now == Some(&v.id)
                                && info::agy_variant(v).is_some_and(|(b, _, _)| b == base)
                        });
                        let same_level = variant_choice(a).and_then(|(_, _, level)| {
                            models.clone().find(|v| {
                                info::agy_variant(v)
                                    .is_some_and(|(b, _, l)| b == base && l == level)
                            })
                        });
                        let choice = selected.or(same_level).unwrap_or(m);
                        items.push(item(
                            name,
                            if selected.is_some() {
                                format!("{base} (selected)")
                            } else {
                                base.to_owned()
                            },
                            Pick::Model(Some(choice.id.clone())),
                        ));
                        continue;
                    }
                    let hint = if now == Some(&m.id) {
                        format!("{} (selected)", m.id)
                    } else {
                        m.id.clone()
                    };
                    items.push(item(m.name.clone(), hint, Pick::Model(Some(m.id.clone()))));
                }
                items.push(item(
                    "Another model",
                    "type its name",
                    Pick::Go(Page::NewModel),
                ));
                foot = "enter choose, esc back";
            }
            Page::NewTrust => {
                let a = &ui.new_agent;
                let kind = ui.agent_kinds.get(a.kind)?;
                let t = a.trust.as_ref()?;
                title.push(head(&format!("Allow BatonLoom to run {}?", kind.label)));
                title.push((format!("Program: {}", t.executable_path), Style::default()));
                title.push((format!("Folder:  {}", t.working_dir), Style::default()));
                title.push(note(format!("SHA-256: {}", t.executable_sha256)));
                match &a.isolation {
                    Some(g) if g.supported => {
                        title.push(note(
                            "The agent works in its own Git copy. Your files stay as they are."
                                .to_owned(),
                        ));
                        if g.has_uncommitted_changes {
                            title.push((
                                "You have uncommitted changes. The agent will not see them."
                                    .to_owned(),
                                p.warn(),
                            ));
                        }
                    }
                    Some(g) => title.push((
                        format!(
                            "No separate copy ({}). The agent works directly in this folder.",
                            g.reason
                        ),
                        p.warn(),
                    )),
                    None => {}
                }
                if info::supported(&kind.adapter_id) {
                    title.push(note(
                        "Next, it is asked for its models and sign-in state. No model is called."
                            .to_owned(),
                    ));
                    items.push(item("Allow", "", Pick::Allow));
                } else {
                    items.push(item("Allow and add", "", Pick::Trust));
                }
                items.push(item("Cancel", "", Pick::Back));
            }
            _ => return None,
        }
        Some(Menu {
            title,
            sample: rows,
            items,
            foot,
        })
    }

    /// Newest first, with agents that were removed.
    fn sessions(&self, ui: &AppState) -> Vec<Item> {
        let last = |id: &SessionId| {
            let turns = ui.turns.values().filter(|t| t.session_id == *id);
            turns.map(|t| t.created).max().unwrap_or(0)
        };
        let mut all = handles(ui);
        all.sort_by_key(|(id, _)| std::cmp::Reverse(last(id)));
        all.into_iter()
            .map(|(id, name)| {
                let messages = ui.chats.get(&id).into_iter().flatten();
                let mine = messages.rev().filter(|e| e.is_user);
                let topic = mine
                    .map(|e| match activity::own_message(&e.text) {
                        Some(what) => what,
                        None => e.text.trim().replace('\n', " "),
                    })
                    .next()
                    .unwrap_or_else(|| "no messages yet".to_owned());
                let mut parts = Vec::new();
                if stopped(ui, &id) {
                    parts.push("removed, read only".to_owned());
                }
                parts.extend(self.agent_details(ui, &id, true));
                parts.push(draw::shorten(&topic, 60));
                item(name, parts.join(self.paint.dot()), Pick::Session(id))
            })
            .collect()
    }

    /// Presentation only. Labels never become routing keys or part of a model prompt.
    pub(super) fn agent_details(
        &self,
        ui: &AppState,
        id: &SessionId,
        show_role: bool,
    ) -> Vec<String> {
        let mut parts = Vec::new();
        if let Some(label) = self.settings.labels.get(id.as_str()) {
            parts.push(label.clone());
        }
        if let Some(m) = ui.session_meta.get(id) {
            if show_role && let Some(team) = &m.team {
                parts.push(team.role.clone());
            }
            if let Some(model) = m
                .confirmed_model
                .as_deref()
                .or(m.requested_model.as_deref())
            {
                parts.push(draw::shorten(model, 36));
            }
            if let Some(effort) = &m.effort {
                parts.push(effort.clone());
            }
        }
        parts
    }

    fn agents(&self, ui: &AppState) -> Vec<Item> {
        handles(ui)
            .into_iter()
            .filter(|(id, _)| !stopped(ui, id))
            .map(|(id, name)| {
                let info = ui.sessions.iter().find(|s| s.id == id);
                let meta = ui.session_meta.get(&id);
                let mut parts = self.agent_details(ui, &id, true);
                if id == ui.selected_chat {
                    parts.push("current".to_owned());
                }
                parts.push(
                    match info.map(|s| s.status) {
                        Some(SessionStatus::Working) => "working",
                        Some(SessionStatus::Unreachable) => "needs attention",
                        _ => "idle",
                    }
                    .to_owned(),
                );
                if meta.is_some_and(|m| m.is_attached) {
                    parts.push("runs outside BatonLoom".to_owned());
                }
                if let Some(task) = meta
                    .and_then(|m| m.team.as_ref())
                    .and_then(|t| t.task.as_deref())
                {
                    parts.push(draw::shorten(task, 36));
                }
                if let Some(d) = meta.and_then(|m| m.project_dir.clone()) {
                    parts.push(d);
                }
                item(
                    format!("@{name}"),
                    parts.join(self.paint.dot()),
                    Pick::Agent(id),
                )
            })
            .collect()
    }

    /// Shows the look under the pointer before it is chosen.
    pub(super) fn preview_look(&mut self) {
        if matches!(self.page, Page::FirstLook | Page::Look) {
            self.paint.look = Look::ALL[self.selected.min(Look::ALL.len() - 1)];
        }
    }

    pub(super) fn close(&mut self, ui: &mut AppState) {
        match self.page {
            // The first choice has a default.
            Page::FirstLook => {
                self.settings.look = Some(self.paint.look);
                self.save_settings();
            }
            Page::Look => self.paint.look = self.settings.look.unwrap_or_default(),
            Page::Goal | Page::Team => {
                if self.page == Page::Goal {
                    ui.run_view.goal = self.text.take();
                }
            }
            Page::NewModel | Page::NewModelList | Page::NewEffort => {
                self.open(Page::NewOptions);
                return;
            }
            Page::Together => {
                let text = std::mem::take(&mut self.unsent);
                draft(ui).push_str(&text);
                ui.run_view = Default::default();
            }
            Page::Handoff => ui.team_view.step = HandoffStep::Idle,
            _ => {}
        }
        self.open(Page::Chat);
    }

    pub(super) fn text_done(&mut self, ui: &mut AppState) -> UiAction {
        let text = self.text.text.trim().to_owned();
        self.note.clear();
        match self.page {
            Page::NewModel => {
                if text.is_empty() {
                    ui.new_agent.options.remove("model");
                } else {
                    ui.new_agent.options.insert("model".to_owned(), text);
                }
                drop_unknown_effort(ui);
                self.open(Page::NewOptions);
            }
            Page::Label => {
                if let Some(id) = self.label_target.clone() {
                    self.save_label(&id, &text);
                }
            }
            _ if text.is_empty() => self.note = "Type something first.".to_owned(),
            Page::Goal => {
                ui.run_view.goal.clear();
                ui.run_view.paste(&text);
                self.open(Page::Team);
            }
            Page::NewFolder => {
                if !std::path::Path::new(&text).is_dir() {
                    self.note = "There is no such folder.".to_owned();
                    return UiAction::None;
                }
                ui.new_agent.folder = text;
                if ui.new_agent.program.is_empty() {
                    self.text = DraftBuffer::default();
                    self.open(Page::NewProgram);
                } else {
                    self.open(Page::NewOptions);
                }
            }
            Page::NewProgram => {
                ui.new_agent.program = text;
                self.open(Page::NewOptions);
            }
            _ => {}
        }
        UiAction::None
    }

    pub(super) fn choose_cli(&mut self, ui: &mut AppState, n: usize) {
        let kind = &ui.agent_kinds[n];
        if let Some(why) = &kind.missing {
            self.note = why.clone();
            return;
        }
        ui.new_agent = NewAgent {
            kind: n,
            program: kind.program.clone().unwrap_or_default(),
            edit: true,
            ..NewAgent::default()
        };
        self.text = DraftBuffer::default();
        if let Ok(dir) = std::env::current_dir() {
            self.text.push_str(&dir.display().to_string());
        }
        self.open(Page::NewFolder);
    }

    pub(super) fn activate(&mut self, ui: &mut AppState) -> UiAction {
        let Some(mut menu) = self.menu(ui) else {
            return UiAction::None;
        };
        if menu.items.is_empty() {
            return UiAction::None;
        }
        let at = self.selected.min(menu.items.len() - 1);
        self.note.clear();
        match menu.items.swap_remove(at).pick {
            Pick::Command(name) => {
                draft(ui).take();
                self.page = Page::Chat;
                return self.command(ui, name, "");
            }
            Pick::Agent(id) => {
                if self.page == Page::Chat && super::inline_mention(ui).is_some() {
                    self.complete(ui);
                    return UiAction::None;
                }
                draft(ui).take();
                select(ui, &id);
                self.open(Page::Chat);
            }
            Pick::Session(id) => {
                draft(ui).take();
                select(ui, &id);
                self.open(Page::Chat);
                self.wait = Wait::History;
                return UiAction::LoadHistory;
            }
            Pick::Look(look) => {
                self.paint.look = look;
                self.settings.look = Some(look);
                self.save_settings();
                self.open(Page::Chat);
            }
            Pick::Go(page) => {
                if page == Page::NewModel {
                    self.text = DraftBuffer::default();
                    let model = ui.new_agent.options.get("model").cloned();
                    self.text.push_str(&model.unwrap_or_default());
                }
                self.open(page);
                if page == Page::Look {
                    let at = Look::ALL.iter().position(|l| *l == self.paint.look);
                    self.selected = at.unwrap_or(0);
                }
            }
            Pick::EditModel => return self.edit_model(ui, &ui.selected_chat.clone()),
            Pick::Mouse => {
                self.settings.mouse_always = !self.settings.mouse_always;
                self.save_settings();
            }
            Pick::Decide(key) => return approval_view::act(ui, key),
            Pick::HandoffTo(n) => {
                ui.team_view.selected = n;
                self.wait = Wait::Team;
                return UiAction::TeamHandoff { unverified: None };
            }
            Pick::Unverified(choice) => {
                self.wait = Wait::Team;
                return UiAction::TeamHandoff {
                    unverified: Some(choice),
                };
            }
            Pick::Join(n) => {
                ui.team_view.selected = n;
                self.wait = Wait::Team;
                return UiAction::TeamJoin;
            }
            Pick::Leave => {
                self.wait = Wait::Team;
                return UiAction::TeamLeave;
            }
            Pick::Member(n) => {
                ui.run_view.selected = n;
                ui.run_view.cycle();
            }
            Pick::SendAlone => {
                let text = std::mem::take(&mut self.unsent);
                ui.run_view = Default::default();
                self.open(Page::Chat);
                return self.send(ui.selected_chat.clone(), text);
            }
            Pick::StartTeam => match ui.run_view.problem() {
                Some(why) => self.note = why.to_owned(),
                None => {
                    ui.run_view.status_line.clear();
                    self.wait = Wait::TeamRun;
                    return UiAction::StartTeamRun;
                }
            },
            Pick::StartWork => {
                self.wait = Wait::Team;
                return UiAction::TeamStartWork;
            }
            Pick::Attach(n) => {
                self.open(Page::Chat);
                self.wait = Wait::Hint;
                return UiAction::IssueAttachInvite { participant: n };
            }
            Pick::Kind(n) => self.choose_cli(ui, n),
            Pick::Access => ui.new_agent.edit = !ui.new_agent.edit,
            Pick::Model(id) => {
                match id {
                    Some(id) => ui.new_agent.options.insert("model".to_owned(), id),
                    None => ui.new_agent.options.remove("model"),
                };
                drop_unknown_effort(ui);
                self.open(Page::NewOptions);
            }
            Pick::Option(id) => {
                let reported = if id == "effort" {
                    model_efforts(ui)
                } else {
                    None
                };
                let a = &mut ui.new_agent;
                let choices = reported.unwrap_or_else(|| {
                    ui.agent_kinds
                        .get(a.kind)
                        .and_then(|k| k.options.iter().find(|o| o.id == id))
                        .map(|o| o.choices.clone())
                        .unwrap_or_default()
                });
                let now = a.options.get(&id);
                let next = match now.and_then(|v| choices.iter().position(|c| c == v)) {
                    Some(i) => choices.get(i + 1),
                    None => choices.first(),
                };
                match next.cloned() {
                    Some(v) => a.options.insert(id, v),
                    None => a.options.remove(&id),
                };
            }
            Pick::Inspect => {
                self.wait = Wait::Inspect;
                return UiAction::InspectNewAgent;
            }
            Pick::Allow => {
                self.wait = Wait::Allow;
                return UiAction::AllowNewAgent;
            }
            Pick::Trust => {
                self.wait = Wait::Add;
                return UiAction::AddNewAgent;
            }
            Pick::Remove => {
                self.open(Page::Chat);
                self.wait = Wait::Hint;
                return UiAction::RemoveSession;
            }
            Pick::Shutdown => return UiAction::ShutdownNow,
            Pick::Back => self.close(ui),
        }
        UiAction::None
    }
}

/// Keep the exact CLI ID in the profile, even when presenting two separate controls.
fn variant_choice(a: &NewAgent) -> Option<(&str, &str, &str)> {
    let models = &a.info.as_ref()?.models;
    let id = a.options.get("model")?;
    let current = models.iter().find(|m| &m.id == id)?;
    info::agy_variant(current)
}

/// Reasoning levels that the CLI reported for the chosen model. While the CLI chooses the
/// model itself, only levels that every listed model has are offered.
fn model_efforts(ui: &AppState) -> Option<Vec<String>> {
    let a = &ui.new_agent;
    let models = &a.info.as_ref()?.models;
    let known: Vec<_> = match a.options.get("model") {
        Some(id) => models.iter().filter(|m| m.id == *id).collect(),
        None => models.iter().collect(),
    };
    let first = known.first().filter(|m| !m.efforts.is_empty())?;
    let shared = |e: &&String| known.iter().all(|m| m.efforts.contains(e));
    Some(first.efforts.iter().filter(shared).cloned().collect())
}

fn drop_unknown_effort(ui: &mut AppState) {
    if ui
        .agent_kinds
        .get(ui.new_agent.kind)
        .is_some_and(|k| k.adapter_id == crate::adapters::ANTIGRAVITY_ADAPTER_ID)
    {
        ui.new_agent.options.remove("effort");
        return;
    }
    let levels = model_efforts(ui);
    let a = &mut ui.new_agent;
    if levels.is_some_and(|l| a.options.get("effort").is_some_and(|e| !l.contains(e))) {
        a.options.remove("effort");
    }
}

fn login_command(program: &str) -> String {
    let path = program.strip_prefix(r"\\?\").unwrap_or(program);
    if cfg!(windows) {
        format!("& \"{path}\" login")
    } else {
        format!("\"{path}\" login")
    }
}
