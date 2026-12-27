mod auto;

use crate::adapters::{
    ANTIGRAVITY_TEMPORARY_ERROR_MESSAGE, OptionDescriptor, format_usage_summary,
    sanitize_terminal_text,
};
use crate::ipc::OperatorClient;
use crate::sessions::{
    EVENT_KIND_STORAGE_ERROR, EVENT_KIND_TEMP_ERROR, EVENT_KIND_TEMP_ERROR_CLEARED,
    EVENT_KIND_TURN_ACTIVITY, EVENT_KIND_TURN_DELTA, EVENT_TYPE_DELTA, EVENT_TYPE_EVENT,
    EVENT_TYPE_RESYNC_REQUIRED,
};
use crate::tui::UiAction;
use crate::tui::state::{
    AppState, ChatEntry, GitIsolation, Participant, PersistState, Profile, SessionDisplayMeta,
    TrustPreview,
};
use anyhow::{Result, bail};
use batonloom_core::{QuotaSignal, SessionCapabilities, SessionId, SessionInfo, SessionStatus};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const MAX_TURN_ACTIVITY: usize = 200;
const TRUNCATED_MARKER: &str = " ... [truncated]";

pub fn daemon_start_hint(state_dir: &Path) -> String {
    format!(
        "batonloom daemon serve --state-dir \"{}\" --operator-ipc",
        state_dir.display()
    )
}

pub fn new_work_app_state(mouse_enabled: bool) -> AppState {
    let mut ui = AppState::new(Vec::new(), mouse_enabled);
    ui.demo_mode = false;
    ui.work_mode = true;
    ui
}

fn gen_client_msg_id() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("tui-{nanos}")
}

fn parse_option_descriptors(val: Option<&Value>) -> Vec<OptionDescriptor> {
    use crate::adapters::OptionUiGroup;
    val.and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|o| {
                    let id = o.get("id")?.as_str()?.to_owned();
                    let label = o
                        .get("label")
                        .and_then(Value::as_str)
                        .unwrap_or(&id)
                        .to_owned();
                    let group = match o.get("group").and_then(Value::as_str).unwrap_or("extra") {
                        "provider" => OptionUiGroup::Provider,
                        "model" => OptionUiGroup::Model,
                        "effort" => OptionUiGroup::Effort,
                        _ => OptionUiGroup::Extra,
                    };
                    let choices = o
                        .get("choices")
                        .and_then(Value::as_array)
                        .map(|cs| {
                            cs.iter()
                                .filter_map(Value::as_str)
                                .map(str::to_owned)
                                .collect()
                        })
                        .unwrap_or_default();
                    Some(OptionDescriptor {
                        id,
                        label,
                        group,
                        choices,
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

#[derive(Default)]
pub struct SnapshotSyncMeta {
    pub full_loaded_entries: BTreeSet<String>,
    pub truncated_entries: BTreeMap<String, (String, String)>, // entry_id -> (turn_id, "prompt"|"final")
    pub turn_seqs: BTreeMap<String, u64>,                      // turn_id -> turn_seq
    pub oldest_loaded_turn_seq: BTreeMap<SessionId, u64>,
    pub has_older_history: BTreeMap<SessionId, bool>,
}

pub fn apply_snapshot(ui: &mut AppState, snap: &Value) {
    let mut meta = SnapshotSyncMeta::default();
    apply_snapshot_with_meta(ui, snap, &mut meta);
}

pub fn apply_snapshot_with_meta(ui: &mut AppState, snap: &Value, meta: &mut SnapshotSyncMeta) {
    crate::tui::approval_view::apply_snapshot(ui, snap);
    let builtin = [snap.get("codex"), snap.get("antigravity")];
    let imported = snap["adapters"].as_array();
    ui.agent_kinds = builtin
        .into_iter()
        .flatten()
        .chain(imported.into_iter().flatten())
        .filter(|a| a["driver"] != "terminal")
        .filter_map(|a| {
            Some(crate::tui::state::AgentKind {
                adapter_id: a["adapter_id"].as_str()?.to_owned(),
                label: a["label"].as_str()?.to_owned(),
                program: a["executable_path"].as_str().map(str::to_owned),
                missing: (a["available"] == false).then(|| {
                    let why = a["unavailable_reason"].as_str();
                    why.unwrap_or("not found").to_owned()
                }),
                options: parse_option_descriptors(a.get("options")),
            })
        })
        .collect();

    let text = |v: &Value, key: &str| v[key].as_str().unwrap_or("").to_owned();
    let list = |key: &str| snap[key].as_array().into_iter().flatten();
    ui.profiles = list("profiles")
        .map(|p| Profile {
            profile_id: text(p, "profile_id"),
            version: p["version"].as_u64().unwrap_or(1),
            adapter_id: text(p, "adapter_id"),
            options: serde_json::from_value(p["options"].clone()).unwrap_or_default(),
        })
        .collect();
    ui.participants = list("runs")
        .flat_map(|r| {
            let members = r["participants"].as_array().into_iter().flatten();
            members.map(move |p| (r, p))
        })
        .filter_map(|(r, p)| {
            let id = p["session_id"].as_str()?;
            let or = |key: &str, other: &str| p[key].as_str().unwrap_or(other).to_owned();
            Some(Participant {
                project_id: or("project_id", r["project_id"].as_str().unwrap_or("")),
                run_id: or("run_id", r["run_id"].as_str().unwrap_or("")),
                session_id: id.to_owned(),
                alias: or("label", id),
                role: or("role", "worker"),
            })
        })
        .collect();

    let mut storage_err_seen: Option<String> = None;
    let mut session_total_turns: BTreeMap<SessionId, usize> = BTreeMap::new();
    if let Some(sessions) = snap.get("sessions").and_then(Value::as_array) {
        ui.sessions.clear();
        for s in sessions {
            let Some(sid_str) = s.get("session_id").and_then(Value::as_str) else {
                continue;
            };
            let sid = SessionId::new(sid_str);
            if let Some(tt) = s.get("total_turns").and_then(Value::as_u64) {
                session_total_turns.insert(sid.clone(), tt as usize);
            }
            let last_err = s
                .get("last_storage_error")
                .and_then(Value::as_str)
                .map(str::to_owned);
            if let Some(ref e) = last_err {
                storage_err_seen = Some(e.clone());
            }
            let status = if last_err.is_some() {
                SessionStatus::Unreachable
            } else {
                match s.get("status").and_then(Value::as_str).unwrap_or("idle") {
                    "running" => SessionStatus::Working,
                    "indeterminate" | "stopped" => SessionStatus::Unreachable,
                    "waiting" => SessionStatus::Waiting,
                    _ => SessionStatus::Idle,
                }
            };
            let paused = s
                .get("queue_paused")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let base_label = s.get("label").and_then(Value::as_str).unwrap_or(sid_str);
            let label = if paused {
                format!("{base_label} [paused]")
            } else {
                base_label.to_owned()
            };
            let req_model = s
                .get("requested_model")
                .and_then(Value::as_str)
                .unwrap_or("unknown");
            let conf_model = s
                .get("confirmed_model")
                .and_then(Value::as_str)
                .unwrap_or("unknown");
            ui.sessions.push(SessionInfo {
                id: sid.clone(),
                display_name: label,
                client_kind: s
                    .get("adapter_id")
                    .and_then(Value::as_str)
                    .unwrap_or("managed")
                    .to_owned(),
                is_leader: false,
                status,
                model_label: format!("req:{req_model} / conf:{conf_model}"),
                capabilities: SessionCapabilities {
                    poll: false,
                    wake: false,
                    spawn: s.get("kind").and_then(Value::as_str) == Some("managed_process"),
                    resume: s
                        .get("metadata")
                        .and_then(|m| m.get("supports_resume"))
                        .and_then(Value::as_bool)
                        .unwrap_or(false),
                    isolated_write: s
                        .get("metadata")
                        .and_then(|m| m.get("isolation"))
                        .and_then(|i| i.get("mode"))
                        .and_then(Value::as_str)
                        == Some("git_worktree"),
                    quota_signal: false,
                },
                quota: QuotaSignal::Unknown {
                    reason: "No quota source configured".to_owned(),
                },
            });
            let last_usage_summary = s
                .get("last_usage")
                .filter(|v| !v.is_null())
                .map(|v| format_usage_summary(Some(v)));
            let temp_err = s
                .get("temporary_error")
                .and_then(Value::as_str)
                .filter(|m| !m.is_empty())
                .map(str::to_owned);
            ui.session_meta.insert(
                sid.clone(),
                SessionDisplayMeta {
                    effort: s["metadata"]["options"]["effort"]
                        .as_str()
                        .map(str::to_owned),
                    requested_model: s
                        .get("requested_model")
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                    confirmed_model: s
                        .get("confirmed_model")
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                    is_attached: s.get("kind").and_then(Value::as_str) == Some("attached"),
                    last_usage_summary,
                    temporary_error: temp_err.clone(),
                    isolation_mode: s
                        .get("metadata")
                        .and_then(|m| m.get("isolation"))
                        .and_then(|i| i.get("mode"))
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                    project_dir: s
                        .get("metadata")
                        .and_then(|m| m.get("isolation"))
                        .and_then(|i| i.get("project_dir"))
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                    worktree_dir: s
                        .get("metadata")
                        .and_then(|m| m.get("isolation"))
                        .and_then(|i| i.get("worktree_dir"))
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                    project_id: s
                        .get("project_id")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned(),
                    team: session_team(s),
                    waiting_approval: s["waiting_approval"] == true,
                    created: s["created_at_utc_ms"].as_u64().unwrap_or(0),
                    stopped: s["status"] == "stopped",
                    queue_paused: paused,
                },
            );
            ui.drafts.entry(sid.clone()).or_default();
            ui.chats.entry(sid).or_default();
        }
        if let Some(first) = ui.sessions.first()
            && !ui.sessions.iter().any(|s| s.id == ui.selected_chat)
        {
            ui.selected_chat = first.id.clone();
        }
        // The daemon lists busy sessions first. Agent names are numbered by this order, so it
        // must not change, or `@name` would reach another agent.
        let meta = &ui.session_meta;
        ui.sessions.sort_by_key(|s| {
            let created = meta.get(&s.id).map_or(0, |m| m.created);
            (created, s.id.as_str().to_owned())
        });
    }
    if let Some(err) = storage_err_seen {
        ui.storage_error = Some(err);
    }

    if let Some(turns) = snap.get("turns").and_then(Value::as_array) {
        let mut active = 0usize;
        for t in turns {
            let st = t.get("state").and_then(Value::as_str).unwrap_or("");
            if matches!(st, "queued" | "prepared" | "may_have_been_sent") {
                active += 1;
            }
            ingest_turn_summary(ui, t, meta, false);
        }
        ui.active_turns_count = active;
    }
    for (sid, total) in session_total_turns {
        let min_seq = meta.oldest_loaded_turn_seq.get(&sid).copied().unwrap_or(1);
        let loaded_count = ui
            .chats
            .get(&sid)
            .map(|c| c.iter().filter(|e| e.is_user).count())
            .unwrap_or(0);
        meta.has_older_history
            .insert(sid, min_seq > 1 && loaded_count < total);
    }
    for list in ui.chats.values_mut() {
        sort_session_chat(list, &meta.turn_seqs);
    }
    ui.dirty = true;
}

fn chat_entry_sort_key(entry: &ChatEntry, turn_seqs: &BTreeMap<String, u64>) -> (u64, String, u8) {
    if let Some(tid) = entry.id.strip_suffix(":u") {
        let seq = turn_seqs.get(tid).copied().unwrap_or(u64::MAX);
        (seq, tid.to_owned(), 0)
    } else if let Some(tid) = entry.id.strip_suffix(":a") {
        let seq = turn_seqs.get(tid).copied().unwrap_or(u64::MAX);
        (seq, tid.to_owned(), 1)
    } else {
        (u64::MAX, entry.id.clone(), 2)
    }
}

fn sort_session_chat(
    list: &mut std::collections::VecDeque<ChatEntry>,
    turn_seqs: &BTreeMap<String, u64>,
) {
    let mut vec: Vec<ChatEntry> = list.drain(..).collect();
    vec.sort_by_key(|e| chat_entry_sort_key(e, turn_seqs));
    list.extend(vec);
}

fn backfill_collection(
    client: &mut OperatorClient,
    snap: &mut Value,
    truncated_key: &str,
    list_key: &str,
    op: &str,
    id_fn: impl Fn(&Value) -> String,
) {
    if snap.get(truncated_key).and_then(Value::as_bool) != Some(true) {
        return;
    }
    let mut merged: Vec<Value> = snap
        .get(list_key)
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut seen: BTreeSet<String> = merged.iter().map(&id_fn).collect();
    let mut offset = 0usize;
    for _ in 0..32 {
        let Ok(page_val) = client.call(op, json!({ "offset": offset, "limit": 100 })) else {
            break;
        };
        let Some(page) = page_val.as_array() else {
            break;
        };
        if page.is_empty() {
            break;
        }
        let page_len = page.len();
        for item in page {
            let k = id_fn(item);
            if seen.insert(k) {
                merged.push(item.clone());
            }
        }
        offset += page_len;
        if page_len < 100 {
            break;
        }
    }
    if let Some(obj) = snap.as_object_mut() {
        obj.insert(list_key.to_owned(), Value::Array(merged));
    }
}

fn backfill_truncated_snapshot(client: &mut OperatorClient, snap: &mut Value) {
    backfill_collection(
        client,
        snap,
        "sessions_truncated",
        "sessions",
        "list_sessions",
        |v| {
            v.get("session_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned()
        },
    );
    backfill_collection(
        client,
        snap,
        "adapters_truncated",
        "adapters",
        "list_adapters",
        |v| {
            v.get("adapter_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned()
        },
    );
    backfill_collection(
        client,
        snap,
        "profiles_truncated",
        "profiles",
        "list_profiles",
        |v| {
            let pid = v.get("profile_id").and_then(Value::as_str).unwrap_or("");
            let ver = v.get("version").and_then(Value::as_u64).unwrap_or(0);
            format!("{pid}@{ver}")
        },
    );
    backfill_collection(
        client,
        snap,
        "trust_grants_truncated",
        "trust_grants",
        "list_trust_grants",
        |v| {
            v.get("grant_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned()
        },
    );
}

fn ingest_turn_summary(ui: &mut AppState, t: &Value, meta: &mut SnapshotSyncMeta, prepend: bool) {
    let (Some(sid_s), Some(tid_s)) = (
        t.get("session_id").and_then(Value::as_str),
        t.get("turn_id").and_then(Value::as_str),
    ) else {
        return;
    };
    let sid = SessionId::new(sid_s);
    if let Some(seq) = t.get("turn_seq").and_then(Value::as_u64) {
        meta.turn_seqs.insert(tid_s.to_owned(), seq);
        meta.oldest_loaded_turn_seq
            .entry(sid.clone())
            .and_modify(|cur| *cur = (*cur).min(seq))
            .or_insert(seq);
    }
    ui.turns.insert(
        tid_s.to_owned(),
        crate::tui::state::TurnInfo {
            session_id: sid.clone(),
            state: t["state"].as_str().unwrap_or_default().to_owned(),
            created: t["created_at_utc_ms"].as_u64().unwrap_or(0),
        },
    );
    let list = ui.chats.entry(sid).or_default();

    let u_id = format!("{tid_s}:u");
    let prompt_trunc = t
        .get("prompt_truncated")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let raw_prompt = t.get("prompt_text").and_then(Value::as_str).unwrap_or("");
    let display_prompt = if prompt_trunc {
        format!("{raw_prompt}{TRUNCATED_MARKER}")
    } else {
        raw_prompt.to_owned()
    };
    if !meta.full_loaded_entries.contains(&u_id) {
        if let Some(existing) = list.iter_mut().find(|e| e.id == u_id) {
            existing.text = display_prompt;
        } else {
            let entry = ChatEntry {
                id: u_id.clone(),
                author: "you".to_owned(),
                is_user: true,
                text: display_prompt,
                timestamp_label: String::new(),
                pending_id: None,
                persist_state: PersistState::Confirmed,
            };
            if prepend {
                list.push_front(entry);
            } else {
                list.push_back(entry);
            }
        }
        if prompt_trunc {
            meta.truncated_entries
                .insert(u_id, (tid_s.to_owned(), "prompt".to_owned()));
        } else {
            meta.truncated_entries.remove(&u_id);
        }
    }

    let usage_label = format!("usage: {}", format_usage_summary(t.get("usage")));
    if let Some(raw_final) = t.get("final_text").and_then(Value::as_str) {
        let a_id = format!("{tid_s}:a");
        let final_trunc = t
            .get("final_truncated")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let display_final = if final_trunc {
            format!("{raw_final}{TRUNCATED_MARKER}")
        } else {
            raw_final.to_owned()
        };
        if !meta.full_loaded_entries.contains(&a_id) {
            if let Some(existing) = list.iter_mut().find(|e| e.id == a_id) {
                existing.text = display_final;
                existing.timestamp_label = usage_label;
                existing.persist_state = PersistState::Confirmed;
            } else {
                let entry = ChatEntry {
                    id: a_id.clone(),
                    author: sid_s.to_owned(),
                    is_user: false,
                    text: display_final,
                    timestamp_label: usage_label,
                    pending_id: None,
                    persist_state: PersistState::Confirmed,
                };
                if prepend {
                    list.push_front(entry);
                } else {
                    list.push_back(entry);
                }
            }
            if final_trunc {
                meta.truncated_entries
                    .insert(a_id, (tid_s.to_owned(), "final".to_owned()));
            } else {
                meta.truncated_entries.remove(&a_id);
            }
        }
    } else if let Some(err_raw) = t.get("error_json").and_then(Value::as_str) {
        let a_id = format!("{tid_s}:a");
        let state_str = t.get("state").and_then(Value::as_str).unwrap_or("failed");
        let err_msg = serde_json::from_str::<Value>(err_raw)
            .ok()
            .and_then(|v| v.get("message").and_then(Value::as_str).map(str::to_owned))
            .unwrap_or_else(|| err_raw.to_owned());
        let display_err = format!("[{state_str}] {err_msg}");
        if let Some(existing) = list.iter_mut().find(|e| e.id == a_id) {
            existing.text = display_err;
            existing.timestamp_label = usage_label;
            existing.persist_state = PersistState::Failed(state_str.to_owned());
        } else {
            let entry = ChatEntry {
                id: a_id,
                author: sid_s.to_owned(),
                is_user: false,
                text: display_err,
                timestamp_label: usage_label,
                pending_id: None,
                persist_state: PersistState::Failed(state_str.to_owned()),
            };
            if prepend {
                list.push_front(entry);
            } else {
                list.push_back(entry);
            }
        }
    }
}

pub struct WorkController {
    state_dir: PathBuf,
    client: Option<OperatorClient>,
    ev_rx: Option<mpsc::Receiver<Value>>,
    pub last_cursor: u64,
    pub connected: bool,
    pub sync_meta: SnapshotSyncMeta,
    queued: VecDeque<Value>,
    auto: Vec<auto::AutoRun>,
    reconnect_after: Instant,
    backoff_ms: u64,
    pending_sends: BTreeMap<String, (String, String)>,
}

fn session_team(session: &Value) -> Option<crate::tui::team_view::SessionTeam> {
    let team = session.get("metadata")?.get("team")?;
    let text = |v: &Value, key: &str| v.get(key).and_then(Value::as_str).map(str::to_owned);
    let last = &session["last_team_turn"];
    Some(crate::tui::team_view::SessionTeam {
        run_id: text(team, "run_id")?,
        participant_id: text(team, "participant_id")?,
        role: text(team, "role")?,
        // A turn from an earlier binding must not describe the current one.
        task: (text(last, "participant_id") == text(team, "participant_id"))
            .then(|| task_label(last))
            .flatten(),
    })
}

fn task_label(turn: &Value) -> Option<String> {
    let id = turn.get("task_id").and_then(Value::as_str)?;
    let goal = turn.get("task_goal").and_then(Value::as_str).unwrap_or(id);
    let state = turn
        .get("task_state")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    Some(format!(
        "{} [{state}]",
        sanitize_terminal_text(goal).replace('\n', " ")
    ))
}

fn spawn_observer(state_dir: PathBuf, after_seq: u64) -> Option<mpsc::Receiver<Value>> {
    let mut obs = OperatorClient::connect(&state_dir).ok()?;
    obs.subscribe(after_seq).ok()?;
    let (tx, rx) = mpsc::sync_channel::<Value>(128);
    thread::Builder::new()
        .name("bl-tui-observer".to_owned())
        .spawn(move || {
            loop {
                match obs.read_event(Duration::from_millis(200)) {
                    Ok(Some(ev)) => {
                        if tx.send(ev).is_err() {
                            break;
                        }
                    }
                    Ok(None) => {}
                    Err(_) => {
                        let _ = tx.send(json!({ "type": "observer_disconnected" }));
                        break;
                    }
                }
            }
        })
        .ok()?;
    Some(rx)
}

impl WorkController {
    pub fn connect(state_dir: &Path, ui: &mut AppState) -> Result<Self> {
        let mut client = match OperatorClient::connect(state_dir) {
            Ok(c) => c,
            Err(err) => {
                bail!(
                    "No running BatonLoom daemon found in {} ({err:#}).\nStart it first with:\n  {}",
                    state_dir.display(),
                    daemon_start_hint(state_dir)
                );
            }
        };
        let mut snap = client.call("snapshot", json!({}))?;
        backfill_truncated_snapshot(&mut client, &mut snap);
        let cursor = snap.get("cursor").and_then(Value::as_u64).unwrap_or(0);
        let mut sync_meta = SnapshotSyncMeta::default();
        apply_snapshot_with_meta(ui, &snap, &mut sync_meta);
        let ev_rx = spawn_observer(state_dir.to_path_buf(), cursor);
        let mut ctrl = Self {
            state_dir: state_dir.to_path_buf(),
            client: Some(client),
            ev_rx,
            last_cursor: cursor,
            connected: true,
            sync_meta,
            queued: VecDeque::new(),
            auto: Vec::new(),
            reconnect_after: Instant::now(),
            backoff_ms: 200,
            pending_sends: BTreeMap::new(),
        };
        ctrl.hydrate_selected_chat_full_text(ui);
        Ok(ctrl)
    }

    pub fn reconnect_if_needed(&mut self, ui: &mut AppState) {
        if !self.reconnect_due() {
            return;
        }
        let mut client = match OperatorClient::connect(&self.state_dir) {
            Ok(c) => c,
            Err(_) => {
                self.connected = false;
                ui.status_hint = format!(
                    "Disconnected from daemon. Retrying in {} ms...",
                    self.backoff_ms
                );
                self.reconnect_after = Instant::now() + Duration::from_millis(self.backoff_ms);
                self.backoff_ms = (self.backoff_ms * 2).min(2_000);
                ui.dirty = true;
                return;
            }
        };
        if let Ok(mut snap) = client.call("snapshot", json!({})) {
            backfill_truncated_snapshot(&mut client, &mut snap);
            let cursor = snap
                .get("cursor")
                .and_then(Value::as_u64)
                .unwrap_or(self.last_cursor);
            self.last_cursor = self.last_cursor.max(cursor);
            apply_snapshot_with_meta(ui, &snap, &mut self.sync_meta);
            self.ev_rx = spawn_observer(self.state_dir.clone(), self.last_cursor);
            self.client = Some(client);
            self.connected = true;
            self.backoff_ms = 200;
            ui.status_hint = "Reconnected to daemon.".to_owned();
            self.hydrate_selected_chat_full_text(ui);
            ui.dirty = true;
        } else {
            self.connected = false;
            self.reconnect_after = Instant::now() + Duration::from_millis(self.backoff_ms);
            self.backoff_ms = (self.backoff_ms * 2).min(2_000);
        }
    }

    fn call_rpc(&mut self, ui: &mut AppState, op: &str, params: Value) -> Result<Value> {
        let Some(client) = self.client.as_mut() else {
            self.connected = false;
            bail!("disconnected from daemon");
        };
        match client.call(op, params) {
            Ok(v) => Ok(v),
            Err(err) => {
                let msg = err.to_string();
                if msg.contains("operator IPC closed")
                    || msg.contains("operator read error")
                    || msg.contains("broken pipe")
                {
                    self.client = None;
                    self.connected = false;
                    ui.status_hint = format!("Connection lost during {op}: {msg}");
                }
                Err(err)
            }
        }
    }

    pub fn refresh_snapshot(&mut self, ui: &mut AppState) {
        if let Ok(mut snap) = self.call_rpc(ui, "snapshot", json!({})) {
            if let Some(client) = self.client.as_mut() {
                backfill_truncated_snapshot(client, &mut snap);
            }
            if let Some(c) = snap.get("cursor").and_then(Value::as_u64) {
                self.last_cursor = self.last_cursor.max(c);
            }
            apply_snapshot_with_meta(ui, &snap, &mut self.sync_meta);
            self.hydrate_selected_chat_full_text(ui);
        }
    }

    /// Loads the full text of messages the chat is about to print.
    fn load_wanted_text(&mut self, ui: &mut AppState) {
        if ui.want_text.is_empty() {
            return;
        }
        let wanted = std::mem::take(&mut ui.want_text);
        let sessions: BTreeSet<SessionId> = ui
            .chats
            .iter()
            .filter(|(_, l)| l.iter().any(|e| wanted.contains(&e.id)))
            .map(|(sid, _)| sid.clone())
            .collect();
        for sid in sessions {
            self.hydrate_chat(ui, sid);
        }
        ui.dirty = true;
    }

    pub fn hydrate_selected_chat_full_text(&mut self, ui: &mut AppState) {
        let sid = ui.selected_chat.clone();
        self.hydrate_chat(ui, sid);
    }

    fn hydrate_chat(&mut self, ui: &mut AppState, sid: SessionId) {
        let entry_ids: Vec<(String, String, String)> = ui
            .chats
            .get(&sid)
            .map(|list| {
                list.iter()
                    .filter_map(|e| {
                        self.sync_meta
                            .truncated_entries
                            .get(&e.id)
                            .map(|(tid, field)| (e.id.clone(), tid.clone(), field.clone()))
                    })
                    .collect()
            })
            .unwrap_or_default();
        for (entry_id, turn_id, field) in entry_ids {
            let mut rebuilt = String::new();
            let mut offset = 0u64;
            let mut ok = false;
            for _ in 0..64 {
                match self.call_rpc(
                    ui,
                    "get_turn_text",
                    json!({
                        "turn_id": turn_id,
                        "field": field,
                        "offset_bytes": offset,
                        "max_bytes": 16_384,
                    }),
                ) {
                    Ok(v) => {
                        if let Some(chunk) = v.get("chunk").and_then(Value::as_str) {
                            rebuilt.push_str(chunk);
                        }
                        if v.get("has_more").and_then(Value::as_bool) != Some(true) {
                            ok = true;
                            break;
                        }
                        offset = v
                            .get("next_offset_bytes")
                            .and_then(Value::as_u64)
                            .unwrap_or(offset);
                    }
                    Err(_) => break,
                }
            }
            if ok {
                if let Some(list) = ui.chats.get_mut(&sid)
                    && let Some(entry) = list.iter_mut().find(|e| e.id == entry_id)
                {
                    entry.text = rebuilt;
                }
                self.sync_meta.truncated_entries.remove(&entry_id);
                self.sync_meta.full_loaded_entries.insert(entry_id);
                ui.dirty = true;
            }
        }
    }

    /// Loads one older page of the selected chat.
    pub fn load_older_history(&mut self, ui: &mut AppState) {
        let sid = ui.selected_chat.clone();
        let has_older = self
            .sync_meta
            .has_older_history
            .get(&sid)
            .copied()
            .unwrap_or(false);
        if !has_older {
            return;
        }
        let Some(before_seq) = self.sync_meta.oldest_loaded_turn_seq.get(&sid).copied() else {
            return;
        };
        if before_seq <= 1 {
            self.sync_meta.has_older_history.insert(sid, false);
            return;
        }
        if let Ok(val) = self.call_rpc(
            ui,
            "list_turns",
            json!({
                "session_id": sid.as_str(),
                "before_turn_seq": before_seq,
                "limit": 20,
            }),
        ) && let Some(arr) = val.as_array()
        {
            if arr.is_empty() {
                self.sync_meta.has_older_history.insert(sid, false);
                return;
            }
            // Prepend older turns and sort canonically by (turn_seq, turn_id, role) so prompt
            // always stays strictly above its own reply.
            for t in arr.iter().rev() {
                ingest_turn_summary(ui, t, &mut self.sync_meta, true);
            }
            if let Some(list) = ui.chats.get_mut(&sid) {
                sort_session_chat(list, &self.sync_meta.turn_seqs);
            }
            let new_min = self
                .sync_meta
                .oldest_loaded_turn_seq
                .get(&sid)
                .copied()
                .unwrap_or(1);
            self.sync_meta.has_older_history.insert(sid, new_min > 1);
            self.hydrate_selected_chat_full_text(ui);
            ui.dirty = true;
        }
    }

    fn take_events(&mut self) {
        if let Some(rx) = &self.ev_rx {
            self.queued.extend(rx.try_iter());
        }
    }

    fn reconnect_due(&self) -> bool {
        !(self.connected && self.ev_rx.is_some()) && Instant::now() >= self.reconnect_after
    }

    fn has_work(&mut self, ui: &AppState) -> bool {
        self.take_events();
        !self.queued.is_empty()
            || !ui.want_text.is_empty()
            || self.reconnect_due()
            || self.auto.iter().any(|r| Instant::now() >= r.next)
    }

    pub fn poll_events(&mut self, ui: &mut AppState) {
        self.load_wanted_text(ui);
        let mut need_refresh = false;
        let mut disconnected = false;
        self.take_events();
        {
            while let Some(ev) = self.queued.pop_front() {
                let ev_type = ev.get("type").and_then(Value::as_str).unwrap_or("");
                if ev_type == "observer_disconnected" {
                    disconnected = true;
                } else if ev_type == EVENT_TYPE_RESYNC_REQUIRED {
                    need_refresh = true;
                } else if ev_type == EVENT_TYPE_DELTA {
                    let kind = ev.get("kind").and_then(Value::as_str).unwrap_or("");
                    let sid_s = ev.get("session_id").and_then(Value::as_str).unwrap_or("");
                    let tid_s = ev.get("turn_id").and_then(Value::as_str).unwrap_or("");
                    if kind == EVENT_KIND_TURN_DELTA {
                        let chunk = ev
                            .get("payload")
                            .and_then(|p| p.get("text"))
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        if !sid_s.is_empty() && !tid_s.is_empty() && !chunk.is_empty() {
                            let sid = SessionId::new(sid_s);
                            let a_id = format!("{tid_s}:a");
                            if !self.sync_meta.full_loaded_entries.contains(&a_id) {
                                let list = ui.chats.entry(sid).or_default();
                                if let Some(entry) = list.iter_mut().find(|e| e.id == a_id) {
                                    entry.text.push_str(chunk);
                                } else {
                                    list.push_back(ChatEntry {
                                        id: a_id,
                                        author: sid_s.to_owned(),
                                        is_user: false,
                                        text: chunk.to_owned(),
                                        timestamp_label: String::new(),
                                        pending_id: None,
                                        persist_state: PersistState::Pending,
                                    });
                                }
                                sort_session_chat(list, &self.sync_meta.turn_seqs);
                                ui.dirty = true;
                            }
                        }
                    } else if kind == EVENT_KIND_TURN_ACTIVITY {
                        if let Some(text) = ev["payload"]["text"].as_str() {
                            let lines = ui.activity.entry(tid_s.to_owned()).or_default();
                            if lines.len() < MAX_TURN_ACTIVITY {
                                lines.push(text.to_owned());
                            }
                            ui.dirty = true;
                        }
                    } else if kind == EVENT_KIND_TEMP_ERROR || kind == EVENT_KIND_TEMP_ERROR_CLEARED
                    {
                        let message = ev["payload"]["message"]
                            .as_str()
                            .unwrap_or(ANTIGRAVITY_TEMPORARY_ERROR_MESSAGE);
                        if let Some(meta) = ui.session_meta.get_mut(&SessionId::new(sid_s)) {
                            meta.temporary_error =
                                (kind == EVENT_KIND_TEMP_ERROR).then(|| message.to_owned());
                        }
                        ui.dirty = true;
                    } else if kind == EVENT_KIND_STORAGE_ERROR {
                        let msg = ev
                            .get("payload")
                            .and_then(|p| p.get("error"))
                            .and_then(Value::as_str)
                            .unwrap_or("daemon storage error")
                            .to_owned();
                        ui.storage_error = Some(msg);
                        if !sid_s.is_empty()
                            && let Some(s) = ui.sessions.iter_mut().find(|s| s.id.as_str() == sid_s)
                        {
                            s.status = SessionStatus::Unreachable;
                        }
                        need_refresh = true;
                        ui.dirty = true;
                    }
                } else if ev_type == EVENT_TYPE_EVENT {
                    if let Some(seq) = ev.get("event_seq").and_then(Value::as_u64) {
                        self.last_cursor = self.last_cursor.max(seq);
                    }
                    need_refresh = true;
                }
            }
        }
        if disconnected {
            self.ev_rx = None;
            self.connected = false;
            ui.status_hint = "Observer disconnected; reconnecting...".to_owned();
            ui.dirty = true;
        }
        if need_refresh {
            self.refresh_snapshot(ui);
        }
        if self.connected {
            self.advance_teams(ui);
        }
    }

    fn load_diff_view(&mut self, ui: &mut AppState) {
        use crate::tui::state::{DiffMode, DiffViewFile};
        let sid = ui.diff_view.session_id.clone();
        if sid.is_empty() {
            return;
        }
        let snaps = match self.call_rpc(
            ui,
            "list_worktree_snapshots",
            json!({ "session_id": sid, "order": "desc" }),
        ) {
            Ok(v) => v,
            Err(e) => {
                ui.diff_view.files.clear();
                ui.diff_view.patch.clear();
                ui.diff_view.patch_loaded = false;
                ui.diff_view.endpoint_line.clear();
                ui.diff_view.status_line = format!("Diff unavailable (no isolation or error): {e}");
                ui.dirty = true;
                return;
            }
        };
        let mut ids: Vec<(u64, String)> = snaps
            .get("snapshots")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|s| {
                        Some((
                            s.get("seq").and_then(Value::as_u64)?,
                            s.get("snapshot_id")?.as_str()?.to_owned(),
                        ))
                    })
                    .collect()
            })
            .unwrap_or_default();
        ids.sort_by_key(|(seq, _)| *seq);
        let latest = ids.last().map(|(_, id)| id.clone());
        let (from, to, endpoint) = match ui.diff_view.mode {
            DiffMode::BaseToLatest => match &latest {
                Some(id) => ("base".to_owned(), id.clone(), format!("base → {id}")),
                None => (
                    "base".to_owned(),
                    "unverified".to_owned(),
                    "base → unverified (no snapshots yet)".to_owned(),
                ),
            },
            DiffMode::SnapshotToSnapshot => {
                if ids.len() >= 2 {
                    let a = ids[ids.len() - 2].1.clone();
                    let b = ids[ids.len() - 1].1.clone();
                    (a.clone(), b.clone(), format!("{a} → {b}"))
                } else if let Some(id) = &latest {
                    (
                        "base".to_owned(),
                        id.clone(),
                        format!("base → {id} (only one snapshot)"),
                    )
                } else {
                    (
                        "base".to_owned(),
                        "unverified".to_owned(),
                        "base → unverified (no snapshots yet)".to_owned(),
                    )
                }
            }
            DiffMode::LatestToUnverified => match &latest {
                Some(id) => (
                    id.clone(),
                    "unverified".to_owned(),
                    format!("{id} → unverified"),
                ),
                None => (
                    "base".to_owned(),
                    "unverified".to_owned(),
                    "base → unverified".to_owned(),
                ),
            },
        };
        let include_patch = ui.diff_view.patch_loaded;
        match self.call_rpc(
            ui,
            "diff_worktree",
            json!({
                "session_id": sid,
                "from": from,
                "to": to,
                "include_patch": include_patch,
            }),
        ) {
            Ok(v) => {
                ui.diff_view.endpoint_line = endpoint;
                ui.diff_view.files = v
                    .get("files")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .map(|f| DiffViewFile {
                                path: f
                                    .get("path")
                                    .and_then(Value::as_str)
                                    .unwrap_or("")
                                    .to_owned(),
                                old_path: f
                                    .get("old_path")
                                    .and_then(Value::as_str)
                                    .map(str::to_owned),
                                status: f
                                    .get("status")
                                    .and_then(Value::as_str)
                                    .unwrap_or("modified")
                                    .to_owned(),
                                added_lines: f.get("added_lines").and_then(Value::as_u64),
                                deleted_lines: f.get("deleted_lines").and_then(Value::as_u64),
                                binary: f.get("binary").and_then(Value::as_bool).unwrap_or(false),
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                ui.diff_view.total_files =
                    v.get("total_files").and_then(Value::as_u64).unwrap_or(0) as usize;
                ui.diff_view.files_truncated = v
                    .get("files_truncated")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                if include_patch {
                    ui.diff_view.patch = v
                        .get("diff")
                        .and_then(|d| d.get("text"))
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned();
                    ui.diff_view.diff_truncated = v
                        .get("diff")
                        .and_then(|d| d.get("truncated"))
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                }
                ui.diff_view.status_line = if v
                    .get("to_unverified")
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
                {
                    "Unverified changes: made outside a confirmed turn; never merged silently."
                        .to_owned()
                } else {
                    String::new()
                };
            }
            Err(e) => {
                ui.diff_view.files.clear();
                ui.diff_view.status_line = format!("Diff failed: {e}");
            }
        }
        ui.dirty = true;
    }

    fn load_team_view(&mut self, ui: &mut AppState) {
        use crate::tui::team_view::TeamCandidate;
        self.refresh_snapshot(ui);
        let sid = ui.team_view.session_id.clone();
        let project = ui
            .session_meta
            .get(&SessionId::new(sid.as_str()))
            .map(|m| m.project_id.clone())
            .unwrap_or_default();
        ui.team_view.candidates = ui
            .participants
            .iter()
            .filter(|p| p.project_id == project)
            .map(|p| TeamCandidate {
                run_id: p.run_id.clone(),
                participant_id: p.session_id.clone(),
                role: p.role.clone(),
                session: ui
                    .sessions
                    .iter()
                    .filter(|s| {
                        ui.session_meta.get(&s.id).is_some_and(|m| {
                            m.team.as_ref().is_some_and(|t| {
                                t.run_id == p.run_id && t.participant_id == p.session_id
                            })
                        })
                    })
                    // A stopped session may still carry the role of its replacement.
                    .max_by_key(|s| s.status != SessionStatus::Unreachable)
                    .map(|s| (s.id.as_str().to_owned(), s.display_name.clone())),
            })
            .collect();
        ui.team_view.selected = ui
            .team_view
            .selected
            .min(ui.team_view.candidates.len().saturating_sub(1));
        match self.call_rpc(
            ui,
            "list_task_turns",
            json!({ "session_id": sid, "limit": 20 }),
        ) {
            Ok(rows) => {
                ui.team_view.unfinished = rows
                    .as_array()
                    .into_iter()
                    .flatten()
                    .find(|r| {
                        matches!(
                            r["task_state"].as_str(),
                            Some("running" | "recovering" | "queued")
                        )
                    })
                    .and_then(|r| Some((r["task_id"].as_str()?.to_owned(), task_label(r)?)));
            }
            Err(e) => ui.team_view.status_line = format!("Task turns unavailable: {e}"),
        }
        self.load_waiting(ui);
        ui.dirty = true;
    }

    /// Counts what `start_team_work` would start.
    fn load_waiting(&mut self, ui: &mut AppState) {
        ui.team_view.waiting.clear();
        let sid = SessionId::new(ui.team_view.session_id.as_str());
        let Some((project, run)) = ui.session_meta.get(&sid).and_then(|m| {
            let team = m.team.as_ref()?;
            Some((m.project_id.clone(), team.run_id.clone()))
        }) else {
            return;
        };
        let params = json!({ "project_id": project, "run_id": run });
        let Ok(v) = self.call_rpc(ui, "inspect_run", params) else {
            return;
        };
        let count = |key: &str, test: &dyn Fn(&Value) -> bool| {
            v[key]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|x| test(x))
                .count()
        };
        let work = count("sessions", &|s| s["pending_intents"].as_u64() > Some(0));
        let review = count("tasks", &|t| t["state"] == "review");
        let mut parts = Vec::new();
        if work > 0 {
            parts.push(format!("workers with a task: {work}"));
        }
        if review > 0 {
            parts.push(format!("results to review: {review}"));
        }
        ui.team_view.waiting = parts.join(", ");
    }

    fn start_work(&mut self, ui: &mut AppState) {
        let sid = SessionId::new(ui.team_view.session_id.as_str());
        let Some((project, run)) = ui.session_meta.get(&sid).and_then(|m| {
            let team = m.team.as_ref()?;
            Some((m.project_id.clone(), team.run_id.clone()))
        }) else {
            return;
        };
        let params = json!({ "project_id": project, "run_id": run });
        let old: BTreeSet<String> = ui.turns.keys().cloned().collect();
        let done = match self.call_rpc(ui, "start_team_work", params) {
            Ok(v) => {
                if v["started"].as_array().is_some_and(|s| !s.is_empty()) {
                    self.follow_team(&project, &run, old);
                }
                let list = |key: &str, text: &dyn Fn(&Value) -> String| {
                    let rows = v[key].as_array().into_iter().flatten();
                    rows.map(text).collect::<Vec<_>>().join(", ")
                };
                let name = |x: &Value| x["name"].as_str().unwrap_or("?").to_owned();
                let started = list("started", &name);
                let skipped = list("skipped", &|x| {
                    format!("{} ({})", name(x), x["reason"].as_str().unwrap_or("?"))
                });
                match (started.is_empty(), skipped.is_empty()) {
                    (true, true) => "Nothing is waiting for this team.".to_owned(),
                    (false, true) => format!("Started: {started}."),
                    (true, false) => format!("Not started: {skipped}."),
                    (false, false) => format!("Started: {started}. Not started: {skipped}."),
                }
            }
            Err(e) => format!("Not started: {e}"),
        };
        self.load_team_view(ui);
        ui.team_view.status_line = done;
    }

    fn start_run(&mut self, ui: &mut AppState) {
        let view = &ui.run_view;
        let Some(leader) = view.leader().cloned() else {
            return;
        };
        let ids: Vec<_> = view.members().map(|r| r.session_id.clone()).collect();
        let old: BTreeSet<String> = ui.turns.keys().cloned().collect();
        let project = ui
            .session_meta
            .get(&SessionId::new(leader.session_id.as_str()))
            .map_or(String::new(), |m| m.project_id.clone());
        let bound = |id: &&String| {
            let meta = ui.session_meta.get(&SessionId::new(id.as_str()));
            meta.is_some_and(|m| m.team.is_some())
        };
        let leaving: Vec<String> = ids.iter().filter(bound).cloned().collect();
        for id in leaving {
            let params = json!({ "session_id": id });
            if let Err(e) = self.call_rpc(ui, "unbind_team_participant", params) {
                ui.run_view.status_line = format!("Not started: {e}");
                return;
            }
        }
        let view = &ui.run_view;
        let handles: BTreeMap<_, _> = crate::tui::chat::handles(ui)
            .into_iter()
            .filter(|(sid, _)| ids.iter().any(|id| id == sid.as_str()))
            .map(|(sid, name)| (sid.as_str().to_owned(), name))
            .collect();
        let params = json!({
            "handles": handles, "goal": view.goal, "session_ids": ids,
            "leader_session_id": leader.session_id, "start": true,
        });
        match self.call_rpc(ui, "start_team_run", params) {
            Ok(v) => {
                ui.run_view.goal.clear();
                ui.selected_chat = SessionId::new(leader.session_id.as_str());
                ui.status_hint = match v["start_error"].as_str() {
                    Some(e) => format!("Team created, but {} did not start: {e}", leader.name),
                    None => {
                        let run = v["run_id"].as_str().unwrap_or("").to_owned();
                        self.follow_team(&project, &run, old);
                        format!(
                            "{} is planning. The team goes on by itself, Esc stops it.",
                            crate::tui::chat::handle(ui, &ui.selected_chat)
                        )
                    }
                };
                self.refresh_snapshot(ui);
            }
            Err(e) => ui.run_view.status_line = format!("Not started: {e}"),
        }
        ui.dirty = true;
    }

    /// Reads what would be trusted. Nothing is allowed or started yet.
    fn inspect_new_agent(&mut self, ui: &mut AppState) -> Result<()> {
        let a = ui.new_agent.clone();
        let Some(kind) = ui.agent_kinds.get(a.kind).cloned() else {
            bail!("choose an agent first");
        };
        let scope = if a.edit {
            "workspace_write"
        } else {
            "read_only"
        };
        let v = self.call_rpc(
            ui,
            "inspect_trust_target",
            json!({
                "adapter_id": kind.adapter_id, "executable_path": a.program,
                "working_dir": a.folder, "permission_scope": scope,
            }),
        )?;
        let text = |v: &Value, key: &str| v[key].as_str().unwrap_or("").to_owned();
        ui.new_agent.trust = Some(TrustPreview {
            adapter_id: text(&v, "adapter_id"),
            manifest_digest: text(&v, "manifest_digest"),
            executable_path: text(&v, "executable_path"),
            executable_sha256: text(&v, "executable_sha256"),
            working_dir: text(&v, "working_dir"),
            permission_scope: scope.to_owned(),
        });
        let dir = text(&v, "working_dir");
        let g = self.call_rpc(ui, "inspect_git_isolation", json!({ "working_dir": dir }))?;
        ui.new_agent.isolation = Some(GitIsolation {
            supported: g["supported"] == true,
            reason: text(&g, "reason"),
            has_uncommitted_changes: g["has_uncommitted_changes"] == true,
        });
        Ok(())
    }

    /// Runs only after the operator confirmed what `inspect_new_agent` found.
    fn grant_new_agent(&mut self, ui: &mut AppState) -> Result<String> {
        if !ui.new_agent.grant_id.is_empty() {
            return Ok(ui.new_agent.grant_id.clone());
        }
        let Some(t) = ui.new_agent.trust.clone() else {
            bail!("check the program first");
        };
        let grant = self.call_rpc(
            ui,
            "grant_trust",
            json!({
                "adapter_id": t.adapter_id, "manifest_digest": t.manifest_digest,
                "executable_path": t.executable_path, "working_dir": t.working_dir,
                "permission_scope": t.permission_scope,
            }),
        )?;
        ui.new_agent.grant_id = grant["grant_id"].as_str().unwrap_or("").to_owned();
        Ok(ui.new_agent.grant_id.clone())
    }

    fn allow_new_agent(&mut self, ui: &mut AppState) -> Result<()> {
        if let Some((sid, _, _)) = ui.new_agent.editing.clone() {
            let v = self.call_rpc(ui, "session_settings", json!({"session_id":sid}))?;
            let a = &mut ui.new_agent;
            a.info = Some(serde_json::from_value(v["info"].clone())?);
            a.options = serde_json::from_value(v["options"].clone())?;
            a.editing = Some((
                sid,
                v["profile_id"].as_str().unwrap_or_default().to_owned(),
                v["version"].as_u64().unwrap_or_default(),
            ));
            return Ok(());
        }
        let grant_id = self.grant_new_agent(ui)?;
        let Some(t) = ui.new_agent.trust.clone() else {
            bail!("check the program first");
        };
        let params = json!({
            "adapter_id": t.adapter_id, "trust_grant_id": grant_id,
            "working_dir": t.working_dir, "permission_scope": t.permission_scope,
        });
        // Without the list a model name can still be typed.
        let info = self.call_rpc(ui, "agent_info", params).and_then(|v| {
            serde_json::from_value(v).map_err(|e| anyhow::anyhow!("unexpected answer: {e}"))
        });
        ui.new_agent.info = Some(info.unwrap_or_else(|e| crate::adapters::info::AgentInfo {
            problem: format!("{e:#}"),
            ..Default::default()
        }));
        Ok(())
    }

    fn add_new_agent(&mut self, ui: &mut AppState) -> Result<()> {
        if let Some((sid, profile, version)) = &ui.new_agent.editing {
            let opts = &ui.new_agent.options;
            let params = json!({"session_id":sid,"profile_id":profile,"version":version,"model":opts.get("model"),"effort":opts.get("effort")});
            self.call_rpc(ui, "set_session_model", params)?;
            self.refresh_snapshot(ui);
            return Ok(());
        }
        let a = ui.new_agent.clone();
        let (Some(kind), Some(t), Some(git)) = (
            ui.agent_kinds.get(a.kind).cloned(),
            a.trust.clone(),
            a.isolation.clone(),
        ) else {
            bail!("check the program first");
        };
        let mut options = a.options.clone();
        if kind.adapter_id == crate::adapters::CODEX_ADAPTER_ID && a.edit {
            options.insert("sandbox".to_owned(), "workspace-write".to_owned());
        }
        let grant_id = self.grant_new_agent(ui)?;
        let same = ui
            .profiles
            .iter()
            .find(|p| p.adapter_id == kind.adapter_id && p.options == options)
            .map(|p| (p.profile_id.clone(), p.version));
        let (profile, version) = match same {
            Some(found) => found,
            None => {
                let id = format!("{}-{}", kind.adapter_id, gen_client_msg_id());
                let v = self.call_rpc(
                    ui,
                    "create_profile",
                    json!({
                        "profile_id": id, "adapter_id": kind.adapter_id,
                        "label": kind.label, "options": options,
                    }),
                )?;
                (id, v["version"].as_u64().unwrap_or(1))
            }
        };
        let model = options.get("model").map_or("CLI default", String::as_str);
        let v = self.call_rpc(
            ui,
            "create_session",
            json!({
                "project_id": "default",
                "label": format!("{} ({model})", kind.label),
                "adapter_id": kind.adapter_id,
                "profile_id": profile,
                "profile_version": version,
                "trust_grant_id": grant_id,
                "working_dir": t.working_dir,
                "permission_scope": t.permission_scope,
                "use_git_worktree": git.supported,
            }),
        )?;
        ui.new_agent.session_id = v["session_id"].as_str().unwrap_or("").to_owned();
        self.refresh_snapshot(ui);
        Ok(())
    }

    fn change_team(&mut self, ui: &mut AppState, op: &str, params: Value) {
        let done = match self.call_rpc(ui, op, params) {
            Ok(_) => "Saved. It applies from the next turn.".to_owned(),
            Err(e) => format!("Not changed: {e}"),
        };
        self.load_team_view(ui);
        ui.team_view.status_line = done;
    }

    fn hand_off(&mut self, ui: &mut AppState, unverified: Option<&str>) {
        use crate::tui::team_view::HandoffStep;
        let view = &ui.team_view;
        let target = view
            .candidates
            .get(view.selected)
            .and_then(|c| c.session.clone());
        let (Some((task_id, _)), Some((target_id, name))) = (view.unfinished.clone(), target)
        else {
            return;
        };
        let mut params = json!({
            "source_session_id": view.session_id, "target_session_id": target_id,
            "task_id": task_id, "start": true,
        });
        if let Some(choice) = unverified {
            params["unverified"] = json!(choice);
        }
        let mut step = HandoffStep::Idle;
        let done = match self.call_rpc(ui, "handoff_task", params) {
            Ok(v) if v["handed_off"] == false => {
                step = HandoffStep::Unverified;
                format!(
                    "Stopped. Files changed outside a turn: {}. Take them too?",
                    v["changed_count"]
                )
            }
            Ok(v) => match v["start_error"].as_str() {
                Some(e) => format!("Handed off, but {name} did not start: {e}"),
                None => format!("Handed off. {name} is continuing the task."),
            },
            Err(e) => format!("Not handed off: {e}"),
        };
        self.load_team_view(ui);
        ui.team_view.step = step;
        ui.team_view.status_line = done;
    }

    pub fn handle_action(&mut self, ui: &mut AppState, action: UiAction) {
        match action {
            UiAction::TeamRefresh => {
                ui.team_view.status_line.clear();
                self.load_team_view(ui);
            }
            UiAction::AnswerApproval {
                approval_id,
                session_id,
                turn_id,
                decision,
            } => {
                let params = json!({
                    "approval_id": approval_id, "session_id": session_id,
                    "turn_id": turn_id, "decision": decision,
                });
                let done = match self.call_rpc(ui, "answer_approval", params) {
                    Ok(_) if decision == "deny" => "Denied.".to_owned(),
                    Ok(_) => "Allowed.".to_owned(),
                    Err(e) => format!("Not answered: {e}"),
                };
                self.refresh_snapshot(ui);
                ui.status_hint = done;
                ui.dirty = true;
            }
            UiAction::TeamJoin => {
                let view = &ui.team_view;
                if let Some(c) = view.candidates.get(view.selected) {
                    let params = json!({
                        "session_id": view.session_id,
                        "run_id": c.run_id,
                        "participant_id": c.participant_id,
                    });
                    self.change_team(ui, "bind_team_participant", params);
                }
            }
            UiAction::TeamHandoff { unverified } => self.hand_off(ui, unverified),
            UiAction::TeamStartWork => self.start_work(ui),
            UiAction::StartTeamRun => self.start_run(ui),
            UiAction::TeamLeave => {
                let params = json!({ "session_id": ui.team_view.session_id });
                self.change_team(ui, "unbind_team_participant", params);
            }
            UiAction::DiffRefresh => self.load_diff_view(ui),
            UiAction::SendHumanMessage { target, text } => {
                let sid = target.as_str().to_owned();
                let cmid = match self.pending_sends.get(&sid) {
                    Some((prev_id, prev_text)) if prev_text == &text => prev_id.clone(),
                    _ => {
                        let id = gen_client_msg_id();
                        self.pending_sends
                            .insert(sid.clone(), (id.clone(), text.clone()));
                        id
                    }
                };
                match self.call_rpc(
                    ui,
                    "send_message",
                    json!({ "session_id": sid, "client_msg_id": cmid, "prompt_text": text }),
                ) {
                    Ok(_) => {
                        self.pending_sends.remove(&sid);
                        self.refresh_snapshot(ui);
                    }
                    Err(e) => {
                        ui.status_hint =
                            format!("Send failed (kept client_msg_id for safe retry): {e}");
                        ui.dirty = true;
                    }
                }
            }
            UiAction::ImportManifest { path } => {
                let params = json!({ "manifest_path": path });
                ui.status_hint = match self.call_rpc(ui, "import_adapter_from_path", params) {
                    Ok(v) => {
                        let id = v["adapter_id"].as_str().unwrap_or("the CLI").to_owned();
                        self.refresh_snapshot(ui);
                        format!("Imported {id}. Type /new to add it as an agent.")
                    }
                    Err(e) => format!("Not imported: {e}"),
                };
                ui.dirty = true;
            }
            UiAction::IssueAttachInvite { participant } => {
                let Some(p) = ui.participants.get(participant).cloned() else {
                    return;
                };
                let params = json!({
                    "project_id": p.project_id, "run_id": p.run_id,
                    "session_id": p.session_id, "mode": p.role,
                });
                ui.status_hint = match self.call_rpc(ui, "issue_attach_invite", params) {
                    Ok(v) => format!(
                        "Invite file: {}\nMCP command for your CLI:\n{}\n{}",
                        v["invite_file"].as_str().unwrap_or(""),
                        v["mcp_command"].as_str().unwrap_or(""),
                        v["note"].as_str().unwrap_or("")
                    ),
                    Err(e) => format!("No invite: {e}"),
                };
                ui.dirty = true;
            }
            UiAction::ResumeQueue => {
                let sid = ui.selected_chat.as_str().to_owned();
                match self.call_rpc(ui, "resume_queue", json!({ "session_id": sid })) {
                    Ok(_) => {
                        ui.status_hint = format!("Queue resumed for {sid}");
                        self.refresh_snapshot(ui);
                    }
                    Err(e) => ui.status_hint = format!("Resume queue failed: {e}"),
                }
                ui.dirty = true;
            }
            UiAction::RemoveSession => {
                let sid = ui.selected_chat.as_str().to_owned();
                ui.status_hint =
                    match self.call_rpc(ui, "stop_session", json!({ "session_id": sid })) {
                        Ok(_) => "The agent is stopped.".to_owned(),
                        Err(e) => format!("Not stopped: {e}"),
                    };
                self.refresh_snapshot(ui);
            }
            UiAction::ShutdownNow => match self.call_rpc(ui, "shutdown", json!({})) {
                Ok(_) => {
                    ui.daemon_stopped = true;
                    ui.should_quit = true;
                }
                Err(e) => ui.status_hint = format!("The daemon did not stop: {e}"),
            },
            UiAction::CancelTurn {
                session_id,
                turn_id,
            } => {
                let params = json!({ "session_id": session_id, "turn_id": turn_id });
                if let Err(e) = self.call_rpc(ui, "cancel_turn", params) {
                    ui.status_hint = format!("Not stopped: {e}");
                }
                self.refresh_snapshot(ui);
            }
            UiAction::LoadHistory => self.load_older_history(ui),
            UiAction::InspectNewAgent => {
                let result = self.inspect_new_agent(ui);
                ui.new_agent.error = result.err().map_or(String::new(), |e| format!("{e:#}"));
                ui.dirty = true;
            }
            UiAction::AllowNewAgent => {
                let result = self.allow_new_agent(ui);
                ui.new_agent.error = result.err().map_or(String::new(), |e| format!("{e:#}"));
                ui.dirty = true;
            }
            UiAction::AddNewAgent => {
                let result = self.add_new_agent(ui);
                ui.new_agent.error = result.err().map_or(String::new(), |e| format!("{e:#}"));
                ui.dirty = true;
            }
            UiAction::None | UiAction::RetryStorageWrites | UiAction::Quit => {}
        }
    }
}

struct Job {
    /// The state the job started from.
    base: AppState,
    action: bool,
    thread: std::thread::JoinHandle<(WorkController, AppState)>,
}

/// Runs daemon requests on another thread, so a slow disk or a busy daemon cannot freeze the
/// chat. One request runs at a time, in order.
pub struct Background {
    idle: Option<WorkController>,
    job: Option<Job>,
    next: Option<UiAction>,
}

impl Background {
    pub fn new(ctrl: WorkController) -> Self {
        Self {
            idle: Some(ctrl),
            job: None,
            next: None,
        }
    }

    pub fn step(&mut self, ui: &mut AppState, action: Option<UiAction>) -> crate::tui::chat::Step {
        self.next = action.or_else(|| self.next.take());
        let mut finished = self.collect(ui);
        if let Some(mut ctrl) = self.idle.take() {
            if self.next.is_none() && !ctrl.has_work(ui) {
                self.idle = Some(ctrl);
            } else {
                let action = self.next.take();
                let base = ui.clone();
                let mut state = ui.clone();
                state.dirty = action.is_some();
                ui.notices.clear();
                self.job = Some(Job {
                    base,
                    action: action.is_some(),
                    thread: std::thread::spawn(move || {
                        ctrl.reconnect_if_needed(&mut state);
                        if let Some(action) = action {
                            ctrl.handle_action(&mut state, action);
                        }
                        ctrl.poll_events(&mut state);
                        (ctrl, state)
                    }),
                });
                // Most requests take a few milliseconds.
                let end = Instant::now() + Duration::from_millis(15);
                while !self.job.as_ref().is_some_and(|j| j.thread.is_finished())
                    && Instant::now() < end
                {
                    std::thread::sleep(Duration::from_millis(1));
                }
                finished |= self.collect(ui);
            }
        }
        crate::tui::chat::Step {
            finished,
            busy: self.next.is_some() || self.job.as_ref().is_some_and(|j| j.action),
        }
    }

    /// Takes the result of a finished job. True when it was an action of the operator.
    fn collect(&mut self, ui: &mut AppState) -> bool {
        let Some(job) = self.job.take_if(|j| j.thread.is_finished()) else {
            return false;
        };
        match job.thread.join() {
            Ok((ctrl, state)) => {
                self.idle = Some(ctrl);
                merge(ui, &job.base, state);
            }
            Err(panic) => std::panic::resume_unwind(panic),
        }
        job.action
    }
}

/// Takes the result of a job and keeps what the operator changed meanwhile.
fn merge(ui: &mut AppState, base: &AppState, mut new: AppState) {
    macro_rules! keep_edited {
        ($($field:ident),*) => {$(
            if ui.$field != base.$field {
                new.$field = std::mem::take(&mut ui.$field);
            }
        )*};
    }
    keep_edited!(drafts, new_agent, team_view, run_view);
    if ui.selected_chat != base.selected_chat {
        new.selected_chat = ui.selected_chat.clone();
    }
    new.names.append(&mut ui.names);
    new.want_text
        .extend(ui.want_text.difference(&base.want_text).cloned());
    // A request that is still on screen was already shown for some time.
    let (old, view) = (&ui.approval_view, &mut new.approval_view);
    if view.items.iter().any(|i| i.id == old.current) {
        view.current = old.current.clone();
        view.shown_since = old.shown_since;
        view.scroll = old.scroll;
    }
    new.mouse_enabled = ui.mouse_enabled;
    new.should_quit |= ui.should_quit;
    new.dirty |= ui.dirty;
    new.notices.append(&mut ui.notices);
    *ui = new;
}

/// Work mode. It talks to the daemon only through the private operator IPC, never opens the
/// live database, and never starts a CLI itself.
pub fn run_work(
    state_dir: &Path,
    mouse_enabled: bool,
    fixed: Option<crate::tui::chat::draw::Look>,
    ascii: bool,
    keep_daemon: bool,
) -> Result<()> {
    let mut ui = new_work_app_state(mouse_enabled);
    let mut work = Background::new(WorkController::connect(state_dir, &mut ui)?);
    let mut chat = crate::tui::chat::Chat::new(Some(state_dir.join("ui.json")), fixed, ascii);
    chat.keep_daemon = keep_daemon;
    crate::tui::chat::run(&mut ui, &mut chat, |ui, action| work.step(ui, action))
}
