use crate::coordination::ParticipantRole;
use serde_json::{Map, Value, json};

pub const LEGACY_PROTOCOL_VERSION: &str = "2025-11-25";
/// Older revision whose tool messages are the same for this server.
const OLDER_PROTOCOL_VERSION: &str = "2025-06-18";
pub const MODERN_PROTOCOL_VERSION: &str = "2026-07-28";
pub const META_PROTOCOL_VERSION: &str = "io.modelcontextprotocol/protocolVersion";
pub const META_CLIENT_CAPS: &str = "io.modelcontextprotocol/clientCapabilities";
pub const ERR_UNSUPPORTED_PROTOCOL_VERSION: i64 = -32022;
pub const ERR_SERVER_NOT_INITIALIZED: i64 = -32002;
pub const ERR_INVALID_REQUEST: i64 = -32600;
pub const ERR_METHOD_NOT_FOUND: i64 = -32601;
pub const ERR_INVALID_PARAMS: i64 = -32602;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum McpProfile {
    Legacy,
    Modern,
}

#[derive(Debug)]
pub struct McpSessionState {
    pub profile: Option<McpProfile>,
    pub legacy_initialized: bool,
    pub role: ParticipantRole,
}

impl McpSessionState {
    pub fn new(role: ParticipantRole) -> Self {
        Self {
            profile: None,
            legacy_initialized: false,
            role,
        }
    }

    pub fn handle_frame(&mut self, frame: Value) -> McpDecision {
        if frame.is_array() {
            return McpDecision::Reply(rpc_error(
                Value::Null,
                ERR_INVALID_REQUEST,
                "JSON-RPC batch requests are not supported",
                None,
            ));
        }
        let Some(obj) = frame.as_object() else {
            return McpDecision::Reply(rpc_error(
                Value::Null,
                ERR_INVALID_REQUEST,
                "JSON-RPC message must be an object",
                None,
            ));
        };
        if obj.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
            return McpDecision::Reply(rpc_error(
                Value::Null,
                ERR_INVALID_REQUEST,
                "jsonrpc field must be \"2.0\"",
                None,
            ));
        }
        let Some(method) = obj.get("method").and_then(Value::as_str) else {
            return McpDecision::Reply(rpc_error(
                Value::Null,
                ERR_INVALID_REQUEST,
                "missing string method (responses and server requests are not accepted)",
                None,
            ));
        };

        let id_opt = match obj.get("id") {
            None => None,
            Some(id) if is_valid_rpc_id(id) => Some(id.clone()),
            Some(_) => {
                return McpDecision::Reply(rpc_error(
                    Value::Null,
                    ERR_INVALID_REQUEST,
                    "invalid JSON-RPC request id (must be string or integer)",
                    None,
                ));
            }
        };

        let params = match obj.get("params") {
            None => None,
            Some(Value::Object(m)) => Some(m),
            Some(_) => {
                return match id_opt {
                    Some(id) => McpDecision::Reply(rpc_error(
                        id,
                        ERR_INVALID_PARAMS,
                        "params must be a JSON object",
                        None,
                    )),
                    None => McpDecision::Ignore,
                };
            }
        };

        // Notifications have no `id` and never produce a response.
        let Some(id) = id_opt else {
            return self.handle_notification(method, params);
        };

        if let Err(err_val) = self.bind_and_validate_profile(&id, method, params) {
            return McpDecision::Reply(err_val);
        }

        match method {
            "initialize" => self.handle_legacy_initialize(id, params),
            "server/discover" => self.handle_modern_discover(id),
            "ping" => McpDecision::Reply(rpc_ok(id, json!({}))),
            "tools/list" => {
                if self.profile == Some(McpProfile::Legacy) && !self.legacy_initialized {
                    return McpDecision::Reply(rpc_error(
                        id,
                        ERR_SERVER_NOT_INITIALIZED,
                        "send notifications/initialized before tools/list",
                        None,
                    ));
                }
                McpDecision::Reply(rpc_ok(
                    id,
                    json!({
                        "tools": tools_for_role(self.role),
                        "ttlMs": 0,
                        "cacheScope": "private",
                    }),
                ))
            }
            "tools/call" => {
                if self.profile == Some(McpProfile::Legacy) && !self.legacy_initialized {
                    return McpDecision::Reply(rpc_error(
                        id,
                        ERR_SERVER_NOT_INITIALIZED,
                        "send notifications/initialized before tools/call",
                        None,
                    ));
                }
                self.handle_tools_call(id, params)
            }
            _ => McpDecision::Reply(rpc_error(id, ERR_METHOD_NOT_FOUND, "unknown method", None)),
        }
    }

    fn handle_notification(
        &mut self,
        method: &str,
        params: Option<&Map<String, Value>>,
    ) -> McpDecision {
        match method {
            "notifications/initialized" => {
                if self.profile == Some(McpProfile::Legacy) {
                    self.legacy_initialized = true;
                }
                // Ignored (no reply) if modern or not yet initialized.
                McpDecision::Ignore
            }
            "notifications/cancelled" => {
                let target_id = params.and_then(|p| p.get("requestId")).cloned();
                if let Some(tid) = target_id
                    && is_valid_rpc_id(&tid)
                {
                    return McpDecision::Cancel {
                        mcp_request_id: id_key(&tid),
                    };
                }
                McpDecision::Ignore
            }
            _ => McpDecision::Ignore,
        }
    }

    fn has_modern_meta(params: Option<&Map<String, Value>>) -> bool {
        params
            .and_then(|p| p.get("_meta"))
            .and_then(Value::as_object)
            .is_some_and(|m| {
                m.contains_key(META_PROTOCOL_VERSION) || m.contains_key(META_CLIENT_CAPS)
            })
    }

    fn validate_modern_meta(id: &Value, params: Option<&Map<String, Value>>) -> Result<(), Value> {
        let Some(meta) = params
            .and_then(|p| p.get("_meta"))
            .and_then(Value::as_object)
        else {
            return Err(rpc_error(
                id.clone(),
                ERR_INVALID_PARAMS,
                "missing required params._meta for modern MCP request",
                None,
            ));
        };
        let Some(ver) = meta.get(META_PROTOCOL_VERSION).and_then(Value::as_str) else {
            return Err(rpc_error(
                id.clone(),
                ERR_INVALID_PARAMS,
                "missing or invalid io.modelcontextprotocol/protocolVersion in params._meta",
                None,
            ));
        };
        if ver != MODERN_PROTOCOL_VERSION {
            return Err(rpc_error(
                id.clone(),
                ERR_UNSUPPORTED_PROTOCOL_VERSION,
                "unsupported MCP protocol version",
                Some(json!({
                    "requested": ver,
                    "supported": [MODERN_PROTOCOL_VERSION],
                })),
            ));
        }
        let Some(caps) = meta.get(META_CLIENT_CAPS) else {
            return Err(rpc_error(
                id.clone(),
                ERR_INVALID_PARAMS,
                "missing io.modelcontextprotocol/clientCapabilities in params._meta",
                None,
            ));
        };
        if !caps.is_object() {
            return Err(rpc_error(
                id.clone(),
                ERR_INVALID_PARAMS,
                "io.modelcontextprotocol/clientCapabilities must be an object",
                None,
            ));
        }
        Ok(())
    }

    fn bind_and_validate_profile(
        &mut self,
        id: &Value,
        method: &str,
        params: Option<&Map<String, Value>>,
    ) -> Result<(), Value> {
        let has_modern = Self::has_modern_meta(params);
        match self.profile {
            None => {
                if method == "initialize" {
                    if has_modern {
                        return Err(rpc_error(
                            id.clone(),
                            ERR_INVALID_REQUEST,
                            "cannot mix legacy initialize with modern protocol metadata",
                            None,
                        ));
                    }
                    self.profile = Some(McpProfile::Legacy);
                    Ok(())
                } else {
                    Self::validate_modern_meta(id, params)?;
                    self.profile = Some(McpProfile::Modern);
                    Ok(())
                }
            }
            Some(McpProfile::Legacy) => {
                if method == "server/discover" || has_modern {
                    return Err(rpc_error(
                        id.clone(),
                        ERR_INVALID_REQUEST,
                        "cannot mix modern MCP frames into a legacy 2025-11-25 session",
                        None,
                    ));
                }
                if method == "initialize" {
                    return Err(rpc_error(
                        id.clone(),
                        ERR_INVALID_REQUEST,
                        "legacy initialize may only be called once",
                        None,
                    ));
                }
                Ok(())
            }
            Some(McpProfile::Modern) => {
                if method == "initialize" {
                    return Err(rpc_error(
                        id.clone(),
                        ERR_INVALID_REQUEST,
                        "legacy initialize is not permitted in a modern 2026-07-28 session",
                        None,
                    ));
                }
                Self::validate_modern_meta(id, params)
            }
        }
    }

    fn handle_legacy_initialize(
        &mut self,
        id: Value,
        params: Option<&Map<String, Value>>,
    ) -> McpDecision {
        let Some(p) = params else {
            return McpDecision::Reply(rpc_error(
                id,
                ERR_INVALID_PARAMS,
                "initialize requires params object",
                None,
            ));
        };
        let Some(ver) = p.get("protocolVersion").and_then(Value::as_str) else {
            return McpDecision::Reply(rpc_error(
                id,
                ERR_INVALID_PARAMS,
                "initialize requires string protocolVersion",
                None,
            ));
        };
        // Version negotiation: answer with a supported version; the client decides whether to go on.
        let version = if ver == OLDER_PROTOCOL_VERSION {
            OLDER_PROTOCOL_VERSION
        } else {
            LEGACY_PROTOCOL_VERSION
        };
        McpDecision::Reply(rpc_ok(
            id,
            json!({
                "protocolVersion": version,
                "capabilities": { "tools": {} },
                "serverInfo": {
                    "name": "batonloom-mcp",
                    "version": env!("CARGO_PKG_VERSION"),
                }
            }),
        ))
    }

    fn handle_modern_discover(&self, id: Value) -> McpDecision {
        McpDecision::Reply(rpc_ok(
            id,
            json!({
                "supportedVersions": [MODERN_PROTOCOL_VERSION],
                "capabilities": { "tools": {} },
                "ttlMs": 0,
                "cacheScope": "private",
                "_meta": {
                    "io.modelcontextprotocol/serverInfo": {
                        "name": "batonloom-mcp",
                        "version": env!("CARGO_PKG_VERSION"),
                    }
                }
            }),
        ))
    }

    fn handle_tools_call(&self, id: Value, params: Option<&Map<String, Value>>) -> McpDecision {
        let Some(p) = params else {
            return McpDecision::Reply(rpc_error(
                id,
                ERR_INVALID_PARAMS,
                "tools/call requires params object",
                None,
            ));
        };
        let Some(tool_name) = p.get("name").and_then(Value::as_str) else {
            return McpDecision::Reply(rpc_error(
                id,
                ERR_INVALID_PARAMS,
                "tools/call requires string name",
                None,
            ));
        };
        let args = match p.get("arguments") {
            None => Map::new(),
            Some(Value::Object(m)) => m.clone(),
            Some(_) => {
                return McpDecision::Reply(rpc_error(
                    id,
                    ERR_INVALID_PARAMS,
                    "tools/call arguments must be an object",
                    None,
                ));
            }
        };

        // Reject forbidden caller-supplied identity or scope fields in tool arguments.
        const FORBIDDEN: &[&str] = &[
            "sender",
            "sender_id",
            "role",
            "instance_id",
            "generation",
            "project_id",
            "run_id",
            "session_id",
            "command",
            "invite_file",
            "secret",
        ];
        if FORBIDDEN.iter().any(|k| args.contains_key(*k)) {
            return McpDecision::Reply(rpc_error(
                id,
                ERR_INVALID_PARAMS,
                "caller-supplied identity or scope fields are not allowed",
                None,
            ));
        }

        match map_tool_call(self.role, tool_name, args) {
            Ok((op, request_id, ipc_args, is_wait)) => McpDecision::Forward {
                mcp_id: id,
                op,
                request_id,
                ipc_args,
                is_wait,
            },
            Err((code, msg)) => McpDecision::Reply(rpc_error(id, code, &msg, None)),
        }
    }
}

pub enum McpDecision {
    Reply(Value),
    Forward {
        mcp_id: Value,
        op: &'static str,
        request_id: Option<String>,
        ipc_args: Value,
        is_wait: bool,
    },
    Cancel {
        mcp_request_id: String,
    },
    Ignore,
}

pub enum McpAction {
    Wait,
}

pub fn is_valid_rpc_id(id: &Value) -> bool {
    match id {
        Value::String(s) => !s.is_empty(),
        Value::Number(n) => n.is_i64() || n.is_u64(),
        _ => false,
    }
}

pub fn id_key(id: &Value) -> String {
    match id {
        Value::String(s) => format!("s:{s}"),
        Value::Number(n) => format!("n:{n}"),
        _ => "invalid".to_owned(),
    }
}

pub fn rpc_ok(id: Value, mut result: Value) -> Value {
    // Required since 2026-07-28; earlier revisions allow extra result fields.
    if let Some(fields) = result.as_object_mut() {
        fields.insert("resultType".to_owned(), json!("complete"));
    }
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result,
    })
}

pub fn rpc_error(id: Value, code: i64, message: &str, data: Option<Value>) -> Value {
    let mut err = json!({
        "code": code,
        "message": message,
    });
    if let Some(d) = data {
        err["data"] = d;
    }
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": err,
    })
}

pub fn tool_success(structured: Value) -> Value {
    let text = serde_json::to_string(&structured).unwrap_or_else(|_| "{}".to_owned());
    json!({
        "isError": false,
        "structuredContent": structured,
        "content": [{ "type": "text", "text": text }],
    })
}

pub fn tool_error(err: &Value) -> Value {
    let structured = json!({ "error": err });
    let text = serde_json::to_string(&structured).unwrap_or_else(|_| "{}".to_owned());
    json!({
        "isError": true,
        "structuredContent": structured,
        "content": [{ "type": "text", "text": text }],
    })
}

pub fn tools_for_role(role: ParticipantRole) -> Value {
    match role {
        ParticipantRole::Worker => json!([
            {
                "name": "task",
                "description": "Wait for, acknowledge, inspect, claim, decline, checkpoint, or submit tasks.",
                "inputSchema": {
                    "type": "object",
                    "required": ["action"],
                    "properties": {
                        "action": { "type": "string", "enum": ["wait", "ack", "get", "claim", "decline", "checkpoint", "submit"] },
                        "request_id": { "type": "string" },
                        "after_seq": { "type": "integer" },
                        "timeout_ms": { "type": "integer" },
                        "task_id": { "type": "string" },
                        "offer_id": { "type": "string" },
                        "attempt_id": { "type": "string" },
                        "epoch": { "type": "integer" },
                        "event_id": { "type": "string" },
                        "delivery_seq": { "type": "integer" },
                        "expected_revision": { "type": "integer" },
                        "reason": { "type": "string" },
                        "summary": { "type": "string" },
                        "done": { "type": "array", "items": { "type": "string" } },
                        "pending": { "type": "array", "items": { "type": "string" } },
                        "decisions": { "type": "array", "items": { "type": "string" } },
                        "next": { "type": "string" },
                        "checks": {
                            "type": "array",
                            "items": {
                                "type": "object",
                                "required": ["name", "status", "note"],
                                "properties": {
                                    "name": { "type": "string" },
                                    "status": { "type": "string", "enum": ["passed", "failed", "not_run"] },
                                    "note": { "type": "string" }
                                },
                                "additionalProperties": false
                            }
                        },
                        "risks": { "type": "array", "items": { "type": "string" } },
                        "checkpoint_id": { "type": "string" },
                        "result": { "type": "string" }
                    },
                    "additionalProperties": false
                }
            }
        ]),
        ParticipantRole::Leader => json!([
            {
                "name": "task",
                "description": "Wait for, acknowledge, or inspect run tasks and directed events.",
                "inputSchema": {
                    "type": "object",
                    "required": ["action"],
                    "properties": {
                        "action": { "type": "string", "enum": ["wait", "ack", "get"] },
                        "request_id": { "type": "string" },
                        "after_seq": { "type": "integer" },
                        "timeout_ms": { "type": "integer" },
                        "task_id": { "type": "string" },
                        "event_id": { "type": "string" },
                        "delivery_seq": { "type": "integer" }
                    },
                    "additionalProperties": false
                }
            },
            {
                "name": "team",
                "description": "List authorized participants, run metadata, and leader epoch.",
                "inputSchema": {
                    "type": "object",
                    "required": ["action"],
                    "properties": {
                        "action": { "type": "string", "enum": ["list"] }
                    },
                    "additionalProperties": false
                }
            },
            {
                "name": "dispatch",
                "description": "Create, assign, review, or cancel tasks within this run.",
                "inputSchema": {
                    "type": "object",
                    "required": ["action", "request_id"],
                    "properties": {
                        "action": { "type": "string", "enum": ["create", "assign", "review", "cancel"] },
                        "request_id": { "type": "string" },
                        "leader_epoch": { "type": "integer" },
                        "goal": { "type": "string" },
                        "acceptance": { "type": "array", "items": { "type": "string" } },
                        "scope": { "type": "array", "items": { "type": "string" } },
                        "dependencies": { "type": "array", "items": { "type": "string" } },
                        "task_id": { "type": "string" },
                        "expected_revision": { "type": "integer" },
                        "target": { "type": "string" },
                        "reason": { "type": "string" },
                        "submission_id": { "type": "string" },
                        "snapshot_id": { "type": "string" },
                        "verdict": { "type": "string", "enum": ["approve", "reject"] },
                        "notes": { "type": "string" }
                    },
                    "additionalProperties": false
                }
            }
        ]),
    }
}

fn req_str(args: &Map<String, Value>, key: &str) -> Result<String, (i64, String)> {
    let val = args.get(key).and_then(Value::as_str).ok_or_else(|| {
        (
            ERR_INVALID_PARAMS,
            format!("missing string argument '{key}'"),
        )
    })?;
    if val.trim().is_empty() {
        return Err((
            ERR_INVALID_PARAMS,
            format!("argument '{key}' must not be empty"),
        ));
    }
    Ok(val.to_owned())
}

fn req_u64(args: &Map<String, Value>, key: &str) -> Result<u64, (i64, String)> {
    args.get(key).and_then(Value::as_u64).ok_or_else(|| {
        (
            ERR_INVALID_PARAMS,
            format!("missing non-negative integer '{key}'"),
        )
    })
}

fn opt_str_vec(args: &Map<String, Value>, key: &str) -> Result<Vec<String>, (i64, String)> {
    let Some(v) = args.get(key) else {
        return Ok(Vec::new());
    };
    let arr = v.as_array().ok_or_else(|| {
        (
            ERR_INVALID_PARAMS,
            format!("argument '{key}' must be an array"),
        )
    })?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let s = item
            .as_str()
            .ok_or_else(|| (ERR_INVALID_PARAMS, format!("'{key}' items must be strings")))?;
        out.push(s.to_owned());
    }
    Ok(out)
}

fn check_allowed_keys(args: &Map<String, Value>, allowed: &[&str]) -> Result<(), (i64, String)> {
    for k in args.keys() {
        if !allowed.contains(&k.as_str()) {
            return Err((ERR_INVALID_PARAMS, format!("unexpected argument '{k}'")));
        }
    }
    Ok(())
}

type MappedToolCall = (&'static str, Option<String>, Value, bool);

fn map_tool_call(
    role: ParticipantRole,
    tool_name: &str,
    args: Map<String, Value>,
) -> Result<MappedToolCall, (i64, String)> {
    let action = req_str(&args, "action")?;
    match (role, tool_name, action.as_str()) {
        (_, "task", "wait") => {
            check_allowed_keys(&args, &["action", "after_seq", "timeout_ms"])?;
            let after_seq = args.get("after_seq").and_then(Value::as_u64).unwrap_or(0);
            let timeout_ms = args
                .get("timeout_ms")
                .and_then(Value::as_u64)
                .unwrap_or(5_000);
            Ok((
                "inbox_wait",
                None,
                json!({ "after_seq": after_seq, "timeout_ms": timeout_ms }),
                true,
            ))
        }
        (_, "task", "ack") => {
            check_allowed_keys(&args, &["action", "request_id", "event_id", "delivery_seq"])?;
            let request_id = req_str(&args, "request_id")?;
            let event_id = req_str(&args, "event_id")?;
            let delivery_seq = req_u64(&args, "delivery_seq")?;
            Ok((
                "event_ack",
                Some(request_id),
                json!({ "event_id": event_id, "delivery_seq": delivery_seq }),
                false,
            ))
        }
        (_, "task", "get") => {
            check_allowed_keys(&args, &["action", "task_id"])?;
            let task_id = req_str(&args, "task_id")?;
            Ok(("task_get", None, json!({ "task_id": task_id }), false))
        }
        (ParticipantRole::Worker, "task", "claim") => {
            check_allowed_keys(
                &args,
                &[
                    "action",
                    "request_id",
                    "event_id",
                    "delivery_seq",
                    "task_id",
                    "offer_id",
                    "expected_revision",
                ],
            )?;
            let request_id = req_str(&args, "request_id")?;
            let event_id = req_str(&args, "event_id")?;
            let delivery_seq = req_u64(&args, "delivery_seq")?;
            let task_id = req_str(&args, "task_id")?;
            let offer_id = req_str(&args, "offer_id")?;
            let expected_revision = req_u64(&args, "expected_revision")?;
            Ok((
                "task_claim",
                Some(request_id),
                json!({
                    "event_id": event_id,
                    "delivery_seq": delivery_seq,
                    "task_id": task_id,
                    "offer_id": offer_id,
                    "expected_revision": expected_revision,
                }),
                false,
            ))
        }
        (ParticipantRole::Worker, "task", "decline") => {
            check_allowed_keys(
                &args,
                &[
                    "action",
                    "request_id",
                    "event_id",
                    "delivery_seq",
                    "task_id",
                    "offer_id",
                    "expected_revision",
                    "reason",
                ],
            )?;
            let request_id = req_str(&args, "request_id")?;
            let event_id = req_str(&args, "event_id")?;
            let delivery_seq = req_u64(&args, "delivery_seq")?;
            let task_id = req_str(&args, "task_id")?;
            let offer_id = req_str(&args, "offer_id")?;
            let expected_revision = req_u64(&args, "expected_revision")?;
            let mut payload = json!({
                "event_id": event_id,
                "delivery_seq": delivery_seq,
                "task_id": task_id,
                "offer_id": offer_id,
                "expected_revision": expected_revision,
            });
            if let Some(reason) = args.get("reason").and_then(Value::as_str) {
                payload["reason"] = Value::String(reason.to_owned());
            }
            Ok(("offer_decline", Some(request_id), payload, false))
        }
        (ParticipantRole::Leader, "team", "list") => {
            check_allowed_keys(&args, &["action"])?;
            Ok(("session_list", None, json!({}), false))
        }
        (ParticipantRole::Leader, "dispatch", "create") => {
            check_allowed_keys(
                &args,
                &[
                    "action",
                    "request_id",
                    "leader_epoch",
                    "goal",
                    "acceptance",
                    "scope",
                    "dependencies",
                ],
            )?;
            let request_id = req_str(&args, "request_id")?;
            let leader_epoch = req_u64(&args, "leader_epoch")?;
            let goal = req_str(&args, "goal")?;
            let acceptance = opt_str_vec(&args, "acceptance")?;
            let scope = opt_str_vec(&args, "scope")?;
            let dependencies = opt_str_vec(&args, "dependencies")?;
            Ok((
                "task_create",
                Some(request_id),
                json!({
                    "leader_epoch": leader_epoch,
                    "goal": goal,
                    "acceptance": acceptance,
                    "scope": scope,
                    "dependencies": dependencies,
                }),
                false,
            ))
        }
        (ParticipantRole::Leader, "dispatch", "assign") => {
            check_allowed_keys(
                &args,
                &[
                    "action",
                    "request_id",
                    "leader_epoch",
                    "task_id",
                    "expected_revision",
                    "target",
                    "reason",
                ],
            )?;
            let request_id = req_str(&args, "request_id")?;
            let leader_epoch = req_u64(&args, "leader_epoch")?;
            let task_id = req_str(&args, "task_id")?;
            let expected_revision = req_u64(&args, "expected_revision")?;
            let target = req_str(&args, "target")?;
            let mut payload = json!({
                "leader_epoch": leader_epoch,
                "task_id": task_id,
                "expected_revision": expected_revision,
                "target": target,
            });
            if let Some(reason) = args.get("reason").and_then(Value::as_str) {
                payload["reason"] = Value::String(reason.to_owned());
            }
            Ok(("task_assign", Some(request_id), payload, false))
        }
        (ParticipantRole::Worker, "task", "checkpoint") => {
            check_allowed_keys(
                &args,
                &[
                    "action",
                    "request_id",
                    "task_id",
                    "attempt_id",
                    "epoch",
                    "expected_revision",
                    "summary",
                    "done",
                    "pending",
                    "decisions",
                    "next",
                    "checks",
                    "risks",
                ],
            )?;
            let request_id = req_str(&args, "request_id")?;
            let task_id = req_str(&args, "task_id")?;
            let attempt_id = req_str(&args, "attempt_id")?;
            let epoch = req_u64(&args, "epoch")?;
            let expected_revision = req_u64(&args, "expected_revision")?;
            let summary = req_str(&args, "summary")?;
            let done = opt_str_vec(&args, "done")?;
            let pending = opt_str_vec(&args, "pending")?;
            let decisions = opt_str_vec(&args, "decisions")?;
            let next = match args.get("next") {
                None => String::new(),
                Some(Value::String(s)) => s.clone(),
                Some(_) => {
                    return Err((
                        ERR_INVALID_PARAMS,
                        "argument 'next' must be a string".to_owned(),
                    ));
                }
            };
            let risks = opt_str_vec(&args, "risks")?;
            let mut checks_out = Vec::new();
            if let Some(raw_checks) = args.get("checks") {
                let arr = raw_checks.as_array().ok_or_else(|| {
                    (
                        ERR_INVALID_PARAMS,
                        "argument 'checks' must be an array".to_owned(),
                    )
                })?;
                for item in arr {
                    let obj = item.as_object().ok_or_else(|| {
                        (
                            ERR_INVALID_PARAMS,
                            "each check item must be an object".to_owned(),
                        )
                    })?;
                    check_allowed_keys(obj, &["name", "status", "note"])?;
                    let name = req_str(obj, "name")?;
                    let status = req_str(obj, "status")?;
                    if !matches!(status.as_str(), "passed" | "failed" | "not_run") {
                        return Err((
                            ERR_INVALID_PARAMS,
                            "check status must be passed, failed, or not_run".to_owned(),
                        ));
                    }
                    let note = match obj.get("note") {
                        Some(Value::String(s)) => s.clone(),
                        _ => {
                            return Err((
                                ERR_INVALID_PARAMS,
                                "check item requires string 'note'".to_owned(),
                            ));
                        }
                    };
                    checks_out.push(json!({
                        "name": name,
                        "status": status,
                        "note": note,
                    }));
                }
            }
            Ok((
                "task_checkpoint",
                Some(request_id),
                json!({
                    "task_id": task_id,
                    "attempt_id": attempt_id,
                    "epoch": epoch,
                    "expected_revision": expected_revision,
                    "summary": summary,
                    "done": done,
                    "pending": pending,
                    "decisions": decisions,
                    "next": next,
                    "checks": checks_out,
                    "risks": risks,
                }),
                false,
            ))
        }
        (ParticipantRole::Worker, "task", "submit") => {
            check_allowed_keys(
                &args,
                &[
                    "action",
                    "request_id",
                    "task_id",
                    "attempt_id",
                    "epoch",
                    "expected_revision",
                    "checkpoint_id",
                    "result",
                ],
            )?;
            let request_id = req_str(&args, "request_id")?;
            let task_id = req_str(&args, "task_id")?;
            let attempt_id = req_str(&args, "attempt_id")?;
            let epoch = req_u64(&args, "epoch")?;
            let expected_revision = req_u64(&args, "expected_revision")?;
            let checkpoint_id = req_str(&args, "checkpoint_id")?;
            let result = req_str(&args, "result")?;
            Ok((
                "task_submit",
                Some(request_id),
                json!({
                    "task_id": task_id,
                    "attempt_id": attempt_id,
                    "epoch": epoch,
                    "expected_revision": expected_revision,
                    "checkpoint_id": checkpoint_id,
                    "result": result,
                }),
                false,
            ))
        }
        (ParticipantRole::Leader, "dispatch", "review") => {
            check_allowed_keys(
                &args,
                &[
                    "action",
                    "request_id",
                    "leader_epoch",
                    "task_id",
                    "expected_revision",
                    "submission_id",
                    "snapshot_id",
                    "verdict",
                    "notes",
                ],
            )?;
            let request_id = req_str(&args, "request_id")?;
            let leader_epoch = req_u64(&args, "leader_epoch")?;
            let task_id = req_str(&args, "task_id")?;
            let expected_revision = req_u64(&args, "expected_revision")?;
            let verdict = req_str(&args, "verdict")?;
            if !matches!(verdict.as_str(), "approve" | "reject") {
                return Err((
                    ERR_INVALID_PARAMS,
                    "verdict must be approve or reject".to_owned(),
                ));
            }
            let submission_id = match args.get("submission_id") {
                None => None,
                Some(Value::String(s)) if !s.trim().is_empty() => Some(s.clone()),
                _ => {
                    return Err((
                        ERR_INVALID_PARAMS,
                        "submission_id must be a non-empty string".to_owned(),
                    ));
                }
            };
            let snapshot_id = match args.get("snapshot_id") {
                None => None,
                Some(Value::String(s)) if !s.trim().is_empty() => Some(s.clone()),
                _ => {
                    return Err((
                        ERR_INVALID_PARAMS,
                        "snapshot_id must be a non-empty string".to_owned(),
                    ));
                }
            };
            if submission_id.is_none() && snapshot_id.is_none() {
                return Err((
                    ERR_INVALID_PARAMS,
                    "review requires submission_id or snapshot_id".to_owned(),
                ));
            }
            let notes = match args.get("notes") {
                None => None,
                Some(Value::String(s)) => Some(s.clone()),
                _ => {
                    return Err((
                        ERR_INVALID_PARAMS,
                        "argument 'notes' must be a string".to_owned(),
                    ));
                }
            };
            if verdict == "reject" && notes.as_deref().is_none_or(|s| s.trim().is_empty()) {
                return Err((
                    ERR_INVALID_PARAMS,
                    "notes are required when rejecting a submission".to_owned(),
                ));
            }
            let mut payload = json!({
                "leader_epoch": leader_epoch,
                "task_id": task_id,
                "expected_revision": expected_revision,
                "verdict": verdict,
            });
            if let Some(sid) = submission_id {
                payload["submission_id"] = Value::String(sid);
            }
            if let Some(snap) = snapshot_id {
                payload["snapshot_id"] = Value::String(snap);
            }
            if let Some(n) = notes {
                payload["notes"] = Value::String(n);
            }
            Ok(("task_review", Some(request_id), payload, false))
        }
        (ParticipantRole::Leader, "dispatch", "cancel") => {
            check_allowed_keys(
                &args,
                &[
                    "action",
                    "request_id",
                    "leader_epoch",
                    "task_id",
                    "expected_revision",
                    "reason",
                ],
            )?;
            let request_id = req_str(&args, "request_id")?;
            let leader_epoch = req_u64(&args, "leader_epoch")?;
            let task_id = req_str(&args, "task_id")?;
            let expected_revision = req_u64(&args, "expected_revision")?;
            let reason = req_str(&args, "reason")?;
            Ok((
                "task_cancel",
                Some(request_id),
                json!({
                    "leader_epoch": leader_epoch,
                    "task_id": task_id,
                    "expected_revision": expected_revision,
                    "reason": reason,
                }),
                false,
            ))
        }
        _ => Err((
            ERR_INVALID_PARAMS,
            format!("unknown or unauthorized tool/action: {tool_name}.{action}"),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reply(state: &mut McpSessionState, frame: Value) -> Value {
        match state.handle_frame(frame) {
            McpDecision::Reply(v) => v,
            _ => panic!("expected a reply"),
        }
    }

    #[test]
    fn discover_matches_the_published_schema() {
        let mut s = McpSessionState::new(ParticipantRole::Worker);
        let r = reply(
            &mut s,
            json!({ "jsonrpc": "2.0", "id": 0, "method": "server/discover", "params": { "_meta": {
                META_PROTOCOL_VERSION: MODERN_PROTOCOL_VERSION, META_CLIENT_CAPS: {}
            }}}),
        );
        let r = &r["result"];
        assert_eq!(r["supportedVersions"], json!([MODERN_PROTOCOL_VERSION]));
        assert_eq!(r["resultType"], "complete");
        assert!(r["ttlMs"].is_u64() && r["cacheScope"].is_string());
        // Codex reads a reply with this field as an `initialize` result and disconnects.
        assert!(r.get("protocolVersion").is_none());
    }

    #[test]
    fn initialize_negotiates_the_version() {
        for (asked, answered) in [
            ("2025-11-25", "2025-11-25"),
            ("2025-06-18", "2025-06-18"),
            ("2024-11-05", "2025-11-25"),
        ] {
            let mut s = McpSessionState::new(ParticipantRole::Worker);
            let r = reply(
                &mut s,
                json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize",
                        "params": { "protocolVersion": asked, "capabilities": {} } }),
            );
            assert_eq!(r["result"]["protocolVersion"], answered);
        }
    }
}
