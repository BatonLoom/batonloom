use crate::adapters::error::AdapterError;
use serde::de::{self, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Number, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::io::Read;
use std::path::{Component, Path};

pub const MANIFEST_VERSION_1: i64 = 1;
pub const MAX_MANIFEST_BYTES: usize = 256 * 1024;
pub const MAX_ARGS: usize = 128;
pub const MAX_OPTIONS: usize = 32;
pub const MAX_CHOICES: usize = 256;
pub const MAX_LABEL_BYTES: usize = 96;
pub const MAX_ID_BYTES: usize = 64;
pub const MAX_PROGRAM_BYTES: usize = 1024;

pub const RESERVED_DRIVER_IDS: &[&str] = &[
    "process",
    "terminal",
    "simulator",
    "mcp",
    "app-server",
    "acp",
    "antigravity",
    "codex",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DriverKind {
    Process,
    Terminal,
    Antigravity,
    Codex,
}

impl DriverKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Process => "process",
            Self::Terminal => "terminal",
            Self::Antigravity => "antigravity",
            Self::Codex => "codex",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InputMode {
    StdinText,
    StdinJsonl,
}

impl InputMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::StdinText => "stdin_text",
            Self::StdinJsonl => "stdin_jsonl",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    Delta,
    Result,
    Error,
}

/// RFC 6901 JSON Pointer (non-empty, starts with `/`, valid `~0`/`~1` escapes).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct JsonPointer {
    raw: String,
    #[serde(skip)]
    tokens: Vec<String>,
}

impl JsonPointer {
    pub fn parse(raw: &str, field: &str) -> Result<Self, AdapterError> {
        if raw.is_empty() {
            return Err(AdapterError::invalid_manifest(
                field,
                "JSON Pointer must not be empty",
            ));
        }
        if has_control_chars(raw) {
            return Err(AdapterError::invalid_manifest(
                field,
                "JSON Pointer must not contain control characters",
            ));
        }
        if !raw.starts_with('/') {
            return Err(AdapterError::invalid_manifest(
                field,
                "JSON Pointer must start with '/'",
            ));
        }
        let mut tokens = Vec::new();
        for part in raw[1..].split('/') {
            let mut decoded = String::with_capacity(part.len());
            let mut chars = part.chars();
            while let Some(ch) = chars.next() {
                if ch == '~' {
                    match chars.next() {
                        Some('0') => decoded.push('~'),
                        Some('1') => decoded.push('/'),
                        _ => {
                            return Err(AdapterError::invalid_manifest(
                                field,
                                "invalid '~' escape in JSON Pointer (only ~0 and ~1 allowed)",
                            ));
                        }
                    }
                } else {
                    decoded.push(ch);
                }
            }
            tokens.push(decoded);
        }
        Ok(Self {
            raw: raw.to_owned(),
            tokens,
        })
    }

    pub fn as_str(&self) -> &str {
        &self.raw
    }

    pub fn resolve<'a>(&self, root: &'a Value) -> Option<&'a Value> {
        let mut cur = root;
        for tok in &self.tokens {
            match cur {
                Value::Object(map) => {
                    cur = map.get(tok)?;
                }
                Value::Array(arr) => {
                    let idx = if tok == "0" {
                        0usize
                    } else if tok.starts_with('0') || tok.is_empty() {
                        return None;
                    } else {
                        tok.parse::<usize>().ok()?
                    };
                    cur = arr.get(idx)?;
                }
                _ => return None,
            }
        }
        Some(cur)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ArgEntry {
    Literal(String),
    OptionBinding { option: String, flag: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct OptionSpec {
    pub id: String,
    pub label: String,
    pub choices: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "format", rename_all = "snake_case")]
pub enum OutputSpec {
    Text,
    Jsonl {
        event: JsonPointer,
        map: BTreeMap<String, EventKind>,
        text: JsonPointer,
        #[serde(skip_serializing_if = "Option::is_none")]
        session: Option<JsonPointer>,
    },
}

impl OutputSpec {
    pub fn format_name(&self) -> &'static str {
        match self {
            Self::Text => "text",
            Self::Jsonl { .. } => "jsonl",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ResumeSpec {
    pub flag: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AdapterManifest {
    pub version: i64,
    pub id: String,
    pub label: String,
    pub driver: DriverKind,
    pub program: String,
    pub args: Vec<ArgEntry>,
    pub options: Vec<OptionSpec>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<InputMode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output: Option<OutputSpec>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resume: Option<ResumeSpec>,
    /// How the CLI loads workspace MCP servers; absent means team tools are unavailable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub team_tools: Option<TeamToolsMode>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TeamToolsMode {
    /// The CLI reads `.agents/mcp_config.json` from its working directory.
    AgentsMcpConfig,
    /// Built-in Codex driver: per-process `-c mcp_servers...` arguments, no file.
    CodexConfigArgs,
}

pub fn load_manifest_from_path(path: &Path) -> Result<AdapterManifest, AdapterError> {
    let file = std::fs::File::open(path)
        .map_err(|e| AdapterError::io_error(format!("failed to open manifest: {}", e.kind())))?;
    let mut buf = Vec::new();
    file.take((MAX_MANIFEST_BYTES + 1) as u64)
        .read_to_end(&mut buf)
        .map_err(|e| AdapterError::io_error(format!("failed to read manifest: {}", e.kind())))?;
    if buf.len() > MAX_MANIFEST_BYTES {
        return Err(AdapterError::invalid_manifest(
            "$",
            format!("manifest exceeds maximum size of {MAX_MANIFEST_BYTES} bytes"),
        ));
    }
    let text = std::str::from_utf8(&buf)
        .map_err(|_| AdapterError::invalid_manifest("$", "manifest must be valid UTF-8"))?;
    parse_manifest_str(text)
}

pub fn parse_manifest_str(raw: &str) -> Result<AdapterManifest, AdapterError> {
    if raw.len() > MAX_MANIFEST_BYTES {
        return Err(AdapterError::invalid_manifest(
            "$",
            format!("manifest exceeds maximum size of {MAX_MANIFEST_BYTES} bytes"),
        ));
    }
    let value = parse_strict_json(raw)?;
    validate_manifest_value(&value)
}

pub fn parse_strict_json(raw: &str) -> Result<Value, AdapterError> {
    let mut de = serde_json::Deserializer::from_str(raw);
    let val = StrictJsonValue::deserialize(&mut de).map_err(|e| {
        let msg = e.to_string();
        if msg.contains("duplicate key") {
            AdapterError::invalid_manifest("$", msg)
        } else {
            AdapterError::invalid_manifest("$", "invalid JSON syntax")
        }
    })?;
    de.end().map_err(|_| {
        AdapterError::invalid_manifest("$", "unexpected trailing content after JSON")
    })?;
    Ok(val.0)
}

struct StrictJsonValue(Value);

impl<'de> Deserialize<'de> for StrictJsonValue {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct StrictVisitor;
        impl<'de> Visitor<'de> for StrictVisitor {
            type Value = StrictJsonValue;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a valid JSON value without duplicate object keys")
            }

            fn visit_bool<E>(self, v: bool) -> Result<Self::Value, E> {
                Ok(StrictJsonValue(Value::Bool(v)))
            }

            fn visit_i64<E>(self, v: i64) -> Result<Self::Value, E> {
                Ok(StrictJsonValue(Value::Number(v.into())))
            }

            fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E> {
                Ok(StrictJsonValue(Value::Number(v.into())))
            }

            fn visit_f64<E>(self, v: f64) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                let num = Number::from_f64(v)
                    .ok_or_else(|| de::Error::custom("non-finite JSON number"))?;
                Ok(StrictJsonValue(Value::Number(num)))
            }

            fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
                Ok(StrictJsonValue(Value::String(v.to_owned())))
            }

            fn visit_string<E>(self, v: String) -> Result<Self::Value, E> {
                Ok(StrictJsonValue(Value::String(v)))
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(StrictJsonValue(Value::Null))
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                let mut arr = Vec::new();
                while let Some(elem) = seq.next_element::<StrictJsonValue>()? {
                    arr.push(elem.0);
                }
                Ok(StrictJsonValue(Value::Array(arr)))
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut obj = Map::new();
                while let Some(key) = map.next_key::<String>()? {
                    if obj.contains_key(&key) {
                        return Err(de::Error::custom(format!(
                            "duplicate key in JSON object: {key}"
                        )));
                    }
                    let val = map.next_value::<StrictJsonValue>()?;
                    obj.insert(key, val.0);
                }
                Ok(StrictJsonValue(Value::Object(obj)))
            }
        }
        deserializer.deserialize_any(StrictVisitor)
    }
}

fn validate_manifest_value(root: &Value) -> Result<AdapterManifest, AdapterError> {
    let obj = root.as_object().ok_or_else(|| {
        AdapterError::invalid_manifest("$", "manifest root must be a JSON object")
    })?;

    let allowed_root: BTreeSet<&str> = [
        "version",
        "id",
        "label",
        "driver",
        "program",
        "args",
        "options",
        "input",
        "output",
        "resume",
        "team_tools",
    ]
    .into_iter()
    .collect();
    reject_unknown_fields(obj, &allowed_root, "$")?;

    let version_val = obj
        .get("version")
        .ok_or_else(|| AdapterError::invalid_manifest("/version", "missing required field"))?;
    let version = version_val
        .as_i64()
        .ok_or_else(|| AdapterError::invalid_manifest("/version", "must be an integer"))?;
    if version != MANIFEST_VERSION_1 {
        return Err(AdapterError::unsupported_version(
            "/version",
            format!("unsupported manifest version {version}; expected {MANIFEST_VERSION_1}"),
        ));
    }

    let id = require_string(obj, "id", "/id")?;
    validate_identifier(&id, "/id")?;
    if RESERVED_DRIVER_IDS.contains(&id.as_str()) {
        return Err(AdapterError::invalid_manifest(
            "/id",
            "adapter id cannot override a reserved built-in driver name",
        ));
    }

    let label = require_string(obj, "label", "/label")?;
    validate_label(&label, "/label")?;

    let driver_str = require_string(obj, "driver", "/driver")?;
    let driver = match driver_str.as_str() {
        "process" => DriverKind::Process,
        "terminal" => DriverKind::Terminal,
        _ => {
            return Err(AdapterError::invalid_manifest(
                "/driver",
                "driver must be 'process' or 'terminal'",
            ));
        }
    };

    let program = require_string(obj, "program", "/program")?;
    validate_program(&program, driver, "/program")?;

    let options = parse_options(obj.get("options"))?;
    let option_ids: BTreeSet<&str> = options.iter().map(|o| o.id.as_str()).collect();
    let args = parse_args(obj.get("args"), &option_ids)?;

    match driver {
        DriverKind::Terminal => {
            for forbidden in ["input", "output", "resume", "team_tools"] {
                if obj.contains_key(forbidden) {
                    return Err(AdapterError::invalid_manifest(
                        format!("/{forbidden}"),
                        "field is not allowed for driver 'terminal'",
                    ));
                }
            }
            Ok(AdapterManifest {
                version,
                id,
                label,
                driver,
                program,
                args,
                options,
                input: None,
                output: None,
                resume: None,
                team_tools: None,
            })
        }
        DriverKind::Process => {
            let input_str = require_string(obj, "input", "/input")?;
            let input = match input_str.as_str() {
                "stdin_text" => InputMode::StdinText,
                "stdin_jsonl" => InputMode::StdinJsonl,
                _ => {
                    return Err(AdapterError::invalid_manifest(
                        "/input",
                        "input must be 'stdin_text' or 'stdin_jsonl'",
                    ));
                }
            };
            let output_val = obj.get("output").ok_or_else(|| {
                AdapterError::invalid_manifest("/output", "missing required field")
            })?;
            let output = parse_output(output_val)?;
            let resume = parse_resume(obj.get("resume"), &output)?;
            let team_tools = match obj.get("team_tools") {
                None => None,
                Some(v) if v.as_str() == Some("agents_mcp_config") => {
                    Some(TeamToolsMode::AgentsMcpConfig)
                }
                Some(_) => {
                    return Err(AdapterError::invalid_manifest(
                        "/team_tools",
                        "team_tools must be 'agents_mcp_config'",
                    ));
                }
            };
            Ok(AdapterManifest {
                version,
                id,
                label,
                driver,
                program,
                args,
                options,
                input: Some(input),
                output: Some(output),
                resume,
                team_tools,
            })
        }
        DriverKind::Antigravity | DriverKind::Codex => Err(AdapterError::invalid_manifest(
            "/driver",
            "driver must be 'process' or 'terminal' in format 1 user manifests",
        )),
    }
}

fn parse_options(raw: Option<&Value>) -> Result<Vec<OptionSpec>, AdapterError> {
    let Some(val) = raw else {
        return Ok(Vec::new());
    };
    let arr = val
        .as_array()
        .ok_or_else(|| AdapterError::invalid_manifest("/options", "must be an array"))?;
    if arr.len() > MAX_OPTIONS {
        return Err(AdapterError::invalid_manifest(
            "/options",
            format!("exceeds maximum of {MAX_OPTIONS} options"),
        ));
    }
    let allowed: BTreeSet<&str> = ["id", "label", "choices"].into_iter().collect();
    let mut seen_ids = BTreeSet::new();
    let mut out = Vec::with_capacity(arr.len());

    for (idx, item) in arr.iter().enumerate() {
        let base = format!("/options/{idx}");
        let obj = item.as_object().ok_or_else(|| {
            AdapterError::invalid_manifest(&base, "option entry must be an object")
        })?;
        reject_unknown_fields(obj, &allowed, &base)?;

        let id = require_string(obj, "id", &format!("{base}/id"))?;
        validate_identifier(&id, &format!("{base}/id"))?;
        if id == "native_session_id" {
            return Err(AdapterError::invalid_manifest(
                format!("{base}/id"),
                "native_session_id is reserved and cannot be declared as an option",
            ));
        }
        if !seen_ids.insert(id.clone()) {
            return Err(AdapterError::invalid_manifest(
                format!("{base}/id"),
                "duplicate option id",
            ));
        }

        let label = require_string(obj, "label", &format!("{base}/label"))?;
        validate_label(&label, &format!("{base}/label"))?;

        let choices_val = obj.get("choices").ok_or_else(|| {
            AdapterError::invalid_manifest(format!("{base}/choices"), "missing required field")
        })?;
        let choices_arr = choices_val.as_array().ok_or_else(|| {
            AdapterError::invalid_manifest(format!("{base}/choices"), "must be an array")
        })?;
        if choices_arr.is_empty() || choices_arr.len() > MAX_CHOICES {
            return Err(AdapterError::invalid_manifest(
                format!("{base}/choices"),
                format!("choices count must be between 1 and {MAX_CHOICES}"),
            ));
        }
        let mut seen_choices = BTreeSet::new();
        let mut choices = Vec::with_capacity(choices_arr.len());
        for (cidx, cval) in choices_arr.iter().enumerate() {
            let cpath = format!("{base}/choices/{cidx}");
            let s = cval
                .as_str()
                .ok_or_else(|| AdapterError::invalid_manifest(&cpath, "choice must be a string"))?;
            if s.is_empty() || has_control_chars(s) {
                return Err(AdapterError::invalid_manifest(
                    &cpath,
                    "choice must be non-empty without control characters",
                ));
            }
            if s.starts_with('-') {
                return Err(AdapterError::invalid_manifest(
                    &cpath,
                    "choice value must not start with '-'",
                ));
            }
            if !seen_choices.insert(s.to_owned()) {
                return Err(AdapterError::invalid_manifest(
                    &cpath,
                    "duplicate choice value",
                ));
            }
            choices.push(s.to_owned());
        }
        out.push(OptionSpec { id, label, choices });
    }
    Ok(out)
}

fn parse_args(
    raw: Option<&Value>,
    option_ids: &BTreeSet<&str>,
) -> Result<Vec<ArgEntry>, AdapterError> {
    let val =
        raw.ok_or_else(|| AdapterError::invalid_manifest("/args", "missing required field"))?;
    let arr = val
        .as_array()
        .ok_or_else(|| AdapterError::invalid_manifest("/args", "must be an array"))?;
    if arr.len() > MAX_ARGS {
        return Err(AdapterError::invalid_manifest(
            "/args",
            format!("exceeds maximum of {MAX_ARGS} arguments"),
        ));
    }
    let allowed_binding: BTreeSet<&str> = ["option", "flag"].into_iter().collect();
    let mut bound = BTreeSet::new();
    let mut out = Vec::with_capacity(arr.len());

    for (idx, item) in arr.iter().enumerate() {
        let base = format!("/args/{idx}");
        if let Some(lit) = item.as_str() {
            if has_control_chars(lit) {
                return Err(AdapterError::invalid_manifest(
                    &base,
                    "literal argument must not contain control characters",
                ));
            }
            out.push(ArgEntry::Literal(lit.to_owned()));
        } else if let Some(obj) = item.as_object() {
            reject_unknown_fields(obj, &allowed_binding, &base)?;
            let option = require_string(obj, "option", &format!("{base}/option"))?;
            let flag = require_string(obj, "flag", &format!("{base}/flag"))?;
            validate_flag(&flag, &format!("{base}/flag"))?;
            if !option_ids.contains(option.as_str()) {
                return Err(AdapterError::invalid_manifest(
                    format!("{base}/option"),
                    "binding references an undeclared option",
                ));
            }
            if !bound.insert(option.clone()) {
                return Err(AdapterError::invalid_manifest(
                    format!("{base}/option"),
                    "option is bound more than once in args",
                ));
            }
            out.push(ArgEntry::OptionBinding { option, flag });
        } else {
            return Err(AdapterError::invalid_manifest(
                &base,
                "arg entry must be a string or {option, flag} object",
            ));
        }
    }

    for declared in option_ids {
        if !bound.contains(*declared) {
            return Err(AdapterError::invalid_manifest(
                "/args",
                format!("declared option '{declared}' is not bound in args"),
            ));
        }
    }
    Ok(out)
}

fn parse_output(val: &Value) -> Result<OutputSpec, AdapterError> {
    let obj = val
        .as_object()
        .ok_or_else(|| AdapterError::invalid_manifest("/output", "must be an object"))?;
    let format = require_string(obj, "format", "/output/format")?;
    match format.as_str() {
        "text" => {
            let allowed: BTreeSet<&str> = ["format"].into_iter().collect();
            reject_unknown_fields(obj, &allowed, "/output")?;
            Ok(OutputSpec::Text)
        }
        "jsonl" => {
            let allowed: BTreeSet<&str> = ["format", "event", "map", "text", "session"]
                .into_iter()
                .collect();
            reject_unknown_fields(obj, &allowed, "/output")?;

            let event = JsonPointer::parse(
                &require_string(obj, "event", "/output/event")?,
                "/output/event",
            )?;
            let text = JsonPointer::parse(
                &require_string(obj, "text", "/output/text")?,
                "/output/text",
            )?;
            let session = match obj.get("session") {
                None => None,
                Some(sval) => {
                    let s = sval.as_str().ok_or_else(|| {
                        AdapterError::invalid_manifest("/output/session", "must be a string")
                    })?;
                    Some(JsonPointer::parse(s, "/output/session")?)
                }
            };
            let map_val = obj.get("map").ok_or_else(|| {
                AdapterError::invalid_manifest("/output/map", "missing required field")
            })?;
            let map_obj = map_val.as_object().ok_or_else(|| {
                AdapterError::invalid_manifest("/output/map", "must be an object")
            })?;
            if map_obj.is_empty() {
                return Err(AdapterError::invalid_manifest(
                    "/output/map",
                    "event map must not be empty",
                ));
            }
            let mut map = BTreeMap::new();
            let mut has_result = false;
            for (k, v) in map_obj {
                let kpath = format!("/output/map/{k}");
                if k.is_empty() || has_control_chars(k) {
                    return Err(AdapterError::invalid_manifest(
                        &kpath,
                        "event map key must be non-empty without control characters",
                    ));
                }
                let kind_str = v.as_str().ok_or_else(|| {
                    AdapterError::invalid_manifest(&kpath, "event map value must be a string")
                })?;
                let kind = match kind_str {
                    "delta" => EventKind::Delta,
                    "result" => {
                        has_result = true;
                        EventKind::Result
                    }
                    "error" => EventKind::Error,
                    _ => {
                        return Err(AdapterError::invalid_manifest(
                            &kpath,
                            "event map value must be 'delta', 'result', or 'error'",
                        ));
                    }
                };
                map.insert(k.clone(), kind);
            }
            if !has_result {
                return Err(AdapterError::invalid_manifest(
                    "/output/map",
                    "event map must define at least one 'result' event",
                ));
            }
            Ok(OutputSpec::Jsonl {
                event,
                map,
                text,
                session,
            })
        }
        _ => Err(AdapterError::invalid_manifest(
            "/output/format",
            "output.format must be 'text' or 'jsonl'",
        )),
    }
}

fn parse_resume(
    raw: Option<&Value>,
    output: &OutputSpec,
) -> Result<Option<ResumeSpec>, AdapterError> {
    let Some(val) = raw else {
        return Ok(None);
    };
    let obj = val
        .as_object()
        .ok_or_else(|| AdapterError::invalid_manifest("/resume", "must be an object"))?;
    let allowed: BTreeSet<&str> = ["flag"].into_iter().collect();
    reject_unknown_fields(obj, &allowed, "/resume")?;
    let flag = require_string(obj, "flag", "/resume/flag")?;
    validate_flag(&flag, "/resume/flag")?;
    let has_session_ptr = matches!(
        output,
        OutputSpec::Jsonl {
            session: Some(_),
            ..
        }
    );
    if !has_session_ptr {
        return Err(AdapterError::invalid_manifest(
            "/resume",
            "resume requires output.format='jsonl' with output.session pointer",
        ));
    }
    Ok(Some(ResumeSpec { flag }))
}

fn reject_unknown_fields(
    obj: &Map<String, Value>,
    allowed: &BTreeSet<&str>,
    path: &str,
) -> Result<(), AdapterError> {
    for key in obj.keys() {
        if !allowed.contains(key.as_str()) {
            let field = if path == "$" {
                format!("/{key}")
            } else {
                format!("{path}/{key}")
            };
            return Err(AdapterError::invalid_manifest(
                field,
                "unknown field in manifest",
            ));
        }
    }
    Ok(())
}

fn require_string(
    obj: &Map<String, Value>,
    key: &str,
    field: &str,
) -> Result<String, AdapterError> {
    let val = obj
        .get(key)
        .ok_or_else(|| AdapterError::invalid_manifest(field, "missing required field"))?;
    let s = val
        .as_str()
        .ok_or_else(|| AdapterError::invalid_manifest(field, "must be a string"))?;
    if s.is_empty() {
        return Err(AdapterError::invalid_manifest(field, "must not be empty"));
    }
    Ok(s.to_owned())
}

pub fn validate_identifier(id: &str, field: &str) -> Result<(), AdapterError> {
    if id.is_empty() || id.len() > MAX_ID_BYTES {
        return Err(AdapterError::invalid_manifest(
            field,
            format!("identifier must be 1..={MAX_ID_BYTES} ASCII bytes"),
        ));
    }
    let mut bytes = id.bytes();
    if !matches!(bytes.next(), Some(b) if b.is_ascii_lowercase()) {
        return Err(AdapterError::invalid_manifest(
            field,
            "identifier must start with a lowercase ASCII letter",
        ));
    }
    if !bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-') {
        return Err(AdapterError::invalid_manifest(
            field,
            "identifier must match [a-z][a-z0-9_-]{0,63}",
        ));
    }
    Ok(())
}

fn validate_label(label: &str, field: &str) -> Result<(), AdapterError> {
    if label.trim().is_empty() || label.len() > MAX_LABEL_BYTES {
        return Err(AdapterError::invalid_manifest(
            field,
            format!("label must be 1..={MAX_LABEL_BYTES} UTF-8 bytes"),
        ));
    }
    if has_control_chars(label) {
        return Err(AdapterError::invalid_manifest(
            field,
            "label must not contain control characters",
        ));
    }
    Ok(())
}

pub fn validate_flag(flag: &str, field: &str) -> Result<(), AdapterError> {
    let rest = if let Some(r) = flag.strip_prefix("--") {
        r
    } else if let Some(r) = flag.strip_prefix('-') {
        r
    } else {
        return Err(AdapterError::invalid_manifest(
            field,
            "flag must start with '-' or '--'",
        ));
    };
    let mut bytes = rest.bytes();
    if !matches!(bytes.next(), Some(b) if b.is_ascii_alphabetic()) {
        return Err(AdapterError::invalid_manifest(
            field,
            "flag must have an ASCII letter immediately after leading dash(es)",
        ));
    }
    if rest.len() > MAX_ID_BYTES
        || !bytes.all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(AdapterError::invalid_manifest(
            field,
            "flag contains invalid characters",
        ));
    }
    Ok(())
}

fn validate_program(program: &str, driver: DriverKind, field: &str) -> Result<(), AdapterError> {
    if program.trim().is_empty() || program.len() > MAX_PROGRAM_BYTES {
        return Err(AdapterError::invalid_manifest(
            field,
            format!("program must be 1..={MAX_PROGRAM_BYTES} bytes"),
        ));
    }
    if has_control_chars(program) {
        return Err(AdapterError::invalid_manifest(
            field,
            "program must not contain control characters",
        ));
    }
    if program == "." || program == ".." {
        return Err(AdapterError::invalid_manifest(
            field,
            "program must not be '.' or '..'",
        ));
    }
    if driver == DriverKind::Process && is_shell_script_extension(program) {
        return Err(AdapterError::invalid_manifest(
            field,
            "shell wrapper scripts (.bat/.cmd) are not allowed for driver 'process'",
        ));
    }
    let has_sep = program.contains('/') || program.contains('\\');
    let has_win_drive = program.len() >= 2
        && program.as_bytes()[0].is_ascii_alphabetic()
        && program.as_bytes()[1] == b':';
    if !has_sep && !has_win_drive {
        return Ok(());
    }
    let path = Path::new(program);
    let is_abs = path.is_absolute()
        || (has_win_drive
            && program.len() >= 3
            && (program.as_bytes()[2] == b'\\' || program.as_bytes()[2] == b'/'));
    if !is_abs {
        return Err(AdapterError::invalid_manifest(
            field,
            "relative paths with separators are forbidden; use a program name or absolute path",
        ));
    }
    if path.components().any(|c| matches!(c, Component::ParentDir)) {
        return Err(AdapterError::invalid_manifest(
            field,
            "parent directory traversal ('..') is forbidden in program path",
        ));
    }
    Ok(())
}

pub fn is_shell_script_extension(path: &str) -> bool {
    let lower = path.to_ascii_lowercase();
    lower.ends_with(".bat") || lower.ends_with(".cmd")
}

pub fn has_control_chars(s: &str) -> bool {
    s.chars().any(char::is_control)
}
