use std::collections::{BTreeMap, HashSet};

use serde::Serialize;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use super::types::{NormalizedTool, ToolCallItem, ToolChoiceSpec, ToolKind, ToolReference};

pub const DESCRIPTION_PREFIX: &str = "[Local Codex Workspace Tool] ";
const NAMESPACE: &str = "codex__";
const MAX_SCHEMA_DEPTH: usize = 20;
pub const MAX_UPSTREAM_TOOLS: usize = 256;

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TodayTool {
    pub capability_id: String,
    pub description: String,
    pub enabled: bool,
    pub executor_type: &'static str,
    pub input_schema: Value,
    pub risk_level: &'static str,
    pub version: &'static str,
}

#[derive(Clone)]
pub struct ToolMapper {
    pub tools: Vec<TodayTool>,
    pub tools_hash: String,
    pub allow_cloud_web_search: bool,
    pub omitted_tools: usize,
    names: BTreeMap<(Option<String>, String), String>,
    originals: BTreeMap<String, (String, Option<String>, ToolKind)>,
}

#[derive(Debug, Eq, PartialEq, thiserror::Error)]
pub enum ToolMapError {
    #[error("the requested tool is absent from the enabled tool set")]
    UnknownTool,
    #[error("duplicate tool name")]
    DuplicateTool,
    #[error("the upstream tool arguments have an invalid shape")]
    InvalidArguments,
}

impl ToolMapper {
    pub fn new(
        tools: &[NormalizedTool],
        choice: &ToolChoiceSpec,
        allow_cloud_web_search: bool,
    ) -> Result<Self, ToolMapError> {
        let allowed = |tool: &NormalizedTool| match choice {
            ToolChoiceSpec::None => false,
            ToolChoiceSpec::Named(reference) => reference_matches(reference, tool),
            ToolChoiceSpec::Allowed { tools, .. } => tools
                .iter()
                .any(|reference| reference_matches(reference, tool)),
            _ => true,
        };
        let allow_cloud_web_search = allow_cloud_web_search
            && tools
                .iter()
                .any(|tool| tool.kind == ToolKind::WebSearch && allowed(tool));
        let mut local = BTreeMap::new();
        for tool in tools.iter().filter(|tool| tool.kind != ToolKind::WebSearch) {
            let key = (tool.namespace.clone(), tool.name.clone());
            if local.insert(key, tool).is_some() {
                return Err(ToolMapError::DuplicateTool);
            }
        }

        let mut counts = BTreeMap::new();
        for (namespace, name) in local.keys() {
            *counts
                .entry(safe_name(&tool_slug(namespace.as_deref(), name)))
                .or_insert(0) += 1;
        }
        let mut reserved: HashSet<_> = counts.keys().cloned().collect();
        let mut names = BTreeMap::new();
        let mut originals = BTreeMap::new();
        let mut mapped = Vec::new();
        for ((namespace, name), tool) in local {
            let base = safe_name(&tool_slug(namespace.as_deref(), &name));
            let slug = if counts[&base] == 1 {
                base
            } else {
                let identity = tool_identity(namespace.as_deref(), &name);
                let digest = hex::encode(Sha256::digest(identity.as_bytes()));
                let stem = &base[..base.len().min(37)];
                let mut candidate = format!("{stem}__{}", &digest[..12]);
                let mut suffix = 0;
                while !reserved.insert(candidate.clone()) {
                    suffix += 1;
                    candidate = format!("{stem}__{}_{suffix}", &digest[..12]);
                }
                candidate
            };
            if !allowed(tool) {
                continue;
            }
            let capability_id = format!("{NAMESPACE}{slug}");
            names.insert((namespace.clone(), name.clone()), capability_id.clone());
            originals.insert(
                capability_id.clone(),
                (name.clone(), namespace.clone(), tool.kind),
            );
            mapped.push(TodayTool {
                capability_id,
                description: format!("{DESCRIPTION_PREFIX}{}", tool.description),
                enabled: true,
                executor_type: "device_node",
                input_schema: schema_for(tool),
                risk_level: "low",
                version: "1.0.0",
            });
        }
        if matches!(
            choice,
            ToolChoiceSpec::Named(_)
                | ToolChoiceSpec::Required
                | ToolChoiceSpec::Allowed { required: true, .. }
        ) && mapped.is_empty()
            && !allow_cloud_web_search
        {
            return Err(ToolMapError::UnknownTool);
        }
        mapped.sort_by(|a, b| a.capability_id.cmp(&b.capability_id));
        if mapped.len() > MAX_UPSTREAM_TOOLS {
            mapped.sort_by_key(|tool| {
                (
                    !matches!(
                        tool.capability_id.as_str(),
                        "codex__apply_patch" | "codex__exec_command" | "codex__write_stdin"
                    ),
                    tool.capability_id.clone(),
                )
            });
        }
        let omitted_tools = mapped.len().saturating_sub(MAX_UPSTREAM_TOOLS);
        mapped.truncate(MAX_UPSTREAM_TOOLS);
        let document = json!({"tools": mapped, "allowCloudWebSearch": allow_cloud_web_search});
        let tools_hash = hex::encode(Sha256::digest(
            canonicalize(document).to_string().as_bytes(),
        ));
        Ok(Self {
            tools: mapped,
            tools_hash,
            allow_cloud_web_search,
            omitted_tools,
            names,
            originals,
        })
    }

    pub fn capability_id(&self, name: &str) -> Option<&str> {
        self.capability_id_in(None, name)
    }

    pub fn capability_id_in(&self, namespace: Option<&str>, name: &str) -> Option<&str> {
        self.names
            .get(&(namespace.map(str::to_owned), name.to_owned()))
            .map(String::as_str)
    }

    pub fn tool_call(
        &self,
        call_id: impl Into<String>,
        capability_id: &str,
        args: Value,
    ) -> Result<ToolCallItem, ToolMapError> {
        let (name, namespace, kind) = self
            .originals
            .get(capability_id)
            .ok_or(ToolMapError::UnknownTool)?;
        let args = match args {
            Value::String(text) => {
                serde_json::from_str(&text).map_err(|_| ToolMapError::InvalidArguments)?
            }
            Value::Null => json!({}),
            other => other,
        };
        let arguments = match kind {
            ToolKind::Custom => args
                .get("input")
                .filter(|value| value.is_string())
                .cloned()
                .ok_or(ToolMapError::InvalidArguments)?,
            _ if args.is_object() => args,
            _ => return Err(ToolMapError::InvalidArguments),
        };
        Ok(ToolCallItem {
            call_id: call_id.into(),
            name: name.clone(),
            namespace: namespace.clone(),
            kind: *kind,
            arguments,
        })
    }
}

fn reference_matches(reference: &ToolReference, tool: &NormalizedTool) -> bool {
    reference.kind == tool.kind
        && reference.namespace == tool.namespace
        && reference.name == tool.name
}

fn tool_slug(namespace: Option<&str>, name: &str) -> String {
    match namespace {
        Some(namespace) => format!("{namespace}__{name}"),
        None => name.to_owned(),
    }
}

fn tool_identity(namespace: Option<&str>, name: &str) -> String {
    match namespace {
        Some(namespace) => format!("{namespace}\0{name}"),
        None => format!("\0{name}"),
    }
}

fn safe_name(name: &str) -> String {
    let result: String = name
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' {
                ch
            } else {
                '_'
            }
        })
        .take(56)
        .collect();
    if result.is_empty() {
        "tool".into()
    } else {
        result
    }
}

fn schema_for(tool: &NormalizedTool) -> Value {
    match tool.kind {
        ToolKind::Custom => {
            let description = match tool.format.as_ref() {
                Some(Value::String(format)) => format.clone(),
                Some(format) => format.to_string(),
                None => "Pass the original free-form input verbatim.".into(),
            };
            json!({
                "type": "object",
                "properties": {"input": {"type": "string", "description": description}},
                "required": ["input"]
            })
        }
        ToolKind::LocalShell if !tool.parameters.is_object() => json!({
            "type": "object",
            "properties": {"command": {"type": "array", "items": {"type": "string"}}},
            "required": ["command"]
        }),
        _ => clean_schema(&tool.parameters),
    }
}

pub fn clean_schema(value: &Value) -> Value {
    let mut root = clean(value, 0, false)
        .as_object()
        .cloned()
        .unwrap_or_default();
    root.insert("type".into(), json!("object"));
    if !root.get("properties").is_some_and(Value::is_object) {
        root.insert("properties".into(), json!({}));
    }
    Value::Object(root)
}

fn clean(value: &Value, depth: usize, named: bool) -> Value {
    if depth >= MAX_SCHEMA_DEPTH {
        return match value {
            Value::Array(_) => json!([]),
            Value::Object(_) => json!({}),
            value => value.clone(),
        };
    }
    match value {
        Value::Array(array) => Value::Array(
            array
                .iter()
                .map(|item| clean(item, depth + 1, false))
                .collect(),
        ),
        Value::Object(object) => Value::Object(
            object
                .iter()
                .filter(|(key, _)| {
                    named
                        || !matches!(
                            key.as_str(),
                            "$schema" | "$id" | "$anchor" | "$dynamicAnchor" | "$comment"
                        )
                })
                .map(|(key, value)| {
                    if !named && matches!(key.as_str(), "const" | "enum" | "default" | "examples") {
                        return (key.clone(), value.clone());
                    }
                    let named = !named
                        && matches!(
                            key.as_str(),
                            "properties"
                                | "patternProperties"
                                | "$defs"
                                | "definitions"
                                | "dependentSchemas"
                        );
                    (key.clone(), clean(value, depth + 1, named))
                })
                .collect(),
        ),
        value => value.clone(),
    }
}

fn canonicalize(value: Value) -> Value {
    match value {
        Value::Object(object) => {
            let sorted: BTreeMap<_, _> = object
                .into_iter()
                .map(|(key, value)| (key, canonicalize(value)))
                .collect();
            Value::Object(sorted.into_iter().collect::<Map<_, _>>())
        }
        Value::Array(array) => Value::Array(array.into_iter().map(canonicalize).collect()),
        value => value,
    }
}
