use std::sync::LazyLock;

use regex::Regex;
use serde_json::{Map, Value};

static INVOCATION: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
    r#"(?s)<(?:[｜|]DSML[｜|])?(?:invoke|tool_call)\s+(?:name|capabilityId)\s*=\s*["']([a-zA-Z0-9_-]+)["']\s*>(.*?)</(?:[｜|]DSML[｜|])?(?:invoke|tool_call)\s*>"#,
).expect("valid fallback invocation pattern")
});
static PARAMETER: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
    r#"(?s)<(?:[｜|]DSML[｜|])?parameter\s+name\s*=\s*["']([a-zA-Z0-9_-]+)["'](?:\s+string\s*=\s*["'](true|false)["'])?\s*>(.*?)</(?:[｜|]DSML[｜|])?parameter\s*>"#,
).expect("valid fallback parameter pattern")
});

pub struct FallbackInvocation {
    pub capability_id: String,
    pub args: Value,
}

pub fn parse_fallback_calls(text: &str, enabled: bool) -> Vec<FallbackInvocation> {
    if !enabled {
        return Vec::new();
    }
    INVOCATION
        .captures_iter(text)
        .filter_map(|call| {
            let body = &call[2];
            let args = match serde_json::from_str(body) {
                Ok(Value::Object(args)) => args,
                _ => {
                    let mut args = Map::new();
                    for param in PARAMETER.captures_iter(body) {
                        let content = param[3]
                            .replace("&lt;", "<")
                            .replace("&gt;", ">")
                            .replace("&quot;", "\"")
                            .replace("&apos;", "'")
                            .replace("&amp;", "&");
                        let value = match param.get(2).map(|value| value.as_str()) {
                            Some("false") => match serde_json::from_str(&content) {
                                Ok(value) => value,
                                Err(_) => {
                                    tracing::warn!(
                                        "discarding fallback tool call with invalid JSON parameter"
                                    );
                                    return None;
                                }
                            },
                            _ => Value::String(content),
                        };
                        if args.insert(param[1].to_owned(), value).is_some() {
                            tracing::warn!(
                                "discarding fallback tool call with duplicate parameter"
                            );
                            return None;
                        }
                    }
                    if args.is_empty() && !body.trim().is_empty() {
                        tracing::warn!("discarding fallback tool call with invalid parameters");
                        return None;
                    }
                    args
                }
            };
            Some(FallbackInvocation {
                capability_id: call[1].into(),
                args: Value::Object(args),
            })
        })
        .collect()
}

pub fn has_interruption_marker(text: &str) -> bool {
    let tail = text.trim_end().to_ascii_lowercase();
    [
        "[continue]",
        "[interrupted]",
        "[tool call pending]",
        "【未完待续】",
    ]
    .iter()
    .any(|marker| tail.ends_with(marker))
}
