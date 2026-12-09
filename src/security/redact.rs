use std::{
    collections::VecDeque,
    io::{self, Write},
    sync::{LazyLock, Mutex},
};

use regex::{Captures, Regex};
use serde_json::Value;

const MASK: &str = "[REDACTED]";
const RECENT_LOG_LIMIT: usize = 200;
const KEYS: &str = r"authorization|proxy[-_]?authorization|set[-_]?cookie|cookie|(?:__secure-)?better-auth(?:\.|%2e)session_token|session[-_]?token|access[-_]?token|refresh[-_]?token|id[-_]?token|token|jwt|(?:ws[-_]?)?ticket|phone(?:[-_]?number)?|(?:x[-_])?api[-_]?key|encrypted[-_]?key";

static RECENT_REDACTED_LOGS: LazyLock<Mutex<VecDeque<String>>> =
    LazyLock::new(|| Mutex::new(VecDeque::with_capacity(RECENT_LOG_LIMIT)));

static PHONE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\+?(?:[0-9][ .()-]{0,4}){8,14}[0-9]").expect("valid phone pattern")
});

static HEADERS: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?im)^([ \t]*(?:(?:proxy-)?authorization|(?:set-)?cookie)[ \t]*:[ \t]*)[^\r\n]*(?:\r?\n[ \t]+[^\r\n]*)*")
        .expect("valid secret header pattern")
});
static INLINE_HEADERS: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"(?i)(\b(?:(?:proxy-)?authorization|(?:set-)?cookie)[ \t]*[:=][ \t]*)(?:"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|[^\r\n]+)"#,
    )
    .expect("valid inline secret header pattern")
});
static FIELDS: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(&format!(
        r#"(?i)(\b(?:{KEYS})(?:\\?["'])?\s*(?:=|:|%3d|%3a)\s*)(?:\[REDACTED\]|\\".*?\\"|"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|(?:bearer|basic)\s+[^\s,;&}}\]"'<>]+|[^\s,;&}}\]"'<>]+)"#
    ))
    .expect("valid secret field pattern")
});
static BEARER: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?i)\bbearer(?:\s+|%20|\+)[^\s,;&}\]"'<>]+"#).expect("valid bearer pattern")
});
static JWT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+").expect("valid JWT pattern")
});
static KEY: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(&format!(r"(?i)^(?:{KEYS})$")).expect("valid field key pattern"));

pub fn redact_text(text: &str) -> String {
    if text.trim_start().starts_with(['{', '['])
        && let Ok(value) = serde_json::from_str::<Value>(text)
    {
        return redact_json(&value).to_string();
    }
    redact_fragment(text)
}

/// Returns a snapshot of the most recent redacted log lines held in memory.
pub fn recent_redacted_log_snapshot() -> Vec<String> {
    RECENT_REDACTED_LOGS
        .lock()
        .map(|logs| logs.iter().cloned().collect())
        .unwrap_or_default()
}

fn retain_redacted_log_lines(redacted_text: &str) {
    if let Ok(mut logs) = RECENT_REDACTED_LOGS.lock() {
        for line in redacted_text.lines().filter(|line| !line.is_empty()) {
            logs.push_back(line.to_owned());
            if logs.len() > RECENT_LOG_LIMIT {
                logs.pop_front();
            }
        }
    }
}

pub(crate) fn redact_status_text<'a>(
    text: &str,
    secrets: impl IntoIterator<Item = &'a str>,
) -> String {
    for secret in secrets.into_iter().filter(|secret| !secret.is_empty()) {
        if text.contains(secret) {
            return MASK.into();
        }
        let encoded = percent_encode(secret);
        if !encoded.is_empty() {
            let lower_text = text.to_ascii_lowercase();
            let lower_encoded = encoded.to_ascii_lowercase();
            if lower_text.contains(&lower_encoded)
                || lower_text.contains(&lower_encoded.replace("%20", "+"))
            {
                return MASK.into();
            }
        }
    }
    PHONE.replace_all(&redact_text(text), MASK).into_owned()
}

fn percent_encode(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            encoded.push(byte as char);
        } else {
            encoded.push('%');
            encoded.push_str(&format!("{byte:02X}"));
        }
    }
    encoded
}

fn redact_fragment(text: &str) -> String {
    let text = HEADERS.replace_all(text, |captures: &Captures<'_>| {
        format!("{}{MASK}", &captures[1])
    });
    let text = INLINE_HEADERS.replace_all(&text, |captures: &Captures<'_>| {
        format!("{}{MASK}", &captures[1])
    });
    let text = FIELDS.replace_all(&text, |captures: &Captures<'_>| {
        format!("{}{MASK}", &captures[1])
    });
    let text = BEARER.replace_all(&text, MASK);
    let text = JWT.replace_all(&text, MASK);
    PHONE.replace_all(&text, MASK).into_owned()
}

pub fn redact_json(value: &Value) -> Value {
    match value {
        Value::Object(object) => Value::Object(
            object
                .iter()
                .map(|(field, value)| {
                    let value = if KEY.is_match(field) {
                        Value::String(MASK.into())
                    } else {
                        redact_json(value)
                    };
                    (redact_fragment(field), value)
                })
                .collect(),
        ),
        Value::Array(array) => Value::Array(array.iter().map(redact_json).collect()),
        Value::String(text) => Value::String(redact_text(text)),
        value => value.clone(),
    }
}

pub fn init_logging(level: &str) {
    let parsed_level = level.parse::<tracing_subscriber::filter::LevelFilter>();
    let invalid_level = parsed_level.is_err();
    let level = parsed_level.unwrap_or(tracing_subscriber::filter::LevelFilter::INFO);
    let filter = tracing_subscriber::EnvFilter::new(format!(
        "off,today_codex_gateway={level},today_gw={level}"
    ));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_ansi(false)
        .with_writer(RedactingStderr::default)
        .try_init();
    if invalid_level {
        tracing::warn!("invalid LOG_LEVEL; using INFO");
    }
}

#[derive(Default)]
struct RedactingStderr(Vec<u8>);

impl Write for RedactingStderr {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        let bytes = std::mem::take(&mut self.0);
        if !bytes.is_empty() {
            let redacted = redact_text(&String::from_utf8_lossy(&bytes));
            retain_redacted_log_lines(&redacted);
            io::stderr().lock().write_all(redacted.as_bytes())?;
        }
        Ok(())
    }
}

impl Drop for RedactingStderr {
    fn drop(&mut self) {
        let _ = self.flush();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn free_text_and_json_strings_redact_unlabelled_phone_numbers() {
        assert_eq!(
            redact_text("contact +86 13800138000 now"),
            "contact [REDACTED] now"
        );
        let redacted = redact_json(&serde_json::json!({"message": "call 13800138000"}));
        assert!(!redacted.to_string().contains("13800138000"));
    }
    use serde_json::json;

    #[test]
    fn redacts_nested_fields_and_embedded_secrets() {
        let value = json!({
            "authorization": "Bearer auth-one",
            "headers": [{"Cookie": "foo=cookie-one; bar=cookie-two"}],
            "phoneNumber": 1234567,
            "body": "JWT=jwt-one ticket=ticket-one sessionToken=\"session one\" x-api-key=api-one",
            "url": "/ws?ticket=ticket-two&ok=true",
            "jwt": {"wrapped": "jwt-two"},
            "safe": "retained"
        });
        let value = redact_json(&value);
        let text = value.to_string();
        for secret in [
            "auth-one",
            "cookie-one",
            "cookie-two",
            "1234567",
            "jwt-one",
            "ticket-one",
            "session one",
            "api-one",
            "ticket-two",
            "jwt-two",
        ] {
            assert!(!text.contains(secret));
        }
        assert_eq!(value["safe"], "retained");
    }

    #[test]
    fn redacts_headers_and_json_diagnostics() {
        let text = redact_text(
            "Authorization: Basic secret-a==\r\nCookie: arbitrary=secret-b; another=secret-c\r\n\
             {\"better-auth.session_token\":\"secret-d\",\"apiKey\":\"secret-e\",\"safe\":3}\n\
             failure: Bearer secret-f\n\
             rejected Authorization: Digest username=\"secret-g\", response=\"secret-h\"",
        );
        assert!(!text.contains("secret"));
        assert!(text.contains("\"safe\":3"));
        assert_eq!(redact_text(&text), text);
    }

    #[test]
    fn redacts_nested_values_in_serialized_json() {
        let text = redact_text(r#"{"ticket":{"parts":["wrapped-credential"]},"safe":true}"#);
        assert_eq!(
            serde_json::from_str::<Value>(&text).unwrap(),
            json!({"ticket": MASK, "safe": true})
        );
    }

    #[test]
    fn redacts_unlabeled_and_percent_encoded_known_credentials() {
        let secret = "short%cookie";
        assert_eq!(
            redact_status_text("credential rejected: short%cookie", [secret]),
            MASK
        );
        assert_eq!(
            redact_status_text("credential rejected: short%25cookie", [secret]),
            MASK
        );
        assert_eq!(
            redact_status_text("credential rejected: short%2fcookie", ["short/cookie"]),
            MASK
        );
    }
}
