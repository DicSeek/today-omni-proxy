use super::request_control::RequestControl;
use std::{path::Path, sync::Arc};

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{DateTime, Utc};
use reqwest::{Client, header};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::config::GatewayConfig;

use super::{
    constants,
    http_client::{
        HttpErrorKind, TodayHttpError, build_client, response_json_with_secrets, send_with_secrets,
        string_from,
    },
};

const COOKIE: &str = "better-auth.session_token";
const SECURE_COOKIE: &str = "__Secure-better-auth.session_token";

#[derive(Clone, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct SessionCookie {
    name: String,
    token: String,
    #[serde(default)]
    infer_cookie_name: bool,
}

impl SessionCookie {
    pub fn token(&self) -> &str {
        &self.token
    }

    pub fn header_value(&self) -> String {
        format!("{}={}", self.name, self.token)
    }
}

#[derive(Clone)]
pub struct JwtCredential {
    pub token: String,
    pub expires_at: DateTime<Utc>,
}

pub struct VerifiedCredentials {
    pub session_cookie: SessionCookie,
    pub token: Option<String>,
}

#[derive(Clone)]
pub struct TodayAuth {
    control: Arc<RequestControl>,
    config: GatewayConfig,
    client: Client,
    base: String,
    use_secure_cookies: bool,
}

impl TodayAuth {
    pub fn new(config: &GatewayConfig) -> Result<Self, TodayHttpError> {
        Ok(Self {
            client: build_client(config)?,
            control: RequestControl::shared(config),
            config: config.clone(),
            base: config.auth_base_url.trim_end_matches('/').into(),
            use_secure_cookies: reqwest::Url::parse(&config.auth_base_url)
                .is_ok_and(|url| url.scheme() == "https"),
        })
    }

    pub fn for_account(&self, account: &str) -> Result<Self, TodayHttpError> {
        let mut auth = self.clone();
        auth.client = self.control.client_for_account(&self.config, account)?;
        Ok(auth)
    }

    fn request(&self, path: &str) -> Result<reqwest::RequestBuilder, TodayHttpError> {
        let headers = constants::request_headers(&self.config, None, None).map_err(|_| {
            TodayHttpError::new(
                HttpErrorKind::Configuration,
                "invalid Today authentication headers",
            )
        })?;
        Ok(self
            .client
            .post(format!("{}{path}", self.base))
            .headers(headers))
    }

    pub async fn send_phone_otp(&self, phone_number: &str) -> Result<(), TodayHttpError> {
        let operation = "send phone verification code";
        let normalized = normalize_phone_number(phone_number);
        self.control.reserve_otp(&normalized)?;
        let response = send_with_secrets(
            self.request(constants::SEND_OTP)?
                .json(&json!({"phoneNumber": normalized})),
            operation,
            &self.control,
            &[normalized.as_str()],
        )
        .await?;
        if !response.status().is_success() {
            return Err(TodayHttpError::from_response_with_detail_and_secrets(
                operation,
                response,
                &[normalized.as_str()],
            )
            .await);
        }
        Ok(())
    }

    pub async fn verify_phone_otp(
        &self,
        phone_number: &str,
        code: &str,
    ) -> Result<VerifiedCredentials, TodayHttpError> {
        let operation = "verify phone code";
        let normalized = normalize_phone_number(phone_number);
        let response = send_with_secrets(
            self.request(constants::VERIFY_OTP)?
                .json(&json!({"phoneNumber": normalized, "code": code.trim()})),
            operation,
            &self.control,
            &[normalized.as_str(), code.trim()],
        )
        .await?;
        if !(response.status().is_success() || response.status().is_redirection()) {
            return Err(TodayHttpError::from_response_with_detail_and_secrets(
                operation,
                response,
                &[normalized.as_str(), code.trim()],
            )
            .await);
        }
        let mut secure_cookie = None;
        let mut cookie = None;
        let mut token = None;
        for header in response.headers().get_all(header::SET_COOKIE) {
            let Some((name, value)) = header
                .to_str()
                .ok()
                .and_then(|value| value.split(';').next())
                .and_then(|value| value.split_once('='))
            else {
                continue;
            };
            match name.trim() {
                SECURE_COOKIE => secure_cookie = make_cookie(SECURE_COOKIE, value).ok(),
                COOKIE => cookie = make_cookie(COOKIE, value).ok(),
                "token" if !value.trim().is_empty() => token = Some(value.trim().into()),
                _ => {}
            }
        }
        let body = response.json::<Value>().await.unwrap_or(Value::Null);
        let data = body.get("data").unwrap_or(&body);
        Ok(VerifiedCredentials {
            session_cookie: secure_cookie
                .or(cookie)
                .or_else(|| {
                    string_from(data, &["sessionToken", "session_token"])
                        .and_then(|value| parse_session_cookie_input(&value).ok())
                })
                .ok_or_else(|| TodayHttpError::invalid(operation))?,
            token: token.or_else(|| string_from(data, &["token", "jwt"])),
        })
    }

    pub async fn exchange_jwt(
        &self,
        session: &SessionCookie,
    ) -> Result<JwtCredential, TodayHttpError> {
        let operation = "exchange session for JWT";
        let name = if session.infer_cookie_name && self.use_secure_cookies {
            SECURE_COOKIE
        } else {
            &session.name
        };
        let mut cookie = header::HeaderValue::from_str(&format!("{name}={}", session.token))
            .map_err(|_| TodayHttpError::invalid(operation))?;
        cookie.set_sensitive(true);
        let response = send_with_secrets(
            self.request(constants::TOKEN)?
                .header(header::COOKIE, cookie)
                .json(&json!({"audience": constants::TOKEN_AUDIENCE, "expiresIn": 3600})),
            operation,
            &self.control,
            &[session.token.as_str()],
        )
        .await?;
        if !response.status().is_success() {
            return Err(TodayHttpError::from_response_with_detail_and_secrets(
                operation,
                response,
                &[session.token.as_str()],
            )
            .await);
        }
        let value =
            response_json_with_secrets(response, operation, &[session.token.as_str()]).await?;
        let data = value.get("data").unwrap_or(&value);
        let token = string_from(data, &["token", "jwt", "accessToken"])
            .filter(|token| !token.is_empty())
            .ok_or_else(|| TodayHttpError::invalid(operation))?;
        let expires_at = ["expiresAt", "expires_at", "exp"]
            .iter()
            .find_map(|field| parse_expiry(&data[*field]))
            .or_else(|| jwt_expiry(&token))
            .or_else(|| {
                numeric(&data["expiresIn"])
                    .filter(|seconds| *seconds > 0)
                    .and_then(chrono::TimeDelta::try_seconds)
                    .and_then(|duration| Utc::now().checked_add_signed(duration))
            })
            .ok_or_else(|| TodayHttpError::invalid(operation))?;
        if expires_at <= Utc::now() {
            return Err(TodayHttpError::invalid(operation));
        }
        Ok(JwtCredential { token, expires_at })
    }
}

pub fn normalize_phone_number(input: &str) -> String {
    let cleaned: String = input
        .chars()
        .filter(|c| !c.is_whitespace() && *c != '-')
        .collect();
    if cleaned.len() == 11
        && cleaned.starts_with('1')
        && cleaned.bytes().all(|b| b.is_ascii_digit())
    {
        return format!("+86{cleaned}");
    }
    if cleaned.len() == 13
        && cleaned.starts_with("861")
        && cleaned.bytes().all(|b| b.is_ascii_digit())
    {
        return format!("+{cleaned}");
    }
    cleaned
}

pub fn parse_session_cookie_input(input: &str) -> Result<SessionCookie, TodayHttpError> {
    let input = input.trim();
    let input = input
        .split_once(':')
        .filter(|(prefix, _)| prefix.eq_ignore_ascii_case("cookie"))
        .map_or(input, |(_, rest)| rest.trim());
    let mut plain = None;
    for part in input.split(';') {
        if let Some((name, token)) = part.trim().split_once('=') {
            match name.trim() {
                SECURE_COOKIE => return make_cookie(SECURE_COOKIE, token),
                COOKIE => plain = Some(token),
                _ => {}
            }
        }
    }
    if let Some(token) = plain {
        return make_cookie(COOKIE, token);
    }
    let without_padding = input.trim_end_matches('=');
    if input.contains(';') || without_padding.contains('=') {
        return Err(TodayHttpError::invalid("session cookie"));
    }
    let mut session = make_cookie(COOKIE, input)?;
    session.infer_cookie_name = true;
    Ok(session)
}

fn make_cookie(name: &str, token: &str) -> Result<SessionCookie, TodayHttpError> {
    let token = token.trim();
    let token = token
        .strip_prefix('"')
        .and_then(|value| value.strip_suffix('"'))
        .unwrap_or(token);
    if token.is_empty()
        || !token.bytes().all(
            |byte| matches!(byte, 0x21 | 0x23..=0x2b | 0x2d..=0x3a | 0x3c..=0x5b | 0x5d..=0x7e),
        )
    {
        return Err(TodayHttpError::invalid("session cookie"));
    }
    Ok(SessionCookie {
        name: name.into(),
        token: token.into(),
        infer_cookie_name: false,
    })
}

fn numeric(value: &Value) -> Option<i64> {
    value.as_i64().or_else(|| value.as_str()?.parse().ok())
}

pub(super) fn parse_expiry(value: &Value) -> Option<DateTime<Utc>> {
    if let Some(unix) = numeric(value) {
        return if unix > 100_000_000_000 {
            DateTime::from_timestamp_millis(unix)
        } else {
            DateTime::from_timestamp(unix, 0)
        };
    }
    DateTime::parse_from_rfc3339(value.as_str()?)
        .ok()
        .map(|time| time.with_timezone(&Utc))
}

pub fn jwt_expiry(jwt: &str) -> Option<DateTime<Utc>> {
    let payload = jwt.split('.').nth(1)?;
    let bytes = URL_SAFE_NO_PAD.decode(payload.trim_end_matches('=')).ok()?;
    let value: Value = serde_json::from_slice(&bytes).ok()?;
    parse_expiry(&value["exp"])
}

pub fn jwt_subject(jwt: &str) -> Option<String> {
    let payload = jwt.split('.').nth(1)?;
    let bytes = URL_SAFE_NO_PAD.decode(payload.trim_end_matches('=')).ok()?;
    let value: Value = serde_json::from_slice(&bytes).ok()?;
    ["sub", "userId", "uid", "user_id"].iter().find_map(|key| {
        value
            .get(*key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    })
}

pub fn import_desktop_credentials() -> Result<VerifiedCredentials, TodayHttpError> {
    #[cfg(windows)]
    {
        let root = std::env::var_os("APPDATA").ok_or_else(|| {
            TodayHttpError::new(
                HttpErrorKind::Configuration,
                "Windows roaming application data is unavailable",
            )
        })?;
        import_desktop_credentials_from(&std::path::PathBuf::from(root).join("Today CN"))
    }
    #[cfg(not(windows))]
    import_desktop_credentials_from(Path::new("."))
}

pub fn import_desktop_credentials_from(
    _root: &Path,
) -> Result<VerifiedCredentials, TodayHttpError> {
    #[cfg(windows)]
    return desktop::import(_root);
    #[cfg(not(windows))]
    Err(TodayHttpError::new(
        HttpErrorKind::Unavailable,
        "desktop credential import requires Windows DPAPI",
    ))
}

#[cfg(windows)]
mod desktop {
    use std::{fs, path::Path};

    use aes_gcm::{Aes256Gcm, KeyInit, Nonce, aead::Aead};
    use base64::{Engine, engine::general_purpose::STANDARD};

    use crate::security::secret_store::dpapi;

    use super::*;

    const HEAD: &str = "account-credentials.head";
    const SLOT_A: &str = "account-credentials.slot-a";
    const SLOT_B: &str = "account-credentials.slot-b";

    pub(super) fn import(root: &Path) -> Result<VerifiedCredentials, TodayHttpError> {
        let operation = "import desktop credentials";
        let invalid = || TodayHttpError::invalid(operation);
        let state = fs::read(root.join("Local State")).map_err(|_| invalid())?;
        let state: Value = serde_json::from_slice(&state).map_err(|_| invalid())?;
        let key = state["os_crypt"]["encrypted_key"]
            .as_str()
            .ok_or_else(invalid)?;
        let key = STANDARD.decode(key).map_err(|_| invalid())?;
        let protected = key.strip_prefix(b"DPAPI").ok_or_else(invalid)?;
        let key = dpapi::unprotect(protected).map_err(|_| invalid())?;
        let cipher = Aes256Gcm::new_from_slice(&key).map_err(|_| invalid())?;

        let head = fs::read(root.join(HEAD)).ok();
        let selected = head.as_deref().and_then(active_slot);
        let slots = if selected == Some(SLOT_B) {
            [SLOT_B, SLOT_A]
        } else {
            [SLOT_A, SLOT_B]
        };
        if let Some(credentials) = head.as_deref().and_then(|bytes| decrypt(&cipher, bytes)) {
            return Ok(credentials);
        }
        for slot in slots {
            if let Some(credentials) = fs::read(root.join(slot))
                .ok()
                .and_then(|bytes| decrypt(&cipher, &bytes))
            {
                return Ok(credentials);
            }
        }
        Err(invalid())
    }

    fn active_slot(bytes: &[u8]) -> Option<&'static str> {
        let text = std::str::from_utf8(bytes).ok()?.trim();
        let manifest: Value = serde_json::from_str(text).unwrap_or(Value::Null);
        let slot = string_from(
            &manifest,
            &["activeSlot", "active", "slot", "head", "current"],
        )
        .or_else(|| manifest.as_str().map(str::to_owned))
        .unwrap_or_else(|| text.to_owned());
        match slot.to_ascii_lowercase().as_str() {
            "a" | "slot-a" | SLOT_A => Some(SLOT_A),
            "b" | "slot-b" | SLOT_B => Some(SLOT_B),
            _ => None,
        }
    }

    fn decrypt(cipher: &Aes256Gcm, bytes: &[u8]) -> Option<VerifiedCredentials> {
        let decoded;
        let encrypted = if bytes.starts_with(b"v10") {
            bytes
        } else {
            let text = std::str::from_utf8(bytes).ok()?.trim();
            let envelope: Value = serde_json::from_str(text).unwrap_or(Value::Null);
            let encoded = string_from(&envelope, &["data", "value", "ciphertext", "encrypted"])
                .or_else(|| envelope.as_str().map(str::to_owned))
                .unwrap_or_else(|| text.to_owned());
            decoded = STANDARD.decode(encoded).ok()?;
            decoded.as_slice()
        };
        let data = encrypted.strip_prefix(b"v10")?;
        let (nonce, ciphertext) = data.split_at_checked(12)?;
        let nonce = Nonce::from(<[u8; 12]>::try_from(nonce).ok()?);
        let clear = cipher.decrypt(&nonce, ciphertext).ok()?;
        credentials_in(&serde_json::from_slice(&clear).ok()?)
    }

    fn credentials_in(value: &Value) -> Option<VerifiedCredentials> {
        match value {
            Value::Object(map) => {
                let exact_cookie = [SECURE_COOKIE, COOKIE].iter().find_map(|name| {
                    map.get(*name)
                        .and_then(Value::as_str)
                        .and_then(|value| make_cookie(name, value).ok())
                });
                if let Some(session_cookie) = exact_cookie.or_else(|| {
                    string_from(
                        value,
                        &["sessionToken", "session_token", "sessionCookie", "cookie"],
                    )
                    .and_then(|cookie| parse_session_cookie_input(&cookie).ok())
                }) {
                    return Some(VerifiedCredentials {
                        session_cookie,
                        token: string_from(value, &["jwt", "token"]),
                    });
                }
                if let (Some(name), Some(token)) = (
                    map.get("name").and_then(Value::as_str),
                    map.get("value").and_then(Value::as_str),
                ) && matches!(name, COOKIE | SECURE_COOKIE)
                {
                    return Some(VerifiedCredentials {
                        session_cookie: make_cookie(name, token).ok()?,
                        token: None,
                    });
                }
                map.values().find_map(credentials_in)
            }
            Value::Array(items) => items.iter().find_map(credentials_in),
            _ => None,
        }
    }

    #[cfg(test)]
    #[test]
    fn decrypts_v10_slots_and_authenticates_the_ciphertext() {
        let key = [0x41; 32];
        let cipher = Aes256Gcm::new_from_slice(&key).unwrap();
        let nonce_bytes = [0x42; 12];
        let nonce = Nonce::from(nonce_bytes);
        let fixture_token = "controlled-fixture";
        let clear = json!({(SECURE_COOKIE): "fixture-session", "token": fixture_token});
        let encrypted = cipher
            .encrypt(&nonce, clear.to_string().as_bytes())
            .unwrap();
        let slot = [b"v10".as_slice(), &nonce_bytes, &encrypted].concat();
        let credentials = decrypt(&cipher, &slot).unwrap();
        assert_eq!(credentials.session_cookie.token(), "fixture-session");
        assert!(
            credentials
                .session_cookie
                .header_value()
                .starts_with("__Secure-")
        );
        assert_eq!(credentials.token.as_deref(), Some(fixture_token));
        assert!(decrypt(&cipher, &slot[..slot.len() - 1]).is_none());
        assert_eq!(active_slot(br#"{"activeSlot":"slot-b"}"#), Some(SLOT_B));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;

    #[test]
    fn parses_secure_cookie_and_bare_token() {
        let input = format!("Cookie: unrelated=yes; {COOKIE}=old; {SECURE_COOKIE}=new%3D");
        let cookie = parse_session_cookie_input(&input).unwrap();
        assert_eq!(cookie.header_value(), format!("{SECURE_COOKIE}=new%3D"));
        assert_eq!(
            parse_session_cookie_input("signed==").unwrap().token(),
            "signed=="
        );
        assert!(parse_session_cookie_input("other=value; session=invalid").is_err());
        assert!(parse_session_cookie_input("token\r\nX-Injected: yes").is_err());
    }

    #[test]
    fn reads_expiry_from_jwt_payload() {
        let encoded = URL_SAFE_NO_PAD.encode(r#"{"exp":2000000000}"#);
        let expiry = jwt_expiry(&format!("header.{encoded}.signature")).unwrap();
        assert_eq!(expiry.timestamp(), 2_000_000_000);
    }
}
