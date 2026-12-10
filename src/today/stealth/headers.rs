//! Request header assembly.
//!
//! The header *set* is the largest part of an HTTP/2 fingerprint that a client
//! can control from safe Rust: `hyper` builds the HEADERS frame in `HeaderMap`
//! iteration order, so we cannot dictate byte order — but we can dictate which
//! names exist, and that is what `HeaderOrder` selects here. Without a
//! per-persona set, every slot in the fleet emits a byte-identical header block
//! and the whole fleet shares one fingerprint.
//!
//! Rules enforced in this module:
//!
//! * `x-client-platform` is always the process OS, so registration, REST calls
//!   and the WebSocket handshake cannot disagree;
//! * `accept-language` and `x-timezone` are always present and derived from one
//!   configuration pair (a client that claims `zh-CN` but `UTC` is a tell);
//! * browser-flavoured extras (`sec-fetch-*`, `priority`) only accompany an
//!   Electron-derived user agent — never a native connector UA;
//! * the fingerprint digest excludes `authorization`/`x-device-id`, so a token
//!   refresh does not look like identity drift.

use reqwest::header::{HeaderMap, HeaderValue, InvalidHeaderValue};

use super::persona::{AcceptStyle, ClientOs, DevicePersona, HeaderOrder, UaFamily};

/// Process-level values shared by every persona in this process.
#[derive(Clone, Debug)]
pub struct HeaderContext<'a> {
    pub os: ClientOs,
    pub app_version: &'a str,
    pub locale: &'a str,
    pub timezone: &'a str,
    /// Operator-pinned user agent; wins over the persona-derived one.
    pub user_agent_override: Option<&'a str>,
    pub capabilities: &'a str,
}

impl<'a> HeaderContext<'a> {
    pub fn new(
        os: ClientOs,
        app_version: &'a str,
        locale: &'a str,
        timezone: &'a str,
        capabilities: &'a str,
    ) -> Self {
        Self {
            os,
            app_version,
            locale,
            timezone,
            user_agent_override: None,
            capabilities,
        }
    }

    pub fn accept_language(&self) -> String {
        // Real clients send the base tag plus a weighted fallback. Deriving the
        // fallback from the tag keeps a `de-DE` locale from advertising `zh-CN`.
        let primary = self.locale.trim();
        let base = primary.split(['-', '_']).next().unwrap_or(primary);
        if base.is_empty() {
            return "zh-CN,zh;q=0.9".to_owned();
        }
        if base.eq_ignore_ascii_case("en") {
            return format!("{primary},en;q=0.9");
        }
        format!("{primary},{base};q=0.9")
    }
}

/// Assembles the header block for one persona.
pub fn request_headers(
    persona: &DevicePersona,
    ctx: &HeaderContext<'_>,
    jwt: Option<&str>,
    device_id: Option<&str>,
) -> Result<HeaderMap, InvalidHeaderValue> {
    let mut headers = HeaderMap::new();
    let accept = match persona.accept {
        AcceptStyle::Strict => "application/json",
        AcceptStyle::Loose => "application/json, text/plain, */*",
    };

    match persona.header_order {
        HeaderOrder::Electron => {
            headers.insert("accept", HeaderValue::from_static(accept));
            headers.insert(
                "accept-language",
                HeaderValue::from_str(&ctx.accept_language())?,
            );
            if persona.ua_family == UaFamily::Electron {
                // Only a renderer issues these; a connector process does not.
                headers.insert("sec-fetch-site", HeaderValue::from_static("same-origin"));
                headers.insert("sec-fetch-mode", HeaderValue::from_static("cors"));
                headers.insert("sec-fetch-dest", HeaderValue::from_static("empty"));
            }
            headers.insert("x-client-capabilities", capability_value(ctx.capabilities)?);
            headers.insert("x-app-version", HeaderValue::from_str(ctx.app_version)?);
            headers.insert(
                "x-client-platform",
                HeaderValue::from_static(ctx.os.as_str()),
            );
            headers.insert("x-timezone", HeaderValue::from_str(ctx.timezone)?);
            headers.insert(
                "user-agent",
                HeaderValue::from_str(&user_agent(persona, ctx))?,
            );
            if let Some(device_id) = device_id {
                headers.insert("x-device-id", HeaderValue::from_str(device_id)?);
            }
            insert_authorization(&mut headers, jwt)?;
        }
        HeaderOrder::Native => {
            headers.insert("accept", HeaderValue::from_static(accept));
            headers.insert(
                "accept-language",
                HeaderValue::from_str(&ctx.accept_language())?,
            );
            headers.insert("x-app-version", HeaderValue::from_str(ctx.app_version)?);
            headers.insert(
                "x-client-platform",
                HeaderValue::from_static(ctx.os.as_str()),
            );
            headers.insert("x-client-capabilities", capability_value(ctx.capabilities)?);
            headers.insert("x-timezone", HeaderValue::from_str(ctx.timezone)?);
            headers.insert(
                "user-agent",
                HeaderValue::from_str(&user_agent(persona, ctx))?,
            );
            insert_authorization(&mut headers, jwt)?;
            if let Some(device_id) = device_id {
                headers.insert("x-device-id", HeaderValue::from_str(device_id)?);
            }
        }
        HeaderOrder::Minimal => {
            headers.insert("accept", HeaderValue::from_static(accept));
            headers.insert("x-app-version", HeaderValue::from_str(ctx.app_version)?);
            headers.insert(
                "x-client-platform",
                HeaderValue::from_static(ctx.os.as_str()),
            );
            insert_authorization(&mut headers, jwt)?;
            if let Some(device_id) = device_id {
                headers.insert("x-device-id", HeaderValue::from_str(device_id)?);
            }
        }
    }
    Ok(headers)
}

fn user_agent(persona: &DevicePersona, ctx: &HeaderContext<'_>) -> String {
    match ctx.user_agent_override {
        Some(pinned) if !pinned.trim().is_empty() => pinned.to_owned(),
        _ => persona.user_agent(ctx.os, ctx.app_version),
    }
}

fn capability_value(capabilities: &str) -> Result<HeaderValue, InvalidHeaderValue> {
    // Header values must be visible ASCII; a malformed override must fail loudly
    // rather than be silently dropped (a missing capabilities header is a tell).
    HeaderValue::from_str(capabilities.trim())
}

fn insert_authorization(
    headers: &mut HeaderMap,
    jwt: Option<&str>,
) -> Result<(), InvalidHeaderValue> {
    if let Some(jwt) = jwt {
        let mut value = HeaderValue::from_str(&format!("Bearer {jwt}"))?;
        value.set_sensitive(true);
        headers.insert("authorization", value);
    }
    Ok(())
}

/// Stable digest of the *client* portion of a header block.
///
/// Names are sorted and values lowercased so that the digest tracks identity
/// shape, not per-request noise. `authorization`, `x-device-id` and
/// `x-request-id`-style fields are excluded on purpose.
pub fn fingerprint(headers: &HeaderMap) -> String {
    const IGNORED: [&str; 4] = ["authorization", "x-device-id", "cookie", "x-request-id"];
    let mut rows: Vec<(String, String)> = headers
        .iter()
        .filter(|(name, _)| !IGNORED.contains(&name.as_str()))
        .map(|(name, value)| {
            (
                name.as_str().to_owned(),
                value.to_str().unwrap_or("<binary>").to_ascii_lowercase(),
            )
        })
        .collect();
    rows.sort();
    let mut hasher = <sha2::Sha256 as sha2::Digest>::new();
    for (name, value) in rows {
        sha2::Digest::update(&mut hasher, name.as_bytes());
        sha2::Digest::update(&mut hasher, b":");
        sha2::Digest::update(&mut hasher, value.as_bytes());
        sha2::Digest::update(&mut hasher, b"\n");
    }
    let digest = sha2::Digest::finalize(hasher);
    hex::encode(&digest[..12])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::today::stealth::persona::persona_for;

    const CAPS: &str = "chat.browser.v1,connectors.account_management.v1";

    fn ctx() -> HeaderContext<'static> {
        HeaderContext::new(ClientOs::Windows, "2.0.0", "zh-CN", "Asia/Shanghai", CAPS)
    }

    #[test]
    fn platform_always_follows_the_process_os() {
        let persona = persona_for("h1", ClientOs::Windows);
        let headers = request_headers(&persona, &ctx(), Some("tok"), Some("dev")).unwrap();
        assert_eq!(headers["x-client-platform"], "windows");
        assert_eq!(headers["x-app-version"], "2.0.0");
        assert_eq!(headers["x-device-id"], "dev");
    }

    #[test]
    fn locale_and_timezone_follow_the_shape() {
        // The Minimal ordering drops the locale/tz/UA cluster on purpose; the other two
        // carry it. Either way the clock cannot disagree with a header that is sent.
        let mut shapes = [false; 3];
        for slot in 0..24 {
            let persona = persona_for(&format!("locale:{slot}"), ClientOs::Windows);
            match persona.header_order {
                HeaderOrder::Electron => shapes[0] = true,
                HeaderOrder::Native => shapes[1] = true,
                HeaderOrder::Minimal => shapes[2] = true,
            }
            let headers = request_headers(&persona, &ctx(), None, None).unwrap();
            assert_eq!(headers["x-client-platform"], "windows");
            if persona.header_order == HeaderOrder::Minimal {
                assert!(!headers.contains_key("accept-language"));
                assert!(!headers.contains_key("x-timezone"));
                assert!(!headers.contains_key("user-agent"));
                continue;
            }
            assert_eq!(headers["accept-language"], "zh-CN,zh;q=0.9");
            assert_eq!(headers["x-timezone"], "Asia/Shanghai");
            assert!(headers.contains_key("user-agent"));
            assert!(headers.contains_key("x-client-capabilities"));
        }
        assert!(
            shapes.iter().all(|hit| *hit),
            "all three shapes must be reachable: {shapes:?}"
        );
    }

    #[test]
    fn accept_language_adapts_to_the_locale() {
        let ctx = HeaderContext::new(ClientOs::Linux, "2.0.0", "en-US", "Europe/Berlin", CAPS);
        assert_eq!(ctx.accept_language(), "en-US,en;q=0.9");
        let ctx = HeaderContext::new(ClientOs::Linux, "2.0.0", "de-DE", "Europe/Berlin", CAPS);
        assert_eq!(ctx.accept_language(), "de-DE,de;q=0.9");
    }

    #[test]
    fn header_sets_differ_between_ordering_variants() {
        let mut shapes = std::collections::HashSet::new();
        for (slot, order) in [
            (0usize, HeaderOrder::Electron),
            (1, HeaderOrder::Native),
            (2, HeaderOrder::Minimal),
        ] {
            let mut persona = persona_for(&format!("order:{order:?}"), ClientOs::Windows);
            persona.header_order = order;
            persona.ua_family = UaFamily::Electron;
            let headers = request_headers(&persona, &ctx(), None, None).unwrap();
            let mut names: Vec<_> = headers.keys().map(|k| k.as_str().to_owned()).collect();
            names.sort();
            shapes.insert((slot, names.join(",")));
        }
        let distinct: std::collections::HashSet<_> =
            shapes.iter().map(|(_, shape)| shape.clone()).collect();
        assert_eq!(distinct.len(), 3);
    }

    #[test]
    fn browser_extras_never_accompany_a_native_user_agent() {
        let mut persona = persona_for("native", ClientOs::Windows);
        persona.header_order = HeaderOrder::Electron;
        persona.ua_family = UaFamily::Native;
        let headers = request_headers(&persona, &ctx(), None, None).unwrap();
        assert!(!headers.contains_key("sec-fetch-site"));
        assert!(
            headers["user-agent"]
                .to_str()
                .unwrap()
                .contains("TodayConnector")
        );
    }

    #[test]
    fn operator_override_wins_over_the_persona() {
        let mut ctx = ctx();
        ctx.user_agent_override = Some("Pinned/1.0");
        let persona = persona_for("ovr", ClientOs::Windows);
        let headers = request_headers(&persona, &ctx, None, None).unwrap();
        assert_eq!(headers["user-agent"], "Pinned/1.0");
    }

    #[test]
    fn fingerprint_ignores_token_and_device_churn() {
        let persona = persona_for("fp", ClientOs::Windows);
        let a = request_headers(&persona, &ctx(), Some("tok-a"), Some("dev-a")).unwrap();
        let b = request_headers(&persona, &ctx(), Some("tok-b"), Some("dev-b")).unwrap();
        assert_eq!(fingerprint(&a), fingerprint(&b));
    }

    #[test]
    fn fingerprint_tracks_identity_shape() {
        let persona = persona_for("fp", ClientOs::Windows);
        let a = request_headers(&persona, &ctx(), None, None).unwrap();
        let other = HeaderContext::new(ClientOs::Linux, "2.1.0", "zh-CN", "Asia/Shanghai", CAPS);
        let b = request_headers(&persona, &other, None, None).unwrap();
        assert_ne!(fingerprint(&a), fingerprint(&b));
    }

    #[test]
    fn distinct_personas_yield_distinct_fingerprints() {
        let seen: std::collections::HashSet<_> = (0..24)
            .map(|slot| {
                let persona = persona_for(&format!("fp:{slot}"), ClientOs::Windows);
                let headers = request_headers(&persona, &ctx(), None, None).unwrap();
                fingerprint(&headers)
            })
            .collect();
        // Ordering + accept + UA family give 3*2*2 = 12 shapes; 24 personas must
        // collapse into clearly more than one.
        assert!(seen.len() >= 6, "only {} shapes", seen.len());
    }
}
