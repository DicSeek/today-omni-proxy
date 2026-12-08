use std::{
    borrow::Cow,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    time::Duration,
};

use base64::{Engine, engine::general_purpose::STANDARD};
use reqwest::{Client, Response, Url, redirect::Policy};
use sha2::{Digest, Sha256};
use tokio::{net::lookup_host, time::timeout};

use super::{ImageData, MessageImage, NormalizedImage, NormalizedMessage};

pub(crate) const MAX_IMAGE_BYTES: usize = 20 * 1024 * 1024;
pub(crate) const MAX_REQUEST_IMAGE_BYTES: usize = 24 * 1024 * 1024;
pub(crate) const MAX_IMAGES: usize = 10;
pub(crate) const IMAGES_REQUIRE_V1: &str = "Image input requires TODAY_GW_MSG_API_VERSION=v1";
const DOWNLOAD_TIMEOUT: Duration = Duration::from_secs(20);

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum ImageError {
    DataUri,
    Format,
    Remote,
    TooLarge,
    TotalTooLarge,
    TooMany,
}

impl ImageError {
    pub(crate) fn message(&self) -> &'static str {
        match self {
            Self::DataUri => "Invalid image data URI. Use data:image/...;base64,...",
            Self::Format => "Image bytes must be PNG, JPEG, WebP or GIF",
            Self::Remote => "Could not download image from a public HTTP(S) URL",
            Self::TooLarge => "An image may be at most 20 MiB",
            Self::TotalTooLarge => "Images in one turn may total at most 24 MiB",
            Self::TooMany => "A message or turn may contain at most 10 images",
        }
    }
}

pub(crate) async fn load_image(
    source: &str,
    remaining: usize,
) -> Result<NormalizedImage, ImageError> {
    let limit = remaining.min(MAX_IMAGE_BYTES);
    let bytes = if source
        .get(..5)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("data:"))
    {
        decode_data_uri(&source[5..], limit)
    } else {
        timeout(DOWNLOAD_TIMEOUT, download_image(source, limit))
            .await
            .map_err(|_| ImageError::Remote)?
    }
    .map_err(|error| match error {
        ImageError::TooLarge if limit < MAX_IMAGE_BYTES => ImageError::TotalTooLarge,
        error => error,
    })?;
    let (mime_type, extension) = sniff_image(&bytes).ok_or(ImageError::Format)?;
    let sha256 = hex::encode(Sha256::digest(&bytes));
    Ok(NormalizedImage {
        filename: format!("image-{sha256}.{extension}"),
        mime_type: mime_type.into(),
        bytes: bytes.into(),
        sha256,
    })
}

/// Validate the new turn before spending any of its remaining budget on replay.
pub(crate) async fn prepare_images(
    messages: &mut [NormalizedMessage],
    turn_start: usize,
    mut load: impl AsyncFnMut(&str, usize) -> Result<NormalizedImage, ImageError>,
) -> Result<(), ImageError> {
    let (history, turn) = messages.split_at_mut(turn_start);
    let mut count: usize = turn.iter().map(|message| message.images.len()).sum();
    if count > MAX_IMAGES {
        return Err(ImageError::TooMany);
    }

    let mut remaining = MAX_REQUEST_IMAGE_BYTES;
    for image in turn.iter_mut().flat_map(|message| &mut message.images) {
        remaining -= materialize(image, remaining, &mut load).await?;
    }

    for image in history
        .iter_mut()
        .rev()
        .flat_map(|message| message.images.iter_mut().rev())
    {
        if matches!(image.data, ImageData::Omitted { .. }) {
            continue;
        }
        if count == MAX_IMAGES || remaining == 0 {
            image.omit();
            continue;
        }
        count += 1;
        match materialize(image, remaining, &mut load).await {
            Ok(size) => remaining -= size,
            Err(error) => {
                image.omit();
                if matches!(error, ImageError::TooLarge | ImageError::TotalTooLarge) {
                    // Close the window when the next older image cannot fit.
                    remaining = 0;
                }
            }
        }
    }
    Ok(())
}

async fn materialize(
    entry: &mut MessageImage,
    remaining: usize,
    load: &mut impl AsyncFnMut(&str, usize) -> Result<NormalizedImage, ImageError>,
) -> Result<usize, ImageError> {
    if let ImageData::Reference {
        source,
        fingerprint,
    } = &entry.data
    {
        entry.data = ImageData::Loaded {
            image: load(source, remaining).await?,
            source_fingerprint: Some(*fingerprint),
        };
    }
    let size = entry.as_loaded().map_or(0, |image| image.bytes.len());
    if size > MAX_IMAGE_BYTES {
        return Err(ImageError::TooLarge);
    }
    if size > remaining {
        return Err(ImageError::TotalTooLarge);
    }
    Ok(size)
}

fn decode_data_uri(data: &str, limit: usize) -> Result<Vec<u8>, ImageError> {
    let (metadata, encoded) = data.split_once(',').ok_or(ImageError::DataUri)?;
    let (media_type, encoding) = metadata.rsplit_once(';').ok_or(ImageError::DataUri)?;
    let mime = media_type.split(';').next().unwrap_or_default();
    if mime.len() <= 6
        || !mime
            .get(..6)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("image/"))
        || !encoding.eq_ignore_ascii_case("base64")
    {
        return Err(ImageError::DataUri);
    }
    let symbols = || {
        encoded
            .bytes()
            .filter(|byte| !matches!(*byte, b'\t'..=b'\r' | b' '))
    };
    let max_encoded_len = limit.div_ceil(3) * 4;
    let encoded_len = symbols().take(max_encoded_len + 1).count();
    if encoded_len > max_encoded_len {
        return Err(ImageError::TooLarge);
    }
    let encoded = if encoded_len == encoded.len() {
        Cow::Borrowed(encoded.as_bytes())
    } else {
        Cow::Owned(symbols().collect())
    };
    let padding = encoded
        .iter()
        .rev()
        .take_while(|&&byte| byte == b'=')
        .count();
    if encoded_len.is_multiple_of(4) && padding <= 2 && encoded_len / 4 * 3 - padding > limit {
        return Err(ImageError::TooLarge);
    }
    STANDARD.decode(encoded).map_err(|_| ImageError::DataUri)
}

fn sniff_image(bytes: &[u8]) -> Option<(&'static str, &'static str)> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some(("image/png", "png"))
    } else if bytes.starts_with(b"\xff\xd8\xff") {
        Some(("image/jpeg", "jpg"))
    } else if bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP") {
        Some(("image/webp", "webp"))
    } else if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        Some(("image/gif", "gif"))
    } else {
        None
    }
}

fn remote_url(source: &str) -> Result<Url, ImageError> {
    let (scheme, address) = source.split_once("://").ok_or(ImageError::Remote)?;
    let authority = address
        .split(['/', '\\', '?', '#'])
        .next()
        .unwrap_or_default();
    if !(scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https"))
        || authority.is_empty()
        || authority.contains('@')
    {
        return Err(ImageError::Remote);
    }
    let url = Url::parse(source).map_err(|_| ImageError::Remote)?;
    if !url.username().is_empty() || url.password().is_some() {
        return Err(ImageError::Remote);
    }
    if let Some(host) = url.domain() {
        let host = host.trim_end_matches('.');
        if host.is_empty()
            || ["localhost", "local", "internal"].iter().any(|suffix| {
                host == *suffix
                    || host
                        .strip_suffix(suffix)
                        .is_some_and(|prefix| prefix.ends_with('.'))
            })
        {
            return Err(ImageError::Remote);
        }
    }
    Ok(url)
}

async fn download_image(source: &str, limit: usize) -> Result<Vec<u8>, ImageError> {
    let url = remote_url(source)?;
    let port = url.port_or_known_default().ok_or(ImageError::Remote)?;
    let host = url.host_str().ok_or(ImageError::Remote)?;
    let mut builder = Client::builder()
        .no_proxy()
        .cookie_store(false)
        .redirect(Policy::none())
        .connect_timeout(Duration::from_secs(10))
        .timeout(DOWNLOAD_TIMEOUT);
    if let Some(domain) = url.domain() {
        let addrs: Vec<_> = lookup_host((domain, port))
            .await
            .map_err(|_| ImageError::Remote)?
            .collect();
        validate_addresses(&addrs)?;
        // Use exactly the preflight DNS answers for the connection and keep the original TLS host.
        builder = builder.resolve_to_addrs(domain, &addrs);
    } else {
        let ip = host
            .trim_matches(['[', ']'])
            .parse()
            .map_err(|_| ImageError::Remote)?;
        validate_addresses(&[SocketAddr::new(ip, port)])?;
    }
    crate::init_crypto_provider();
    let client = builder.build().map_err(|_| ImageError::Remote)?;
    let response = client
        .get(url)
        .send()
        .await
        .map_err(|_| ImageError::Remote)?;
    read_image_body(response, limit).await
}

async fn read_image_body(mut response: Response, limit: usize) -> Result<Vec<u8>, ImageError> {
    if !response.status().is_success() {
        return Err(ImageError::Remote);
    }
    let length = response.content_length().unwrap_or_default();
    if length > limit as u64 {
        return Err(ImageError::TooLarge);
    }
    let mut bytes = Vec::with_capacity(length as usize);
    while let Some(chunk) = response.chunk().await.map_err(|_| ImageError::Remote)? {
        if chunk.len() > limit - bytes.len() {
            return Err(ImageError::TooLarge);
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

fn validate_addresses(addrs: &[SocketAddr]) -> Result<(), ImageError> {
    if addrs.is_empty() || addrs.iter().any(|addr| !is_public_ip(addr.ip())) {
        return Err(ImageError::Remote);
    }
    Ok(())
}

fn is_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => is_public_ipv4(ip),
        IpAddr::V6(ip) => ip
            .to_ipv4_mapped()
            .map_or_else(|| is_public_ipv6(ip), is_public_ipv4),
    }
}

fn is_public_ipv4(ip: Ipv4Addr) -> bool {
    !(ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_multicast()
        || ip.is_documentation()
        || matches!(
            ip.octets(),
            [0 | 240..=255, ..]
                | [100, 64..=127, ..]
                | [192, 0, 0, _]
                | [192, 88, 99, _]
                | [198, 18 | 19, ..]
        ))
}

fn is_public_ipv6(ip: Ipv6Addr) -> bool {
    // Global unicast space, excluding special-purpose and transition ranges.
    matches!(ip.segments()[0], 0x2000..=0x3fff)
        && !matches!(
            ip.segments(),
            [0x2001, 0..=0x01ff | 0x0db8, ..] | [0x2002, ..] | [0x3fff, 0..=0x0fff, ..]
        )
}

/// Retain a suffix of images that fits one upstream turn, in transcript order.
pub(crate) fn images_to_skip(messages: &[NormalizedMessage]) -> usize {
    let images = messages
        .iter()
        .flat_map(|message| &message.images)
        .filter_map(MessageImage::as_loaded);
    let mut total_bytes = 0;
    let keep = images
        .clone()
        .rev()
        .take(MAX_IMAGES)
        .take_while(|image| {
            total_bytes += image.bytes.len();
            image.bytes.len() <= MAX_IMAGE_BYTES && total_bytes <= MAX_REQUEST_IMAGE_BYTES
        })
        .count();
    images.count() - keep
}

#[cfg(test)]
mod tests {
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    use super::*;
    use crate::bridge::history_fingerprint;

    #[tokio::test]
    async fn data_uri_strips_whitespace_and_sniffs_the_actual_mime_type() {
        let bytes = b"\x89PNG\r\n\x1a\n";
        let image = load_image(
            "DATA:IMAGE/JPEG;name=wrong.jpg;BASE64,iVBO\tRw0K\r\n Ggo=\x0b",
            bytes.len(),
        )
        .await
        .unwrap();
        assert_eq!(image.bytes.as_ref(), bytes);
        assert_eq!(image.mime_type, "image/png");
        assert_eq!(image.sha256, hex::encode(Sha256::digest(bytes)));
        assert_eq!(image.filename, format!("image-{}.png", image.sha256));
    }

    #[test]
    fn base64_checks_size_before_decoding_even_with_padding_and_whitespace() {
        assert_eq!(
            decode_data_uri("image/png;base64,YW I=", 2),
            Ok(b"ab".to_vec())
        );
        assert_eq!(
            decode_data_uri("image/png;base64,YW Jj", 2),
            Err(ImageError::TooLarge)
        );
        assert_eq!(
            decode_data_uri("image/png;base64,AA == AAAA", 2),
            Err(ImageError::TooLarge)
        );
        for invalid in [
            "image/png,YQ==",
            "image/png;base64,Y=",
            "text/html;base64,YQ==",
        ] {
            assert_eq!(decode_data_uri(invalid, 8), Err(ImageError::DataUri));
        }
    }

    #[tokio::test]
    async fn cumulative_image_budget_limits_the_next_decoded_image() {
        let first = load_image(
            "data:image/png;base64,iVBORw0KGgo=",
            MAX_REQUEST_IMAGE_BYTES,
        )
        .await
        .unwrap();
        let used = (MAX_REQUEST_IMAGE_BYTES - 15) + first.bytes.len();
        assert_eq!(
            load_image(
                "data:image/png;base64,iVBORw0KGgo=",
                MAX_REQUEST_IMAGE_BYTES - used,
            )
            .await
            .err(),
            Some(ImageError::TotalTooLarge)
        );
    }

    #[tokio::test]
    async fn cold_replay_loads_only_the_ten_newest_references_in_reverse_order() {
        let mut messages: Vec<_> = (0..12).map(referenced_image_message).collect();
        let signature = history_fingerprint(&messages);
        let mut attempts = Vec::new();
        prepare_images(&mut messages, 11, async |source, remaining| {
            attempts.push(source.parse::<usize>().unwrap());
            load_image("data:image/png;base64,iVBORw0KGgo=", remaining).await
        })
        .await
        .unwrap();
        assert_eq!(attempts, (2..12).rev().collect::<Vec<_>>());
        assert!(
            messages[..2]
                .iter()
                .all(|message| matches!(message.images[0].data, ImageData::Omitted { .. }))
        );
        assert_eq!(history_fingerprint(&messages), signature);
    }

    #[tokio::test]
    async fn byte_overflow_closes_the_history_window_without_loading_older_references() {
        const MIB: usize = 1024 * 1024;
        let mut messages: Vec<_> = (0..4).map(referenced_image_message).collect();
        let mut attempts = Vec::new();
        prepare_images(&mut messages, 3, async |source, remaining| {
            let index = source.parse::<usize>().unwrap();
            attempts.push((index, remaining));
            let size = [1, 4 * MIB, 8 * MIB, 14 * MIB][index];
            if size > remaining {
                return Err(ImageError::TotalTooLarge);
            }
            Ok(NormalizedImage {
                filename: "image.png".into(),
                mime_type: "image/png".into(),
                bytes: vec![0; size].into(),
                sha256: String::new(),
            })
        })
        .await
        .unwrap();
        assert_eq!(attempts, [(3, 24 * MIB), (2, 10 * MIB), (1, 2 * MIB)]);
        assert_eq!(
            messages
                .iter()
                .filter_map(|message| message.images[0].as_loaded())
                .map(|image| image.bytes.len())
                .collect::<Vec<_>>(),
            [8 * MIB, 14 * MIB],
        );
    }

    fn referenced_image_message(index: usize) -> NormalizedMessage {
        let mut message = NormalizedMessage::new("user", "");
        message
            .images
            .push(MessageImage::reference(&index.to_string(), 0));
        message
    }

    #[test]
    fn image_magic_matches_the_four_supported_formats() {
        for (bytes, expected) in [
            (&b"\x89PNG\r\n\x1a\n"[..], ("image/png", "png")),
            (&b"\xff\xd8\xff"[..], ("image/jpeg", "jpg")),
            (&b"RIFF\x00\x00\x00\x00WEBP"[..], ("image/webp", "webp")),
            (&b"GIF87a"[..], ("image/gif", "gif")),
            (&b"GIF89a"[..], ("image/gif", "gif")),
        ] {
            assert_eq!(sniff_image(bytes), Some(expected));
        }
        for invalid in [
            &b""[..],
            b"\x89PNG",
            b"RIFF\x00\x00\x00\x00WAVE",
            b"<svg/>",
            b"<html>",
            b"%PDF",
        ] {
            assert_eq!(sniff_image(invalid), None);
        }
    }

    #[test]
    fn remote_url_disallows_non_http_private_names_and_userinfo() {
        for source in [
            "file:///tmp/image.png",
            "https://example-user:@example.com/image.png",
            "http://@example.com/image.png",
            "http://LOCALHOST./image.png",
            "http://a.localhost/image.png",
            "http://device.local./image.png",
            "https://host.INTERNAL/image.png",
        ] {
            assert_eq!(remote_url(source), Err(ImageError::Remote), "{source}");
        }
        assert!(remote_url("HTTPS://example.com/image.png").is_ok());
    }

    #[test]
    fn dns_requires_every_address_to_be_public() {
        let public_v4 = "8.8.8.8:80".parse().unwrap();
        let public_v6 = "[2606:4700::1111]:80".parse().unwrap();
        assert_eq!(validate_addresses(&[public_v4, public_v6]), Ok(()));
        assert_eq!(validate_addresses(&[]), Err(ImageError::Remote));
        for address in [
            "0.0.0.0",
            "10.0.0.1",
            "127.0.0.1",
            "169.254.169.254",
            "172.16.0.1",
            "192.168.1.1",
            "100.64.0.1",
            "100.127.255.255",
            "224.0.0.1",
            "255.255.255.255",
            "192.0.2.1",
            "::",
            "::1",
            "fc00::1",
            "fd00::1",
            "fe80::1",
            "ff02::1",
            "2001:db8::1",
            "3fff::1",
        ] {
            let ip = address.parse().unwrap();
            assert_eq!(
                validate_addresses(&[public_v4, SocketAddr::new(ip, 80)]),
                Err(ImageError::Remote),
                "{address}"
            );
            if let IpAddr::V4(ip) = ip {
                assert!(!is_public_ip(ip.to_ipv6_mapped().into()), "{address}");
            }
        }
    }

    #[tokio::test]
    async fn declared_length_and_stream_overflow_fail_independently() {
        for (reply, limit, expected) in [
            (
                &b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\n"[..],
                4,
                Err(ImageError::TooLarge),
            ),
            (
                &b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n3\r\nabc\r\n2\r\nde\r\n0\r\n\r\n"[..],
                4,
                Err(ImageError::TooLarge),
            ),
            (
                &b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n3\r\nabc\r\n2\r\nde\r\n0\r\n\r\n"[..],
                5,
                Ok(b"abcde".to_vec()),
            ),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(stream.read_u8().await.unwrap());
                }
                stream.write_all(reply).await.unwrap();
                stream.shutdown().await.unwrap();
            });
            let response = Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(2))
                .build()
                .unwrap()
                .get(format!("http://{address}/"))
                .send()
                .await
                .unwrap();
            assert_eq!(read_image_body(response, limit).await, expected);
            server.await.unwrap();
        }
    }

    #[test]
    fn replay_retains_only_the_latest_images_within_the_byte_budget() {
        let mut message = NormalizedMessage::new("user", "");
        for bytes in [
            1,
            MAX_IMAGE_BYTES,
            MAX_REQUEST_IMAGE_BYTES - MAX_IMAGE_BYTES,
        ] {
            message.images.push(MessageImage::loaded(
                NormalizedImage {
                    filename: "image.png".into(),
                    mime_type: "image/png".into(),
                    bytes: vec![0; bytes].into(),
                    sha256: String::new(),
                },
                None,
            ));
        }
        assert_eq!(images_to_skip(&[message]), 1);
    }
}
