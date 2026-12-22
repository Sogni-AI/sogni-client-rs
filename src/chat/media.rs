use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use url::Url;

use crate::{Error, RestClient, Result};

const MAX_VISION_IMAGES: usize = 20;
const MAX_VISION_BYTES: usize = 10 * 1024 * 1024;

pub(super) async fn normalize_vision_messages(
    rest: &RestClient,
    messages: &[Value],
) -> Result<Vec<Value>> {
    let mut normalized = Vec::with_capacity(messages.len());
    let mut image_count = 0;
    for message in messages {
        let Some(parts) = message.get("content").and_then(Value::as_array) else {
            normalized.push(message.clone());
            continue;
        };
        let mut message = message.clone();
        let mut normalized_parts = Vec::with_capacity(parts.len());
        for part in parts {
            if part.get("type").and_then(Value::as_str) != Some("image_url") {
                normalized_parts.push(part.clone());
                continue;
            }
            image_count += 1;
            if image_count > MAX_VISION_IMAGES {
                return Err(Error::InvalidInput(format!(
                    "at most {MAX_VISION_IMAGES} vision images are allowed"
                )));
            }
            let source = part
                .pointer("/image_url/url")
                .and_then(Value::as_str)
                .ok_or_else(|| Error::InvalidInput("image_url.url is required".into()))?;
            let data_uri = inline_image(rest, source).await?;
            let mut image_url = json!({"url": data_uri});
            if let Some(detail) = part.pointer("/image_url/detail") {
                image_url["detail"] = detail.clone();
            }
            normalized_parts.push(json!({"type": "image_url", "image_url": image_url}));
        }
        message["content"] = Value::Array(normalized_parts);
        normalized.push(message);
    }
    Ok(normalized)
}

async fn inline_image(rest: &RestClient, source: &str) -> Result<String> {
    let trimmed = source.trim();
    if trimmed.starts_with("data:") {
        return validate_data_uri(trimmed);
    }
    if trimmed.starts_with("https://") {
        let url = Url::parse(trimmed)
            .map_err(|_| Error::InvalidInput("vision image_url is not a valid URL".into()))?;
        let data = rest.get_vision_media(url, MAX_VISION_BYTES).await?;
        let mime = detect_image_mime(&data).ok_or_else(|| {
            Error::InvalidInput("vision chat supports PNG and JPEG images only".into())
        })?;
        return Ok(format!("data:{mime};base64,{}", STANDARD.encode(&data)));
    }
    Err(Error::InvalidInput(
        "vision image_url must be a PNG/JPEG data URI or trusted HTTPS media URL".into(),
    ))
}

fn validate_data_uri(source: &str) -> Result<String> {
    let (header, body) = source.split_once(',').ok_or_else(|| {
        Error::InvalidInput("vision chat supports base64 PNG and JPEG data URIs only".into())
    })?;
    let declared = header
        .to_ascii_lowercase()
        .strip_prefix("data:")
        .and_then(|value| value.strip_suffix(";base64"))
        .map(ToOwned::to_owned)
        .ok_or_else(|| {
            Error::InvalidInput("vision chat supports base64 PNG and JPEG data URIs only".into())
        })?;
    let expected = match declared.as_str() {
        "image/png" => "image/png",
        "image/jpeg" | "image/jpg" => "image/jpeg",
        _ => {
            return Err(Error::InvalidInput(
                "vision chat supports PNG and JPEG images only".into(),
            ));
        }
    };
    let mut cleaned: String = body.chars().filter(|c| !c.is_whitespace()).collect();
    if cleaned.len().saturating_mul(3) / 4 > MAX_VISION_BYTES + 2 {
        return Err(Error::InvalidInput("vision image exceeds 10 MB".into()));
    }
    if cleaned.len() % 4 == 1 {
        return Err(Error::InvalidInput("invalid base64 vision image".into()));
    }
    while !cleaned.len().is_multiple_of(4) {
        cleaned.push('=');
    }
    let decoded = STANDARD
        .decode(&cleaned)
        .map_err(|_| Error::InvalidInput("invalid base64 vision image".into()))?;
    if decoded.is_empty() || decoded.len() > MAX_VISION_BYTES {
        return Err(Error::InvalidInput("vision image exceeds 10 MB".into()));
    }
    if detect_image_mime(&decoded) != Some(expected) {
        return Err(Error::InvalidInput(
            "vision chat supports PNG and JPEG images only".into(),
        ));
    }
    Ok(source.to_owned())
}

fn detect_image_mime(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some("image/png")
    } else if bytes.starts_with(b"\xFF\xD8\xFF") {
        Some("image/jpeg")
    } else {
        None
    }
}

pub(super) fn redact_inline_images(messages: &mut [Value]) {
    for message in messages {
        let Some(parts) = message.get_mut("content").and_then(Value::as_array_mut) else {
            continue;
        };
        for part in parts {
            if part.get("type").and_then(Value::as_str) == Some("image_url") {
                part["image_url"] = json!({"url": "[image]"});
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;
    use crate::{
        ClientConfig,
        auth::AuthManager,
        transport::{HttpClients, read_bounded_media},
    };

    const VALID_PNG: &[u8] = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01";
    const VALID_JPEG: &[u8] = b"\xFF\xD8\xFF\xE0\x00\x10JFIF";

    fn test_rest() -> RestClient {
        let config = ClientConfig::default();
        let http = HttpClients::build(config.request_timeout).expect("test transport");
        let auth = AuthManager::new(
            config.auth_kind,
            config.rest_endpoint.clone(),
            http.authenticated(),
            http.cookies(),
        );
        RestClient::new(config.rest_endpoint, auth, http, config.request_timeout)
    }

    #[tokio::test]
    async fn rejects_local_files_plain_http_and_untrusted_hosts() {
        let rest = test_rest();
        let tmp = std::env::temp_dir().join("sogni_vision_secret_test.png");
        std::fs::write(&tmp, VALID_PNG).expect("write fixture");
        let tmp_str = tmp.to_string_lossy().into_owned();

        for bad in [
            tmp_str.as_str(),
            "/etc/passwd",
            "file:///etc/passwd",
            "http://cdn.sogni.ai/image.png",
            "https://127.0.0.1/image.png",
            "https://169.254.169.254/latest/meta-data/",
            "https://example.com/image.png",
            "https://sogni.ai.evil.test/image.png",
            "https://user:pass@cdn.sogni.ai/image.png",
        ] {
            let err = inline_image(&rest, bad).await.unwrap_err();
            assert!(
                matches!(err, Error::InvalidInput(_)),
                "expected InvalidInput for {bad}, got {err:?}"
            );
        }

        let _ = std::fs::remove_file(tmp);
    }

    #[tokio::test]
    async fn validates_data_uri_magic_bytes_not_just_declared_mime() {
        let rest = test_rest();
        let png_uri = format!("data:image/png;base64,{}", STANDARD.encode(VALID_PNG));
        assert_eq!(inline_image(&rest, &png_uri).await.unwrap(), png_uri);

        let jpg_uri = format!("data:image/jpeg;base64,{}", STANDARD.encode(VALID_JPEG));
        assert_eq!(inline_image(&rest, &jpg_uri).await.unwrap(), jpg_uri);

        // Non-image payload claiming image/png must be rejected.
        let fake_png = format!(
            "data:image/png;base64,{}",
            STANDARD.encode(b"SOGNI_API_KEY=1")
        );
        assert!(matches!(
            inline_image(&rest, &fake_png).await,
            Err(Error::InvalidInput(_))
        ));

        // Mismatched JPEG bytes declared as image/png must be rejected.
        let mismatched = format!("data:image/png;base64,{}", STANDARD.encode(VALID_JPEG));
        assert!(matches!(
            inline_image(&rest, &mismatched).await,
            Err(Error::InvalidInput(_))
        ));
    }

    #[tokio::test]
    async fn bounded_stream_aborts_chunked_response_exceeding_cap_and_requires_magic_bytes() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = [0_u8; 1024];
            let _ = socket.read(&mut buf).await;
            let header = b"HTTP/1.1 200 OK\r\nContent-Type: image/png\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n";
            socket.write_all(header).await.unwrap();
            // Send 3 chunks of 32 bytes (= 96 bytes > 64 byte limit) without Content-Length.
            for _ in 0..3 {
                let _ = socket.write_all(b"20\r\n").await;
                let _ = socket.write_all(&[b'A'; 32]).await;
                let _ = socket.write_all(b"\r\n").await;
            }
            let _ = socket.write_all(b"0\r\n\r\n").await;
        });

        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let url = Url::parse(&format!("http://{addr}/chunked.png")).unwrap();
        let err = read_bounded_media(client, url, Duration::from_secs(5), 64, "vision image")
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidInput(_)));
        let _ = server.await;

        assert!(detect_image_mime(b"secret text pretending to be png").is_none());
        assert_eq!(detect_image_mime(VALID_PNG), Some("image/png"));
        assert_eq!(detect_image_mime(VALID_JPEG), Some("image/jpeg"));
    }
}
