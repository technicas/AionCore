//! WeChat inbound media resolver (BUG-087 inbound).
//!
//! Downloads the encrypted media referenced by an incoming `image_item` /
//! `file_item` from the iLink CDN, decrypts it with the item's AES-128-ECB key
//! and saves it under the managed `temp_dir()/aionui` upload root so the
//! channel orchestrator can pass it to the agent as a `ChatFileRef::Upload`.
//! The CDN download URL shape and key encodings follow the legacy reference
//! implementation (not an official protocol document); failures fall back to
//! the shared friendly notice without dropping accompanying text.

use std::sync::Arc;

use async_trait::async_trait;

use crate::attachment::MAX_ATTACHMENT_FILE_BYTES;
use crate::inbound::{
    InboundAttachmentError, InboundAttachmentResolver, MaterializedAttachment, save_inbound_file, save_inbound_image,
    sniff_image_mime,
};
use crate::types::{PluginType, UnifiedAttachment};

use super::api::{CdnDownloadError, WeixinApi};
use super::crypto;

/// Turns a WeChat message image/file into a local file under the managed
/// upload root.
pub(crate) struct WeixinInboundResolver {
    api: Arc<WeixinApi>,
}

impl WeixinInboundResolver {
    pub(crate) fn new(api: Arc<WeixinApi>) -> Self {
        Self { api }
    }
}

fn map_download_error(error: CdnDownloadError) -> InboundAttachmentError {
    match error {
        CdnDownloadError::TooLarge { .. } => InboundAttachmentError::TooLarge {
            max_bytes: MAX_ATTACHMENT_FILE_BYTES,
        },
        CdnDownloadError::Empty => InboundAttachmentError::Empty,
        CdnDownloadError::Failed(detail) => InboundAttachmentError::DownloadFailed(detail),
    }
}

#[async_trait]
impl InboundAttachmentResolver for WeixinInboundResolver {
    async fn materialize(
        &self,
        _owner_user_id: &str,
        platform: PluginType,
        message_id: &str,
        attachment: &UnifiedAttachment,
    ) -> Result<MaterializedAttachment, InboundAttachmentError> {
        let encrypt_param = attachment
            .file_id
            .as_deref()
            .map(str::trim)
            .filter(|param| !param.is_empty())
            .ok_or(InboundAttachmentError::MissingFileId)?;

        // The download cap allows a full 20 MB file plus one AES block of
        // PKCS#7 padding; images are capped tighter (10 MB) by
        // `save_inbound_image` after decryption.
        let max_download = MAX_ATTACHMENT_FILE_BYTES.saturating_add(16);
        let ciphertext = self
            .api
            .download_cdn_media(encrypt_param, max_download)
            .await
            .map_err(map_download_error)?;

        let plaintext = match attachment.encryption_key.as_deref().and_then(crypto::parse_hex_aes_key) {
            Some(key) => crypto::decrypt_aes_ecb_pkcs7(&ciphertext, &key)
                .map_err(|error| InboundAttachmentError::DownloadFailed(format!("media decrypt failed: {error}")))?,
            // No key material: the legacy reference treats the payload as plaintext.
            None => ciphertext,
        };
        if plaintext.is_empty() {
            return Err(InboundAttachmentError::Empty);
        }

        if sniff_image_mime(&plaintext).is_some() {
            save_inbound_image(platform, message_id, encrypt_param, &plaintext).await
        } else {
            let file_name = attachment.file_name.as_deref().unwrap_or("attachment");
            save_inbound_file(platform, message_id, file_name, &plaintext).await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::extract::State;
    use axum::http::{StatusCode, Uri};
    use axum::response::IntoResponse;
    use axum::routing::get;
    use reqwest::Client;
    use std::sync::Mutex;

    #[derive(Clone)]
    struct MockCdn {
        status: StatusCode,
        body: Vec<u8>,
        captured: Arc<Mutex<Vec<String>>>,
    }

    async fn cdn_download(State(mock): State<MockCdn>, uri: Uri) -> impl IntoResponse {
        mock.captured.lock().unwrap().push(uri.to_string());
        (mock.status, mock.body.clone())
    }

    async fn spawn_mock_cdn(mock: MockCdn) -> String {
        let app = Router::new().route("/c2c/download", get(cdn_download)).with_state(mock);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://{addr}/c2c")
    }

    fn attachment(file_name: Option<&str>, encryption_key: Option<String>) -> UnifiedAttachment {
        UnifiedAttachment {
            file_id: Some("enc-param-1".into()),
            file_name: file_name.map(str::to_owned),
            mime_type: Some("image/jpeg".into()),
            file_size: None,
            url: None,
            encryption_key,
        }
    }

    const PNG_BYTES: &[u8] = &[0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 1, 2, 3];
    const PDF_BYTES: &[u8] = b"%PDF-1.4 test payload";

    #[tokio::test]
    async fn downloads_decrypts_and_saves_an_inbound_image() {
        let key = [0x11u8; 16];
        let ciphertext = crypto::encrypt_aes_ecb_pkcs7(PNG_BYTES, &key).expect("encrypt");
        let captured = Arc::new(Mutex::new(Vec::new()));
        let base = spawn_mock_cdn(MockCdn {
            status: StatusCode::OK,
            body: ciphertext,
            captured: Arc::clone(&captured),
        })
        .await;
        let api = Arc::new(WeixinApi::new(Client::new(), "https://example.invalid", "tok").with_cdn_base_url(&base));
        let resolver = WeixinInboundResolver::new(api);

        let saved = resolver
            .materialize(
                "user",
                PluginType::Weixin,
                "msg-img-1",
                &attachment(None, Some(hex::encode(key))),
            )
            .await
            .expect("materialize image");
        assert!(saved.file_name.starts_with("image_enc-param-1."), "{}", saved.file_name);
        assert_eq!(saved.mime_type, "image/png");
        assert_eq!(std::fs::read(&saved.path).unwrap(), PNG_BYTES);

        let requests = captured.lock().unwrap().clone();
        assert_eq!(requests.len(), 1);
        assert!(
            requests[0].contains("encrypted_query_param=enc-param-1"),
            "{:?}",
            requests[0]
        );

        tokio::fs::remove_dir_all(
            std::env::temp_dir()
                .join("aionui")
                .join("channel-inbound")
                .join("weixin")
                .join("msg-img-1"),
        )
        .await
        .expect("cleanup");
    }

    #[tokio::test]
    async fn downloads_decrypts_and_saves_an_inbound_file_with_its_name() {
        let key = [0x22u8; 16];
        let ciphertext = crypto::encrypt_aes_ecb_pkcs7(PDF_BYTES, &key).expect("encrypt");
        let base = spawn_mock_cdn(MockCdn {
            status: StatusCode::OK,
            body: ciphertext,
            captured: Arc::new(Mutex::new(Vec::new())),
        })
        .await;
        let api = Arc::new(WeixinApi::new(Client::new(), "https://example.invalid", "tok").with_cdn_base_url(&base));
        let resolver = WeixinInboundResolver::new(api);

        let saved = resolver
            .materialize(
                "user",
                PluginType::Weixin,
                "msg-file-1",
                &attachment(Some("report.pdf"), Some(hex::encode(key))),
            )
            .await
            .expect("materialize file");
        assert_eq!(saved.file_name, "file_report.pdf");
        assert_eq!(saved.mime_type, "application/octet-stream");
        assert_eq!(std::fs::read(&saved.path).unwrap(), PDF_BYTES);

        tokio::fs::remove_dir_all(
            std::env::temp_dir()
                .join("aionui")
                .join("channel-inbound")
                .join("weixin")
                .join("msg-file-1"),
        )
        .await
        .expect("cleanup");
    }

    #[tokio::test]
    async fn unencrypted_payload_is_saved_as_plaintext() {
        let base = spawn_mock_cdn(MockCdn {
            status: StatusCode::OK,
            body: PDF_BYTES.to_vec(),
            captured: Arc::new(Mutex::new(Vec::new())),
        })
        .await;
        let api = Arc::new(WeixinApi::new(Client::new(), "https://example.invalid", "tok").with_cdn_base_url(&base));
        let resolver = WeixinInboundResolver::new(api);

        let saved = resolver
            .materialize(
                "user",
                PluginType::Weixin,
                "msg-plain",
                &attachment(Some("a.pdf"), None),
            )
            .await
            .expect("materialize plaintext");
        assert_eq!(std::fs::read(&saved.path).unwrap(), PDF_BYTES);

        tokio::fs::remove_dir_all(
            std::env::temp_dir()
                .join("aionui")
                .join("channel-inbound")
                .join("weixin")
                .join("msg-plain"),
        )
        .await
        .expect("cleanup");
    }

    #[tokio::test]
    async fn maps_download_and_decrypt_failures_to_inbound_errors() {
        let captured = Arc::new(Mutex::new(Vec::new()));
        let error_base = spawn_mock_cdn(MockCdn {
            status: StatusCode::BAD_GATEWAY,
            body: b"upstream error".to_vec(),
            captured: Arc::clone(&captured),
        })
        .await;
        let api =
            Arc::new(WeixinApi::new(Client::new(), "https://example.invalid", "tok").with_cdn_base_url(&error_base));
        let resolver = WeixinInboundResolver::new(api);
        let err = resolver
            .materialize("user", PluginType::Weixin, "msg-err", &attachment(Some("a.pdf"), None))
            .await
            .unwrap_err();
        assert!(matches!(err, InboundAttachmentError::DownloadFailed(_)), "{err:?}");
        assert!(err.notice().contains("图片或文件下载失败"));

        let empty_base = spawn_mock_cdn(MockCdn {
            status: StatusCode::OK,
            body: Vec::new(),
            captured: Arc::new(Mutex::new(Vec::new())),
        })
        .await;
        let api =
            Arc::new(WeixinApi::new(Client::new(), "https://example.invalid", "tok").with_cdn_base_url(&empty_base));
        let err = WeixinInboundResolver::new(api)
            .materialize(
                "user",
                PluginType::Weixin,
                "msg-empty",
                &attachment(Some("a.pdf"), None),
            )
            .await
            .unwrap_err();
        assert_eq!(err, InboundAttachmentError::Empty);

        // Corrupted ciphertext (not a multiple of the AES block) fails decryption.
        let bad_cipher_base = spawn_mock_cdn(MockCdn {
            status: StatusCode::OK,
            body: vec![1, 2, 3],
            captured: Arc::new(Mutex::new(Vec::new())),
        })
        .await;
        let api = Arc::new(
            WeixinApi::new(Client::new(), "https://example.invalid", "tok").with_cdn_base_url(&bad_cipher_base),
        );
        let err = WeixinInboundResolver::new(api)
            .materialize(
                "user",
                PluginType::Weixin,
                "msg-bad",
                &attachment(Some("a.pdf"), Some(hex::encode([0x33u8; 16]))),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, InboundAttachmentError::DownloadFailed(_)), "{err:?}");

        let mut missing = attachment(None, None);
        missing.file_id = Some("   ".into());
        let api = Arc::new(WeixinApi::new(Client::new(), "https://example.invalid", "tok"));
        let err = WeixinInboundResolver::new(api)
            .materialize("user", PluginType::Weixin, "msg-missing", &missing)
            .await
            .unwrap_err();
        assert_eq!(err, InboundAttachmentError::MissingFileId);
    }

    #[tokio::test]
    async fn download_streaming_cap_maps_to_too_large() {
        let base = spawn_mock_cdn(MockCdn {
            status: StatusCode::OK,
            body: vec![7u8; 64],
            captured: Arc::new(Mutex::new(Vec::new())),
        })
        .await;
        let api = WeixinApi::new(Client::new(), "https://example.invalid", "tok").with_cdn_base_url(&base);
        let err = api.download_cdn_media("enc-param-1", 8).await.unwrap_err();
        assert_eq!(err, CdnDownloadError::TooLarge { max_bytes: 8 });
        assert_eq!(
            map_download_error(CdnDownloadError::TooLarge { max_bytes: 8 }),
            InboundAttachmentError::TooLarge {
                max_bytes: MAX_ATTACHMENT_FILE_BYTES
            }
        );
    }
}
