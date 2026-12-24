//! Lark inbound media resolver (BUG-189).
//!
//! Downloads an image referenced by an incoming message (`image_key` is the
//! `file_key` for `GET /im/v1/messages/{message_id}/resources/{file_key}
//! ?type=image`) and saves it under the managed `temp_dir()/aionui` upload
//! root so the channel orchestrator can pass it to the agent as a
//! [`ChatFileRef::Upload`](aionui_api_types::ChatFileRef).

use std::sync::Arc;

use async_trait::async_trait;

use crate::attachment::MAX_ATTACHMENT_IMAGE_BYTES;
use crate::inbound::{InboundAttachmentError, InboundAttachmentResolver, MaterializedAttachment, save_inbound_image};
use crate::types::{PluginType, UnifiedAttachment};

use super::api::{LarkApi, ResourceDownloadError};

/// Turns a Lark message image into a local file under the managed upload root.
pub(crate) struct LarkInboundResolver {
    api: Arc<LarkApi>,
}

impl LarkInboundResolver {
    pub(crate) fn new(api: Arc<LarkApi>) -> Self {
        Self { api }
    }
}

#[async_trait]
impl InboundAttachmentResolver for LarkInboundResolver {
    async fn materialize(
        &self,
        _owner_user_id: &str,
        platform: PluginType,
        message_id: &str,
        attachment: &UnifiedAttachment,
    ) -> Result<MaterializedAttachment, InboundAttachmentError> {
        // Only image attachments are in scope for BUG-189; file/audio messages
        // keep surfacing a friendly notice until they get their own resolver.
        let is_image = attachment
            .mime_type
            .as_deref()
            .is_some_and(|mime| mime.to_ascii_lowercase().starts_with("image/"));
        if !is_image {
            return Err(InboundAttachmentError::UnsupportedType(format!(
                "non-image attachment mime={:?}",
                attachment.mime_type
            )));
        }
        let file_key = attachment
            .file_id
            .as_deref()
            .map(str::trim)
            .filter(|key| !key.is_empty())
            .ok_or(InboundAttachmentError::MissingFileId)?;
        if message_id.trim().is_empty() {
            return Err(InboundAttachmentError::DownloadFailed(
                "missing message id for resource download".to_owned(),
            ));
        }

        let resource = self
            .api
            .download_message_resource(message_id, file_key, "image", MAX_ATTACHMENT_IMAGE_BYTES)
            .await
            .map_err(|err| match err {
                ResourceDownloadError::TooLarge { max_bytes } => InboundAttachmentError::TooLarge { max_bytes },
                ResourceDownloadError::Empty => InboundAttachmentError::Empty,
                other => InboundAttachmentError::DownloadFailed(other.to_string()),
            })?;

        save_inbound_image(platform, message_id, file_key, &resource.bytes).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::http::{HeaderMap, StatusCode, Uri};
    use axum::response::IntoResponse;
    use axum::routing::{get, post};
    use reqwest::Client;
    use serde_json::{Value, json};
    use std::sync::Mutex;

    use crate::plugins::lark::api::LarkDomain;

    #[derive(Clone)]
    struct MockLark {
        status: StatusCode,
        body: Vec<u8>,
        captured: Arc<Mutex<Vec<(String, String)>>>,
    }

    async fn mock_token() -> axum::Json<Value> {
        axum::Json(json!({"code": 0, "msg": "ok", "tenant_access_token": "t-1", "expire": 7200}))
    }

    async fn mock_resource(
        axum::extract::State(mock): axum::extract::State<MockLark>,
        uri: Uri,
        headers: HeaderMap,
    ) -> impl IntoResponse {
        mock.captured.lock().unwrap().push((
            uri.to_string(),
            headers
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_owned(),
        ));
        let mut response = (mock.status, mock.body.clone()).into_response();
        response
            .headers_mut()
            .insert("content-type", axum::http::HeaderValue::from_static("image/png"));
        response
    }

    async fn spawn_mock(mock: MockLark) -> String {
        let app = Router::new()
            .route("/auth/v3/tenant_access_token/internal", post(mock_token))
            .route("/im/v1/messages/{message_id}/resources/{file_key}", get(mock_resource))
            .with_state(mock);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://{addr}")
    }

    fn image_attachment(file_id: Option<&str>) -> UnifiedAttachment {
        UnifiedAttachment {
            file_id: file_id.map(str::to_owned),
            file_name: None,
            mime_type: Some("image/jpeg".to_owned()),
            file_size: None,
            url: None,
            encryption_key: None,
        }
    }

    const PNG_BYTES: &[u8] = &[0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 9, 8, 7];

    #[tokio::test]
    async fn materialize_downloads_and_saves_lark_image() {
        let message_id = format!("om_bug189_{}", std::process::id());
        let mock = MockLark {
            status: StatusCode::OK,
            body: PNG_BYTES.to_vec(),
            captured: Arc::new(Mutex::new(Vec::new())),
        };
        let captured = Arc::clone(&mock.captured);
        let base = spawn_mock(mock).await;
        let api = Arc::new(LarkApi::with_open_api_base(
            Client::new(),
            "cli_1",
            "secret_1",
            LarkDomain::Feishu,
            base,
        ));
        let resolver = LarkInboundResolver::new(api);

        let saved = resolver
            .materialize(
                "owner",
                PluginType::Lark,
                &message_id,
                &image_attachment(Some("img_key_1")),
            )
            .await
            .unwrap();
        assert!(saved.path.is_file(), "saved file must exist: {:?}", saved.path);
        assert_eq!(std::fs::read(&saved.path).unwrap(), PNG_BYTES);
        assert_eq!(
            saved.mime_type, "image/png",
            "magic bytes win over the hard-coded image/jpeg"
        );
        assert!(
            saved
                .path
                .starts_with(std::env::temp_dir().join("aionui").join("channel-inbound").join("lark")),
            "saved under managed upload root: {:?}",
            saved.path
        );

        {
            let captured = captured.lock().unwrap();
            let (uri, auth) = captured.iter().find(|(uri, _)| uri.contains("/resources/")).unwrap();
            assert_eq!(
                uri,
                &format!("/im/v1/messages/{message_id}/resources/img_key_1?type=image")
            );
            assert_eq!(auth, "Bearer t-1");
        }

        let _ = tokio::fs::remove_dir_all(
            std::env::temp_dir()
                .join("aionui")
                .join("channel-inbound")
                .join("lark")
                .join(&message_id),
        )
        .await;
    }

    #[tokio::test]
    async fn materialize_rejects_missing_image_key_without_network() {
        // Unreachable base: a network attempt would fail with DownloadFailed
        // instead of the MissingFileId we are asserting.
        let api = Arc::new(LarkApi::with_open_api_base(
            Client::new(),
            "cli_1",
            "secret_1",
            LarkDomain::Feishu,
            "http://127.0.0.1:1",
        ));
        let resolver = LarkInboundResolver::new(api);
        for file_id in [None, Some(""), Some("   ")] {
            let err = resolver
                .materialize("owner", PluginType::Lark, "om_1", &image_attachment(file_id))
                .await
                .unwrap_err();
            assert_eq!(err, InboundAttachmentError::MissingFileId);
            assert!(err.notice().contains("图片或文件信息缺失"));
        }
    }

    #[tokio::test]
    async fn materialize_rejects_non_image_attachment() {
        let api = Arc::new(LarkApi::with_open_api_base(
            Client::new(),
            "cli_1",
            "secret_1",
            LarkDomain::Feishu,
            "http://127.0.0.1:1",
        ));
        let resolver = LarkInboundResolver::new(api);
        let doc = UnifiedAttachment {
            file_id: Some("file_1".into()),
            file_name: Some("doc.pdf".into()),
            mime_type: None,
            file_size: None,
            url: None,
            encryption_key: None,
        };
        let err = resolver
            .materialize("owner", PluginType::Lark, "om_1", &doc)
            .await
            .unwrap_err();
        assert!(matches!(err, InboundAttachmentError::UnsupportedType(_)));
    }

    #[tokio::test]
    async fn materialize_maps_download_api_error_to_friendly_class() {
        let mock = MockLark {
            status: StatusCode::BAD_REQUEST,
            body: br#"{"code":230001,"msg":"invalid message id"}"#.to_vec(),
            captured: Arc::new(Mutex::new(Vec::new())),
        };
        let base = spawn_mock(mock).await;
        let api = Arc::new(LarkApi::with_open_api_base(
            Client::new(),
            "cli_1",
            "secret_1",
            LarkDomain::Feishu,
            base,
        ));
        let resolver = LarkInboundResolver::new(api);
        let err = resolver
            .materialize(
                "owner",
                PluginType::Lark,
                "om_bad",
                &image_attachment(Some("img_key_1")),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, InboundAttachmentError::DownloadFailed(_)), "{err:?}");
        assert_eq!(err.notice(), "⚠️ 图片或文件下载失败，请稍后重试");
    }

    #[tokio::test]
    async fn materialize_rejects_non_image_bytes() {
        let mock = MockLark {
            status: StatusCode::OK,
            body: b"<html>error page</html>".to_vec(),
            captured: Arc::new(Mutex::new(Vec::new())),
        };
        let base = spawn_mock(mock).await;
        let api = Arc::new(LarkApi::with_open_api_base(
            Client::new(),
            "cli_1",
            "secret_1",
            LarkDomain::Feishu,
            base,
        ));
        let resolver = LarkInboundResolver::new(api);
        let err = resolver
            .materialize("owner", PluginType::Lark, "om_1", &image_attachment(Some("img_key_1")))
            .await
            .unwrap_err();
        assert!(matches!(err, InboundAttachmentError::UnsupportedType(_)));
    }
}
