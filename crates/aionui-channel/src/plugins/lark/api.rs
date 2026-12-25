use std::sync::Arc;
use std::time::{Duration, Instant};

use reqwest::Client;
use tokio::sync::RwLock;
use tracing::{debug, info, warn};

use crate::error::ChannelError;

use super::types::{
    BotInfoData, BotInfoResponse, GenericResponse, SendCardRequest, SendMessageData, SendMessageResponse,
    TenantAccessTokenRequest, TenantAccessTokenResponse, UpdateCardRequest, UploadFileResponse, UploadImageResponse,
    WsEndpointData, WsEndpointRequest, WsEndpointResponse,
};

/// Lark Open Platform domain — Feishu (China) vs Lark (international).
///
/// Feishu and Lark share the same Open Platform API surface; only the host
/// differs. The active domain is selected from stored credentials.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LarkDomain {
    Feishu,
    Lark,
}

impl LarkDomain {
    /// Map a stored credential value to a domain.
    /// Absent or unrecognized => Feishu (backward-compatible default).
    pub fn from_config(value: Option<&str>) -> Self {
        match value {
            Some("lark") => Self::Lark,
            _ => Self::Feishu,
        }
    }

    /// Base host (used by the WebSocket endpoint request).
    pub fn base(&self) -> &'static str {
        match self {
            Self::Feishu => "https://open.feishu.cn",
            Self::Lark => "https://open.larksuite.com",
        }
    }

    /// Open API base (host + `/open-apis`).
    pub fn open_api_base(&self) -> &'static str {
        match self {
            Self::Feishu => "https://open.feishu.cn/open-apis",
            Self::Lark => "https://open.larksuite.com/open-apis",
        }
    }
}

/// Token refresh margin — refresh 5 minutes before expiry.
const TOKEN_REFRESH_MARGIN: Duration = Duration::from_secs(5 * 60);

/// Bytes downloaded from a Lark message resource (image/file).
#[derive(Debug)]
pub(crate) struct DownloadedResource {
    pub bytes: Vec<u8>,
}

/// Failure classes for [`LarkApi::download_message_resource`].
#[derive(Debug, thiserror::Error)]
pub(crate) enum ResourceDownloadError {
    #[error("Lark resource request failed: {0}")]
    Request(String),
    #[error("Lark resource exceeds {max_bytes} bytes")]
    TooLarge { max_bytes: usize },
    #[error("Lark resource is empty")]
    Empty,
    #[error("Lark resource API error (status={status}, code={code:?}): {msg}")]
    Api {
        status: u16,
        code: Option<i64>,
        msg: String,
    },
}

#[derive(Debug, serde::Deserialize)]
struct LarkResourceErrorBody {
    code: Option<i64>,
    msg: Option<String>,
}

/// Cached tenant access token with expiry tracking.
struct TokenCache {
    token: String,
    acquired_at: Instant,
    expires_in: Duration,
}

impl TokenCache {
    fn is_expired(&self) -> bool {
        self.is_expired_at(Instant::now())
    }

    /// Expiry check at an explicit observation time (tests advance `now` by
    /// addition instead of subtracting the TTL from `Instant::now()`, which
    /// underflows on freshly booted hosts).
    fn is_expired_at(&self, now: Instant) -> bool {
        now.saturating_duration_since(self.acquired_at) + TOKEN_REFRESH_MARGIN >= self.expires_in
    }
}

/// HTTP client for the Lark Open Platform API.
///
/// Manages tenant access token lifecycle (auto-refresh) and provides
/// typed methods for bot info, WebSocket endpoint, send/edit messages.
pub(crate) struct LarkApi {
    client: Client,
    app_id: String,
    app_secret: String,
    domain: LarkDomain,
    /// Open API base (`<scheme>://<host>/open-apis`). Matches
    /// `domain.open_api_base()` in production; overridable for local mock tests.
    open_api_base: String,
    token_cache: Arc<RwLock<Option<TokenCache>>>,
}

impl LarkApi {
    /// Create a new Lark API client for the given domain (Feishu or Lark).
    pub fn new(client: Client, app_id: &str, app_secret: &str, domain: LarkDomain) -> Self {
        let open_api_base = domain.open_api_base().to_owned();
        Self {
            client,
            app_id: app_id.to_string(),
            app_secret: app_secret.to_string(),
            domain,
            open_api_base,
            token_cache: Arc::new(RwLock::new(None)),
        }
    }

    /// Test constructor pointing at a local mock server base URL.
    #[cfg(test)]
    pub(crate) fn with_open_api_base(
        client: Client,
        app_id: &str,
        app_secret: &str,
        domain: LarkDomain,
        open_api_base: impl Into<String>,
    ) -> Self {
        let mut api = Self::new(client, app_id, app_secret, domain);
        api.open_api_base = open_api_base.into();
        api
    }

    /// Get a valid tenant access token, refreshing if needed.
    async fn get_token(&self) -> Result<String, ChannelError> {
        // Fast path: check if cached token is still valid
        {
            let cache = self.token_cache.read().await;
            if let Some(ref tc) = *cache
                && !tc.is_expired()
            {
                return Ok(tc.token.clone());
            }
        }

        // Slow path: refresh the token
        self.refresh_token().await
    }

    /// Request a new tenant access token from Lark.
    async fn refresh_token(&self) -> Result<String, ChannelError> {
        let url = format!("{}/auth/v3/tenant_access_token/internal", self.open_api_base);
        let body = TenantAccessTokenRequest {
            app_id: self.app_id.clone(),
            app_secret: self.app_secret.clone(),
        };

        let resp: TenantAccessTokenResponse = self
            .client
            .post(&url)
            .json(&body)
            .send()
            .await
            .map_err(|e| ChannelError::ConnectionFailed(format!("Lark token request failed: {e}")))?
            .json()
            .await
            .map_err(|e| ChannelError::ConnectionFailed(format!("Lark token parse failed: {e}")))?;

        if resp.code != 0 {
            return Err(ChannelError::ConnectionFailed(format!(
                "Lark token error (code={}): {}",
                resp.code, resp.msg
            )));
        }

        let token = resp
            .tenant_access_token
            .ok_or_else(|| ChannelError::ConnectionFailed("Lark token response missing token".into()))?;

        let expires_in = Duration::from_secs(resp.expire.unwrap_or(7200) as u64);

        debug!(expires_in_secs = expires_in.as_secs(), "Lark token refreshed");

        let mut cache = self.token_cache.write().await;
        *cache = Some(TokenCache {
            token: token.clone(),
            acquired_at: Instant::now(),
            expires_in,
        });

        Ok(token)
    }

    /// Get bot identity information.
    pub async fn get_bot_info(&self) -> Result<BotInfoData, ChannelError> {
        let token = self.get_token().await?;
        let url = format!("{}/bot/v3/info", self.open_api_base);

        let resp: BotInfoResponse = self
            .client
            .get(&url)
            .header("Authorization", format!("Bearer {token}"))
            .send()
            .await
            .map_err(|e| ChannelError::PlatformApi(format!("Lark bot info request failed: {e}")))?
            .json()
            .await
            .map_err(|e| ChannelError::PlatformApi(format!("Lark bot info parse failed: {e}")))?;

        if resp.code != 0 {
            return Err(ChannelError::ConnectionFailed(format!(
                "Lark bot info error (code={}): {}",
                resp.code, resp.msg
            )));
        }

        resp.bot
            .ok_or_else(|| ChannelError::PlatformApi("Lark bot info returned no data".into()))
    }

    /// Get the WebSocket endpoint URL for long connection.
    ///
    /// Note: This endpoint uses AppID/AppSecret in the request body for auth,
    /// NOT the Bearer token used by other Lark APIs.
    pub async fn get_ws_endpoint(&self) -> Result<WsEndpointData, ChannelError> {
        let url = format!("{}/callback/ws/endpoint", self.domain.base());

        let body = WsEndpointRequest {
            app_id: self.app_id.clone(),
            app_secret: self.app_secret.clone(),
        };

        let raw_resp = self
            .client
            .post(&url)
            .header("locale", "zh")
            .json(&body)
            .send()
            .await
            .map_err(|e| ChannelError::ConnectionFailed(format!("Lark WS endpoint request failed: {e}")))?;

        let status = raw_resp.status();
        let body_text = raw_resp
            .text()
            .await
            .map_err(|e| ChannelError::ConnectionFailed(format!("Lark WS endpoint read body failed: {e}")))?;

        debug!(status = %status, body_len = body_text.len(), "Lark WS endpoint response received");

        let resp: WsEndpointResponse = serde_json::from_str(&body_text)
            .map_err(|e| ChannelError::ConnectionFailed(format!("Lark WS endpoint parse failed: {e}")))?;

        if resp.code != 0 {
            return Err(ChannelError::ConnectionFailed(format!(
                "Lark WS endpoint error (code={}): {}",
                resp.code, resp.msg
            )));
        }

        resp.data
            .ok_or_else(|| ChannelError::ConnectionFailed("Lark WS endpoint returned no URL".into()))
    }

    /// Send an interactive card message to a chat.
    ///
    /// Uses `receive_id_type=chat_id` to address by chat ID.
    /// Returns the message ID of the sent card.
    pub async fn send_card(
        &self,
        chat_id: &str,
        card_content: &str,
        uuid: Option<&str>,
    ) -> Result<SendMessageData, ChannelError> {
        let token = self.get_token().await?;
        let url = format!("{}/im/v1/messages?receive_id_type=chat_id", self.open_api_base);

        debug!(chat_id, has_uuid = uuid.is_some(), "Sending Lark card message");
        let body = SendCardRequest {
            receive_id: chat_id.to_string(),
            msg_type: "interactive".into(),
            content: card_content.to_string(),
            uuid: uuid.map(str::to_owned),
        };

        let resp: SendMessageResponse = self
            .client
            .post(&url)
            .header("Authorization", format!("Bearer {token}"))
            .json(&body)
            .send()
            .await
            .map_err(|e| ChannelError::MessageSendFailed(format!("Lark send card request failed: {e}")))?
            .json()
            .await
            .map_err(|e| ChannelError::MessageSendFailed(format!("Lark send card parse failed: {e}")))?;

        if resp.code != 0 {
            return Err(ChannelError::MessageSendFailed(format!(
                "Lark send card error (code={}): {}",
                resp.code, resp.msg
            )));
        }

        let data = resp
            .data
            .ok_or_else(|| ChannelError::MessageSendFailed("Lark send card returned no data".into()))?;
        // Info, not debug: production runs at info, and a duplicate push is
        // reconciled by message_id. Never log the card body (user content).
        info!(chat_id, message_id = %data.message_id, "Lark card message sent");
        Ok(data)
    }

    /// Upload a file to Lark (`POST /im/v1/files`), returning its `file_key`.
    ///
    /// `file_type` is one of Lark's fixed categories (`opus`/`mp4`/`pdf`/`doc`/
    /// `xls`/`ppt`/`stream`); `file_name` must contain the extension. Uses a
    /// 60s timeout (larger than the 30s client default) and never logs content.
    pub async fn upload_file(&self, file_name: &str, file_type: &str, bytes: Vec<u8>) -> Result<String, ChannelError> {
        let size = bytes.len();
        let token = self.get_token().await?;
        let url = format!("{}/im/v1/files", self.open_api_base);
        let form = reqwest::multipart::Form::new()
            .text("file_type", file_type.to_owned())
            .text("file_name", file_name.to_owned())
            .part(
                "file",
                reqwest::multipart::Part::bytes(bytes).file_name(file_name.to_owned()),
            );
        let resp: UploadFileResponse = self
            .client
            .post(&url)
            .timeout(Duration::from_secs(60))
            .header("Authorization", format!("Bearer {token}"))
            .multipart(form)
            .send()
            .await
            .map_err(|e| ChannelError::PlatformApi(format!("Lark upload file request failed: {e}")))?
            .json()
            .await
            .map_err(|e| ChannelError::PlatformApi(format!("Lark upload file parse failed: {e}")))?;
        if resp.code != 0 {
            warn!(code = resp.code, msg = %resp.msg, size, "Lark upload file error");
            return Err(ChannelError::PlatformApi(format!(
                "Lark upload file error (code={}): {}",
                resp.code, resp.msg
            )));
        }
        let key = resp
            .data
            .map(|data| data.file_key)
            .filter(|key| !key.is_empty())
            .ok_or_else(|| ChannelError::PlatformApi("Lark upload file returned no file_key".into()))?;
        info!(file_type, size, "Lark file uploaded");
        Ok(key)
    }

    /// Upload an image to Lark (`POST /im/v1/images`), returning `image_key`.
    pub async fn upload_image(&self, image_type: &str, bytes: Vec<u8>) -> Result<String, ChannelError> {
        let size = bytes.len();
        let token = self.get_token().await?;
        let url = format!("{}/im/v1/images", self.open_api_base);
        let form = reqwest::multipart::Form::new()
            .text("image_type", image_type.to_owned())
            .part(
                "image",
                reqwest::multipart::Part::bytes(bytes).file_name("image".to_owned()),
            );
        let resp: UploadImageResponse = self
            .client
            .post(&url)
            .timeout(Duration::from_secs(60))
            .header("Authorization", format!("Bearer {token}"))
            .multipart(form)
            .send()
            .await
            .map_err(|e| ChannelError::PlatformApi(format!("Lark upload image request failed: {e}")))?
            .json()
            .await
            .map_err(|e| ChannelError::PlatformApi(format!("Lark upload image parse failed: {e}")))?;
        if resp.code != 0 {
            warn!(code = resp.code, msg = %resp.msg, size, "Lark upload image error");
            return Err(ChannelError::PlatformApi(format!(
                "Lark upload image error (code={}): {}",
                resp.code, resp.msg
            )));
        }
        let key = resp
            .data
            .map(|data| data.image_key)
            .filter(|key| !key.is_empty())
            .ok_or_else(|| ChannelError::PlatformApi("Lark upload image returned no image_key".into()))?;
        info!(image_type, size, "Lark image uploaded");
        Ok(key)
    }

    async fn send_message_raw(
        &self,
        chat_id: &str,
        msg_type: &str,
        content: &str,
        uuid: Option<&str>,
    ) -> Result<SendMessageData, ChannelError> {
        let token = self.get_token().await?;
        let url = format!("{}/im/v1/messages?receive_id_type=chat_id", self.open_api_base);
        let body = SendCardRequest {
            receive_id: chat_id.to_string(),
            msg_type: msg_type.to_string(),
            content: content.to_string(),
            uuid: uuid.map(str::to_owned),
        };
        let resp: SendMessageResponse = self
            .client
            .post(&url)
            .header("Authorization", format!("Bearer {token}"))
            .json(&body)
            .send()
            .await
            .map_err(|e| ChannelError::MessageSendFailed(format!("Lark send {msg_type} message request failed: {e}")))?
            .json()
            .await
            .map_err(|e| ChannelError::MessageSendFailed(format!("Lark send {msg_type} message parse failed: {e}")))?;
        if resp.code != 0 {
            warn!(chat_id, msg_type, code = resp.code, msg = %resp.msg, "Lark message send error");
            return Err(ChannelError::MessageSendFailed(format!(
                "Lark send {msg_type} message error (code={}): {}",
                resp.code, resp.msg
            )));
        }
        let data = resp
            .data
            .ok_or_else(|| ChannelError::MessageSendFailed(format!("Lark send {msg_type} message returned no data")))?;
        info!(chat_id, msg_type, message_id = %data.message_id, "Lark message sent");
        Ok(data)
    }

    /// Send a file message referencing an uploaded `file_key`.
    pub async fn send_file_message(
        &self,
        chat_id: &str,
        file_key: &str,
        uuid: Option<&str>,
    ) -> Result<SendMessageData, ChannelError> {
        let content = serde_json::json!({ "file_key": file_key }).to_string();
        self.send_message_raw(chat_id, "file", &content, uuid).await
    }

    /// Send an image message referencing an uploaded `image_key`.
    pub async fn send_image_message(
        &self,
        chat_id: &str,
        image_key: &str,
        uuid: Option<&str>,
    ) -> Result<SendMessageData, ChannelError> {
        let content = serde_json::json!({ "image_key": image_key }).to_string();
        self.send_message_raw(chat_id, "image", &content, uuid).await
    }

    /// Download a resource attached to a message (BUG-189).
    ///
    /// Lark Open Platform: `GET /open-apis/im/v1/messages/{message_id}/
    /// resources/{file_key}?type=image|file` ("获取消息中的资源文件", source:
    /// Feishu/Lark Open Platform IM v1 resource API, verified against the
    /// documented path shape; not exercised against a live tenant in tests).
    /// `image_key` from an image message is the `file_key` here.
    ///
    /// Enforces `max_bytes` while streaming so an oversized resource never
    /// buffers unbounded. The response body is never logged.
    pub async fn download_message_resource(
        &self,
        message_id: &str,
        file_key: &str,
        resource_type: &str,
        max_bytes: usize,
    ) -> Result<DownloadedResource, ResourceDownloadError> {
        let token = self
            .get_token()
            .await
            .map_err(|e| ResourceDownloadError::Request(e.to_string()))?;
        // Percent-encode the identifiers as path segments.
        let mut url = reqwest::Url::parse(&format!("{}/im/v1/messages", self.open_api_base))
            .map_err(|e| ResourceDownloadError::Request(format!("invalid open api base: {e}")))?;
        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|_| ResourceDownloadError::Request("open api base cannot hold path segments".into()))?;
            segments.push(message_id).push("resources").push(file_key);
        }
        url.query_pairs_mut().append_pair("type", resource_type);

        let mut resp = self
            .client
            .get(url)
            .timeout(Duration::from_secs(60))
            .header("Authorization", format!("Bearer {token}"))
            .send()
            .await
            .map_err(|e| ResourceDownloadError::Request(format!("Lark resource request failed: {e}")))?;

        let status = resp.status();
        let content_type = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);

        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            let parsed: Option<LarkResourceErrorBody> = serde_json::from_str(&body).ok();
            let code = parsed.as_ref().and_then(|p| p.code);
            let msg = parsed
                .as_ref()
                .and_then(|p| p.msg.clone())
                .unwrap_or_else(|| format!("HTTP {}", status.as_u16()));
            return Err(ResourceDownloadError::Api {
                status: status.as_u16(),
                code,
                msg,
            });
        }

        // Lark may return an API error JSON with HTTP 200 on some endpoints.
        if content_type
            .as_deref()
            .is_some_and(|ct| ct.to_ascii_lowercase().contains("json"))
        {
            let body = resp.text().await.unwrap_or_default();
            let parsed: Option<LarkResourceErrorBody> = serde_json::from_str(&body).ok();
            return Err(ResourceDownloadError::Api {
                status: status.as_u16(),
                code: parsed.as_ref().and_then(|p| p.code),
                msg: parsed
                    .and_then(|p| p.msg)
                    .unwrap_or_else(|| "unexpected JSON response".to_owned()),
            });
        }

        if let Some(length) = resp.content_length()
            && length > max_bytes as u64
        {
            return Err(ResourceDownloadError::TooLarge { max_bytes });
        }

        let mut bytes = Vec::new();
        while let Some(chunk) = resp
            .chunk()
            .await
            .map_err(|e| ResourceDownloadError::Request(format!("Lark resource read failed: {e}")))?
        {
            if bytes.len().saturating_add(chunk.len()) > max_bytes {
                return Err(ResourceDownloadError::TooLarge { max_bytes });
            }
            bytes.extend_from_slice(&chunk);
        }
        if bytes.is_empty() {
            return Err(ResourceDownloadError::Empty);
        }
        info!(
            message_id,
            resource_type,
            bytes = bytes.len(),
            content_type = ?content_type,
            "Lark message resource downloaded"
        );
        Ok(DownloadedResource { bytes })
    }

    /// Update (patch) an existing interactive card message.
    pub async fn update_card(&self, message_id: &str, card_content: &str) -> Result<(), ChannelError> {
        let token = self.get_token().await?;
        let url = format!("{}/im/v1/messages/{message_id}", self.open_api_base);

        debug!(message_id, "Updating Lark card message");

        let body = UpdateCardRequest {
            content: card_content.to_string(),
        };

        let resp: GenericResponse = self
            .client
            .patch(&url)
            .header("Authorization", format!("Bearer {token}"))
            .json(&body)
            .send()
            .await
            .map_err(|e| ChannelError::MessageSendFailed(format!("Lark update card request failed: {e}")))?
            .json()
            .await
            .map_err(|e| ChannelError::MessageSendFailed(format!("Lark update card parse failed: {e}")))?;

        if resp.code != 0 {
            warn!(code = resp.code, msg = resp.msg, "Lark update card error");
            return Err(ChannelError::MessageSendFailed(format!(
                "Lark update card error (code={}): {}",
                resp.code, resp.msg
            )));
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn api_stores_credentials() {
        let client = Client::new();
        let api = LarkApi::new(client, "cli_123", "secret_456", LarkDomain::Feishu);
        assert_eq!(api.app_id, "cli_123");
        assert_eq!(api.app_secret, "secret_456");
    }

    #[test]
    fn token_cache_not_expired() {
        let now = Instant::now();
        let cache = TokenCache {
            token: "test".into(),
            acquired_at: now,
            expires_in: Duration::from_secs(7200),
        };
        assert!(!cache.is_expired_at(now));
    }

    #[test]
    fn token_cache_expired() {
        let now = Instant::now();
        let cache = TokenCache {
            token: "test".into(),
            acquired_at: now,
            expires_in: Duration::from_secs(7200),
        };
        assert!(cache.is_expired_at(now + Duration::from_secs(7200)));
    }

    #[test]
    fn token_cache_near_expiry() {
        // 6900s after acquisition with a 7200s TTL — within the 5min margin.
        let now = Instant::now();
        let cache = TokenCache {
            token: "test".into(),
            acquired_at: now,
            expires_in: Duration::from_secs(7200),
        };
        assert!(cache.is_expired_at(now + Duration::from_secs(6900)));
    }

    // --- Region selection (Feishu vs Lark international) ---

    #[test]
    fn larkdomain_from_config_maps_values() {
        assert_eq!(LarkDomain::from_config(Some("lark")), LarkDomain::Lark);
        assert_eq!(LarkDomain::from_config(Some("feishu")), LarkDomain::Feishu);
        // Absent => default Feishu (backward-compatible with existing users)
        assert_eq!(LarkDomain::from_config(None), LarkDomain::Feishu);
        // Unknown value => safe fallback to Feishu
        assert_eq!(LarkDomain::from_config(Some("bogus")), LarkDomain::Feishu);
    }

    #[test]
    fn larkdomain_urls() {
        assert_eq!(LarkDomain::Feishu.base(), "https://open.feishu.cn");
        assert_eq!(LarkDomain::Feishu.open_api_base(), "https://open.feishu.cn/open-apis");
        assert_eq!(LarkDomain::Lark.base(), "https://open.larksuite.com");
        assert_eq!(LarkDomain::Lark.open_api_base(), "https://open.larksuite.com/open-apis");
    }

    #[test]
    fn api_stores_domain() {
        let api = LarkApi::new(Client::new(), "cli_123", "secret_456", LarkDomain::Lark);
        assert_eq!(api.domain, LarkDomain::Lark);
    }

    // --- BUG-152: upload + file/image message mock tests ---

    use axum::Router;
    use axum::body::Bytes;
    use axum::extract::State;
    use axum::http::HeaderMap;
    use axum::routing::post;
    use serde_json::{Value, json};
    use std::sync::Mutex;

    #[derive(Clone, Default)]
    struct MockLark {
        captured: Arc<Mutex<Vec<(String, String, String)>>>,
        upload_code: i32,
        send_code: i32,
    }

    impl MockLark {
        fn new() -> Self {
            Self::default()
        }
    }

    async fn mock_token() -> axum::Json<Value> {
        axum::Json(json!({"code": 0, "msg": "ok", "tenant_access_token": "t-1", "expire": 7200}))
    }

    async fn mock_upload_file(
        State(mock): State<MockLark>,
        uri: axum::http::Uri,
        headers: HeaderMap,
        body: Bytes,
    ) -> axum::Json<Value> {
        mock.captured.lock().unwrap().push((
            uri.to_string(),
            headers
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_owned(),
            String::from_utf8_lossy(&body).into_owned(),
        ));
        if mock.upload_code != 0 {
            return axum::Json(json!({"code": mock.upload_code, "msg": "permission denied"}));
        }
        axum::Json(json!({"code": 0, "msg": "ok", "data": {"file_key": "file_key_1"}}))
    }

    async fn mock_upload_image(
        State(mock): State<MockLark>,
        uri: axum::http::Uri,
        headers: HeaderMap,
        body: Bytes,
    ) -> axum::Json<Value> {
        mock.captured.lock().unwrap().push((
            uri.to_string(),
            headers
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_owned(),
            String::from_utf8_lossy(&body).into_owned(),
        ));
        if mock.upload_code != 0 {
            return axum::Json(json!({"code": mock.upload_code, "msg": "permission denied"}));
        }
        axum::Json(json!({"code": 0, "msg": "ok", "data": {"image_key": "image_key_1"}}))
    }

    async fn mock_send_message(
        State(mock): State<MockLark>,
        uri: axum::http::Uri,
        headers: HeaderMap,
        body: Bytes,
    ) -> axum::Json<Value> {
        mock.captured.lock().unwrap().push((
            uri.to_string(),
            headers
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_owned(),
            String::from_utf8_lossy(&body).into_owned(),
        ));
        if mock.send_code != 0 {
            return axum::Json(json!({"code": mock.send_code, "msg": "rate limited"}));
        }
        axum::Json(json!({"code": 0, "msg": "ok", "data": {"message_id": "om_1"}}))
    }

    async fn spawn_mock(mock: MockLark) -> String {
        let app = Router::new()
            .route("/auth/v3/tenant_access_token/internal", post(mock_token))
            .route("/im/v1/files", post(mock_upload_file))
            .route("/im/v1/images", post(mock_upload_image))
            .route("/im/v1/messages", post(mock_send_message))
            .with_state(mock);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://{addr}")
    }

    fn mock_api(base: String) -> LarkApi {
        LarkApi::with_open_api_base(Client::new(), "cli_1", "secret_1", LarkDomain::Feishu, base)
    }

    #[tokio::test]
    async fn upload_file_sends_multipart_fields_and_bearer_token() {
        let mock = MockLark::new();
        let base = spawn_mock(mock.clone()).await;
        let api = mock_api(base);
        let key = api
            .upload_file("report.docx", "doc", b"hello-docx".to_vec())
            .await
            .unwrap();
        assert_eq!(key, "file_key_1");
        let captured = mock.captured.lock().unwrap();
        // First request is the token fetch, second is the upload.
        let (uri, auth, body) = captured.iter().find(|(uri, _, _)| uri == "/im/v1/files").unwrap();
        assert_eq!(uri, "/im/v1/files");
        assert_eq!(auth, "Bearer t-1");
        assert!(body.contains("name=\"file_type\""), "{body}");
        assert!(body.contains("\r\n\r\ndoc\r\n"), "file_type=doc in multipart: {body}");
        assert!(body.contains("name=\"file_name\""), "{body}");
        assert!(
            body.contains("\r\n\r\nreport.docx\r\n"),
            "file_name in multipart: {body}"
        );
        assert!(body.contains("name=\"file\""), "{body}");
        assert!(body.contains("filename=\"report.docx\""), "{body}");
        assert!(body.contains("hello-docx"), "file bytes in multipart: {body}");
    }

    #[tokio::test]
    async fn upload_image_and_send_image_message_use_mock_api() {
        let mock = MockLark::new();
        let base = spawn_mock(mock.clone()).await;
        let api = mock_api(base);
        let key = api.upload_image("message", vec![0x89, 0x50, 0x4E, 0x47]).await.unwrap();
        assert_eq!(key, "image_key_1");
        let data = api
            .send_image_message("oc_1", &key, Some("uuid-image-1"))
            .await
            .unwrap();
        assert_eq!(data.message_id, "om_1");

        let captured = mock.captured.lock().unwrap();
        let image_upload = captured.iter().find(|(uri, _, _)| uri == "/im/v1/images").unwrap();
        assert_eq!(image_upload.1, "Bearer t-1");
        assert!(image_upload.2.contains("name=\"image_type\""), "{}", image_upload.2);
        assert!(image_upload.2.contains("\r\n\r\nmessage\r\n"), "{}", image_upload.2);
        assert!(image_upload.2.contains("name=\"image\""), "{}", image_upload.2);

        let message = captured
            .iter()
            .find(|(uri, _, _)| uri.starts_with("/im/v1/messages"))
            .unwrap();
        assert_eq!(message.0, "/im/v1/messages?receive_id_type=chat_id");
        assert_eq!(message.1, "Bearer t-1");
        let sent: Value = serde_json::from_str(&message.2).unwrap();
        assert_eq!(sent["receive_id"], "oc_1");
        assert_eq!(sent["msg_type"], "image");
        assert_eq!(sent["uuid"], "uuid-image-1");
        let content: Value = serde_json::from_str(sent["content"].as_str().unwrap()).unwrap();
        assert_eq!(content, json!({"image_key": "image_key_1"}));
    }

    #[tokio::test]
    async fn send_file_message_serializes_file_key_and_uuid() {
        let mock = MockLark::new();
        let base = spawn_mock(mock.clone()).await;
        let api = mock_api(base);
        let data = api
            .send_file_message("oc_2", "file_key_9", Some("uuid-file-1"))
            .await
            .unwrap();
        assert_eq!(data.message_id, "om_1");
        let captured = mock.captured.lock().unwrap();
        let message = captured
            .iter()
            .find(|(uri, _, _)| uri.starts_with("/im/v1/messages"))
            .unwrap();
        let sent: Value = serde_json::from_str(&message.2).unwrap();
        assert_eq!(sent["receive_id"], "oc_2");
        assert_eq!(sent["msg_type"], "file");
        assert_eq!(sent["uuid"], "uuid-file-1");
        let content_raw = sent["content"].as_str().unwrap();
        let content: Value = serde_json::from_str(content_raw).unwrap();
        assert_eq!(content, json!({"file_key": "file_key_9"}));
    }

    // --- BUG-189: message resource download mock tests ---

    use axum::http::StatusCode;
    use axum::response::IntoResponse;
    use axum::routing::get;

    #[derive(Clone)]
    struct MockResourceLark {
        captured: Arc<Mutex<Vec<(String, String)>>>,
        status: StatusCode,
        content_type: Option<&'static str>,
        body: Vec<u8>,
    }

    async fn mock_resource(
        State(mock): State<MockResourceLark>,
        uri: axum::http::Uri,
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
        if let Some(ct) = mock.content_type {
            response
                .headers_mut()
                .insert("content-type", axum::http::HeaderValue::from_static(ct));
        }
        response
    }

    async fn spawn_resource_mock(mock: MockResourceLark) -> String {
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

    #[tokio::test]
    async fn download_message_resource_fetches_image_with_bearer_and_type() {
        let mock = MockResourceLark {
            captured: Arc::new(Mutex::new(Vec::new())),
            status: StatusCode::OK,
            content_type: Some("image/png"),
            body: vec![0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 1, 2, 3],
        };
        let captured = Arc::clone(&mock.captured);
        let base = spawn_resource_mock(mock).await;
        let api = mock_api(base);
        let resource = api
            .download_message_resource("om_123", "img_v3_abc", "image", 1024)
            .await
            .unwrap();
        assert_eq!(resource.bytes.len(), 11);
        assert_eq!(&resource.bytes[..8], &[0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A]);

        let captured = captured.lock().unwrap();
        let (uri, auth) = captured.iter().find(|(uri, _)| uri.contains("/resources/")).unwrap();
        assert_eq!(uri, "/im/v1/messages/om_123/resources/img_v3_abc?type=image");
        assert_eq!(auth, "Bearer t-1");
    }

    #[tokio::test]
    async fn download_message_resource_percent_encodes_path_segments() {
        let mock = MockResourceLark {
            captured: Arc::new(Mutex::new(Vec::new())),
            status: StatusCode::OK,
            content_type: Some("image/jpeg"),
            body: vec![0xFF, 0xD8, 0xFF, 1],
        };
        let captured = Arc::clone(&mock.captured);
        let base = spawn_resource_mock(mock).await;
        let api = mock_api(base);
        api.download_message_resource("om/1", "img 2", "image", 1024)
            .await
            .unwrap();
        let captured = captured.lock().unwrap();
        let (uri, _) = captured.iter().find(|(uri, _)| uri.contains("/resources/")).unwrap();
        assert!(
            uri.contains("/im/v1/messages/om%2F1/resources/img%202?type=image"),
            "{uri}"
        );
    }

    #[tokio::test]
    async fn download_message_resource_rejects_too_large_before_buffering() {
        let mock = MockResourceLark {
            captured: Arc::new(Mutex::new(Vec::new())),
            status: StatusCode::OK,
            content_type: Some("image/jpeg"),
            body: vec![0xFF; 16],
        };
        let base = spawn_resource_mock(mock).await;
        let api = mock_api(base);
        let err = api
            .download_message_resource("om_1", "img_1", "image", 8)
            .await
            .unwrap_err();
        assert!(matches!(err, ResourceDownloadError::TooLarge { max_bytes: 8 }));
    }

    #[tokio::test]
    async fn download_message_resource_surfaces_api_error_status_and_code() {
        let mock = MockResourceLark {
            captured: Arc::new(Mutex::new(Vec::new())),
            status: StatusCode::BAD_REQUEST,
            content_type: Some("application/json"),
            body: br#"{"code":230001,"msg":"invalid message id"}"#.to_vec(),
        };
        let base = spawn_resource_mock(mock).await;
        let api = mock_api(base);
        let err = api
            .download_message_resource("om_1", "img_1", "image", 1024)
            .await
            .unwrap_err();
        let text = err.to_string();
        assert!(
            matches!(
                err,
                ResourceDownloadError::Api {
                    status: 400,
                    code: Some(230001),
                    ..
                }
            ),
            "{text}"
        );
        assert!(text.contains("invalid message id"), "{text}");
    }

    #[tokio::test]
    async fn download_message_resource_rejects_empty_body() {
        let mock = MockResourceLark {
            captured: Arc::new(Mutex::new(Vec::new())),
            status: StatusCode::OK,
            content_type: Some("image/jpeg"),
            body: Vec::new(),
        };
        let base = spawn_resource_mock(mock).await;
        let api = mock_api(base);
        let err = api
            .download_message_resource("om_1", "img_1", "image", 1024)
            .await
            .unwrap_err();
        assert!(matches!(err, ResourceDownloadError::Empty));
    }

    #[tokio::test]
    async fn upload_and_send_errors_carry_code_but_never_file_content() {
        let mock = MockLark {
            upload_code: 99991672,
            send_code: 99991663,
            ..Default::default()
        };
        let base = spawn_mock(mock.clone()).await;
        let api = mock_api(base);
        let secret_body = b"TOP-SECRET-FILE-CONTENT".to_vec();
        let upload_err = api.upload_file("secret.txt", "stream", secret_body).await.unwrap_err();
        let upload_text = upload_err.to_string();
        assert!(upload_text.contains("99991672"), "{upload_text}");
        assert!(
            !upload_text.contains("TOP-SECRET"),
            "error must not leak content: {upload_text}"
        );
        let image_err = api.upload_image("message", vec![1, 2, 3]).await.unwrap_err();
        assert!(image_err.to_string().contains("99991672"));

        let send_err = api.send_file_message("oc_1", "fk", None).await.unwrap_err();
        let send_text = send_err.to_string();
        assert!(send_text.contains("99991663"), "{send_text}");
        assert!(send_text.contains("rate limited"), "{send_text}");
    }
}
