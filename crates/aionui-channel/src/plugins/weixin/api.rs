use std::time::Duration;

use base64::Engine;
use reqwest::Client;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tracing::{debug, warn};
use uuid::Uuid;

use crate::constants::{WEIXIN_API_TIMEOUT, WEIXIN_POLL_TIMEOUT};
use crate::error::ChannelError;

use super::types::{
    CDN_BASE_URL, ENCRYPT_TYPE_AES_ECB, GetUpdatesRequest, GetUpdatesResponse, GetUploadUrlRequest,
    GetUploadUrlResponse, ILinkResponse, ITEM_TYPE_FILE, ITEM_TYPE_IMAGE, ITEM_TYPE_TEXT, QrCodeData, QrCodeStatusData,
    SendFileItem, SendImageItem, SendMediaEncrypt, SendMessageItem, SendMessageMsg, SendMessageRequest, SendTextItem,
};

/// CDN upload attempt budget (legacy WeixinMonitor `UPLOAD_MAX_RETRIES`).
const UPLOAD_MAX_RETRIES: usize = 3;
/// CDN upload request timeout (legacy WeixinMonitor used 30 s).
const CDN_UPLOAD_TIMEOUT: Duration = Duration::from_secs(30);
/// CDN inbound media download timeout (legacy WeixinMonitor used 30 s).
const CDN_DOWNLOAD_TIMEOUT: Duration = Duration::from_secs(30);

/// Failure classes for [`WeixinApi::download_cdn_media`] (BUG-087 inbound).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CdnDownloadError {
    TooLarge { max_bytes: usize },
    Empty,
    Failed(String),
}

/// Media payload for an outbound media sendmessage item (BUG-087).
pub(crate) enum OutgoingMedia<'a> {
    Image {
        encrypt_query_param: &'a str,
        aes_key: &'a str,
        mid_size: u64,
    },
    File {
        encrypt_query_param: &'a str,
        aes_key: &'a str,
        file_name: &'a str,
        raw_size: u64,
    },
}

enum UploadAttemptError {
    /// 4xx: do not retry.
    Client(String),
    /// 5xx / transport / missing header: retry within the attempt budget.
    Retryable(String),
}

/// HTTP client for the WeChat iLink Bot API.
pub(crate) struct WeixinApi {
    client: Client,
    base_url: String,
    cdn_base_url: String,
    bot_token: String,
    wechat_uin: String,
}

impl WeixinApi {
    pub fn new(client: Client, base_url: &str, bot_token: &str) -> Self {
        let base = base_url.trim_end_matches('/');

        let mut uin_bytes = [0u8; 4];
        getrandom::getrandom(&mut uin_bytes).expect("RNG failure");
        let wechat_uin = base64::engine::general_purpose::STANDARD.encode(uin_bytes);

        Self {
            client,
            base_url: base.to_string(),
            cdn_base_url: CDN_BASE_URL.to_string(),
            bot_token: bot_token.to_string(),
            wechat_uin,
        }
    }

    /// Test-only override for the CDN base URL so downloads can target a mock
    /// server; production keeps the constant `CDN_BASE_URL`.
    #[cfg(test)]
    pub(crate) fn with_cdn_base_url(mut self, base_url: &str) -> Self {
        self.cdn_base_url = base_url.trim_end_matches('/').to_owned();
        self
    }

    #[cfg(test)]
    pub fn bot_token(&self) -> &str {
        &self.bot_token
    }

    #[cfg(test)]
    pub fn wechat_uin(&self) -> &str {
        &self.wechat_uin
    }

    // -----------------------------------------------------------------------
    // Internal helpers
    // -----------------------------------------------------------------------

    async fn authenticated_post<T: DeserializeOwned>(
        &self,
        endpoint: &str,
        body: &impl Serialize,
        timeout: Duration,
    ) -> Result<T, ChannelError> {
        let url = format!("{}/{}", self.base_url, endpoint);

        let resp = self
            .client
            .post(&url)
            .header("Content-Type", "application/json")
            .header("AuthorizationType", "ilink_bot_token")
            .header("Authorization", format!("Bearer {}", self.bot_token))
            .header("X-WECHAT-UIN", &self.wechat_uin)
            .timeout(timeout)
            .json(body)
            .send()
            .await
            .map_err(|e| ChannelError::PlatformApi(format!("{endpoint} request failed: {e}")))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(ChannelError::PlatformApi(format!("{endpoint} HTTP {status}: {text}")));
        }

        resp.json()
            .await
            .map_err(|e| ChannelError::PlatformApi(format!("{endpoint} parse failed: {e}")))
    }

    async fn ilink_get<T: DeserializeOwned>(&self, endpoint: &str, query: &[(&str, &str)]) -> Result<T, ChannelError> {
        let url = format!("{}/{}", self.base_url, endpoint);

        let resp = self
            .client
            .get(&url)
            .header("iLink-App-ClientVersion", "1")
            .query(query)
            .send()
            .await
            .map_err(|e| ChannelError::PlatformApi(format!("{endpoint} request failed: {e}")))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(ChannelError::PlatformApi(format!("{endpoint} HTTP {status}: {text}")));
        }

        resp.json()
            .await
            .map_err(|e| ChannelError::PlatformApi(format!("{endpoint} parse failed: {e}")))
    }

    // -----------------------------------------------------------------------
    // QR code login
    // -----------------------------------------------------------------------

    /// Fetch a QR code for bot login.
    ///
    /// `GET /ilink/bot/get_bot_qrcode?bot_type=3`
    pub async fn get_bot_qrcode(&self) -> Result<QrCodeData, ChannelError> {
        debug!("Fetching WeChat QR code");

        // Try direct response first, then wrapped
        let result: Result<QrCodeData, _> = self.ilink_get("ilink/bot/get_bot_qrcode", &[("bot_type", "3")]).await;

        match result {
            Ok(data) if data.qrcode.is_some() => Ok(data),
            _ => {
                let wrapped: ILinkResponse<QrCodeData> =
                    self.ilink_get("ilink/bot/get_bot_qrcode", &[("bot_type", "3")]).await?;
                wrapped
                    .data
                    .ok_or_else(|| ChannelError::PlatformApi("get_bot_qrcode returned no data".into()))
            }
        }
    }

    /// Check the status of a QR code scan.
    ///
    /// `GET /ilink/bot/get_qrcode_status?qrcode=<ticket>`
    pub async fn get_qrcode_status(&self, qrcode: &str) -> Result<QrCodeStatusData, ChannelError> {
        // Try direct response first, then wrapped
        let result: Result<QrCodeStatusData, _> = self
            .ilink_get("ilink/bot/get_qrcode_status", &[("qrcode", qrcode)])
            .await;

        match result {
            Ok(data) if data.status.is_some() => Ok(data),
            _ => {
                let wrapped: ILinkResponse<QrCodeStatusData> = self
                    .ilink_get("ilink/bot/get_qrcode_status", &[("qrcode", qrcode)])
                    .await?;
                wrapped
                    .data
                    .ok_or_else(|| ChannelError::PlatformApi("get_qrcode_status returned no data".into()))
            }
        }
    }

    // -----------------------------------------------------------------------
    // Long-polling
    // -----------------------------------------------------------------------

    /// Long-poll for new updates using buffer-based protocol.
    ///
    /// `POST /ilink/bot/getupdates`
    pub async fn get_updates(&self, buf: &str) -> Result<GetUpdatesResponse, ChannelError> {
        let body = GetUpdatesRequest {
            get_updates_buf: buf.to_string(),
            base_info: serde_json::json!({}),
        };

        let timeout = WEIXIN_POLL_TIMEOUT + Duration::from_secs(10);

        self.authenticated_post("ilink/bot/getupdates", &body, timeout).await
    }

    // -----------------------------------------------------------------------
    // Send message
    // -----------------------------------------------------------------------

    /// Send a text message.
    ///
    /// `POST /ilink/bot/sendmessage`
    pub async fn send_message(
        &self,
        to_user_id: &str,
        text: &str,
        context_token: Option<&str>,
    ) -> Result<(), ChannelError> {
        debug!(to_user_id, "Sending WeChat message");

        let body = SendMessageRequest {
            msg: SendMessageMsg {
                to_user_id: to_user_id.to_string(),
                client_id: Uuid::new_v4().to_string(),
                message_type: 2,
                message_state: 2,
                item_list: vec![SendMessageItem {
                    item_type: ITEM_TYPE_TEXT,
                    text_item: Some(SendTextItem { text: text.to_string() }),
                    image_item: None,
                    file_item: None,
                }],
                context_token: context_token.map(String::from),
            },
            base_info: serde_json::json!({}),
        };

        let _resp: serde_json::Value = self
            .authenticated_post("ilink/bot/sendmessage", &body, WEIXIN_API_TIMEOUT)
            .await
            .map_err(|e| {
                warn!(to_user_id, error = %e, "sendmessage failed");
                ChannelError::MessageSendFailed(format!("sendmessage failed: {e}"))
            })?;

        Ok(())
    }

    // -----------------------------------------------------------------------
    // Media upload + send (BUG-087, legacy WeixinMonitor protocol)
    // -----------------------------------------------------------------------

    /// Request a CDN upload target for one encrypted media file.
    ///
    /// `POST /ilink/bot/getuploadurl`
    pub async fn get_upload_url(&self, request: &GetUploadUrlRequest) -> Result<GetUploadUrlResponse, ChannelError> {
        debug!(
            to_user_id = %request.to_user_id,
            media_type = request.media_type,
            rawsize = request.rawsize,
            filesize = request.filesize,
            "Requesting WeChat media upload URL"
        );

        let response: GetUploadUrlResponse = self
            .authenticated_post("ilink/bot/getuploadurl", request, WEIXIN_API_TIMEOUT)
            .await
            .map_err(|e| {
                warn!(to_user_id = %request.to_user_id, error = %e, "getuploadurl failed");
                ChannelError::PlatformApi(format!("getuploadurl failed: {e}"))
            })?;

        let has_full_url = response
            .upload_full_url
            .as_deref()
            .is_some_and(|url| !url.trim().is_empty());
        let has_upload_param = response
            .upload_param
            .as_deref()
            .is_some_and(|param| !param.trim().is_empty());
        if !has_full_url && !has_upload_param {
            warn!(
                to_user_id = %request.to_user_id,
                ret = ?response.ret,
                errcode = ?response.errcode,
                errmsg = response.errmsg.as_deref().unwrap_or(""),
                "getuploadurl response missing upload url"
            );
            return Err(ChannelError::PlatformApi(format!(
                "getuploadurl missing upload url (ret={:?} errcode={:?} errmsg={:?})",
                response.ret, response.errcode, response.errmsg
            )));
        }
        Ok(response)
    }

    /// Upload encrypted ciphertext bytes to the CDN and return the
    /// `x-encrypted-param` response header (later used as
    /// `encrypt_query_param` in the media sendmessage item).
    pub async fn upload_encrypted_media(
        &self,
        upload: &GetUploadUrlResponse,
        file_key: &str,
        ciphertext: &[u8],
    ) -> Result<String, ChannelError> {
        let upload_url = build_cdn_upload_url(upload, file_key)?;
        let mut last_error: Option<String> = None;

        for attempt in 1..=UPLOAD_MAX_RETRIES {
            match self.upload_ciphertext_once(&upload_url, ciphertext).await {
                Ok(encrypted_param) => return Ok(encrypted_param),
                Err(UploadAttemptError::Client(message)) => {
                    warn!(filekey = %file_key, attempt, error = %message, "CDN upload client error; not retrying");
                    return Err(ChannelError::MessageSendFailed(format!("CDN upload failed: {message}")));
                }
                Err(UploadAttemptError::Retryable(message)) => {
                    warn!(
                        filekey = %file_key,
                        attempt,
                        max_attempts = UPLOAD_MAX_RETRIES,
                        error = %message,
                        "CDN upload attempt failed"
                    );
                    last_error = Some(message);
                }
            }
        }

        Err(ChannelError::MessageSendFailed(format!(
            "CDN upload failed after {UPLOAD_MAX_RETRIES} attempts: {}",
            last_error.unwrap_or_else(|| "unknown error".to_owned())
        )))
    }

    async fn upload_ciphertext_once(&self, upload_url: &str, ciphertext: &[u8]) -> Result<String, UploadAttemptError> {
        let response = self
            .client
            .post(upload_url)
            .header("Content-Type", "application/octet-stream")
            .timeout(CDN_UPLOAD_TIMEOUT)
            .body(ciphertext.to_vec())
            .send()
            .await
            .map_err(|error| UploadAttemptError::Retryable(format!("request failed: {error}")))?;

        let status = response.status();
        let error_header = response
            .headers()
            .get("x-error-message")
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
            .trim()
            .to_owned();
        let encrypted_param = response
            .headers()
            .get("x-encrypted-param")
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
            .trim()
            .to_owned();

        if status.is_client_error() {
            let detail = if error_header.is_empty() {
                "no error message".to_owned()
            } else {
                error_header
            };
            return Err(UploadAttemptError::Client(format!(
                "CDN upload client error {}: {detail}",
                status.as_u16()
            )));
        }
        if status != reqwest::StatusCode::OK {
            let detail = if error_header.is_empty() {
                "no error message".to_owned()
            } else {
                error_header
            };
            return Err(UploadAttemptError::Retryable(format!(
                "CDN upload server error {}: {detail}",
                status.as_u16()
            )));
        }
        if encrypted_param.is_empty() {
            return Err(UploadAttemptError::Retryable(
                "CDN upload response missing x-encrypted-param header".to_owned(),
            ));
        }
        Ok(encrypted_param)
    }

    /// Send an image or file item pointing at the uploaded CDN ciphertext.
    ///
    /// `POST /ilink/bot/sendmessage`
    pub async fn send_media_message(
        &self,
        to_user_id: &str,
        media: OutgoingMedia<'_>,
        context_token: Option<&str>,
        client_id: Option<&str>,
    ) -> Result<(), ChannelError> {
        let item = match media {
            OutgoingMedia::Image {
                encrypt_query_param,
                aes_key,
                mid_size,
            } => {
                debug!(to_user_id, mid_size, "Sending WeChat image message");
                SendMessageItem {
                    item_type: ITEM_TYPE_IMAGE,
                    text_item: None,
                    image_item: Some(SendImageItem {
                        media: SendMediaEncrypt {
                            encrypt_query_param: encrypt_query_param.to_owned(),
                            aes_key: aes_key.to_owned(),
                            encrypt_type: ENCRYPT_TYPE_AES_ECB,
                        },
                        mid_size,
                    }),
                    file_item: None,
                }
            }
            OutgoingMedia::File {
                encrypt_query_param,
                aes_key,
                file_name,
                raw_size,
            } => {
                debug!(to_user_id, raw_size, file_name, "Sending WeChat file message");
                SendMessageItem {
                    item_type: ITEM_TYPE_FILE,
                    text_item: None,
                    image_item: None,
                    file_item: Some(SendFileItem {
                        media: SendMediaEncrypt {
                            encrypt_query_param: encrypt_query_param.to_owned(),
                            aes_key: aes_key.to_owned(),
                            encrypt_type: ENCRYPT_TYPE_AES_ECB,
                        },
                        file_name: file_name.to_owned(),
                        len: raw_size.to_string(),
                    }),
                }
            }
        };
        self.post_send_message(to_user_id, vec![item], context_token, client_id)
            .await
    }

    async fn post_send_message(
        &self,
        to_user_id: &str,
        item_list: Vec<SendMessageItem>,
        context_token: Option<&str>,
        client_id: Option<&str>,
    ) -> Result<(), ChannelError> {
        let client_id = client_id
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| Uuid::new_v4().to_string());
        let body = SendMessageRequest {
            msg: SendMessageMsg {
                to_user_id: to_user_id.to_string(),
                client_id,
                message_type: 2,
                message_state: 2,
                item_list,
                context_token: context_token.map(String::from),
            },
            base_info: serde_json::json!({}),
        };

        let _resp: serde_json::Value = self
            .authenticated_post("ilink/bot/sendmessage", &body, WEIXIN_API_TIMEOUT)
            .await
            .map_err(|e| {
                warn!(to_user_id, error = %e, "sendmessage failed");
                ChannelError::MessageSendFailed(format!("sendmessage failed: {e}"))
            })?;

        Ok(())
    }
}

/// Download encrypted inbound media from the CDN (BUG-087 inbound).
///
/// `GET {cdn_base}/download?encrypted_query_param=...`, 30 s timeout, streaming
/// with a `max_bytes` cap. Returned bytes are still encrypted; the caller
/// decrypts them with the media item's AES key. The CDN download URL shape is
/// taken from the legacy reference implementation (not an official protocol
/// document).
impl WeixinApi {
    pub async fn download_cdn_media(
        &self,
        encrypt_query_param: &str,
        max_bytes: usize,
    ) -> Result<Vec<u8>, CdnDownloadError> {
        let param = encrypt_query_param.trim();
        if param.is_empty() {
            return Err(CdnDownloadError::Failed("missing encrypt_query_param".to_owned()));
        }
        let url = build_cdn_download_url(&self.cdn_base_url, param)?;
        let mut response = self
            .client
            .get(url)
            .timeout(CDN_DOWNLOAD_TIMEOUT)
            .send()
            .await
            .map_err(|error| CdnDownloadError::Failed(format!("CDN download request failed: {error}")))?;
        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(CdnDownloadError::Failed(format!("CDN download HTTP {status}: {body}")));
        }
        if let Some(length) = response.content_length()
            && length > max_bytes as u64
        {
            return Err(CdnDownloadError::TooLarge { max_bytes });
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|error| CdnDownloadError::Failed(format!("CDN download read failed: {error}")))?
        {
            if bytes.len().saturating_add(chunk.len()) > max_bytes {
                return Err(CdnDownloadError::TooLarge { max_bytes });
            }
            bytes.extend_from_slice(&chunk);
        }
        if bytes.is_empty() {
            return Err(CdnDownloadError::Empty);
        }
        debug!(
            encrypt_query_param = param,
            bytes = bytes.len(),
            "WeChat CDN media downloaded"
        );
        Ok(bytes)
    }
}

fn build_cdn_download_url(cdn_base_url: &str, encrypt_query_param: &str) -> Result<String, CdnDownloadError> {
    let mut url = reqwest::Url::parse(&format!("{}/download", cdn_base_url.trim_end_matches('/')))
        .map_err(|error| CdnDownloadError::Failed(format!("invalid CDN download base url: {error}")))?;
    url.query_pairs_mut()
        .append_pair("encrypted_query_param", encrypt_query_param);
    Ok(url.to_string())
}

fn build_cdn_upload_url(upload: &GetUploadUrlResponse, file_key: &str) -> Result<String, ChannelError> {
    if let Some(full_url) = upload
        .upload_full_url
        .as_deref()
        .map(str::trim)
        .filter(|url| !url.is_empty())
    {
        return Ok(full_url.to_owned());
    }
    let upload_param = upload
        .upload_param
        .as_deref()
        .map(str::trim)
        .filter(|param| !param.is_empty())
        .ok_or_else(|| ChannelError::PlatformApi("getuploadurl missing upload url".to_owned()))?;
    let mut url = reqwest::Url::parse(&format!("{CDN_BASE_URL}/upload"))
        .map_err(|error| ChannelError::PlatformApi(format!("invalid CDN upload base url: {error}")))?;
    url.query_pairs_mut()
        .append_pair("encrypted_query_param", upload_param)
        .append_pair("filekey", file_key);
    Ok(url.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    use reqwest::Client;

    use super::super::test_support::{MockWeixinState, spawn_mock_weixin};

    fn sample_upload_request() -> GetUploadUrlRequest {
        GetUploadUrlRequest {
            filekey: "fk_1".into(),
            media_type: 3,
            to_user_id: "user_1".into(),
            rawsize: 10,
            rawfilemd5: "md5hex".into(),
            filesize: 16,
            no_need_thumb: true,
            aeskey: "aeskeyhex".into(),
            base_info: serde_json::json!({}),
        }
    }

    #[test]
    fn api_stores_credentials() {
        let client = Client::new();
        let api = WeixinApi::new(client, "https://ilinkai.weixin.qq.com/", "tok_abc");
        assert_eq!(api.base_url, "https://ilinkai.weixin.qq.com");
        assert_eq!(api.bot_token(), "tok_abc");
    }

    #[test]
    fn api_normalizes_trailing_slash() {
        let client = Client::new();
        let api = WeixinApi::new(client, "https://ilinkai.weixin.qq.com///", "tok");
        assert!(api.base_url.ends_with("com"));
    }

    #[test]
    fn api_generates_wechat_uin() {
        let client = Client::new();
        let api = WeixinApi::new(client, "https://example.com", "tok");
        // base64 of 4 bytes should be 8 chars (with padding)
        assert_eq!(api.wechat_uin().len(), 8);
        // Should be valid base64
        let decoded = base64::engine::general_purpose::STANDARD.decode(api.wechat_uin());
        assert!(decoded.is_ok());
        assert_eq!(decoded.unwrap().len(), 4);
    }

    #[test]
    fn api_generates_different_uin_each_time() {
        let client1 = Client::new();
        let api1 = WeixinApi::new(client1, "https://example.com", "tok");
        let client2 = Client::new();
        let api2 = WeixinApi::new(client2, "https://example.com", "tok");
        // Extremely unlikely to collide (2^32 space)
        assert_ne!(api1.wechat_uin(), api2.wechat_uin());
    }

    #[tokio::test]
    async fn get_upload_url_posts_expected_body_and_headers() {
        let state = MockWeixinState::new();
        let base = spawn_mock_weixin(state.clone()).await;
        state.set_upload_full_url("https://cdn.example/upload-full");
        let api = WeixinApi::new(Client::new(), &base, "tok_1");

        let response = api
            .get_upload_url(&sample_upload_request())
            .await
            .expect("getuploadurl should succeed");

        assert_eq!(
            response.upload_full_url.as_deref(),
            Some("https://cdn.example/upload-full")
        );
        let requests = state.requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].path, "/ilink/bot/getuploadurl");
        assert_eq!(
            requests[0]
                .headers
                .get("AuthorizationType")
                .and_then(|v| v.to_str().ok()),
            Some("ilink_bot_token")
        );
        assert_eq!(
            requests[0].headers.get("Authorization").and_then(|v| v.to_str().ok()),
            Some("Bearer tok_1")
        );
        assert!(requests[0].headers.get("X-WECHAT-UIN").is_some());
        let body: serde_json::Value = serde_json::from_slice(&requests[0].body).expect("json");
        assert_eq!(body["filekey"], "fk_1");
        assert_eq!(body["media_type"], 3);
        assert_eq!(body["to_user_id"], "user_1");
        assert_eq!(body["rawsize"], 10);
        assert_eq!(body["rawfilemd5"], "md5hex");
        assert_eq!(body["filesize"], 16);
        assert_eq!(body["no_need_thumb"], true);
        assert_eq!(body["aeskey"], "aeskeyhex");
        assert_eq!(body["base_info"], serde_json::json!({}));
    }

    #[tokio::test]
    async fn get_upload_url_accepts_upload_param_without_full_url() {
        let state = MockWeixinState::new();
        let base = spawn_mock_weixin(state.clone()).await;
        state.set_upload_param("upload-param-1");
        let api = WeixinApi::new(Client::new(), &base, "tok_1");

        let response = api
            .get_upload_url(&sample_upload_request())
            .await
            .expect("upload_param fallback should be accepted");

        assert_eq!(response.upload_param.as_deref(), Some("upload-param-1"));
        assert!(response.upload_full_url.is_none());
    }

    #[tokio::test]
    async fn get_upload_url_rejects_response_without_upload_target() {
        let state = MockWeixinState::new();
        let base = spawn_mock_weixin(state.clone()).await;
        let api = WeixinApi::new(Client::new(), &base, "tok_1");

        let error = api
            .get_upload_url(&sample_upload_request())
            .await
            .expect_err("missing upload url must fail");

        assert!(
            error.to_string().contains("getuploadurl missing upload url"),
            "got: {error}"
        );
    }

    #[tokio::test]
    async fn upload_encrypted_media_posts_ciphertext_and_reads_header() {
        let state = MockWeixinState::new();
        let base = spawn_mock_weixin(state.clone()).await;
        state.set_cdn_encrypted_param("enc-param-9");
        let api = WeixinApi::new(Client::new(), &base, "tok_1");
        let upload = GetUploadUrlResponse {
            upload_full_url: Some(format!("{base}/cdn-upload")),
            ..Default::default()
        };
        let ciphertext = vec![1u8, 2, 3, 4, 5];

        let param = api
            .upload_encrypted_media(&upload, "filekey_1", &ciphertext)
            .await
            .expect("upload should succeed");

        assert_eq!(param, "enc-param-9");
        let requests = state.requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].path, "/cdn-upload");
        assert_eq!(requests[0].body, ciphertext);
        assert_eq!(
            requests[0].headers.get("Content-Type").and_then(|v| v.to_str().ok()),
            Some("application/octet-stream")
        );
    }

    #[tokio::test]
    async fn upload_encrypted_media_retries_server_error_then_succeeds() {
        let state = MockWeixinState::new();
        let base = spawn_mock_weixin(state.clone()).await;
        state.set_cdn_encrypted_param("enc-retry");
        state.set_cdn_fail_remaining(2);
        let api = WeixinApi::new(Client::new(), &base, "tok_1");
        let upload = GetUploadUrlResponse {
            upload_full_url: Some(format!("{base}/cdn-upload")),
            ..Default::default()
        };

        let param = api
            .upload_encrypted_media(&upload, "filekey_1", &[9, 9, 9])
            .await
            .expect("retry should recover");

        assert_eq!(param, "enc-retry");
        assert_eq!(state.requests().len(), 3);
    }

    #[tokio::test]
    async fn upload_encrypted_media_does_not_retry_client_error() {
        let state = MockWeixinState::new();
        let base = spawn_mock_weixin(state.clone()).await;
        state.set_cdn_status_override(400);
        let api = WeixinApi::new(Client::new(), &base, "tok_1");
        let upload = GetUploadUrlResponse {
            upload_full_url: Some(format!("{base}/cdn-upload")),
            ..Default::default()
        };

        let error = api
            .upload_encrypted_media(&upload, "filekey_1", &[1, 2, 3])
            .await
            .expect_err("4xx must fail");

        assert!(
            error.to_string().contains("CDN upload client error 400"),
            "got: {error}"
        );
        assert_eq!(state.requests().len(), 1);
    }

    #[tokio::test]
    async fn upload_encrypted_media_retries_missing_encrypted_param_then_fails() {
        let state = MockWeixinState::new();
        let base = spawn_mock_weixin(state.clone()).await;
        state.set_cdn_encrypted_param("");
        let api = WeixinApi::new(Client::new(), &base, "tok_1");
        let upload = GetUploadUrlResponse {
            upload_full_url: Some(format!("{base}/cdn-upload")),
            ..Default::default()
        };

        let error = api
            .upload_encrypted_media(&upload, "filekey_1", &[1, 2, 3])
            .await
            .expect_err("missing header must fail");

        assert!(error.to_string().contains("missing x-encrypted-param"), "got: {error}");
        assert_eq!(state.requests().len(), 3);
    }

    #[test]
    fn build_cdn_download_url_encodes_query_param() {
        let url = build_cdn_download_url("https://novac2c.cdn.weixin.qq.com/c2c", "a+b/c=").expect("download url");
        assert!(
            url.starts_with("https://novac2c.cdn.weixin.qq.com/c2c/download?"),
            "{url}"
        );
        assert!(url.contains("encrypted_query_param=a%2Bb%2Fc%3D"), "{url}");

        let mock = build_cdn_download_url("http://127.0.0.1:9/c2c/", "p").expect("download url");
        assert_eq!(mock, "http://127.0.0.1:9/c2c/download?encrypted_query_param=p");
    }

    #[test]
    fn build_cdn_upload_url_uses_upload_param_with_query_encoding() {
        let upload = GetUploadUrlResponse {
            upload_param: Some("a+b/c=".into()),
            ..Default::default()
        };

        let url = build_cdn_upload_url(&upload, "fk/1").expect("upload param url");

        assert!(
            url.starts_with("https://novac2c.cdn.weixin.qq.com/c2c/upload?"),
            "{url}"
        );
        assert!(url.contains("encrypted_query_param=a%2Bb%2Fc%3D"), "{url}");
        assert!(url.contains("filekey=fk%2F1"), "{url}");
    }

    #[test]
    fn build_cdn_upload_url_prefers_upload_full_url() {
        let upload = GetUploadUrlResponse {
            upload_full_url: Some(" https://cdn.example/full ".into()),
            upload_param: Some("ignored".into()),
            ..Default::default()
        };

        let url = build_cdn_upload_url(&upload, "fk").expect("full url");

        assert_eq!(url, "https://cdn.example/full");
    }

    #[tokio::test]
    async fn send_media_message_serializes_image_and_file_items() {
        let state = MockWeixinState::new();
        let base = spawn_mock_weixin(state.clone()).await;
        let api = WeixinApi::new(Client::new(), &base, "tok_1");

        api.send_media_message(
            "user_1",
            OutgoingMedia::Image {
                encrypt_query_param: "enc-image",
                aes_key: "aes-image",
                mid_size: 32,
            },
            Some("ctx_1"),
            Some("client-1"),
        )
        .await
        .expect("send image");
        api.send_media_message(
            "user_2",
            OutgoingMedia::File {
                encrypt_query_param: "enc-file",
                aes_key: "aes-file",
                file_name: "report.pdf",
                raw_size: 10,
            },
            None,
            None,
        )
        .await
        .expect("send file");

        let requests = state.requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].path, "/ilink/bot/sendmessage");
        assert_eq!(
            requests[0].headers.get("Authorization").and_then(|v| v.to_str().ok()),
            Some("Bearer tok_1")
        );

        let image: serde_json::Value = serde_json::from_slice(&requests[0].body).expect("json");
        assert_eq!(image["msg"]["to_user_id"], "user_1");
        assert_eq!(image["msg"]["client_id"], "client-1");
        assert_eq!(image["msg"]["message_type"], 2);
        assert_eq!(image["msg"]["message_state"], 2);
        assert_eq!(image["msg"]["context_token"], "ctx_1");
        let image_item = &image["msg"]["item_list"][0];
        assert_eq!(image_item["type"], 2);
        assert!(image_item.get("text_item").is_none());
        assert!(image_item.get("file_item").is_none());
        assert_eq!(image_item["image_item"]["media"]["encrypt_query_param"], "enc-image");
        assert_eq!(image_item["image_item"]["media"]["aes_key"], "aes-image");
        assert_eq!(image_item["image_item"]["media"]["encrypt_type"], 1);
        assert_eq!(image_item["image_item"]["mid_size"], 32);

        let file: serde_json::Value = serde_json::from_slice(&requests[1].body).expect("json");
        assert_eq!(file["msg"]["to_user_id"], "user_2");
        let generated_client_id = file["msg"]["client_id"].as_str().expect("client id");
        assert!(!generated_client_id.is_empty());
        assert!(file["msg"].get("context_token").is_none());
        let file_item = &file["msg"]["item_list"][0];
        assert_eq!(file_item["type"], 4);
        assert!(file_item.get("text_item").is_none());
        assert!(file_item.get("image_item").is_none());
        assert_eq!(file_item["file_item"]["media"]["encrypt_query_param"], "enc-file");
        assert_eq!(file_item["file_item"]["media"]["aes_key"], "aes-file");
        assert_eq!(file_item["file_item"]["media"]["encrypt_type"], 1);
        assert_eq!(file_item["file_item"]["file_name"], "report.pdf");
        assert_eq!(file_item["file_item"]["len"], "10");
    }

    #[tokio::test]
    async fn send_media_message_maps_transport_error_to_send_failure() {
        let api = WeixinApi::new(Client::new(), "http://127.0.0.1:1", "tok_1");

        let error = api
            .send_media_message(
                "user_1",
                OutgoingMedia::Image {
                    encrypt_query_param: "enc",
                    aes_key: "aes",
                    mid_size: 1,
                },
                None,
                None,
            )
            .await
            .expect_err("transport failure must surface");

        assert!(error.to_string().contains("sendmessage failed"), "got: {error}");
    }
}
