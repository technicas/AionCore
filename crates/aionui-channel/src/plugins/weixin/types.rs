use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// Item type constants
// ---------------------------------------------------------------------------

pub(crate) const ITEM_TYPE_TEXT: i32 = 1;
pub(crate) const ITEM_TYPE_IMAGE: i32 = 2;
pub(crate) const ITEM_TYPE_VOICE: i32 = 3;
pub(crate) const ITEM_TYPE_FILE: i32 = 4;

/// `getuploadurl` `media_type` values differ from sendmessage item types:
/// 1 = image, 3 = file (legacy WeixinMonitor protocol).
pub(crate) const UPLOAD_MEDIA_TYPE_IMAGE: i32 = 1;
pub(crate) const UPLOAD_MEDIA_TYPE_FILE: i32 = 3;
/// `encrypt_type: 1` = AES-128-ECB (PKCS#7) in media message items.
pub(crate) const ENCRYPT_TYPE_AES_ECB: i32 = 1;
/// CDN base used when `getuploadurl` returns only `upload_param`.
pub(crate) const CDN_BASE_URL: &str = "https://novac2c.cdn.weixin.qq.com/c2c";

// ---------------------------------------------------------------------------
// ILinkResponse wrapper (kept for QR code endpoints that may use it)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Deserialize)]
#[allow(dead_code)]
pub(crate) struct ILinkResponse<T> {
    #[serde(default)]
    pub code: Option<i32>,
    #[serde(default)]
    pub msg: Option<String>,
    #[serde(default)]
    pub data: Option<T>,
}

// ---------------------------------------------------------------------------
// QR code login
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, Deserialize)]
#[allow(dead_code)]
pub(crate) struct QrCodeData {
    #[serde(default)]
    pub qrcode: Option<String>,
    #[serde(default)]
    pub qrcode_img_content: Option<String>,
}

/// Response from `get_qrcode_status`.
///
/// The actual API returns snake_case with non-standard field names:
/// `{ status, bot_token, ilink_bot_id, baseurl }`
#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct QrCodeStatusData {
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub bot_token: Option<String>,
    #[serde(default)]
    pub ilink_bot_id: Option<String>,
    /// All lowercase — NOT `base_url`.
    #[serde(default)]
    pub baseurl: Option<String>,
}

// ---------------------------------------------------------------------------
// getupdates (long-polling, buffer-based protocol)
// ---------------------------------------------------------------------------

#[derive(Debug, Serialize)]
pub(crate) struct GetUpdatesRequest {
    pub get_updates_buf: String,
    pub base_info: serde_json::Value,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[allow(dead_code)]
pub(crate) struct GetUpdatesResponse {
    #[serde(default)]
    pub ret: Option<i32>,
    #[serde(default)]
    pub errcode: Option<i32>,
    #[serde(default)]
    pub errmsg: Option<String>,
    #[serde(default)]
    pub msgs: Option<Vec<WeixinRawMessage>>,
    #[serde(default)]
    pub get_updates_buf: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct WeixinRawMessage {
    #[serde(default)]
    pub from_user_id: Option<String>,
    #[serde(default)]
    pub context_token: Option<String>,
    #[serde(default)]
    pub msg_id: Option<String>,
    #[serde(default)]
    pub item_list: Option<Vec<WeixinRawItem>>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[allow(dead_code)]
pub(crate) struct WeixinRawItem {
    #[serde(default, rename = "type")]
    pub item_type: Option<i32>,
    #[serde(default)]
    pub text_item: Option<TextItem>,
    #[serde(default)]
    pub voice_item: Option<VoiceItem>,
    #[serde(default)]
    pub image_item: Option<MediaItemData>,
    #[serde(default)]
    pub file_item: Option<MediaItemData>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct TextItem {
    #[serde(default)]
    pub text: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct VoiceItem {
    #[serde(default)]
    pub text: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[allow(dead_code)]
pub(crate) struct MediaItemData {
    #[serde(default)]
    pub media: Option<MediaEncryptInfo>,
    #[serde(default)]
    pub aeskey: Option<String>,
    #[serde(default)]
    pub file_name: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[allow(dead_code)]
pub(crate) struct MediaEncryptInfo {
    #[serde(default)]
    pub encrypt_query_param: Option<String>,
    #[serde(default)]
    pub aes_key: Option<String>,
}

// ---------------------------------------------------------------------------
// getuploadurl
// ---------------------------------------------------------------------------

#[derive(Debug, Serialize)]
pub(crate) struct GetUploadUrlRequest {
    pub filekey: String,
    pub media_type: i32,
    pub to_user_id: String,
    pub rawsize: u64,
    pub rawfilemd5: String,
    pub filesize: u64,
    pub no_need_thumb: bool,
    pub aeskey: String,
    pub base_info: serde_json::Value,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct GetUploadUrlResponse {
    #[serde(default)]
    pub upload_param: Option<String>,
    #[serde(default)]
    pub upload_full_url: Option<String>,
    /// API status fields, surfaced in diagnostics when no upload URL is given.
    #[serde(default)]
    pub ret: Option<i32>,
    #[serde(default)]
    pub errcode: Option<i32>,
    #[serde(default)]
    pub errmsg: Option<String>,
}

// ---------------------------------------------------------------------------
// sendmessage
// ---------------------------------------------------------------------------

#[derive(Debug, Serialize)]
pub(crate) struct SendMessageRequest {
    pub msg: SendMessageMsg,
    pub base_info: serde_json::Value,
}

#[derive(Debug, Serialize)]
pub(crate) struct SendMessageMsg {
    pub to_user_id: String,
    pub client_id: String,
    pub message_type: i32,
    pub message_state: i32,
    pub item_list: Vec<SendMessageItem>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context_token: Option<String>,
}

#[derive(Debug, Serialize)]
pub(crate) struct SendMessageItem {
    #[serde(rename = "type")]
    pub item_type: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub text_item: Option<SendTextItem>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image_item: Option<SendImageItem>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file_item: Option<SendFileItem>,
}

#[derive(Debug, Serialize)]
pub(crate) struct SendTextItem {
    pub text: String,
}

#[derive(Debug, Serialize)]
pub(crate) struct SendImageItem {
    pub media: SendMediaEncrypt,
    /// Ciphertext byte length.
    pub mid_size: u64,
}

#[derive(Debug, Serialize)]
pub(crate) struct SendFileItem {
    pub media: SendMediaEncrypt,
    pub file_name: String,
    /// Plaintext byte length as a decimal string (legacy protocol shape).
    pub len: String,
}

#[derive(Debug, Serialize)]
pub(crate) struct SendMediaEncrypt {
    pub encrypt_query_param: String,
    /// Base64 of the ASCII hex AES key.
    pub aes_key: String,
    pub encrypt_type: i32,
}

// ---------------------------------------------------------------------------
// SSE event payloads (frontend-facing — DO NOT CHANGE field names)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SseQrEvent {
    pub qrcode_data: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SseDoneEvent {
    pub account_id: String,
    pub bot_token: String,
    pub base_url: String,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct SseErrorEvent {
    pub message: String,
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deserialize_qr_code_data_direct() {
        let json = r#"{"qrcode": "ticket_123", "qrcode_img_content": "https://example.com/qr.png"}"#;
        let data: QrCodeData = serde_json::from_str(json).unwrap();
        assert_eq!(data.qrcode.as_deref(), Some("ticket_123"));
        assert_eq!(data.qrcode_img_content.as_deref(), Some("https://example.com/qr.png"));
    }

    #[test]
    fn deserialize_qr_code_data_wrapped() {
        let json = r#"{"code": 0, "data": {"qrcode": "ticket_456"}}"#;
        let resp: ILinkResponse<QrCodeData> = serde_json::from_str(json).unwrap();
        assert_eq!(resp.code, Some(0));
        assert_eq!(resp.data.unwrap().qrcode.unwrap(), "ticket_456");
    }

    #[test]
    fn deserialize_qr_status_confirmed() {
        let json = r#"{
            "status": "confirmed",
            "bot_token": "tok_1",
            "ilink_bot_id": "acc_1",
            "baseurl": "https://ilinkai.weixin.qq.com"
        }"#;
        let data: QrCodeStatusData = serde_json::from_str(json).unwrap();
        assert_eq!(data.status.as_deref(), Some("confirmed"));
        assert_eq!(data.bot_token.as_deref(), Some("tok_1"));
        assert_eq!(data.ilink_bot_id.as_deref(), Some("acc_1"));
        assert_eq!(data.baseurl.as_deref(), Some("https://ilinkai.weixin.qq.com"));
    }

    #[test]
    fn deserialize_qr_status_scaned() {
        let json = r#"{"status": "scaned"}"#;
        let data: QrCodeStatusData = serde_json::from_str(json).unwrap();
        assert_eq!(data.status.as_deref(), Some("scaned"));
    }

    #[test]
    fn deserialize_get_updates_response() {
        let json = r#"{
            "ret": 0,
            "errcode": 0,
            "msgs": [{
                "from_user_id": "user_1",
                "context_token": "ctx_abc",
                "msg_id": "msg_1",
                "item_list": [
                    {"type": 1, "text_item": {"text": "Hello"}}
                ]
            }],
            "get_updates_buf": "base64buf=="
        }"#;
        let resp: GetUpdatesResponse = serde_json::from_str(json).unwrap();
        assert_eq!(resp.ret, Some(0));
        assert_eq!(resp.errcode, Some(0));
        let msgs = resp.msgs.unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].from_user_id.as_deref(), Some("user_1"));
        assert_eq!(msgs[0].context_token.as_deref(), Some("ctx_abc"));
        let items = msgs[0].item_list.as_ref().unwrap();
        assert_eq!(items[0].item_type, Some(1));
        assert_eq!(items[0].text_item.as_ref().unwrap().text.as_deref(), Some("Hello"));
        assert_eq!(resp.get_updates_buf.as_deref(), Some("base64buf=="));
    }

    #[test]
    fn deserialize_get_updates_with_media() {
        let json = r#"{
            "ret": 0,
            "msgs": [{
                "from_user_id": "user_2",
                "msg_id": "msg_2",
                "item_list": [
                    {"type": 2, "image_item": {"media": {"encrypt_query_param": "enc_param", "aes_key": "key123"}, "aeskey": "hex_key"}},
                    {"type": 4, "file_item": {"media": {"encrypt_query_param": "enc_f"}, "file_name": "doc.pdf"}}
                ]
            }]
        }"#;
        let resp: GetUpdatesResponse = serde_json::from_str(json).unwrap();
        let msgs = resp.msgs.unwrap();
        let items = msgs[0].item_list.as_ref().unwrap();
        assert_eq!(items[0].item_type, Some(2));
        let img = items[0].image_item.as_ref().unwrap();
        assert_eq!(
            img.media.as_ref().unwrap().encrypt_query_param.as_deref(),
            Some("enc_param")
        );
        assert_eq!(img.aeskey.as_deref(), Some("hex_key"));
        assert_eq!(items[1].item_type, Some(4));
        assert_eq!(
            items[1].file_item.as_ref().unwrap().file_name.as_deref(),
            Some("doc.pdf")
        );
    }

    #[test]
    fn deserialize_get_updates_api_error() {
        let json = r#"{"ret": 1001, "errcode": 401, "errmsg": "invalid token"}"#;
        let resp: GetUpdatesResponse = serde_json::from_str(json).unwrap();
        assert_eq!(resp.ret, Some(1001));
        assert_eq!(resp.errcode, Some(401));
        assert!(resp.msgs.is_none());
    }

    #[test]
    fn serialize_send_message_request() {
        let req = SendMessageRequest {
            msg: SendMessageMsg {
                to_user_id: "user_1".into(),
                client_id: "uuid-1234".into(),
                message_type: 2,
                message_state: 2,
                item_list: vec![SendMessageItem {
                    item_type: ITEM_TYPE_TEXT,
                    text_item: Some(SendTextItem { text: "Hello".into() }),
                    image_item: None,
                    file_item: None,
                }],
                context_token: Some("ctx_abc".into()),
            },
            base_info: serde_json::json!({}),
        };
        let json = serde_json::to_string(&req).unwrap();
        assert!(json.contains(r#""to_user_id":"user_1"#));
        assert!(json.contains(r#""client_id":"uuid-1234"#));
        assert!(json.contains(r#""message_type":2"#));
        assert!(json.contains(r#""message_state":2"#));
        assert!(json.contains(r#""type":1"#));
        assert!(json.contains(r#""text":"Hello"#));
        assert!(json.contains(r#""context_token":"ctx_abc"#));
        assert!(json.contains(r#""base_info":{}"#));
    }

    #[test]
    fn serialize_send_message_no_context_token() {
        let req = SendMessageRequest {
            msg: SendMessageMsg {
                to_user_id: "user_1".into(),
                client_id: "uuid-1234".into(),
                message_type: 2,
                message_state: 2,
                item_list: vec![SendMessageItem {
                    item_type: ITEM_TYPE_TEXT,
                    text_item: Some(SendTextItem { text: "Hi".into() }),
                    image_item: None,
                    file_item: None,
                }],
                context_token: None,
            },
            base_info: serde_json::json!({}),
        };
        let json = serde_json::to_string(&req).unwrap();
        assert!(!json.contains("context_token"));
    }

    #[test]
    fn serialize_get_upload_url_request() {
        let req = GetUploadUrlRequest {
            filekey: "f".repeat(32),
            media_type: UPLOAD_MEDIA_TYPE_FILE,
            to_user_id: "user_1".into(),
            rawsize: 10,
            rawfilemd5: "md5hex".into(),
            filesize: 16,
            no_need_thumb: true,
            aeskey: "k".repeat(32),
            base_info: serde_json::json!({}),
        };
        let json = serde_json::to_value(&req).unwrap();

        assert_eq!(json["filekey"], "f".repeat(32));
        assert_eq!(json["media_type"], 3);
        assert_eq!(json["to_user_id"], "user_1");
        assert_eq!(json["rawsize"], 10);
        assert_eq!(json["rawfilemd5"], "md5hex");
        assert_eq!(json["filesize"], 16);
        assert_eq!(json["no_need_thumb"], true);
        assert_eq!(json["aeskey"], "k".repeat(32));
    }

    #[test]
    fn serialize_send_image_item_shape() {
        let req = SendMessageRequest {
            msg: SendMessageMsg {
                to_user_id: "user_1".into(),
                client_id: "uuid".into(),
                message_type: 2,
                message_state: 2,
                item_list: vec![SendMessageItem {
                    item_type: ITEM_TYPE_IMAGE,
                    text_item: None,
                    image_item: Some(SendImageItem {
                        media: SendMediaEncrypt {
                            encrypt_query_param: "enc_param".into(),
                            aes_key: "b64key".into(),
                            encrypt_type: ENCRYPT_TYPE_AES_ECB,
                        },
                        mid_size: 4096,
                    }),
                    file_item: None,
                }],
                context_token: Some("ctx".into()),
            },
            base_info: serde_json::json!({}),
        };
        let json = serde_json::to_value(&req).unwrap();
        let item = &json["msg"]["item_list"][0];

        assert_eq!(item["type"], 2);
        assert!(item.get("text_item").is_none());
        assert!(item.get("file_item").is_none());
        assert_eq!(item["image_item"]["media"]["encrypt_query_param"], "enc_param");
        assert_eq!(item["image_item"]["media"]["aes_key"], "b64key");
        assert_eq!(item["image_item"]["media"]["encrypt_type"], 1);
        assert_eq!(item["image_item"]["mid_size"], 4096);
    }

    #[test]
    fn serialize_send_file_item_shape() {
        let req = SendMessageRequest {
            msg: SendMessageMsg {
                to_user_id: "user_1".into(),
                client_id: "uuid".into(),
                message_type: 2,
                message_state: 2,
                item_list: vec![SendMessageItem {
                    item_type: ITEM_TYPE_FILE,
                    text_item: None,
                    image_item: None,
                    file_item: Some(SendFileItem {
                        media: SendMediaEncrypt {
                            encrypt_query_param: "enc_param".into(),
                            aes_key: "b64key".into(),
                            encrypt_type: ENCRYPT_TYPE_AES_ECB,
                        },
                        file_name: "report.pdf".into(),
                        len: "10".into(),
                    }),
                }],
                context_token: None,
            },
            base_info: serde_json::json!({}),
        };
        let json = serde_json::to_value(&req).unwrap();
        let item = &json["msg"]["item_list"][0];

        assert_eq!(item["type"], 4);
        assert!(item.get("text_item").is_none());
        assert!(item.get("image_item").is_none());
        assert_eq!(item["file_item"]["media"]["encrypt_query_param"], "enc_param");
        assert_eq!(item["file_item"]["media"]["aes_key"], "b64key");
        assert_eq!(item["file_item"]["media"]["encrypt_type"], 1);
        assert_eq!(item["file_item"]["file_name"], "report.pdf");
        assert_eq!(item["file_item"]["len"], "10");
    }

    #[test]
    fn serialize_sse_qr_event() {
        let evt = SseQrEvent {
            qrcode_data: "ticket_abc".into(),
        };
        let json = serde_json::to_string(&evt).unwrap();
        assert!(json.contains(r#""qrcodeData":"ticket_abc"#));
    }

    #[test]
    fn serialize_sse_done_event() {
        let evt = SseDoneEvent {
            account_id: "acc_1".into(),
            bot_token: "tok_1".into(),
            base_url: "https://example.com".into(),
        };
        let json = serde_json::to_string(&evt).unwrap();
        assert!(json.contains(r#""accountId":"acc_1"#));
        assert!(json.contains(r#""botToken":"tok_1"#));
        assert!(json.contains(r#""baseUrl":"https://example.com"#));
    }

    #[test]
    fn serialize_sse_error_event() {
        let evt = SseErrorEvent {
            message: "timeout".into(),
        };
        let json = serde_json::to_string(&evt).unwrap();
        assert!(json.contains(r#""message":"timeout"#));
    }

    #[test]
    fn item_type_constants() {
        assert_eq!(ITEM_TYPE_TEXT, 1);
        assert_eq!(ITEM_TYPE_IMAGE, 2);
        assert_eq!(ITEM_TYPE_VOICE, 3);
        assert_eq!(ITEM_TYPE_FILE, 4);
    }
}
