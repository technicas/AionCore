//! Mock iLink HTTP endpoints for WeChat plugin/API unit tests (BUG-087).

use std::sync::atomic::{AtomicU16, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use serde_json::{Value, json};

#[derive(Debug, Clone)]
pub(crate) struct CapturedRequest {
    pub path: String,
    pub headers: HeaderMap,
    pub body: Vec<u8>,
}

pub(crate) struct MockWeixinState {
    requests: Mutex<Vec<CapturedRequest>>,
    upload_full_url: Mutex<Option<String>>,
    upload_param: Mutex<Option<String>>,
    cdn_encrypted_param: Mutex<String>,
    cdn_fail_remaining: AtomicUsize,
    cdn_status_override: AtomicU16,
}

impl MockWeixinState {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            requests: Mutex::new(Vec::new()),
            upload_full_url: Mutex::new(None),
            upload_param: Mutex::new(None),
            cdn_encrypted_param: Mutex::new("enc-param-1".to_owned()),
            cdn_fail_remaining: AtomicUsize::new(0),
            cdn_status_override: AtomicU16::new(0),
        })
    }

    pub(crate) fn set_upload_full_url(&self, url: impl Into<String>) {
        *self.upload_full_url.lock().expect("lock") = Some(url.into());
    }

    pub(crate) fn set_upload_param(&self, param: impl Into<String>) {
        *self.upload_param.lock().expect("lock") = Some(param.into());
    }

    pub(crate) fn set_cdn_encrypted_param(&self, param: impl Into<String>) {
        *self.cdn_encrypted_param.lock().expect("lock") = param.into();
    }

    pub(crate) fn set_cdn_fail_remaining(&self, remaining: usize) {
        self.cdn_fail_remaining.store(remaining, Ordering::SeqCst);
    }

    pub(crate) fn set_cdn_status_override(&self, status: u16) {
        self.cdn_status_override.store(status, Ordering::SeqCst);
    }

    pub(crate) fn requests(&self) -> Vec<CapturedRequest> {
        self.requests.lock().expect("lock").clone()
    }

    fn record(&self, path: &str, headers: &HeaderMap, body: &Bytes) {
        self.requests.lock().expect("lock").push(CapturedRequest {
            path: path.to_owned(),
            headers: headers.clone(),
            body: body.to_vec(),
        });
    }
}

async fn handle_get_upload_url(
    State(state): State<Arc<MockWeixinState>>,
    headers: HeaderMap,
    body: Bytes,
) -> axum::Json<Value> {
    state.record("/ilink/bot/getuploadurl", &headers, &body);
    let mut response = serde_json::Map::new();
    response.insert("ret".to_owned(), json!(0));
    if let Some(url) = state.upload_full_url.lock().expect("lock").clone() {
        response.insert("upload_full_url".to_owned(), json!(url));
    }
    if let Some(param) = state.upload_param.lock().expect("lock").clone() {
        response.insert("upload_param".to_owned(), json!(param));
    }
    axum::Json(Value::Object(response))
}

async fn handle_cdn_upload(State(state): State<Arc<MockWeixinState>>, headers: HeaderMap, body: Bytes) -> Response {
    state.record("/cdn-upload", &headers, &body);
    let override_status = state.cdn_status_override.load(Ordering::SeqCst);
    if override_status != 0 {
        let mut response_headers = HeaderMap::new();
        response_headers.insert("x-error-message", HeaderValue::from_static("client rejected"));
        return (
            StatusCode::from_u16(override_status).expect("status"),
            response_headers,
            "",
        )
            .into_response();
    }
    let fail_remaining = state.cdn_fail_remaining.load(Ordering::SeqCst);
    if fail_remaining > 0 {
        state.cdn_fail_remaining.fetch_sub(1, Ordering::SeqCst);
        let mut response_headers = HeaderMap::new();
        response_headers.insert("x-error-message", HeaderValue::from_static("temporary failure"));
        return (StatusCode::INTERNAL_SERVER_ERROR, response_headers, "").into_response();
    }
    let encrypted_param = state.cdn_encrypted_param.lock().expect("lock").clone();
    let mut response_headers = HeaderMap::new();
    response_headers.insert(
        "x-encrypted-param",
        HeaderValue::from_str(&encrypted_param).expect("valid header value"),
    );
    (StatusCode::OK, response_headers, "").into_response()
}

async fn handle_send_message(
    State(state): State<Arc<MockWeixinState>>,
    headers: HeaderMap,
    body: Bytes,
) -> axum::Json<Value> {
    state.record("/ilink/bot/sendmessage", &headers, &body);
    axum::Json(json!({"ret": 0}))
}

/// Spawn the mock iLink server on an ephemeral local port and return its base URL.
pub(crate) async fn spawn_mock_weixin(state: Arc<MockWeixinState>) -> String {
    let app = Router::new()
        .route("/ilink/bot/getuploadurl", post(handle_get_upload_url))
        .route("/ilink/bot/sendmessage", post(handle_send_message))
        .route("/cdn-upload", post(handle_cdn_upload))
        .with_state(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock listener");
    let addr = listener.local_addr().expect("local addr");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}")
}
