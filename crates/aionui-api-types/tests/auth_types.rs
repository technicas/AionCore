//! Black-box tests for auth DTO serialization/deserialization.

use aionui_api_types::{
    AuthStatusResponse, ChangePasswordRequest, ChangeUsernameRequest, ChangeUsernameResponse, GenerateQrTokenRequest,
    LoginRequest, LoginResponse, PublicUser, QrLoginRequest, RefreshTokenRequest, WebuiGenerateQrTokenResponse,
};

// --- LoginRequest ---

#[test]
fn login_request_valid_json() {
    let json = r#"{"username":"admin","password":"secret123"}"#;
    let req: LoginRequest = serde_json::from_str(json).unwrap();
    assert_eq!(req.username, "admin");
    assert_eq!(req.password, "secret123");
}

#[test]
fn login_request_missing_password() {
    let json = r#"{"username":"admin"}"#;
    assert!(serde_json::from_str::<LoginRequest>(json).is_err());
}

#[test]
fn login_request_missing_username() {
    let json = r#"{"password":"secret"}"#;
    assert!(serde_json::from_str::<LoginRequest>(json).is_err());
}

#[test]
fn login_request_empty_body() {
    let json = r#"{}"#;
    assert!(serde_json::from_str::<LoginRequest>(json).is_err());
}

#[test]
fn login_request_extra_fields_ignored() {
    let json = r#"{"username":"admin","password":"secret","extra":"ignored"}"#;
    let req: LoginRequest = serde_json::from_str(json).unwrap();
    assert_eq!(req.username, "admin");
}

// --- LoginResponse ---

#[test]
fn login_response_serialization_matches_spec() {
    let resp = LoginResponse::new(
        PublicUser {
            id: "auth_1712345678_abc".into(),
            username: "admin".into(),
        },
        "eyJhbGciOiJIUzI1NiJ9".into(),
    );
    let json = serde_json::to_value(&resp).unwrap();

    assert_eq!(json["success"], true);
    assert_eq!(json["message"], "Login successful");
    assert_eq!(json["user"]["id"], "auth_1712345678_abc");
    assert_eq!(json["user"]["username"], "admin");
    assert_eq!(json["token"], "eyJhbGciOiJIUzI1NiJ9");
}

// --- ChangePasswordRequest ---

#[test]
fn change_password_request_snake_case() {
    let json = r#"{"current_password":"old_pass","new_password":"new_pass_123"}"#;
    let req: ChangePasswordRequest = serde_json::from_str(json).unwrap();
    assert_eq!(req.current_password, "old_pass");
    assert_eq!(req.new_password, "new_pass_123");
}

#[test]
fn change_password_request_rejects_camel_case() {
    let json = r#"{"currentPassword":"old","newPassword":"new"}"#;
    assert!(serde_json::from_str::<ChangePasswordRequest>(json).is_err());
}

#[test]
fn change_password_request_missing_new_password() {
    let json = r#"{"current_password":"old"}"#;
    assert!(serde_json::from_str::<ChangePasswordRequest>(json).is_err());
}

// --- ChangeUsernameRequest / ChangeUsernameResponse ---

#[test]
fn change_username_request_snake_case() {
    let json = r#"{"current_password":"old_pass","new_username":"renamed"}"#;
    let req: ChangeUsernameRequest = serde_json::from_str(json).unwrap();
    assert_eq!(req.current_password, "old_pass");
    assert_eq!(req.new_username, "renamed");
}

#[test]
fn change_username_request_rejects_camel_case() {
    let json = r#"{"currentPassword":"old","newUsername":"new"}"#;
    assert!(serde_json::from_str::<ChangeUsernameRequest>(json).is_err());
}

#[test]
fn change_username_request_missing_new_username() {
    let json = r#"{"current_password":"old"}"#;
    assert!(serde_json::from_str::<ChangeUsernameRequest>(json).is_err());
}

#[test]
fn change_username_response_serializes_username() {
    let json = serde_json::to_value(ChangeUsernameResponse {
        username: "renamed".into(),
    })
    .unwrap();
    assert_eq!(json["username"], "renamed");
}

// --- GenerateQrTokenRequest / WebuiGenerateQrTokenResponse ---

#[test]
fn generate_qr_token_request_snake_case() {
    let json = r#"{"current_password":"OldP@ssword1"}"#;
    let req: GenerateQrTokenRequest = serde_json::from_str(json).unwrap();
    assert_eq!(req.current_password, "OldP@ssword1");
}

#[test]
fn generate_qr_token_request_rejects_camel_case() {
    let json = r#"{"currentPassword":"OldP@ssword1"}"#;
    assert!(serde_json::from_str::<GenerateQrTokenRequest>(json).is_err());
}

#[test]
fn generate_qr_token_request_missing_field() {
    assert!(serde_json::from_str::<GenerateQrTokenRequest>("{}").is_err());
}

#[test]
fn webui_generate_qr_token_response_serializes_token_and_expiry() {
    let json = serde_json::to_value(WebuiGenerateQrTokenResponse {
        token: "abc123".into(),
        expires_at_ms: 1_700_000_000_000,
    })
    .unwrap();
    assert_eq!(json["token"], "abc123");
    assert_eq!(json["expires_at_ms"], 1_700_000_000_000i64);
}

// --- QrLoginRequest ---

#[test]
fn qr_login_request_snake_case() {
    let json = r#"{"qr_token":"token_abc_123"}"#;
    let req: QrLoginRequest = serde_json::from_str(json).unwrap();
    assert_eq!(req.qr_token, "token_abc_123");
}

#[test]
fn qr_login_request_rejects_camel_case() {
    let json = r#"{"qrToken":"abc"}"#;
    assert!(serde_json::from_str::<QrLoginRequest>(json).is_err());
}

#[test]
fn qr_login_request_missing_token() {
    let json = r#"{}"#;
    assert!(serde_json::from_str::<QrLoginRequest>(json).is_err());
}

// --- AuthStatusResponse ---

#[test]
fn auth_status_response_needs_setup() {
    let resp = AuthStatusResponse {
        success: true,
        needs_setup: true,
        user_count: 0,
        is_authenticated: false,
        auth_mode: true,
    };
    let json = serde_json::to_value(&resp).unwrap();

    assert_eq!(json["success"], true);
    assert_eq!(json["needs_setup"], true);
    assert_eq!(json["user_count"], 0);
    assert_eq!(json["is_authenticated"], false);
}

#[test]
fn auth_status_response_authenticated() {
    let resp = AuthStatusResponse {
        success: true,
        needs_setup: false,
        user_count: 2,
        is_authenticated: true,
        auth_mode: true,
    };
    let json = serde_json::to_value(&resp).unwrap();

    assert_eq!(json["needs_setup"], false);
    assert_eq!(json["user_count"], 2);
    assert_eq!(json["is_authenticated"], true);
}

#[test]
fn auth_status_response_uses_snake_case_keys() {
    let resp = AuthStatusResponse {
        success: true,
        needs_setup: false,
        user_count: 1,
        is_authenticated: true,
        auth_mode: true,
    };
    let json = serde_json::to_value(&resp).unwrap();
    let obj = json.as_object().unwrap();

    assert!(obj.contains_key("needs_setup"));
    assert!(obj.contains_key("user_count"));
    assert!(obj.contains_key("is_authenticated"));
    assert!(obj.contains_key("auth_mode"));
    assert!(!obj.contains_key("needsSetup"));
    assert!(!obj.contains_key("userCount"));
    assert!(!obj.contains_key("isAuthenticated"));
    assert!(!obj.contains_key("authMode"));
}

#[test]
fn auth_status_response_round_trip() {
    let original = AuthStatusResponse {
        success: true,
        needs_setup: true,
        user_count: 5,
        is_authenticated: false,
        auth_mode: false,
    };
    let serialized = serde_json::to_string(&original).unwrap();
    let deserialized: AuthStatusResponse = serde_json::from_str(&serialized).unwrap();

    assert_eq!(deserialized.success, original.success);
    assert_eq!(deserialized.needs_setup, original.needs_setup);
    assert_eq!(deserialized.user_count, original.user_count);
    assert_eq!(deserialized.is_authenticated, original.is_authenticated);
    assert_eq!(deserialized.auth_mode, original.auth_mode);
}

#[test]
fn auth_status_response_auth_mode_defaults_false() {
    let raw = r#"{"success":true,"needs_setup":true,"user_count":0,"is_authenticated":false}"#;
    let resp: AuthStatusResponse = serde_json::from_str(raw).unwrap();
    assert!(!resp.auth_mode);
}

// --- RefreshTokenRequest ---

#[test]
fn refresh_token_request_valid() {
    let json = r#"{"token":"eyJhbGciOiJIUzI1NiJ9.test"}"#;
    let req: RefreshTokenRequest = serde_json::from_str(json).unwrap();
    assert_eq!(req.token, "eyJhbGciOiJIUzI1NiJ9.test");
}

#[test]
fn refresh_token_request_missing_token() {
    let json = r#"{}"#;
    assert!(serde_json::from_str::<RefreshTokenRequest>(json).is_err());
}
