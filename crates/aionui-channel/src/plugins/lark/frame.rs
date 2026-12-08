use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use prost::Message;

pub const METHOD_CONTROL: i32 = 0;
pub const METHOD_DATA: i32 = 1;

#[derive(Clone, PartialEq, Message)]
pub struct PbHeader {
    #[prost(string, tag = "1")]
    pub key: String,
    #[prost(string, tag = "2")]
    pub value: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct PbFrame {
    #[prost(uint64, tag = "1")]
    pub seq_id: u64,
    #[prost(uint64, tag = "2")]
    pub log_id: u64,
    #[prost(int32, tag = "3")]
    pub service: i32,
    #[prost(int32, tag = "4")]
    pub method: i32,
    #[prost(message, repeated, tag = "5")]
    pub headers: Vec<PbHeader>,
    #[prost(string, tag = "6")]
    pub payload_encoding: String,
    #[prost(string, tag = "7")]
    pub payload_type: String,
    #[prost(bytes = "vec", tag = "8")]
    pub payload: Vec<u8>,
    #[prost(string, tag = "9")]
    pub log_id_new: String,
}

pub fn decode_frame(data: &[u8]) -> Result<PbFrame, prost::DecodeError> {
    PbFrame::decode(data)
}

pub fn encode_frame(frame: &PbFrame) -> Vec<u8> {
    frame.encode_to_vec()
}

pub fn get_header<'a>(headers: &'a [PbHeader], key: &str) -> Option<&'a str> {
    headers.iter().find(|h| h.key == key).map(|h| h.value.as_str())
}

pub fn build_ping_frame(service_id: i32) -> PbFrame {
    PbFrame {
        seq_id: 0,
        log_id: 0,
        service: service_id,
        method: METHOD_CONTROL,
        headers: vec![PbHeader {
            key: "type".into(),
            value: "ping".into(),
        }],
        payload_encoding: String::new(),
        payload_type: String::new(),
        payload: Vec::new(),
        log_id_new: String::new(),
    }
}

/// Build the ACK for a DATA frame, matching the official Go SDK.
///
/// The SDK's `Response` (`larksuite/oapi-sdk-go` `ws/model.go`) has no
/// `omitempty`: `{"code":<int>,"headers":<map or null>,"data":<bytes or null>}`.
/// `writeEventResponse` puts `biz_rt` on the FRAME headers, never in the
/// payload, so payload `headers` is always JSON `null`. A missing handler body
/// serialises as JSON `null` (nil `[]byte`); a present one as a base64 string.
pub fn build_ack_frame(original: &PbFrame, biz_rt_ms: u64, response: Option<&str>) -> PbFrame {
    // verified: the Go SDK's `writeEventResponse` assigns the ACK
    // `event.headers` from the original frame's headers and then adds
    // `biz_rt`; it filters nothing. Feishu may match the ACK by
    // message_id + sum/seq, so dropping any of them risks a timeout.
    let mut ack_headers = original.headers.clone();
    let biz_rt = biz_rt_ms.to_string();
    match ack_headers.iter_mut().find(|h| h.key == "biz_rt") {
        Some(existing) => existing.value = biz_rt,
        None => ack_headers.push(PbHeader {
            key: "biz_rt".into(),
            value: biz_rt,
        }),
    }

    let data = response.map(|body| BASE64_STANDARD.encode(body.as_bytes()));
    let payload = serde_json::json!({
        "code": 200,
        "headers": serde_json::Value::Null,
        "data": data,
    });

    PbFrame {
        seq_id: original.seq_id,
        log_id: original.log_id,
        service: original.service,
        method: METHOD_DATA,
        headers: ack_headers,
        payload_encoding: String::new(),
        payload_type: String::new(),
        payload: payload.to_string().into_bytes(),
        log_id_new: original.log_id_new.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_ping_frame() {
        let frame = PbFrame {
            seq_id: 0,
            log_id: 0,
            service: 1,
            method: METHOD_CONTROL,
            headers: vec![PbHeader {
                key: "type".into(),
                value: "ping".into(),
            }],
            payload_encoding: String::new(),
            payload_type: String::new(),
            payload: Vec::new(),
            log_id_new: String::new(),
        };
        let bytes = encode_frame(&frame);
        let decoded = decode_frame(&bytes).unwrap();
        assert_eq!(decoded.method, METHOD_CONTROL);
        assert_eq!(decoded.headers[0].key, "type");
        assert_eq!(decoded.headers[0].value, "ping");
    }

    #[test]
    fn round_trip_data_frame_with_payload() {
        let payload = br#"{"sender":{},"message":{}}"#;
        let frame = PbFrame {
            seq_id: 42,
            log_id: 100,
            service: 1,
            method: METHOD_DATA,
            headers: vec![
                PbHeader {
                    key: "type".into(),
                    value: "event".into(),
                },
                PbHeader {
                    key: "message_id".into(),
                    value: "msg_001".into(),
                },
                PbHeader {
                    key: "sum".into(),
                    value: "1".into(),
                },
                PbHeader {
                    key: "seq".into(),
                    value: "0".into(),
                },
            ],
            payload_encoding: String::new(),
            payload_type: String::new(),
            payload: payload.to_vec(),
            log_id_new: String::new(),
        };
        let bytes = encode_frame(&frame);
        let decoded = decode_frame(&bytes).unwrap();
        assert_eq!(decoded.seq_id, 42);
        assert_eq!(decoded.method, METHOD_DATA);
        assert_eq!(decoded.payload, payload);
        assert_eq!(decoded.headers.len(), 4);
    }

    #[test]
    fn decode_invalid_bytes_returns_error() {
        let result = decode_frame(&[0xFF, 0xFF, 0xFF]);
        assert!(result.is_err());
    }

    #[test]
    fn build_ping_frame_has_correct_structure() {
        let frame = build_ping_frame(7);
        assert_eq!(frame.method, METHOD_CONTROL);
        assert_eq!(frame.service, 7);
        let type_header = frame.headers.iter().find(|h| h.key == "type").unwrap();
        assert_eq!(type_header.value, "ping");
    }

    #[test]
    fn build_ack_frame_has_official_payload_shape() {
        let original = PbFrame {
            seq_id: 10,
            log_id: 20,
            service: 1,
            method: METHOD_DATA,
            headers: vec![
                PbHeader {
                    key: "type".into(),
                    value: "event".into(),
                },
                PbHeader {
                    key: "message_id".into(),
                    value: "msg_x".into(),
                },
            ],
            payload_encoding: String::new(),
            payload_type: String::new(),
            payload: Vec::new(),
            log_id_new: String::new(),
        };
        let ack = build_ack_frame(&original, 37, None);
        assert_eq!(ack.method, METHOD_DATA);
        let payload: serde_json::Value = serde_json::from_slice(&ack.payload).unwrap();
        assert_eq!(
            payload,
            serde_json::json!({"code": 200, "headers": null, "data": null}),
            "payload must match the Go SDK Response with a nil body"
        );
        let biz_rt = ack.headers.iter().find(|h| h.key == "biz_rt").unwrap();
        assert_eq!(biz_rt.value, "37", "biz_rt belongs on the frame headers");
        assert!(
            ack.headers.iter().all(|h| h.key != "headers"),
            "biz_rt must not be mirrored into the payload"
        );
    }

    #[test]
    fn build_ack_frame_base64_encodes_the_handler_body() {
        let original = PbFrame {
            seq_id: 1,
            log_id: 2,
            service: 1,
            method: METHOD_DATA,
            headers: vec![],
            payload_encoding: String::new(),
            payload_type: String::new(),
            payload: Vec::new(),
            log_id_new: String::new(),
        };
        let body = r#"{"toast":{"type":"info","content":"ok"}}"#;
        let ack = build_ack_frame(&original, 5, Some(body));
        let payload: serde_json::Value = serde_json::from_slice(&ack.payload).unwrap();
        assert_eq!(
            payload,
            serde_json::json!({
                "code": 200,
                "headers": null,
                "data": BASE64_STANDARD.encode(body.as_bytes()),
            })
        );
    }

    #[test]
    fn get_header_finds_existing_key() {
        let headers = vec![
            PbHeader {
                key: "type".into(),
                value: "event".into(),
            },
            PbHeader {
                key: "sum".into(),
                value: "3".into(),
            },
        ];
        assert_eq!(get_header(&headers, "type"), Some("event"));
        assert_eq!(get_header(&headers, "sum"), Some("3"));
        assert_eq!(get_header(&headers, "missing"), None);
    }

    #[test]
    fn build_ack_frame_retains_all_original_headers() {
        let original = PbFrame {
            seq_id: 5,
            log_id: 10,
            service: 1,
            method: METHOD_DATA,
            headers: vec![
                PbHeader {
                    key: "type".into(),
                    value: "event".into(),
                },
                PbHeader {
                    key: "message_id".into(),
                    value: "msg_99".into(),
                },
                PbHeader {
                    key: "trace_id".into(),
                    value: "trace_abc".into(),
                },
                PbHeader {
                    key: "sum".into(),
                    value: "3".into(),
                },
                PbHeader {
                    key: "seq".into(),
                    value: "1".into(),
                },
            ],
            payload_encoding: String::new(),
            payload_type: String::new(),
            payload: Vec::new(),
            log_id_new: String::new(),
        };
        let ack = build_ack_frame(&original, 12, None);
        let keys: Vec<&str> = ack.headers.iter().map(|h| h.key.as_str()).collect();
        // The Go SDK copies the original headers verbatim; Feishu may match the
        // ACK by message_id + sum/seq, so nothing may be dropped.
        for key in ["type", "message_id", "trace_id", "sum", "seq", "biz_rt"] {
            assert!(keys.contains(&key), "ACK header {key} missing: {keys:?}");
        }
        assert_eq!(ack.headers.len(), 6);
        assert_eq!(ack.headers[3].value, "3", "original values are preserved");
    }

    #[test]
    fn build_ack_frame_replaces_an_existing_biz_rt() {
        let original = PbFrame {
            seq_id: 1,
            log_id: 2,
            service: 1,
            method: METHOD_DATA,
            headers: vec![PbHeader {
                key: "biz_rt".into(),
                value: "stale".into(),
            }],
            payload_encoding: String::new(),
            payload_type: String::new(),
            payload: Vec::new(),
            log_id_new: String::new(),
        };
        let ack = build_ack_frame(&original, 42, None);
        let biz_rt: Vec<&str> = ack
            .headers
            .iter()
            .filter(|h| h.key == "biz_rt")
            .map(|h| h.value.as_str())
            .collect();
        assert_eq!(
            biz_rt,
            vec!["42"],
            "an existing biz_rt must be replaced, not duplicated"
        );
    }

    #[test]
    fn build_ack_frame_echoes_seq_and_log_ids() {
        let original = PbFrame {
            seq_id: 77,
            log_id: 88,
            service: 3,
            method: METHOD_DATA,
            headers: vec![],
            payload_encoding: String::new(),
            payload_type: String::new(),
            payload: Vec::new(),
            log_id_new: "new_log_xyz".into(),
        };
        let ack = build_ack_frame(&original, 0, None);
        assert_eq!(ack.seq_id, 77);
        assert_eq!(ack.log_id, 88);
        assert_eq!(ack.service, 3);
        assert_eq!(ack.log_id_new, "new_log_xyz");
    }
}
