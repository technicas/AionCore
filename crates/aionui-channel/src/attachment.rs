//! Shared attachment delivery helper for inbound channel relays and the
//! external-turn outlet (BUG-152).
//!
//! The app layer implements [`AttachmentResolver`] (path policy + reading bytes
//! into memory); this module owns the user-facing notices, per-batch limits,
//! deterministic idempotency UUIDs and the capability check.

use std::time::{Duration, Instant};

use aionui_common::channel_send::{ChannelSendBlock, ChannelSendIssue, ChannelSendKind, sanitize_file_name};
use async_trait::async_trait;
use tracing::warn;

use crate::error::ChannelError;
use crate::stream_relay::ChannelSender;
use crate::types::{MediaKind, OutboundAttachment, PluginType};

/// Maximum attachments honoured per turn.
pub const MAX_ATTACHMENT_BLOCKS: usize = 5;
/// Total bytes allowed for one turn's attachment batch.
pub const MAX_ATTACHMENT_BATCH_BYTES: usize = 50 * 1024 * 1024;
/// Per-file policy ceiling (Lark's hard limit is 30 MB).
pub const MAX_ATTACHMENT_FILE_BYTES: usize = 20 * 1024 * 1024;
/// Per-image policy ceiling (matches Lark's 10 MB image limit).
pub const MAX_ATTACHMENT_IMAGE_BYTES: usize = 10 * 1024 * 1024;
/// Minimum gap between attachment batches for one conversation.
pub const ATTACHMENT_BATCH_WINDOW: Duration = Duration::from_secs(10);

/// Failure classes surfaced to the user with fixed Chinese wording.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttachmentError {
    OutsideAllowedRoots,
    NotFound,
    EmptyOrTooLarge,
    UnsupportedType,
    Unreadable,
    UnsupportedChannel,
}

impl AttachmentError {
    /// User-facing notice for this failure class.
    pub fn notice(&self, file_name: &str) -> String {
        match self {
            Self::UnsupportedChannel => notice_unsupported(file_name),
            Self::OutsideAllowedRoots => format!("⚠️ 文件不在允许发送的目录内，未发送：{file_name}"),
            Self::NotFound => format!("⚠️ 文件不存在，未发送：{file_name}"),
            Self::EmptyOrTooLarge => format!("⚠️ 文件超过大小限制或为空，未发送：{file_name}"),
            Self::UnsupportedType => format!("⚠️ 暂不支持发送该类型文件，未发送：{file_name}"),
            Self::Unreadable => notice_send_failed(file_name),
        }
    }
}

/// Resolves a protocol block to in-memory attachment bytes + display name.
///
/// Implemented in `aionui-app` with the full path-safety policy; unit tests in
/// this crate use mock resolvers.
#[async_trait]
pub trait AttachmentResolver: Send + Sync {
    async fn resolve(
        &self,
        user_id: &str,
        conversation_id: &str,
        block: &ChannelSendBlock,
    ) -> Result<OutboundAttachment, AttachmentError>;

    /// Per-conversation batch rate limit (at most one batch per 10 seconds).
    /// Returning `false` makes the caller skip this batch.
    fn allow_batch(&self, _conversation_id: &str) -> bool {
        true
    }
}

pub const NOTICE_FORMAT: &str = "⚠️ 附件发送指令格式有误，未发送";
pub const NOTICE_PARTIAL: &str = "⚠️ 单次发送附件过多或过大，仅发送了部分文件";
pub const NOTICE_RATE_LIMITED: &str = "⚠️ 附件发送过于频繁，请稍后再试";

pub fn notice_unsupported(file_name: &str) -> String {
    format!("⚠️ 当前渠道暂不支持发送文件：{file_name}")
}

pub fn notice_send_failed(file_name: &str) -> String {
    format!("⚠️ 文件发送失败，请稍后重试：{file_name}")
}

/// Display name used in notices: sanitised block `fileName`, else the path's
/// sanitised basename, else a generic placeholder.
pub fn block_display_name(block: &ChannelSendBlock) -> String {
    if let Some(name) = block.file_name.as_deref()
        && !name.trim().is_empty()
    {
        return sanitize_file_name(name);
    }
    let basename = block
        .path
        .rsplit(['/', '\\'])
        .find(|part| !part.trim().is_empty())
        .unwrap_or("");
    let cleaned = sanitize_file_name(basename);
    if cleaned.is_empty() {
        "文件".to_owned()
    } else {
        cleaned
    }
}

/// Map parser issues to user notices (deduplicated, order preserved).
pub fn issue_notices(issues: &[ChannelSendIssue]) -> Vec<String> {
    let mut notices: Vec<String> = Vec::new();
    for issue in issues {
        let notice = match issue {
            ChannelSendIssue::InvalidJson
            | ChannelSendIssue::UnsupportedType
            | ChannelSendIssue::MissingPath
            | ChannelSendIssue::InvalidField
            | ChannelSendIssue::Unclosed => NOTICE_FORMAT,
            ChannelSendIssue::TooMany => NOTICE_PARTIAL,
        };
        if !notices.iter().any(|existing| existing == notice) {
            notices.push(notice.to_owned());
        }
    }
    notices
}

/// Per-conversation batch rate limiter used by the app-layer resolver.
#[derive(Debug, Default)]
pub struct BatchRateLimiter {
    last: std::sync::Mutex<std::collections::HashMap<String, Instant>>,
}

impl BatchRateLimiter {
    /// Returns true when the batch is allowed and records its start.
    pub fn allow(&self, conversation_id: &str) -> bool {
        let now = Instant::now();
        let Ok(mut guard) = self.last.lock() else {
            return true;
        };
        if guard
            .get(conversation_id)
            .is_some_and(|last| now.duration_since(*last) < ATTACHMENT_BATCH_WINDOW)
        {
            return false;
        }
        guard.insert(conversation_id.to_owned(), now);
        true
    }
}

/// Deterministic idempotency UUID for one attachment:
/// `fnv1a(owner, plugin, chat, turn, "attachment", index)` formatted like the
/// outbound segment UUID (36 chars, well under Lark's 50-char limit).
pub fn attachment_uuid(owner_user_id: &str, plugin_id: &str, chat_id: &str, turn_id: &str, index: u32) -> String {
    fn fnv1a64(mut hash: u64, bytes: &[u8]) -> u64 {
        for byte in bytes {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x100000001b3);
        }
        hash
    }
    let mut high = 0xcbf29ce484222325u64;
    let mut low = 0x84222325cbf29ce4u64;
    for field in [owner_user_id, plugin_id, chat_id, turn_id, "attachment"] {
        high = fnv1a64(high, field.as_bytes());
        high = fnv1a64(high, &[0x1f]);
        low = fnv1a64(low, field.as_bytes());
        low = fnv1a64(low, &[0x1f]);
    }
    let index = index.to_le_bytes();
    high = fnv1a64(high, &index);
    low = fnv1a64(low, &index);
    format!(
        "{:08x}-{:04x}-4{:03x}-a{:03x}-{:012x}",
        (high >> 32) as u32,
        (high & 0xffff) as u16,
        (high >> 16) & 0x0fff,
        (low >> 48) & 0x0fff,
        low & 0x0000_ffff_ffff_ffff
    )
}

/// Target context for one attachment batch.
pub struct AttachmentDeliveryTarget<'a> {
    pub owner_user_id: &'a str,
    pub platform: PluginType,
    pub plugin_id: &'a str,
    pub chat_id: &'a str,
    pub turn_id: &'a str,
    pub conversation_id: &'a str,
}

/// Result of attempting to deliver a batch; captions/notices are returned for
/// the caller to send AFTER the file messages (order contract: text card →
/// files → captions → notices).
#[derive(Debug, Default, PartialEq, Eq)]
pub struct AttachmentDeliveryOutcome {
    pub sent: usize,
    pub failed: usize,
    pub captions: Vec<String>,
    pub notices: Vec<String>,
    pub sent_names: Vec<String>,
}

fn media_kind(kind: ChannelSendKind) -> MediaKind {
    match kind {
        ChannelSendKind::File => MediaKind::File,
        ChannelSendKind::Image => MediaKind::Image,
    }
}

/// Resolve and send each attachment in order, enforcing capability, batch
/// limits, per-kind limits (resolver), and deterministic UUIDs.
pub async fn deliver_attachments(
    sender: &dyn ChannelSender,
    resolver: Option<&dyn AttachmentResolver>,
    target: &AttachmentDeliveryTarget<'_>,
    blocks: &[ChannelSendBlock],
    issues: &[ChannelSendIssue],
) -> AttachmentDeliveryOutcome {
    let mut outcome = AttachmentDeliveryOutcome {
        notices: issue_notices(issues),
        ..Default::default()
    };
    if blocks.is_empty() {
        return outcome;
    }
    let capabilities = sender.capabilities(target.owner_user_id, target.plugin_id);
    if !capabilities.file_send && !capabilities.image_send {
        for block in blocks {
            outcome.notices.push(notice_unsupported(&block_display_name(block)));
        }
        return outcome;
    }
    let Some(resolver) = resolver else {
        for block in blocks {
            outcome.notices.push(notice_send_failed(&block_display_name(block)));
        }
        return outcome;
    };
    if !resolver.allow_batch(target.conversation_id) {
        warn!(
            conversation_id = %target.conversation_id,
            "attachment batch skipped: rate limited"
        );
        outcome.notices.push(NOTICE_RATE_LIMITED.to_owned());
        return outcome;
    }

    let mut total_bytes = 0usize;
    for (index, block) in blocks.iter().enumerate() {
        if index >= MAX_ATTACHMENT_BLOCKS {
            outcome.notices.push(NOTICE_PARTIAL.to_owned());
            break;
        }
        let display = block_display_name(block);
        let kind_supported = match media_kind(block.kind) {
            MediaKind::File => capabilities.file_send,
            MediaKind::Image => capabilities.image_send,
        };
        if !kind_supported {
            outcome.notices.push(notice_unsupported(&display));
            continue;
        }
        let attachment = match resolver
            .resolve(target.owner_user_id, target.conversation_id, block)
            .await
        {
            Ok(attachment) => attachment,
            Err(error) => {
                // Resolver rejections are failures too: count them so relay
                // logs (`attachments/sent/failed`) never report `failed:0`
                // while nothing was sent (BUG-172 diagnosability).
                outcome.failed += 1;
                warn!(
                    conversation_id = %target.conversation_id,
                    turn_id = %target.turn_id,
                    platform = %target.platform,
                    index,
                    error = ?error,
                    "attachment rejected"
                );
                outcome.notices.push(error.notice(&display));
                continue;
            }
        };
        if total_bytes.saturating_add(attachment.bytes.len()) > MAX_ATTACHMENT_BATCH_BYTES {
            outcome.notices.push(NOTICE_PARTIAL.to_owned());
            break;
        }
        total_bytes += attachment.bytes.len();
        let uuid = attachment_uuid(
            target.owner_user_id,
            target.plugin_id,
            target.chat_id,
            target.turn_id,
            index as u32,
        );
        match sender
            .send_file(
                target.owner_user_id,
                target.plugin_id,
                target.chat_id,
                &attachment,
                Some(&uuid),
            )
            .await
        {
            Ok(_message_id) => {
                outcome.sent += 1;
                outcome.sent_names.push(attachment.file_name.clone());
                if let Some(caption) = block.caption.as_deref()
                    && !caption.trim().is_empty()
                {
                    outcome.captions.push(caption.to_owned());
                }
                warn!(
                    target: "channel_attachment_audit",
                    conversation_id = %target.conversation_id,
                    turn_id = %target.turn_id,
                    platform = %target.platform,
                    index,
                    bytes = attachment.bytes.len(),
                    ext = attachment.file_name.rsplit_once('.').map(|(_, e)| e).unwrap_or(""),
                    result = "sent",
                    "channel attachment processed"
                );
            }
            Err(ChannelError::Unsupported(_)) => {
                outcome.notices.push(notice_unsupported(&attachment.file_name));
            }
            Err(error) => {
                outcome.failed += 1;
                warn!(
                    target: "channel_attachment_audit",
                    conversation_id = %target.conversation_id,
                    turn_id = %target.turn_id,
                    platform = %target.platform,
                    index,
                    bytes = attachment.bytes.len(),
                    result = "failed",
                    error_kind = "send_failed",
                    "channel attachment processed"
                );
                warn!(
                    conversation_id = %target.conversation_id,
                    turn_id = %target.turn_id,
                    platform = %target.platform,
                    index,
                    error = %error,
                    "attachment send failed"
                );
                outcome.notices.push(notice_send_failed(&attachment.file_name));
            }
        }
    }
    outcome
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{ChannelCapabilities, OutboundAttachment};
    use std::sync::Mutex;

    struct MockResolver {
        result: Result<OutboundAttachment, AttachmentError>,
        allow: bool,
    }

    #[async_trait]
    impl AttachmentResolver for MockResolver {
        async fn resolve(
            &self,
            _user_id: &str,
            _conversation_id: &str,
            _block: &ChannelSendBlock,
        ) -> Result<OutboundAttachment, AttachmentError> {
            self.result.clone()
        }

        fn allow_batch(&self, _conversation_id: &str) -> bool {
            self.allow
        }
    }

    struct MockSender {
        caps: ChannelCapabilities,
        sent: Mutex<Vec<(String, Option<String>)>>,
        ok: bool,
    }

    #[async_trait]
    impl ChannelSender for MockSender {
        async fn send_message(
            &self,
            _owner: &str,
            _plugin: &str,
            _chat: &str,
            _message: crate::types::UnifiedOutgoingMessage,
        ) -> Result<String, ChannelError> {
            Ok("m".into())
        }
        async fn edit_message(
            &self,
            _owner: &str,
            _plugin: &str,
            _chat: &str,
            _message_id: &str,
            _message: crate::types::UnifiedOutgoingMessage,
        ) -> Result<(), ChannelError> {
            Ok(())
        }
        fn capabilities(&self, _owner: &str, _plugin: &str) -> ChannelCapabilities {
            self.caps
        }
        async fn send_file(
            &self,
            _owner: &str,
            _plugin: &str,
            _chat: &str,
            file: &OutboundAttachment,
            uuid: Option<&str>,
        ) -> Result<String, ChannelError> {
            self.sent
                .lock()
                .unwrap()
                .push((file.file_name.clone(), uuid.map(str::to_owned)));
            if self.ok {
                Ok("m".into())
            } else {
                Err(ChannelError::MessageSendFailed("boom".into()))
            }
        }
    }

    fn block(path: &str) -> ChannelSendBlock {
        ChannelSendBlock {
            kind: ChannelSendKind::File,
            path: path.into(),
            file_name: Some("report.pdf".into()),
            caption: Some("周报".into()),
        }
    }

    fn target() -> AttachmentDeliveryTarget<'static> {
        AttachmentDeliveryTarget {
            owner_user_id: "u1",
            platform: PluginType::Lark,
            plugin_id: "lark",
            chat_id: "oc_1",
            turn_id: "turn-1",
            conversation_id: "conv-1",
        }
    }

    #[tokio::test]
    async fn unsupported_channel_emits_notice_without_sending() {
        let sender = MockSender {
            caps: ChannelCapabilities::default(),
            sent: Mutex::new(Vec::new()),
            ok: true,
        };
        let attachment = OutboundAttachment {
            file_name: "report.pdf".into(),
            media_kind: MediaKind::File,
            bytes: vec![1],
        };
        let resolver = MockResolver {
            result: Ok(attachment),
            allow: true,
        };
        let outcome = deliver_attachments(&sender, Some(&resolver), &target(), &[block("a.pdf")], &[]).await;
        assert_eq!(outcome.sent, 0);
        assert!(
            sender.sent.lock().unwrap().is_empty(),
            "no send_file call on unsupported channel"
        );
        assert_eq!(
            outcome.notices,
            vec!["⚠️ 当前渠道暂不支持发送文件：report.pdf".to_owned()]
        );
    }

    #[tokio::test]
    async fn supported_channel_sends_with_uuid_and_collects_captions() {
        let sender = MockSender {
            caps: ChannelCapabilities {
                file_send: true,
                image_send: true,
            },
            sent: Mutex::new(Vec::new()),
            ok: true,
        };
        let attachment = OutboundAttachment {
            file_name: "report.pdf".into(),
            media_kind: MediaKind::File,
            bytes: vec![1, 2, 3],
        };
        let resolver = MockResolver {
            result: Ok(attachment),
            allow: true,
        };
        let outcome = deliver_attachments(&sender, Some(&resolver), &target(), &[block("a.pdf")], &[]).await;
        assert_eq!(outcome.sent, 1);
        assert_eq!(outcome.captions, vec!["周报".to_owned()]);
        assert!(outcome.notices.is_empty());
        let sent = sender.sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        let uuid = sent[0].1.as_deref().unwrap();
        assert_eq!(uuid.len(), 36, "uuid: {uuid}");
        assert!(uuid.len() <= 50);
        assert_eq!(
            uuid,
            attachment_uuid("u1", "lark", "oc_1", "turn-1", 0),
            "deterministic per turn+index"
        );
        assert_ne!(
            attachment_uuid("u1", "lark", "oc_1", "turn-1", 0),
            attachment_uuid("u1", "lark", "oc_1", "turn-1", 1),
            "different indexes differ"
        );
        assert_ne!(
            attachment_uuid("u1", "lark", "oc_1", "turn-1", 0),
            attachment_uuid("u1", "lark", "oc_1", "turn-2", 0),
            "different turns differ"
        );
    }

    #[tokio::test]
    async fn resolver_errors_map_to_contract_notices() {
        let sender = MockSender {
            caps: ChannelCapabilities {
                file_send: true,
                image_send: true,
            },
            sent: Mutex::new(Vec::new()),
            ok: true,
        };
        for (error, expected) in [
            (
                AttachmentError::OutsideAllowedRoots,
                "⚠️ 文件不在允许发送的目录内，未发送：report.pdf",
            ),
            (AttachmentError::NotFound, "⚠️ 文件不存在，未发送：report.pdf"),
            (
                AttachmentError::EmptyOrTooLarge,
                "⚠️ 文件超过大小限制或为空，未发送：report.pdf",
            ),
            (
                AttachmentError::UnsupportedType,
                "⚠️ 暂不支持发送该类型文件，未发送：report.pdf",
            ),
        ] {
            let resolver = MockResolver {
                result: Err(error),
                allow: true,
            };
            let outcome = deliver_attachments(&sender, Some(&resolver), &target(), &[block("a.pdf")], &[]).await;
            assert_eq!(outcome.sent, 0);
            assert_eq!(outcome.failed, 1, "a rejected attachment must be counted as failed");
            assert_eq!(outcome.notices, vec![expected.to_owned()]);
        }
        assert!(sender.sent.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn send_failure_and_partial_batch_produce_notices() {
        let sender = MockSender {
            caps: ChannelCapabilities {
                file_send: true,
                image_send: true,
            },
            sent: Mutex::new(Vec::new()),
            ok: false,
        };
        let resolver = MockResolver {
            result: Ok(OutboundAttachment {
                file_name: "report.pdf".into(),
                media_kind: MediaKind::File,
                bytes: vec![1],
            }),
            allow: true,
        };
        let outcome = deliver_attachments(&sender, Some(&resolver), &target(), &[block("a.pdf")], &[]).await;
        assert_eq!(outcome.failed, 1);
        assert_eq!(
            outcome.notices,
            vec!["⚠️ 文件发送失败，请稍后重试：report.pdf".to_owned()]
        );

        // Six blocks: first five attempted, sixth yields the partial notice.
        let sender_ok = MockSender {
            caps: ChannelCapabilities {
                file_send: true,
                image_send: true,
            },
            sent: Mutex::new(Vec::new()),
            ok: true,
        };
        let blocks: Vec<ChannelSendBlock> = (0..6).map(|i| block(&format!("{i}.pdf"))).collect();
        let outcome = deliver_attachments(&sender_ok, Some(&resolver), &target(), &blocks, &[]).await;
        assert_eq!(outcome.sent, 5);
        assert!(
            outcome.notices.iter().any(|n| n == NOTICE_PARTIAL),
            "{:?}",
            outcome.notices
        );
    }

    #[tokio::test]
    async fn issue_notices_are_deduplicated_and_mapped() {
        assert_eq!(
            issue_notices(&[
                ChannelSendIssue::InvalidJson,
                ChannelSendIssue::Unclosed,
                ChannelSendIssue::TooMany,
                ChannelSendIssue::TooMany,
            ]),
            vec![NOTICE_FORMAT.to_owned(), NOTICE_PARTIAL.to_owned()]
        );
    }

    #[tokio::test]
    async fn batch_rate_limit_skips_second_batch() {
        let limiter = BatchRateLimiter::default();
        assert!(limiter.allow("conv-1"));
        assert!(!limiter.allow("conv-1"));
        assert!(limiter.allow("conv-2"));
        let sender = MockSender {
            caps: ChannelCapabilities {
                file_send: true,
                image_send: true,
            },
            sent: Mutex::new(Vec::new()),
            ok: true,
        };
        let resolver = MockResolver {
            result: Ok(OutboundAttachment {
                file_name: "report.pdf".into(),
                media_kind: MediaKind::File,
                bytes: vec![1],
            }),
            allow: false,
        };
        let outcome = deliver_attachments(&sender, Some(&resolver), &target(), &[block("a.pdf")], &[]).await;
        assert_eq!(outcome.sent, 0);
        assert_eq!(outcome.notices, vec![NOTICE_RATE_LIMITED.to_owned()]);
    }
}
