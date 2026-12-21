use aion_types::message::{ContentBlock, ImageInputCapability, ImageUrl, SUPPORTED_IMAGE_MEDIA_TYPES};
use aionui_common::constants::AIONUI_FILES_MARKER;
use base64::Engine as _;
use tracing::warn;

use crate::media::{MediaAttachment, MediaKind, partition_media, read_media_bytes};
use crate::types::PromptMediaCaps;

const ATTACHED_FILES_HEADER: &str = "[Attached files]";

/// Map the resolved aionrs image-input capability to prompt media caps.
///
/// Only `ImageInputCapability::Supported` allows inlining image content blocks;
/// aionrs never receives audio prompt blocks from AionCore.
pub(super) fn prompt_media_caps_for_image_input(capability: ImageInputCapability) -> PromptMediaCaps {
    PromptMediaCaps {
        image: capability.supports_images(),
        audio: false,
    }
}

/// Build provider-independent user input from the message and its attachments.
///
/// Attachments remain local paths in the conversation snapshot (and in the
/// text block). When the model supports vision, image attachments are also
/// inlined as `ContentBlock::Image` data-URI blocks; the `ViewImage` tool stays
/// available for on-demand viewing.
pub(super) async fn build_content_blocks(content: &str, files: &[String], caps: PromptMediaCaps) -> Vec<ContentBlock> {
    build_content_blocks_with_reader(content, files, caps, |attachment| async move {
        read_media_bytes(&attachment).await
    })
    .await
}

/// Inline image attachments when `caps.image` is set, reusing the shared
/// `media::partition_media` classification (mime, SVG exclusion, regular-file,
/// size limit) and `media::read_media_bytes` (size re-check + warn logging).
///
/// Fail-safe: any media attachment that cannot be inlined (read failure,
/// unsupported image mime, content not matching the declared type) degrades the
/// WHOLE prompt to the legacy path-only text block — the same whole-prompt
/// fallback the ACP prompt builder uses. The text block always lists every
/// attachment path, so no message or path is lost and `ViewImage` can still
/// load the file on demand.
async fn build_content_blocks_with_reader<F, Fut>(
    content: &str,
    files: &[String],
    caps: PromptMediaCaps,
    read: F,
) -> Vec<ContentBlock>
where
    F: Fn(MediaAttachment) -> Fut,
    Fut: std::future::Future<Output = Option<Vec<u8>>>,
{
    let text = legacy_attached_files_text(content, files);
    let text_only = || {
        if text.is_empty() {
            Vec::new()
        } else {
            vec![ContentBlock::Text { text: text.clone() }]
        }
    };

    let partition = partition_media(content, files, caps);
    if partition.media.is_empty() {
        return text_only();
    }

    let mut image_blocks = Vec::with_capacity(partition.media.len());
    for attachment in &partition.media {
        if attachment.kind != MediaKind::Image {
            warn!(
                path = %attachment.path,
                "aionrs prompt does not inline non-image media blocks; falling back to path-only prompt"
            );
            return text_only();
        }
        if !SUPPORTED_IMAGE_MEDIA_TYPES.contains(&attachment.mime.as_str()) {
            warn!(
                path = %attachment.path,
                media_type = %attachment.mime,
                "inline image media type is not supported by aionrs image input; falling back to path-only prompt"
            );
            return text_only();
        }
        let Some(bytes) = read(attachment.clone()).await else {
            warn!(
                path = %attachment.path,
                "inline image read failed; falling back to path-only prompt"
            );
            return text_only();
        };
        let Some(detected_mime) = detect_image_media_type(&bytes) else {
            warn!(
                path = %attachment.path,
                media_type = %attachment.mime,
                "inline image content is not a JPEG/PNG/GIF/WebP payload; falling back to path-only prompt"
            );
            return text_only();
        };
        if detected_mime != attachment.mime {
            warn!(
                path = %attachment.path,
                declared_media_type = %attachment.mime,
                detected_media_type = detected_mime,
                "inline image content does not match its declared media type; falling back to path-only prompt"
            );
            return text_only();
        }
        let encoded = base64::engine::general_purpose::STANDARD.encode(&bytes);
        image_blocks.push(ContentBlock::Image {
            image_url: ImageUrl {
                url: format!("data:{detected_mime};base64,{encoded}"),
            },
        });
    }

    let mut blocks = text_only();
    blocks.extend(image_blocks);
    blocks
}

/// Detect the media type of image bytes from their magic prefix (same formats
/// aionrs `image_loader` / `ImageUrl::validate` accept).
fn detect_image_media_type(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some("image/png")
    } else if bytes.starts_with(b"\xff\xd8\xff") {
        Some("image/jpeg")
    } else if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        Some("image/gif")
    } else if bytes.len() >= 12 && bytes.starts_with(b"RIFF") && &bytes[8..12] == b"WEBP" {
        Some("image/webp")
    } else {
        None
    }
}

fn legacy_attached_files_text(content: &str, files: &[String]) -> String {
    let mut text = strip_attachment_metadata(content, files).trim().to_owned();
    if !files.is_empty() {
        if !text.is_empty() {
            text.push_str("\n\n");
        }
        text.push_str(ATTACHED_FILES_HEADER);
        for file_path in files {
            text.push('\n');
            text.push_str(file_path);
        }
    }
    text
}

fn strip_attachment_metadata<'a>(content: &'a str, files: &[String]) -> &'a str {
    if files.is_empty() {
        return content;
    }
    let Some((user_text, metadata)) = content.rsplit_once(AIONUI_FILES_MARKER) else {
        return content;
    };
    let metadata_files = metadata.lines().map(str::trim).filter(|line| !line.is_empty());
    if metadata_files.eq(files.iter().map(String::as_str)) {
        user_text
    } else {
        content
    }
}

#[cfg(test)]
#[path = "content_test.rs"]
mod content_test;
