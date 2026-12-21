use aion_types::message::{ContentBlock, ImageInputCapability};
use aionui_common::constants::AIONUI_FILES_MARKER;
use base64::Engine as _;

use crate::types::PromptMediaCaps;

use super::{build_content_blocks, build_content_blocks_with_reader, prompt_media_caps_for_image_input};

const PNG_BYTES: &[u8] = b"\x89PNG\r\n\x1a\nfake-png-payload";
const CAPS_IMAGE: PromptMediaCaps = PromptMediaCaps {
    image: true,
    audio: false,
};

fn inline(content: &str, paths: &[&str]) -> String {
    format!("{content}\n\n{AIONUI_FILES_MARKER}\n{}", paths.join("\n"))
}

fn temp_file(dir: &tempfile::TempDir, name: &str, bytes: &[u8]) -> String {
    let path = dir.path().join(name);
    std::fs::write(&path, bytes).expect("write fixture");
    path.to_string_lossy().into_owned()
}

fn expected_text(content: &str, paths: &[String]) -> String {
    let mut text = content.to_owned();
    if !paths.is_empty() {
        if !text.is_empty() {
            text.push_str("\n\n");
        }
        text.push_str("[Attached files]");
        for path in paths {
            text.push('\n');
            text.push_str(path);
        }
    }
    text
}

#[tokio::test]
async fn keeps_image_as_path_for_on_demand_viewing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let image_path = temp_file(&dir, "image.png", PNG_BYTES);
    let content = inline("look at this", &[image_path.as_str()]);

    let blocks = build_content_blocks(&content, std::slice::from_ref(&image_path), PromptMediaCaps::default()).await;

    assert_eq!(blocks.len(), 1);
    assert!(matches!(
        &blocks[0],
        ContentBlock::Text { text }
            if text == &expected_text("look at this", std::slice::from_ref(&image_path))
    ));
}

#[tokio::test]
async fn inlines_image_block_when_vision_is_supported() {
    let dir = tempfile::tempdir().expect("tempdir");
    let image_path = temp_file(&dir, "image.png", PNG_BYTES);
    let content = inline("look at this", &[image_path.as_str()]);

    let blocks = build_content_blocks(&content, std::slice::from_ref(&image_path), CAPS_IMAGE).await;

    assert_eq!(blocks.len(), 2, "expected text + image blocks, got: {blocks:?}");
    assert!(matches!(
        &blocks[0],
        ContentBlock::Text { text }
            if text == &expected_text("look at this", std::slice::from_ref(&image_path))
    ));
    let encoded = base64::engine::general_purpose::STANDARD.encode(PNG_BYTES);
    assert!(matches!(
        &blocks[1],
        ContentBlock::Image { image_url }
            if image_url.url == format!("data:image/png;base64,{encoded}")
    ));
}

#[tokio::test]
async fn inlines_image_and_keeps_all_attachment_paths_in_text() {
    let dir = tempfile::tempdir().expect("tempdir");
    let image_path = temp_file(&dir, "photo.jpg", b"\xff\xd8\xff\xe0fake-jpeg");
    let doc_path = temp_file(&dir, "notes.pdf", b"%PDF-1.7");
    let files = vec![image_path.clone(), doc_path.clone()];
    let content = inline("see attachments", &[image_path.as_str(), doc_path.as_str()]);

    let blocks = build_content_blocks(&content, &files, CAPS_IMAGE).await;

    assert_eq!(blocks.len(), 2, "got: {blocks:?}");
    assert!(matches!(
        &blocks[0],
        ContentBlock::Text { text } if text == &expected_text("see attachments", &files)
    ));
    assert!(matches!(
        &blocks[1],
        ContentBlock::Image { image_url } if image_url.url.starts_with("data:image/jpeg;base64,")
    ));
}

#[tokio::test]
async fn keeps_non_image_and_svg_and_unsupported_images_as_paths() {
    let dir = tempfile::tempdir().expect("tempdir");
    let doc = temp_file(&dir, "notes.txt", b"hello");
    let svg = temp_file(&dir, "icon.svg", b"<svg/>");
    let bmp = temp_file(&dir, "scan.bmp", b"BMfake");
    let files = vec![doc.clone(), svg.clone(), bmp.clone()];
    let content = inline("docs", &[doc.as_str(), svg.as_str(), bmp.as_str()]);

    let blocks = build_content_blocks(&content, &files, CAPS_IMAGE).await;

    assert_eq!(blocks.len(), 1, "no attachment should inline, got: {blocks:?}");
    assert!(matches!(
        &blocks[0],
        ContentBlock::Text { text } if text == &expected_text("docs", &files)
    ));
}

#[tokio::test]
async fn falls_back_to_path_only_when_image_read_fails() {
    let dir = tempfile::tempdir().expect("tempdir");
    let image_path = temp_file(&dir, "image.png", PNG_BYTES);
    let content = inline("look at this", &[image_path.as_str()]);

    let blocks = build_content_blocks_with_reader(&content, std::slice::from_ref(&image_path), CAPS_IMAGE, |_| async {
        None
    })
    .await;

    assert_eq!(blocks.len(), 1, "read failure must fall back to text only: {blocks:?}");
    assert!(matches!(
        &blocks[0],
        ContentBlock::Text { text }
            if text == &expected_text("look at this", std::slice::from_ref(&image_path))
    ));
}

#[tokio::test]
async fn inline_block_uses_bytes_returned_by_reader() {
    let dir = tempfile::tempdir().expect("tempdir");
    let image_path = temp_file(&dir, "image.png", b"ignored-on-disk");
    let content = inline("look", &[image_path.as_str()]);

    let blocks = build_content_blocks_with_reader(&content, std::slice::from_ref(&image_path), CAPS_IMAGE, |_| async {
        Some(PNG_BYTES.to_vec())
    })
    .await;

    let encoded = base64::engine::general_purpose::STANDARD.encode(PNG_BYTES);
    assert_eq!(blocks.len(), 2, "got: {blocks:?}");
    assert!(matches!(
        &blocks[1],
        ContentBlock::Image { image_url }
            if image_url.url == format!("data:image/png;base64,{encoded}")
    ));
}

#[tokio::test]
async fn falls_back_when_image_bytes_do_not_match_declared_media_type() {
    let dir = tempfile::tempdir().expect("tempdir");
    let image_path = temp_file(&dir, "broken.png", b"definitely not a png");
    let content = inline("look", &[image_path.as_str()]);

    let blocks = build_content_blocks(&content, std::slice::from_ref(&image_path), CAPS_IMAGE).await;

    assert_eq!(
        blocks.len(),
        1,
        "mismatched image content must fall back to text: {blocks:?}"
    );
    assert!(matches!(
        &blocks[0],
        ContentBlock::Text { text }
            if text == &expected_text("look", std::slice::from_ref(&image_path))
    ));
}

#[tokio::test]
async fn media_caps_follow_image_input_capability() {
    let supported = prompt_media_caps_for_image_input(ImageInputCapability::Supported);
    assert!(supported.image);
    assert!(!supported.audio);

    for capability in [ImageInputCapability::Unsupported, ImageInputCapability::Unknown] {
        let caps = prompt_media_caps_for_image_input(capability);
        assert!(!caps.image, "{capability:?} must not inline images");
        assert!(!caps.audio);
    }
}

#[tokio::test]
async fn preserves_literal_marker_when_suffix_does_not_match_files() {
    let literal = format!("discuss {AIONUI_FILES_MARKER}\nnot-the-attached-path");
    let files = ["/tmp/image.png".to_owned()];

    let blocks = build_content_blocks(&literal, &files, PromptMediaCaps::default()).await;

    assert!(matches!(
        &blocks[0],
        ContentBlock::Text { text }
            if text.starts_with(&literal) && text.ends_with("[Attached files]\n/tmp/image.png")
    ));
}

#[tokio::test]
async fn appends_all_authoritative_attachment_paths() {
    let files = vec!["/tmp/notes.txt".to_owned(), "/tmp/image.png".to_owned()];

    let blocks = build_content_blocks("see attachments", &files, PromptMediaCaps::default()).await;

    assert!(matches!(
        &blocks[0],
        ContentBlock::Text { text }
            if text == "see attachments\n\n[Attached files]\n/tmp/notes.txt\n/tmp/image.png"
    ));
}
