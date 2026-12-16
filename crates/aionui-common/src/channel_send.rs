//! Parser and streaming filter for the `[AIONUI_CHANNEL_SEND]` protocol
//! (BUG-152).
//!
//! The protocol lets a model ask the host to send a local file/image to the
//! current IM chat without the marker ever leaking to the user:
//!
//! ```text
//! [AIONUI_CHANNEL_SEND]
//! {"type":"file","path":"out/report.pdf","fileName":"report.pdf","caption":"Weekly report"}
//! [/AIONUI_CHANNEL_SEND]
//! ```
//!
//! [`ChannelSendFilter`] is a pure, chunk-safe streaming filter: any literal
//! occurrence of the open marker (anywhere, even inside a code fence) enters
//! suppression until the matching close marker or EOF. Malformed blocks are
//! stripped too and reported as [`ChannelSendIssue`] items so the consumer can
//! show a clear notice. There is no I/O here; path safety and sending live in
//! the channel/app layers.

use serde::{Deserialize, Serialize};

/// Literal opening marker (case-sensitive).
pub const SEND_OPEN_MARKER: &str = "[AIONUI_CHANNEL_SEND]";
/// Literal closing marker (case-sensitive).
pub const SEND_CLOSE_MARKER: &str = "[/AIONUI_CHANNEL_SEND]";

/// Maximum number of valid attachment blocks honoured per turn.
pub const MAX_CHANNEL_SEND_BLOCKS: usize = 5;
/// Maximum characters in a block's `path` field.
pub const MAX_CHANNEL_SEND_PATH_CHARS: usize = 4096;
/// Maximum characters in a block's `fileName` field (before sanitisation).
pub const MAX_CHANNEL_SEND_FILE_NAME_CHARS: usize = 200;
/// Maximum characters in a block's `caption` field.
pub const MAX_CHANNEL_SEND_CAPTION_CHARS: usize = 1000;
/// Sanitised `fileName` length cap (also keeps filenames sendable by Feishu).
pub const MAX_CLEAN_FILE_NAME_CHARS: usize = 120;
/// Hard cap on one block body kept in memory while waiting for its close marker.
const MAX_BLOCK_BYTES: usize = 64 * 1024;

/// Which kind of attachment a protocol block asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ChannelSendKind {
    File,
    Image,
}

/// One validated attachment request parsed from a protocol block.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChannelSendBlock {
    pub kind: ChannelSendKind,
    pub path: String,
    #[serde(rename = "fileName", skip_serializing_if = "Option::is_none")]
    pub file_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub caption: Option<String>,
}

/// Why a protocol block (or its delimiter) produced no attachment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChannelSendIssue {
    /// Body between the markers is not a JSON object.
    InvalidJson,
    /// No `type` field, or it is not `file`/`image`.
    UnsupportedType,
    /// `path` is missing or blank.
    MissingPath,
    /// A field has the wrong type, is too long, or contains NUL.
    InvalidField,
    /// A block reached EOF (or a second open marker) without its close marker.
    Unclosed,
    /// More than [`MAX_CHANNEL_SEND_BLOCKS`] valid blocks were emitted.
    TooMany,
}

/// Streaming filter that removes every `[AIONUI_CHANNEL_SEND]` block from
/// model text and collects the parsed attachment blocks plus issues.
#[derive(Debug, Default)]
pub struct ChannelSendFilter {
    /// Visible-text tail that could be a prefix of an open/close marker.
    pending: String,
    in_block: bool,
    block_raw: String,
    block_overlong: bool,
    blocks: Vec<ChannelSendBlock>,
    issues: Vec<ChannelSendIssue>,
}

impl ChannelSendFilter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Feed one model text chunk and return the visible text to emit now.
    ///
    /// A trailing suffix that could be the start of a marker is held until the
    /// next [`filter`](Self::filter) or [`finish`](Self::finish) call, so a
    /// marker split across chunks never leaks. Everything between an open
    /// marker and its close marker is suppressed.
    pub fn filter(&mut self, chunk: &str) -> String {
        let mut buf = std::mem::take(&mut self.pending);
        buf.push_str(chunk);
        let mut out = String::new();

        loop {
            if self.in_block {
                self.block_raw.push_str(&buf);
                buf.clear();
                loop {
                    let open_pos = self.block_raw.find(SEND_OPEN_MARKER);
                    let close_pos = self.block_raw.find(SEND_CLOSE_MARKER);
                    if let Some(open_at) = open_pos
                        && (close_pos.is_none() || open_at < close_pos.unwrap_or(usize::MAX))
                    {
                        // A second open marker before any close: drop the previous
                        // incomplete body and start a fresh suppression state.
                        self.issues.push(ChannelSendIssue::Unclosed);
                        self.block_raw.drain(..open_at + SEND_OPEN_MARKER.len());
                        self.block_overlong = false;
                        continue;
                    }
                    if let Some(close_at) = close_pos {
                        let body = self.block_raw[..close_at].to_owned();
                        self.block_raw.drain(..close_at + SEND_CLOSE_MARKER.len());
                        let rest = std::mem::take(&mut self.block_raw);
                        let overlong = std::mem::replace(&mut self.block_overlong, false);
                        self.in_block = false;
                        if overlong || body.len() > MAX_BLOCK_BYTES {
                            // Too large to be a real protocol block: strip it but
                            // keep processing the text after the close marker.
                            self.issues.push(ChannelSendIssue::InvalidField);
                        } else {
                            self.parse_block(&body);
                        }
                        buf = rest;
                        break;
                    }
                    // No complete marker yet. Cap the retained buffer while
                    // preserving a tail that could be the start of a marker
                    // split across chunks; the close marker is still found once
                    // it arrives, and text after it stays visible.
                    if self.block_raw.len() > MAX_BLOCK_BYTES {
                        self.block_overlong = true;
                        let keep_from = pending_prefix_start(&self.block_raw);
                        let tail = self.block_raw[keep_from..].to_owned();
                        self.block_raw = tail;
                    }
                    return out;
                }
                continue;
            }

            let open_pos = buf.find(SEND_OPEN_MARKER);
            let close_pos = buf.find(SEND_CLOSE_MARKER);
            let next = match (open_pos, close_pos) {
                (Some(open_at), Some(close_at)) if open_at < close_at => Some((open_at, true)),
                (Some(open_at), None) => Some((open_at, true)),
                (_, Some(close_at)) => Some((close_at, false)),
                (None, None) => None,
            };
            match next {
                Some((pos, is_open)) => {
                    out.push_str(&buf[..pos]);
                    let marker_len = if is_open {
                        SEND_OPEN_MARKER.len()
                    } else {
                        SEND_CLOSE_MARKER.len()
                    };
                    buf.drain(..pos + marker_len);
                    if is_open {
                        self.in_block = true;
                        self.block_raw.clear();
                        self.block_overlong = false;
                    }
                }
                None => {
                    let hold_at = pending_prefix_start(&buf);
                    out.push_str(&buf[..hold_at]);
                    self.pending = buf[hold_at..].to_owned();
                    return out;
                }
            }
            if buf.is_empty() {
                return out;
            }
        }
    }

    /// End of stream: release any non-marker held tail and report an
    /// unclosed block. Must be called before [`take_blocks`](Self::take_blocks).
    pub fn finish(&mut self) -> String {
        let out = std::mem::take(&mut self.pending);
        if self.in_block {
            self.issues.push(ChannelSendIssue::Unclosed);
            self.in_block = false;
            self.block_raw.clear();
            self.block_overlong = false;
        }
        out
    }

    /// Drain the attachment blocks collected so far.
    pub fn take_blocks(&mut self) -> Vec<ChannelSendBlock> {
        std::mem::take(&mut self.blocks)
    }

    /// Drain the issues collected so far.
    pub fn take_issues(&mut self) -> Vec<ChannelSendIssue> {
        std::mem::take(&mut self.issues)
    }

    pub fn blocks(&self) -> &[ChannelSendBlock] {
        &self.blocks
    }

    pub fn issues(&self) -> &[ChannelSendIssue] {
        &self.issues
    }

    fn parse_block(&mut self, body: &str) {
        let trimmed = body.trim();
        let value: serde_json::Value = match serde_json::from_str(trimmed) {
            Ok(value) => value,
            Err(_) => {
                self.issues.push(ChannelSendIssue::InvalidJson);
                return;
            }
        };
        let Some(obj) = value.as_object() else {
            self.issues.push(ChannelSendIssue::InvalidJson);
            return;
        };
        let kind = match obj.get("type") {
            Some(serde_json::Value::String(kind)) => match kind.as_str() {
                "file" => ChannelSendKind::File,
                "image" => ChannelSendKind::Image,
                _ => {
                    self.issues.push(ChannelSendIssue::UnsupportedType);
                    return;
                }
            },
            Some(_) => {
                self.issues.push(ChannelSendIssue::UnsupportedType);
                return;
            }
            None => {
                self.issues.push(ChannelSendIssue::UnsupportedType);
                return;
            }
        };
        let path = match obj.get("path") {
            Some(serde_json::Value::String(path)) if !path.trim().is_empty() => path.clone(),
            _ => {
                self.issues.push(ChannelSendIssue::MissingPath);
                return;
            }
        };
        if path.contains('\0') || path.chars().count() > MAX_CHANNEL_SEND_PATH_CHARS {
            self.issues.push(ChannelSendIssue::InvalidField);
            return;
        }
        let file_name = match obj.get("fileName") {
            None | Some(serde_json::Value::Null) => None,
            Some(serde_json::Value::String(raw)) => {
                if raw.chars().count() > MAX_CHANNEL_SEND_FILE_NAME_CHARS {
                    self.issues.push(ChannelSendIssue::InvalidField);
                    return;
                }
                let cleaned = sanitize_file_name(raw);
                if cleaned.is_empty() { None } else { Some(cleaned) }
            }
            Some(_) => {
                self.issues.push(ChannelSendIssue::InvalidField);
                return;
            }
        };
        let caption = match obj.get("caption") {
            None | Some(serde_json::Value::Null) => None,
            Some(serde_json::Value::String(raw)) => {
                if raw.chars().count() > MAX_CHANNEL_SEND_CAPTION_CHARS {
                    self.issues.push(ChannelSendIssue::InvalidField);
                    return;
                }
                let cleaned = sanitize_caption(raw);
                if cleaned.is_empty() { None } else { Some(cleaned) }
            }
            Some(_) => {
                self.issues.push(ChannelSendIssue::InvalidField);
                return;
            }
        };
        if self.blocks.len() >= MAX_CHANNEL_SEND_BLOCKS {
            self.issues.push(ChannelSendIssue::TooMany);
            return;
        }
        // Duplicate paths keep the first block and silently drop later ones.
        if self.blocks.iter().any(|existing| existing.path == path) {
            return;
        }
        self.blocks.push(ChannelSendBlock {
            kind,
            path,
            file_name,
            caption,
        });
    }
}

/// Strip all protocol blocks/markers from a complete text (fallback path).
pub fn strip_channel_send(text: &str) -> String {
    let mut filter = ChannelSendFilter::new();
    let mut out = filter.filter(text);
    out.push_str(&filter.finish());
    out
}

/// Clean a model-provided `fileName`: replace path separators, reserved
/// filename characters and control characters, trim, and cap the length.
pub fn sanitize_file_name(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .map(|ch| {
            if ch.is_control() || matches!(ch, '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|') {
                '_'
            } else {
                ch
            }
        })
        .collect();
    let trimmed = cleaned.trim();
    let count = trimmed.chars().count();
    if count <= MAX_CLEAN_FILE_NAME_CHARS {
        return trimmed.to_owned();
    }
    // Preserve the extension when truncating: Lark's `upload_file` needs a
    // file_name with an extension.
    if let Some((stem, ext)) = trimmed.rsplit_once('.')
        && !stem.is_empty()
        && !ext.is_empty()
        && ext.chars().count() < MAX_CLEAN_FILE_NAME_CHARS / 2
    {
        let ext_chars = ext.chars().count();
        let stem_cap = MAX_CLEAN_FILE_NAME_CHARS.saturating_sub(ext_chars + 1);
        let kept_stem: String = stem.chars().take(stem_cap).collect();
        return format!("{kept_stem}.{ext}");
    }
    trimmed.chars().take(MAX_CLEAN_FILE_NAME_CHARS).collect()
}

/// Clean a model-provided `caption`: keep newlines/tabs, drop other control
/// characters, and trim. Length validation happens in the parser.
pub fn sanitize_caption(raw: &str) -> String {
    raw.chars()
        .filter(|ch| *ch == '\n' || *ch == '\t' || !ch.is_control())
        .collect::<String>()
        .trim()
        .to_owned()
}

/// Longest suffix of `buf` that is a proper prefix of either marker, as a byte
/// index. `buf.len()` means nothing needs to be held.
fn pending_prefix_start(buf: &str) -> usize {
    let max_len = SEND_OPEN_MARKER.len().max(SEND_CLOSE_MARKER.len());
    let bytes = buf.as_bytes();
    let limit = bytes.len().min(max_len.saturating_sub(1));
    for len in (1..=limit).rev() {
        let start = bytes.len() - len;
        if !buf.is_char_boundary(start) {
            continue;
        }
        let suffix = &buf[start..];
        if SEND_OPEN_MARKER.starts_with(suffix) || SEND_CLOSE_MARKER.starts_with(suffix) {
            return start;
        }
    }
    buf.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    const BLOCK: &str = "[AIONUI_CHANNEL_SEND]\n{\"type\":\"file\",\"path\":\"out/报告.pdf\",\"fileName\":\"报告.pdf\",\"caption\":\"周报\"}\n[/AIONUI_CHANNEL_SEND]";

    fn run_chunks(chunks: &[&str]) -> (String, Vec<ChannelSendBlock>, Vec<ChannelSendIssue>) {
        let mut filter = ChannelSendFilter::new();
        let mut visible = String::new();
        for chunk in chunks {
            visible.push_str(&filter.filter(chunk));
        }
        visible.push_str(&filter.finish());
        (visible, filter.take_blocks(), filter.take_issues())
    }

    fn run(text: &str) -> (String, Vec<ChannelSendBlock>, Vec<ChannelSendIssue>) {
        run_chunks(&[text])
    }

    fn block_body(extra: &str) -> String {
        format!("{SEND_OPEN_MARKER}\n{{{extra}}}\n{SEND_CLOSE_MARKER}")
    }

    #[test]
    fn plain_text_and_empty_text_pass_through_unchanged() {
        let (visible, blocks, issues) = run("hello 世界\r\n");
        assert_eq!(visible, "hello 世界\r\n");
        assert!(blocks.is_empty());
        assert!(issues.is_empty());

        let (visible, blocks, issues) = run("");
        assert_eq!(visible, "");
        assert!(blocks.is_empty());
        assert!(issues.is_empty());
    }

    #[test]
    fn single_block_at_start_middle_and_end_is_stripped() {
        for (input, expected_visible) in [
            (BLOCK.to_string(), ""),
            (format!("before\n{BLOCK}\nafter"), "before\n\nafter"),
            (format!("before {BLOCK}"), "before "),
            (format!("{BLOCK} after"), " after"),
        ] {
            let (visible, blocks, issues) = run(&input);
            assert_eq!(visible, expected_visible, "input={input}");
            assert!(issues.is_empty(), "issues={issues:?}");
            assert_eq!(blocks.len(), 1, "input={input}");
            assert_eq!(
                blocks[0],
                ChannelSendBlock {
                    kind: ChannelSendKind::File,
                    path: "out/报告.pdf".into(),
                    file_name: Some("报告.pdf".into()),
                    caption: Some("周报".into()),
                }
            );
        }
    }

    #[test]
    fn arbitrary_chunk_boundaries_never_leak_a_marker() {
        let text = format!("你好，文件如下：\n{BLOCK}\n请查收。");
        let expected_visible = "你好，文件如下：\n\n请查收。";

        // Every possible two-chunk split on a char boundary.
        let mut boundary_splits = 0;
        for (i, _) in text.char_indices() {
            let (visible, blocks, issues) = run_chunks(&[&text[..i], &text[i..]]);
            assert_eq!(visible, expected_visible, "split at {i}");
            assert_eq!(blocks.len(), 1, "split at {i}");
            assert!(issues.is_empty(), "split at {i}: {issues:?}");
            boundary_splits += 1;
        }
        assert!(boundary_splits > 50, "exercised {boundary_splits} splits");

        // One character per chunk (covers Chinese multi-byte and every marker byte).
        let chars: Vec<&str> = text.char_indices().map(|(i, c)| &text[i..i + c.len_utf8()]).collect();
        let (visible, blocks, issues) = run_chunks(&chars);
        assert_eq!(visible, expected_visible);
        assert_eq!(blocks.len(), 1);
        assert!(issues.is_empty(), "issues={issues:?}");

        // One byte per chunk where possible (markers are ASCII; Chinese stays whole).
        let mut byte_chunks: Vec<&str> = Vec::new();
        let mut start = 0;
        while start < text.len() {
            let mut end = start + 1;
            while end < text.len() && !text.is_char_boundary(end) {
                end += 1;
            }
            byte_chunks.push(&text[start..end]);
            start = end;
        }
        let (visible, blocks, _) = run_chunks(&byte_chunks);
        assert_eq!(visible, expected_visible);
        assert_eq!(blocks.len(), 1);
    }

    #[test]
    fn multiple_blocks_keep_order_and_middle_text() {
        let second = block_body("\"type\":\"image\",\"path\":\"b.png\"");
        let input = format!("A{BLOCK}B\n{second}C");
        let (visible, blocks, issues) = run(&input);
        assert_eq!(visible, "AB\nC");
        assert_eq!(blocks.len(), 2);
        assert_eq!(blocks[0].kind, ChannelSendKind::File);
        assert_eq!(blocks[1].kind, ChannelSendKind::Image);
        assert_eq!(blocks[1].path, "b.png");
        assert!(issues.is_empty());
    }

    #[test]
    fn code_fence_around_block_still_strips_the_block() {
        let input = format!("```text\n{BLOCK}\n```");
        let (visible, blocks, issues) = run(&input);
        assert_eq!(visible, "```text\n\n```");
        assert_eq!(blocks.len(), 1);
        assert!(issues.is_empty());
    }

    #[test]
    fn unclosed_block_is_stripped_and_reported_at_eof() {
        let mut filter = ChannelSendFilter::new();
        let visible = filter.filter(&format!(
            "before{SEND_OPEN_MARKER}{{\"type\":\"file\",\"path\":\"a.txt\""
        ));
        assert_eq!(visible, "before", "nothing after the open marker may leak");
        let tail = filter.finish();
        assert_eq!(tail, "");
        assert!(filter.take_blocks().is_empty());
        assert_eq!(filter.take_issues(), vec![ChannelSendIssue::Unclosed]);
    }

    #[test]
    fn second_open_marker_restarts_suppression_and_discards_previous_body() {
        let input = format!(
            "A{SEND_OPEN_MARKER}{{\"type\":\"file\",\"path\":\"broken{SEND_OPEN_MARKER}\n{{\"type\":\"image\",\"path\":\"ok.png\"}}\n{SEND_CLOSE_MARKER}B"
        );
        let (visible, blocks, issues) = run(&input);
        assert_eq!(visible, "AB", "no marker or body leaks");
        assert_eq!(blocks.len(), 1);
        assert_eq!(blocks[0].path, "ok.png");
        assert_eq!(blocks[0].kind, ChannelSendKind::Image);
        assert_eq!(issues, vec![ChannelSendIssue::Unclosed]);
    }

    #[test]
    fn stray_close_marker_is_stripped_without_issue() {
        let (visible, blocks, issues) = run(&format!("a{SEND_CLOSE_MARKER}b"));
        assert_eq!(visible, "ab");
        assert!(blocks.is_empty());
        assert!(issues.is_empty());
    }

    #[test]
    fn finish_releases_a_partial_marker_prefix_that_never_completed() {
        let mut filter = ChannelSendFilter::new();
        assert_eq!(filter.filter("left["), "left");
        assert_eq!(filter.finish(), "[");
        assert!(filter.take_issues().is_empty());
    }

    #[test]
    fn crlf_and_leading_whitespace_do_not_leak_markers() {
        let input = format!(
            "line1\r\n  {SEND_OPEN_MARKER}\r\n{{\"type\":\"file\",\"path\":\"a.txt\"}}\r\n{SEND_CLOSE_MARKER}\r\nline2"
        );
        let (visible, blocks, issues) = run(&input);
        assert_eq!(visible, "line1\r\n  \r\nline2");
        assert_eq!(blocks.len(), 1);
        assert!(issues.is_empty());
    }

    #[test]
    fn invalid_blocks_are_stripped_and_reported() {
        for (body, issue) in [
            ("not json", ChannelSendIssue::InvalidJson),
            ("\"just a string\"", ChannelSendIssue::InvalidJson),
            ("{\"type\":\"file\"}", ChannelSendIssue::MissingPath),
            ("{\"path\":\"a.txt\"}", ChannelSendIssue::UnsupportedType),
            (
                "{\"type\":\"video\",\"path\":\"a.mp4\"}",
                ChannelSendIssue::UnsupportedType,
            ),
            ("{\"type\":\"file\",\"path\":\"   \"}", ChannelSendIssue::MissingPath),
            (
                "{\"type\":\"file\",\"path\":\"a\\u0000.txt\"}",
                ChannelSendIssue::InvalidField,
            ),
            (
                "{\"type\":\"file\",\"path\":\"a.txt\",\"fileName\":123}",
                ChannelSendIssue::InvalidField,
            ),
            (
                "{\"type\":\"file\",\"path\":\"a.txt\",\"caption\":[]}",
                ChannelSendIssue::InvalidField,
            ),
        ] {
            let input = format!("x{}{}{}y", SEND_OPEN_MARKER, body, SEND_CLOSE_MARKER);
            let (visible, blocks, issues) = run(&input);
            assert_eq!(visible, "xy", "body={body}");
            assert!(blocks.is_empty(), "body={body}");
            assert_eq!(issues, vec![issue], "body={body}");
        }
    }

    #[test]
    fn field_limits_and_sanitisation() {
        let long_path = "a".repeat(MAX_CHANNEL_SEND_PATH_CHARS + 1);
        let long_name = "n".repeat(MAX_CHANNEL_SEND_FILE_NAME_CHARS + 1);
        let long_caption = "c".repeat(MAX_CHANNEL_SEND_CAPTION_CHARS + 1);
        for body in [
            format!("{{\"type\":\"file\",\"path\":\"{long_path}\"}}"),
            format!("{{\"type\":\"file\",\"path\":\"a.txt\",\"fileName\":\"{long_name}\"}}"),
            format!("{{\"type\":\"file\",\"path\":\"a.txt\",\"caption\":\"{long_caption}\"}}"),
        ] {
            let (_, blocks, issues) = run(&format!("{SEND_OPEN_MARKER}{body}{SEND_CLOSE_MARKER}"));
            assert!(blocks.is_empty());
            assert_eq!(issues, vec![ChannelSendIssue::InvalidField]);
        }

        // fileName is sanitised (separators/controls → '_') and capped at 120.
        let dirty = block_body(
            "\"type\":\"file\",\"path\":\"a.txt\",\"fileName\":\"../bad\\nname?.txt\",\"caption\":\"ok\\u0007 cap\\nline\"",
        );
        let (visible, blocks, issues) = run(&dirty);
        assert_eq!(visible, "");
        assert!(issues.is_empty());
        assert_eq!(blocks[0].file_name.as_deref(), Some(".._bad_name_.txt"));
        assert_eq!(blocks[0].caption.as_deref(), Some("ok cap\nline"));

        let capped = block_body(&format!(
            "\"type\":\"file\",\"path\":\"a.txt\",\"fileName\":\"{}\"",
            "x".repeat(150)
        ));
        let (_, blocks, issues) = run(&capped);
        assert!(issues.is_empty());
        assert_eq!(
            blocks[0].file_name.as_deref().unwrap().chars().count(),
            MAX_CLEAN_FILE_NAME_CHARS
        );
    }

    #[test]
    fn too_many_blocks_keep_the_first_five_and_report() {
        let mut input = String::new();
        for i in 0..7 {
            input.push_str(&block_body(&format!("\"type\":\"file\",\"path\":\"f{i}.txt\"")));
        }
        let (visible, blocks, issues) = run(&input);
        assert_eq!(visible, "");
        assert_eq!(blocks.len(), MAX_CHANNEL_SEND_BLOCKS);
        assert_eq!(blocks[4].path, "f4.txt");
        assert_eq!(issues, vec![ChannelSendIssue::TooMany, ChannelSendIssue::TooMany]);
    }

    #[test]
    fn duplicate_paths_keep_the_first_block() {
        let input = format!(
            "{}{}",
            block_body("\"type\":\"file\",\"path\":\"same.txt\",\"caption\":\"first\""),
            block_body("\"type\":\"image\",\"path\":\"same.txt\",\"caption\":\"second\"")
        );
        let (_, blocks, issues) = run(&input);
        assert_eq!(blocks.len(), 1);
        assert_eq!(blocks[0].kind, ChannelSendKind::File);
        assert_eq!(blocks[0].caption.as_deref(), Some("first"));
        assert!(issues.is_empty());
    }

    #[test]
    fn strip_channel_send_is_idempotent_and_removes_markers() {
        let text = format!("hello {BLOCK} world {SEND_CLOSE_MARKER}");
        let once = strip_channel_send(&text);
        assert!(!once.contains("AIONUI_CHANNEL_SEND"));
        assert_eq!(once, "hello  world ");
        assert_eq!(strip_channel_send(&once), once);
    }

    #[test]
    fn close_marker_literal_inside_json_never_leaks_markers() {
        let input = format!(
            "pre{SEND_OPEN_MARKER}{{\"type\":\"file\",\"path\":\"{SEND_CLOSE_MARKER}\"}}{SEND_CLOSE_MARKER}post"
        );
        let (visible, blocks, issues) = run(&input);
        assert!(
            !visible.contains("AIONUI_CHANNEL_SEND"),
            "no marker leaked: {visible:?}"
        );
        assert!(blocks.is_empty(), "ambiguous json string is not trusted as a block");
        assert!(!issues.is_empty());
    }

    #[test]
    fn overlong_block_in_one_chunk_does_not_swallow_text_after_close() {
        let big = "x".repeat(MAX_BLOCK_BYTES + 10);
        let input =
            format!("pre{SEND_OPEN_MARKER}{{\"type\":\"file\",\"path\":\"{big}\"}}{SEND_CLOSE_MARKER}after text");
        let (visible, blocks, issues) = run(&input);
        assert_eq!(
            visible, "preafter text",
            "text after an overlong block must stay visible"
        );
        assert!(blocks.is_empty());
        assert_eq!(issues, vec![ChannelSendIssue::InvalidField]);

        // Split so the close marker arrives in a later chunk after overflow.
        let split = MAX_BLOCK_BYTES + 4;
        let mut filter = ChannelSendFilter::new();
        let part1 = &input[..split.min(input.len())];
        let part2 = &input[split.min(input.len())..];
        let mut visible = filter.filter(part1);
        visible.push_str(&filter.filter(part2));
        visible.push_str(&filter.finish());
        assert_eq!(visible, "preafter text");
        assert!(filter.take_blocks().is_empty());
        assert_eq!(filter.take_issues(), vec![ChannelSendIssue::InvalidField]);
    }

    #[test]
    fn stray_close_only_output_is_fully_stripped() {
        let input = format!("{SEND_CLOSE_MARKER}{SEND_CLOSE_MARKER}");
        let (visible, blocks, issues) = run(&input);
        assert_eq!(visible, "");
        assert!(blocks.is_empty());
        assert!(issues.is_empty());
    }
}
