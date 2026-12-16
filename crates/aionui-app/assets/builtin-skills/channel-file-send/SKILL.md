---
name: channel-file-send
description: |
  Send a local file or image from the host back to the current IM chat
  (Feishu/Lark). Use only when the user explicitly asks you to send a file or
  image in an IM channel conversation.
---

# Channel File Send

Use this skill only in an IM channel conversation (Feishu/Lark) when the user
explicitly asks you to send a local file or image back, for example:

- "send me the file" / "把文件发给我" / "发给我那张图"
- "send the report over" / "把报告发到群里"

Do not use this skill in desktop AionUi conversations.

Do not claim a file was sent unless you emit the protocol block exactly.
Without the protocol block, the app will not actually send the file.

## Protocol

Append one or more protocol blocks at the end of your final reply. Each block
contains one JSON object:

```text
[AIONUI_CHANNEL_SEND]
{"type":"file","path":"output/report.pdf","fileName":"report.pdf","caption":"Weekly report"}
[/AIONUI_CHANNEL_SEND]
```

```text
[AIONUI_CHANNEL_SEND]
{"type":"image","path":"output/chart.png","caption":"Sales chart"}
[/AIONUI_CHANNEL_SEND]
```

Fields:

- `type` (required): `file` or `image`.
- `path` (required): path to an existing local file. Prefer a path relative to
  the current conversation workspace; absolute paths must live inside the
  workspace, a bound project folder, or a directory the user explicitly
  allowed. Do not use `~`, environment variables, globs (`*`/`?`), `..`, UNC
  paths or device paths.
- `fileName` (optional): display name for the file, including its extension.
  Path separators and control characters are stripped by the app.
- `caption` (optional): short text sent after the file message.

## Rules

- Only emit a block for a file that actually exists and that the user asked to
  send. Never use this skill to exfiltrate system files, credentials or secrets
  (`.ssh`, `.env`, `id_rsa*`, `*.pem`, `*.key`, etc.).
- Allowed file types: `pdf`, `doc`, `docx`, `xls`, `xlsx`, `ppt`, `pptx`,
  `txt`, `md`, `csv`, `json`, `zip`, `7z`, `rar`; allowed image types: `png`,
  `jpg`, `jpeg`, `webp`, `gif`, `bmp`, `ico`, `tif`, `tiff`, `heic`.
  Executables/scripts are rejected.
- Limits: at most 5 blocks per turn; file up to 20 MB, image up to 10 MB,
  50 MB total per turn.
- Use relative paths when the file is inside the workspace.
- Place protocol blocks after the user-visible answer on their own lines.
- Do not wrap the JSON in Markdown code fences.
- Do not emit a protocol block if the file does not exist.
- If the app rejects a block or the channel does not support file sending,
  tell the user honestly instead of claiming success.
