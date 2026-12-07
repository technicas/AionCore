-- Content-level inbound dedup for platforms that mint a new message id when a
-- client retries (observed with Feishu, BUG-023): the id table cannot catch
-- those, so the same sender + normalized text inside a short window is treated
-- as a redelivery. Only pure-text messages use this table.
--
-- The window is enforced by the UPSERT in the repository (`received_at_ms` is
-- refreshed and the write reports 0 rows inside the window), and rows are
-- pruned by the same retention sweep as channel_processed_messages.
CREATE TABLE IF NOT EXISTS channel_processed_content (
    platform TEXT NOT NULL,
    sender_id TEXT NOT NULL,
    content_hash TEXT NOT NULL,
    received_at_ms INTEGER NOT NULL,
    PRIMARY KEY (platform, sender_id, content_hash)
);

CREATE INDEX IF NOT EXISTS idx_channel_processed_content_received
    ON channel_processed_content (received_at_ms);
