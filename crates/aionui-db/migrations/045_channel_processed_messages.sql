-- Persistent idempotency for inbound channel messages.
--
-- Lark/Feishu retries an event when it does not accept our ACK (upstream issue
-- #796). The plugin's in-memory event-id cache is cleared on restart and is
-- bounded by a TTL, so a delayed retry after a restart started a second turn
-- and produced a duplicate proactive reply (BUG-023). The platform message id
-- (om_xxx) is stable across every retry of the same message, so recording it
-- here makes redelivery idempotent across process restarts.
--
-- Rows are pruned by age (see IChannelRepository::prune_channel_processed_messages).
CREATE TABLE IF NOT EXISTS channel_processed_messages (
    platform TEXT NOT NULL,
    message_id TEXT NOT NULL,
    received_at_ms INTEGER NOT NULL,
    PRIMARY KEY (platform, message_id)
);

CREATE INDEX IF NOT EXISTS idx_channel_processed_messages_received
    ON channel_processed_messages (received_at_ms);
