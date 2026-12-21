-- REQ-036 team skill requests (Lead + request/approval model).
--
-- A teammate asks for extra skills through `team_request_skills`; either the
-- user (HTTP UI) or the Lead (MCP tool) approves or rejects the request.
-- Approving applies the skills through the conversation-layer skill change
-- primitive. Rows are kept after the decision as an audit trail; pending rows
-- survive process restarts. Additive only: CREATE TABLE IF NOT EXISTS, no
-- existing table is modified.
CREATE TABLE IF NOT EXISTS team_skill_requests (
    id                      TEXT PRIMARY KEY,
    team_id                 TEXT NOT NULL,
    requester_slot_id       TEXT NOT NULL,
    requester_conversation_id TEXT NOT NULL,
    skills                  TEXT NOT NULL,      -- JSON array of normalized bare skill names (sorted, deduped)
    reason                  TEXT,               -- optional, <= 500 chars
    status                  TEXT NOT NULL,      -- 'pending' | 'approved' | 'rejected' | 'cancelled'
    decided_by_kind         TEXT,               -- NULL | 'user' | 'lead'
    decided_by_slot_id      TEXT,               -- Lead slot_id when decided by the Lead
    decision_reason         TEXT,               -- optional, <= 500 chars
    applied_skills          TEXT,               -- JSON array of skills actually added on approve
    already_present_skills  TEXT,               -- JSON array of skills already present on approve
    created_at              INTEGER NOT NULL,
    updated_at              INTEGER NOT NULL,
    decided_at              INTEGER
);

CREATE INDEX IF NOT EXISTS idx_team_skill_requests_team_status
    ON team_skill_requests (team_id, status, created_at);
CREATE INDEX IF NOT EXISTS idx_team_skill_requests_team_slot
    ON team_skill_requests (team_id, requester_slot_id, created_at);
