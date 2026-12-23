-- REQ-056: skill provenance, version, content hash and license metadata.
--
-- Additive only: ALTER TABLE ... ADD COLUMN on `skills` and
-- `skill_import_records`; no existing migration is modified and no table is
-- rebuilt. Local path imports leave the provenance columns NULL and
-- `has_scripts` at its default 0.

ALTER TABLE skills ADD COLUMN source_url TEXT;
ALTER TABLE skills ADD COLUMN source_path TEXT;
ALTER TABLE skills ADD COLUMN source_ref TEXT;
ALTER TABLE skills ADD COLUMN source_version TEXT;
ALTER TABLE skills ADD COLUMN content_sha256 TEXT;
ALTER TABLE skills ADD COLUMN license TEXT;
ALTER TABLE skills ADD COLUMN has_scripts INTEGER NOT NULL DEFAULT 0;
ALTER TABLE skills ADD COLUMN imported_at INTEGER;

ALTER TABLE skill_import_records ADD COLUMN source_url TEXT;
ALTER TABLE skill_import_records ADD COLUMN source_ref TEXT;
ALTER TABLE skill_import_records ADD COLUMN source_version TEXT;
ALTER TABLE skill_import_records ADD COLUMN content_sha256 TEXT;
ALTER TABLE skill_import_records ADD COLUMN license TEXT;
