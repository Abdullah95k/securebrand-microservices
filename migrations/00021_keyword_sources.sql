-- +goose Up
-- Where each discovery keyword comes from (the owner, 20 Dec: the keyword
-- list is the platform's, analysis adds variants and new keywords):
--   manual      the API, fbctl import and the embedded Iraq seed (as before);
--   list        the shared keyword list (Secret keyword-list, keywords.tsv);
--   variant     analysis.keyword_variants.v1 (source_key: the keyword it
--               stands for);
--   discovered  analysis.discovered_keywords.v1 (source_key: its own ID).
-- A keyword that leaves its source is turned off (removed_at), never
-- deleted, and turned on again if it returns. One a person turned off
-- through the API is held: it stays off whatever its source says, until a
-- person turns it on again.
ALTER TABLE discovery_keywords
    ADD COLUMN source text NOT NULL DEFAULT 'manual'
        CHECK (source IN ('manual', 'list', 'variant', 'discovered')),
    ADD COLUMN source_key text NOT NULL DEFAULT '',
    -- contracts.KeywordID as the source gave it (Arabizi keeps ar-latn here
    -- while language holds en, its script).
    ADD COLUMN keyword_id text,
    ADD COLUMN removed_at timestamptz,
    ADD COLUMN held boolean NOT NULL DEFAULT false;
CREATE INDEX discovery_keywords_source_idx ON discovery_keywords (source, source_key);

-- The highest version applied per analysis record, so an older one read
-- again changes nothing.
CREATE TABLE keyword_source_versions (
    source   text NOT NULL,
    key      text NOT NULL,
    version  bigint NOT NULL,
    PRIMARY KEY (source, key)
);

-- +goose Down
DROP TABLE keyword_source_versions;
DROP INDEX discovery_keywords_source_idx;
ALTER TABLE discovery_keywords DROP COLUMN held, DROP COLUMN removed_at, DROP COLUMN keyword_id, DROP COLUMN source_key, DROP COLUMN source;
