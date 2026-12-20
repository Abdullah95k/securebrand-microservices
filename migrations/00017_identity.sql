-- +goose Up
-- Real identities (the owner, 20 Dec, replacing the writer-hidden rule): a
-- post keeps its author's profile link and type and its co-authors, and a
-- page row says why fbs read it, so the account records the mention checker
-- reads (authors, commenters, mentions, tags, co-authors, candidates) go out
-- as not monitored. Adding nullable columns, and one with a constant
-- default, rewrites no row.
ALTER TABLE posts ADD COLUMN author_url text, ADD COLUMN author_type text, ADD COLUMN coauthors jsonb;
ALTER TABLE pages ADD COLUMN scope text NOT NULL DEFAULT '';

-- +goose Down
ALTER TABLE pages DROP COLUMN scope;
ALTER TABLE posts DROP COLUMN coauthors, DROP COLUMN author_type, DROP COLUMN author_url;
