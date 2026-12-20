-- +goose Up
-- The Iraq relevance of each post's text (internal/relevance), on the
-- post-id lookup table: a comment's mention events take its post's
-- relevance when that is higher, so the people who comment on Iraqi posts
-- (the tracked topics) are checked first. A constant default: no rewrite.
ALTER TABLE post_index ADD COLUMN relevance real NOT NULL DEFAULT 0;

-- +goose Down
ALTER TABLE post_index DROP COLUMN relevance;
