-- +goose Up
-- Posts that disappear (D-168): marked unavailable, with the time, and
-- everything collected about them stays.
--
-- posts.unavailable_at: since when the post can't be read (status
--   'unavailable'); NULL while it can.
-- post_index holds what the crawlers know between readings:
--   missing_since: when the post was first missing, from its page's timeline
--     or by Facebook's answer about it; NULL = it isn't;
--   missing_asked_at: when Facebook last answered whether it is there;
--   gone_at: when a second sign confirmed it and it was reported gone.
ALTER TABLE posts ADD COLUMN unavailable_at timestamptz;
ALTER TABLE post_index ADD COLUMN missing_since timestamptz,
    ADD COLUMN missing_asked_at timestamptz,
    ADD COLUMN gone_at timestamptz;
CREATE INDEX post_index_missing_idx ON post_index (page_id) WHERE missing_since IS NOT NULL AND gone_at IS NULL;

-- +goose Down
DROP INDEX post_index_missing_idx;
ALTER TABLE post_index DROP COLUMN missing_since, DROP COLUMN missing_asked_at, DROP COLUMN gone_at;
ALTER TABLE posts DROP COLUMN unavailable_at;
