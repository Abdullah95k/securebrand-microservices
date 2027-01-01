-- +goose Up
-- Important pages (D-221, the owner, 2 Jan): crawler.less_important and
-- scheduler.post_refresh.last_look leave out part of what the other pages'
-- posts have.
--
-- page_schedule.important: marked through the API (POST /v1/pages, PATCH
-- /v1/pages/{page}). A page is also important while clients watch it
-- (hot_since), while its score_tier is hot, and until it is first scored
-- (store.LessImportant).
ALTER TABLE page_schedule ADD COLUMN important boolean NOT NULL DEFAULT false;

-- +goose Down
ALTER TABLE page_schedule DROP COLUMN important;
