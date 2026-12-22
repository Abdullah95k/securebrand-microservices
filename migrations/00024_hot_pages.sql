-- +goose Up
-- Hot pages (D-088, the platform, 22 Dec): the pages clients watch, named on
-- registry.account_request.v1 and checked every scheduler.hot_pages.interval.
--
-- page_schedule.hot_since: since when the page is hot; NULL = its usual
-- schedule. tier and interval_seconds keep following the posting rate
-- underneath, so a page that stops being hot is back where it belongs.
ALTER TABLE page_schedule ADD COLUMN hot_since timestamptz;
CREATE INDEX page_schedule_hot_idx ON page_schedule (page_ref) WHERE hot_since IS NOT NULL;

-- +goose Down
DROP INDEX page_schedule_hot_idx;
ALTER TABLE page_schedule DROP COLUMN hot_since;
