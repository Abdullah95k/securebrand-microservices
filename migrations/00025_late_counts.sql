-- +goose Up
-- Late counts (the platform, 22 Dec): the counts of a hot page's posts are
-- read once more at 7 and at 30 days (scheduler.hot_pages.late_counts).
--
-- page_schedule.late_counts_at: when the page's last scan for them was
-- queued; at most one a day. NULL = never.
ALTER TABLE page_schedule ADD COLUMN late_counts_at timestamptz;

-- +goose Down
ALTER TABLE page_schedule DROP COLUMN late_counts_at;
