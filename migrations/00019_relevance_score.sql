-- +goose Up
-- The Iraq filter and the account score (the owner, 20 Dec: all discovery
-- on). Low relevance never drops an account: it is crawled and checked
-- after the others.
--
-- pages: the Iraq relevance of what the page says about itself (relevance
-- package: phone-964, region-IQ, place-*, tld-iq, lang-ckb, dialect-iq).
ALTER TABLE pages ADD COLUMN relevance_score real, ADD COLUMN relevance_rules text[];
-- mention_events, checked_accounts: the relevance of the posts and comments
-- that named an account (the highest seen), which raises its place in the
-- check queue: frequent commenters on Iraqi topics come first.
ALTER TABLE mention_events ADD COLUMN relevance real NOT NULL DEFAULT 0;
ALTER TABLE checked_accounts ADD COLUMN relevance real NOT NULL DEFAULT 0;
-- page_schedule: the account score (reach, relevance, activity, 0 to 1)
-- and its tier (hot, warm, long_tail, dormant), written after each job.
-- Due pages are taken best first, a page late by a whole interval before
-- any on time, so none waits more than about one interval behind; the
-- budget's stretch can lengthen the long tail's interval.
ALTER TABLE page_schedule ADD COLUMN score real NOT NULL DEFAULT 0.5,
    ADD COLUMN score_tier text NOT NULL DEFAULT 'warm';

-- +goose Down
ALTER TABLE page_schedule DROP COLUMN score_tier, DROP COLUMN score;
ALTER TABLE checked_accounts DROP COLUMN relevance;
ALTER TABLE mention_events DROP COLUMN relevance;
ALTER TABLE pages DROP COLUMN relevance_rules, DROP COLUMN relevance_score;
