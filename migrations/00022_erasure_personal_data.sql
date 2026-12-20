-- +goose Up
-- D-098 (the owner, 20 Dec): an erasure deletes an account's personal data
-- and keeps its posts, comments, media and metrics, with the account's ID in
-- them replaced by a replacement ID ("fb:account:erased:<random>").
--
-- suppression: an erased account's keyed hash (subject_type 'author', the
-- HMAC of its id, as for comment authors) maps to its replacement, so later
-- content goes out under it. synthetic_id stands in for the account's id
-- where a number is needed (posts.page_id of the account's own posts): a
-- negative number derived from the replacement (gdpr.SyntheticID).
ALTER TABLE suppression
    ADD COLUMN replacement_id text,
    ADD COLUMN synthetic_id   bigint;
-- Authors erased before D-098 had their comments redacted; their later
-- comments now go out under a replacement too.
UPDATE suppression SET replacement_id = 'fb:account:erased:' || replace(gen_random_uuid()::text, '-', '')
    WHERE subject_type = 'author';
UPDATE suppression SET synthetic_id = -greatest(
        (('x' || encode(substring(sha256(convert_to(replacement_id, 'UTF8')) FROM 1 FOR 8), 'hex'))::bit(64)::bigint >> 1)
            & 9223372036854775807, 1)
    WHERE replacement_id IS NOT NULL;
CREATE INDEX suppression_synthetic_idx ON suppression (synthetic_id) WHERE synthetic_id IS NOT NULL;

-- erasure_requests: requests from lifecycle.erasure.v1 (source 'lifecycle',
-- subject_type 'account') next to the API's; each is applied twice, about
-- 10 minutes apart (passes), and keeps the account's plain id (input) only
-- until the second pass. One request per account from the topic: a replay
-- changes nothing.
ALTER TABLE erasure_requests
    ADD COLUMN source         text NOT NULL DEFAULT 'api',
    ADD COLUMN request_ref    text,
    ADD COLUMN replacement_id text,
    ADD COLUMN passes         integer NOT NULL DEFAULT 0;
CREATE UNIQUE INDEX erasure_requests_lifecycle_idx ON erasure_requests (author_key) WHERE source = 'lifecycle';

-- +goose Down
DROP INDEX erasure_requests_lifecycle_idx;
ALTER TABLE erasure_requests
    DROP COLUMN passes,
    DROP COLUMN replacement_id,
    DROP COLUMN request_ref,
    DROP COLUMN source;
DROP INDEX suppression_synthetic_idx;
ALTER TABLE suppression
    DROP COLUMN synthetic_id,
    DROP COLUMN replacement_id;
