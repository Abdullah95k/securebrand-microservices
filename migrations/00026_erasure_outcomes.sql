-- +goose Up
-- The answer to each of the platform's erasure requests goes out on
-- lifecycle.erasure_outcomes.v1 (contracts v1.15.0). Requests are told
-- apart by their own reference: a second one for the same account is
-- carried out and answered too.
--
-- request_id: the record's own reference; '' when it names an account, which
--   an answer must not (the request is carried out, and not answered).
-- held: fbs held something about the subject (else: nothing held).
-- refusal: why the request can't be carried out ('invalid',
--   'replacement_taken'); it is failed, and answered so.
-- outcome_sent_at: when the answer was delivered; until then it is tried
--   again.
ALTER TABLE erasure_requests
    ADD COLUMN request_id      text,
    ADD COLUMN held            boolean NOT NULL DEFAULT false,
    ADD COLUMN refusal         text,
    ADD COLUMN outcome_sent_at timestamptz;
-- What earlier requests found isn't known: never "nothing held" for them.
UPDATE erasure_requests SET request_id = coalesce(input->>'request_id', ''), input = input - 'request_id', held = true
    WHERE source = 'lifecycle';
DROP INDEX erasure_requests_lifecycle_idx;
CREATE UNIQUE INDEX erasure_requests_lifecycle_idx ON erasure_requests (request_id, coalesce(author_key, ''::bytea))
    WHERE source = 'lifecycle';

-- +goose Down
-- Fails when an account has two requests: the index allowed one.
DROP INDEX erasure_requests_lifecycle_idx;
CREATE UNIQUE INDEX erasure_requests_lifecycle_idx ON erasure_requests (author_key) WHERE source = 'lifecycle';
UPDATE erasure_requests SET input = input || jsonb_build_object('request_id', request_id) WHERE source = 'lifecycle';
ALTER TABLE erasure_requests
    DROP COLUMN outcome_sent_at,
    DROP COLUMN refusal,
    DROP COLUMN held,
    DROP COLUMN request_id;
