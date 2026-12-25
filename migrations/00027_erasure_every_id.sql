-- +goose Up
-- An erased Facebook commenter goes under every ID (D-127, contracts
-- v1.18.0): Facebook gives a commenter a new code almost every day.
--
-- suppression has two more kinds, each mapped to a replacement ID:
--   handle:  the hash of an address name (contracts.FacebookHandleSHA256);
--            out of use while a page fbs collects has that name;
--   picture: the keyed hash of a profile picture's file name together with
--            the display name next to it (gdpr.PictureKey).
-- erasure_requests.record_hash and record_at: the platform's record a
--   request was last taken from, and when it was sent. The same record again
--   is only answered again; the same request in a newer record (more IDs, or
--   asked for again) is carried out again.
ALTER TABLE erasure_requests ADD COLUMN record_hash bytea, ADD COLUMN record_at timestamptz;

-- +goose Down
-- The entries of the new kinds stay: earlier versions don't read them, and
-- without them an erased person's later comments would come back.
ALTER TABLE erasure_requests DROP COLUMN record_hash, DROP COLUMN record_at;
