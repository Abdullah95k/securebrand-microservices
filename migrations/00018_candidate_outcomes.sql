-- +goose Up
-- Candidates on the unified contract (discovery.candidate.v1). An account
-- another collector proposes keeps how that collector found it
-- (found_source, the contract's Source); fbs's decision on every account in
-- the list goes out as the candidate's outcome. decided_at is set whenever
-- that decision may have changed, by a trigger, so no path that changes an
-- account's status can forget it; outcome_sent_at is the decided_at last
-- sent. Adding nullable columns rewrites no row.
ALTER TABLE checked_accounts ADD COLUMN found_source text, ADD COLUMN decided_at timestamptz,
    ADD COLUMN outcome_sent_at timestamptz;

-- The decisions taken so far go out once.
UPDATE checked_accounts SET decided_at = coalesce(checked_at, added_at, last_seen_at) WHERE status <> 'unchecked';

-- +goose StatementBegin
CREATE FUNCTION checked_accounts_decided() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.status <> 'unchecked' AND (TG_OP = 'INSERT' OR NEW.status IS DISTINCT FROM OLD.status
            OR NEW.added_at IS DISTINCT FROM OLD.added_at OR NEW.reason IS DISTINCT FROM OLD.reason
            OR NEW.checked_at IS DISTINCT FROM OLD.checked_at) THEN
        NEW.decided_at := clock_timestamp();
    END IF;
    RETURN NEW;
END $$;
-- +goose StatementEnd
CREATE TRIGGER checked_accounts_decided BEFORE INSERT OR UPDATE ON checked_accounts
    FOR EACH ROW EXECUTE FUNCTION checked_accounts_decided();
CREATE INDEX checked_accounts_outcome_idx ON checked_accounts (decided_at)
    WHERE decided_at IS NOT NULL AND (outcome_sent_at IS NULL OR outcome_sent_at < decided_at);

-- +goose Down
DROP INDEX checked_accounts_outcome_idx;
DROP TRIGGER checked_accounts_decided ON checked_accounts;
DROP FUNCTION checked_accounts_decided();
ALTER TABLE checked_accounts DROP COLUMN outcome_sent_at, DROP COLUMN decided_at, DROP COLUMN found_source;
