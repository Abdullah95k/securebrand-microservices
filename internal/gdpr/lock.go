package gdpr

import (
	"context"
	"encoding/hex"
	"strconv"

	"github.com/jackc/pgx/v5"
)

// lockKey names the advisory lock that orders writes of crawled data
// against erasures. An erasure holds it exclusively while it adds its
// suppression entry (and, for an author, redacts the stored comments); a
// writer holds it shared while it checks the suppression table and writes.
// So a write either commits before the erasure, which then removes or
// redacts it, or sees the suppression entry and drops the data.
const lockKey int64 = 0x6662735f67647072 // "fbs_gdpr"

// Guard takes the shared lock in tx and returns which of the given authors
// and pages are suppressed. Writers of crawled data call it first in the
// transaction that writes the data.
func Guard(ctx context.Context, tx pgx.Tx, authorKeys [][]byte, pageIDs []int64) (*Suppression, error) {
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock_shared($1)", lockKey); err != nil {
		return nil, err
	}
	return Lookup(ctx, tx, authorKeys, pageIDs)
}

// lockExclusive is the erasure's side of Guard.
func lockExclusive(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", lockKey)
	return err
}

// Querier runs a query: a pool or a transaction.
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// Lookup returns the suppressed subset of the given authors (by AuthorKey,
// HandleKey or PictureKey) and pages, as a Suppression holding only those
// entries. A negative page id is an erased account's stand-in number
// (SyntheticID), looked up for its replacement.
// Without the lock it is a hint: an erasure may commit right after it.
func Lookup(ctx context.Context, q Querier, authorKeys [][]byte, pageIDs []int64) (*Suppression, error) {
	s := NewSuppression(nil)
	authors := make([]string, 0, len(authorKeys))
	for _, k := range authorKeys {
		if len(k) > 0 {
			authors = append(authors, hex.EncodeToString(k))
		}
	}
	var pages []string
	var synthetic []int64
	for _, id := range pageIDs {
		switch {
		case id > 0:
			pages = append(pages, strconv.FormatInt(id, 10))
		case id < 0:
			synthetic = append(synthetic, id)
		}
	}
	if len(authors) == 0 && len(pages) == 0 && len(synthetic) == 0 {
		return s, nil
	}
	rows, err := q.Query(ctx, `SELECT `+suppressionCols+` FROM suppression
		WHERE (subject_type IN ('author', 'handle', 'picture') AND subject_key = ANY($1) OR synthetic_id = ANY($3)
			OR subject_type = 'page' AND subject_key = ANY($2)) AND `+inUse, authors, pages, synthetic)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var typ, key, rep string
		var syn *int64
		if err := rows.Scan(&typ, &key, &rep, &syn); err != nil {
			return nil, err
		}
		s.add(typ, key, rep, syn)
	}
	return s, rows.Err()
}
