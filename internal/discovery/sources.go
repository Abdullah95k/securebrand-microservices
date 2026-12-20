package discovery

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"

	contracts "github.com/abdullah95k/securebrand-contracts"
	"github.com/jackc/pgx/v5"

	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
)

// Keyword sources besides the API and the embedded seed (the owner, 20 Dec:
// the keyword list is the platform's; analysis adds variants and new
// keywords next to tracked brands).
const (
	SourceManual     = "manual"
	SourceList       = "list"
	SourceVariant    = "variant"
	SourceDiscovered = "discovered"
)

// SourceKeyword is one keyword a source lists.
type SourceKeyword struct {
	Term string
	// Language is the source's: en, ar, ckb, kmr, or ar-Latn (Arabizi), kept
	// as en, its script, like the seed's Latin spellings.
	Language string
	Group    string
	// KeywordID is contracts.KeywordID as the source gave it.
	KeywordID string
	Enabled   bool
}

// storeLanguage is the keyword table's language for a source language, or
// "" for one fbs doesn't search in.
func storeLanguage(lang string) string {
	switch l := strings.ToLower(lang); {
	case l == "ar-latn":
		return "en"
	case Languages[l]:
		return l
	}
	return ""
}

// SyncStats counts what a sync did.
type SyncStats struct {
	Listed, Added, Returned, Removed, Skipped int
}

// Sync makes the keywords of one source set (source, key) what kws lists:
// new ones are added, listed ones follow the source's on/off (an
// ambiguous variant is off), ones that had left come back, and ones no
// longer listed are turned off (removed_at), never deleted. A keyword a
// person turned off (held) stays off. A spelling another source lists
// keeps that source, unless it left it: then this set takes it over.
// Terms are never logged.
func Sync(ctx context.Context, db DB, source, key string, kws []SourceKeyword) (SyncStats, error) {
	st := SyncStats{}
	var norms, langs []string
	seen := map[[2]string]bool{}
	for _, k := range kws {
		lang := storeLanguage(k.Language)
		n, err := checkTerm(k.Term, lang)
		if err != nil {
			st.Skipped++
			continue
		}
		if seen[[2]string{n, lang}] {
			continue
		}
		seen[[2]string{n, lang}] = true
		st.Listed++
		var inserted, returned bool
		// A row is this set's when the set listed it, or when it had left
		// its source (removed_at): the next set that lists it takes it
		// over. prev says whether it had left.
		const mine = `(d.removed_at IS NOT NULL OR (d.source = EXCLUDED.source AND d.source_key = EXCLUDED.source_key))`
		err = db.QueryRow(ctx, `
			WITH prev AS (SELECT removed_at IS NOT NULL AS back FROM discovery_keywords WHERE normalized = $2 AND language = $3)
			INSERT INTO discovery_keywords AS d (term, normalized, language, grp, enabled, source, source_key, keyword_id)
			VALUES ($1, $2, $3, $4, $5, $6, $7, nullif($8, ''))
			ON CONFLICT (normalized, language) DO UPDATE SET
				source = CASE WHEN `+mine+` THEN EXCLUDED.source ELSE d.source END,
				source_key = CASE WHEN `+mine+` THEN EXCLUDED.source_key ELSE d.source_key END,
				grp = CASE WHEN d.removed_at IS NOT NULL THEN EXCLUDED.grp ELSE d.grp END,
				enabled = CASE WHEN `+mine+` THEN EXCLUDED.enabled AND NOT d.held ELSE d.enabled END,
				removed_at = CASE WHEN `+mine+` THEN NULL ELSE d.removed_at END,
				keyword_id = CASE WHEN `+mine+` THEN coalesce(EXCLUDED.keyword_id, d.keyword_id) ELSE coalesce(d.keyword_id, EXCLUDED.keyword_id) END,
				updated_at = CASE WHEN `+mine+` AND (d.removed_at IS NOT NULL OR d.enabled IS DISTINCT FROM (EXCLUDED.enabled AND NOT d.held))
					THEN now() ELSE d.updated_at END
			RETURNING xmax = 0, coalesce((SELECT back FROM prev), false)`,
			strings.TrimSpace(k.Term), n, lang, k.Group, k.Enabled, source, key, k.KeywordID).Scan(&inserted, &returned)
		if err != nil {
			return st, err
		}
		switch {
		case inserted:
			st.Added++
		case returned:
			st.Returned++
		}
		norms, langs = append(norms, n), append(langs, lang)
	}
	tag, err := db.Exec(ctx, `UPDATE discovery_keywords d SET enabled = false, removed_at = now(), updated_at = now()
		WHERE source = $1 AND source_key = $2 AND removed_at IS NULL
			AND NOT EXISTS (SELECT 1 FROM unnest($3::text[], $4::text[]) AS l(n, lang) WHERE l.n = d.normalized AND l.lang = d.language)`,
		source, key, norms, langs)
	if err != nil {
		return st, err
	}
	st.Removed = int(tag.RowsAffected())
	return st, nil
}

// ReadList reads the shared keyword list (keywords.tsv: term, language
// and an optional group per line) with contracts.ParseKeywordLine. A line
// it can't read is skipped.
func ReadList(r io.Reader) ([]SourceKeyword, int, error) {
	var out []SourceKeyword
	skipped := 0
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64*1024), 1024*1024)
	for sc.Scan() {
		line := sc.Text()
		term, lang, group, ok := contracts.ParseKeywordLine(line)
		if !ok {
			if t := strings.TrimSpace(line); t != "" && !strings.HasPrefix(t, "#") {
				skipped++
			}
			continue
		}
		out = append(out, SourceKeyword{Term: term, Language: lang, Group: group, KeywordID: contracts.KeywordID(group, lang, term), Enabled: true})
	}
	return out, skipped, sc.Err()
}

// SyncVersioned applies one analysis record (a keyword's variants, or a
// discovered keyword) unless a higher version was applied already; nil
// kws with tombstone true is a tombstone: the set is removed and its
// version forgotten. It returns false when the record was older.
func SyncVersioned(ctx context.Context, db pgxBeginner, source, key string, version uint32, tombstone bool, kws []SourceKeyword) (bool, SyncStats, error) {
	var st SyncStats
	applied := false
	err := pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		if tombstone {
			if _, err := tx.Exec(ctx, `DELETE FROM keyword_source_versions WHERE source = $1 AND key = $2`, source, key); err != nil {
				return err
			}
		} else {
			tag, err := tx.Exec(ctx, `INSERT INTO keyword_source_versions (source, key, version) VALUES ($1, $2, $3)
				ON CONFLICT (source, key) DO UPDATE SET version = EXCLUDED.version
				WHERE keyword_source_versions.version <= EXCLUDED.version`, source, key, int64(version))
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 0 {
				return nil // an older version, read again
			}
		}
		var err error
		st, err = Sync(ctx, tx, source, key, kws)
		applied = err == nil
		return err
	})
	if err != nil {
		return false, st, fmt.Errorf("discovery: %s keywords: %w", source, err)
	}
	return applied, st, nil
}

type pgxBeginner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

// ListSync keeps the keywords of the shared keyword list (the Secret
// keyword-list, mounted as a file) in the keyword table: each Tick reads
// the file and, when it changed, syncs it as the list source. A missing or
// empty file changes nothing (a mount gone wrong must not turn every
// keyword off). Only counts are logged, never terms.
type ListSync struct {
	DB   pgxBeginner
	Path string

	last [sha256.Size]byte
}

// Tick reads and applies the list once.
func (l *ListSync) Tick(ctx context.Context) error {
	b, err := os.ReadFile(l.Path)
	if err != nil {
		return fmt.Errorf("discovery: the keyword list: %w", err)
	}
	sum := sha256.Sum256(b)
	if sum == l.last {
		metrics.KeywordRecords.WithLabelValues(SourceList, "unchanged").Inc()
		return nil
	}
	kws, skipped, err := ReadList(bytes.NewReader(b))
	if err != nil {
		return fmt.Errorf("discovery: the keyword list: %w", err)
	}
	if len(kws) == 0 {
		return errors.New("discovery: the keyword list has no keywords: nothing changed")
	}
	var st SyncStats
	err = pgx.BeginFunc(ctx, l.DB, func(tx pgx.Tx) error {
		st, err = Sync(ctx, tx, SourceList, "", kws)
		return err
	})
	if err != nil {
		return fmt.Errorf("discovery: the keyword list: %w", err)
	}
	l.last = sum
	metrics.KeywordRecords.WithLabelValues(SourceList, "applied").Inc()
	if n := skipped + st.Skipped; n > 0 {
		metrics.KeywordRecords.WithLabelValues(SourceList, "skipped_terms").Add(float64(n))
	}
	slog.Info("discovery: keyword list synced", "listed", st.Listed, "added", st.Added, "returned", st.Returned,
		"removed", st.Removed, "skipped", skipped+st.Skipped)
	return nil
}

// EnabledInGroups returns the enabled keywords of the given groups, for
// the Iraq filter (relevance.Refresh): the variants and new keywords of the
// embedded list's place groups that analysis and the shared list add.
func EnabledInGroups(ctx context.Context, db DB, groups []string) ([]SeedKeyword, error) {
	rows, err := db.Query(ctx, `SELECT term, language, grp, coalesce(keyword_id, '') FROM discovery_keywords
		WHERE enabled AND grp = ANY($1) ORDER BY id`, groups)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (SeedKeyword, error) {
		k := SeedKeyword{Enabled: true}
		err := r.Scan(&k.Term, &k.Language, &k.Group, &k.KeywordID)
		return k, err
	})
}
