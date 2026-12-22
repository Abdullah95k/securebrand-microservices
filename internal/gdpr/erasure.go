package gdpr

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/minio/minio-go/v7"
	"google.golang.org/protobuf/types/known/timestamppb"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/fbref"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices/internal/topics"
)

// Erasure modes (privacy.erasure_mode, D-098).
const (
	// ModeRecord counts requests and changes nothing: the default, until
	// the platform switches every service to apply in one change.
	ModeRecord = "record"
	// ModeApply carries requests out.
	ModeApply = "apply"
)

// Eraser carries out erasure requests (D-098, the owner, 20 Dec 2026): an
// account's personal data goes (its profile with its history, its profile
// pictures and banners, notes about it, its discovery candidates and links,
// its schedule), and its posts, comments, replies, media and metrics stay,
// with the text as written, under the account's replacement ID. A post
// filed under the account's own number is no post of its own and names the
// account by its ID: it goes (dropAccountPosts). Each
// request gets two passes, SecondPass apart, so content that was in flight
// during the first is caught by the second; the request keeps the
// account's id until then, and drops it once the second is done.
type Eraser struct {
	DB       *pgxpool.Pool
	S3       *minio.Client
	Producer *kafka.Producer
	// HMACKey (privacy.author_hmac_key) keys the suppression list.
	HMACKey []byte
	// Mode is ModeApply to carry requests out; anything else records them
	// only (counts, nothing changed).
	Mode string
	// SecondPass is the wait before a request's second pass (10 minutes
	// when zero).
	SecondPass time.Duration
	// Republisher sends the kept content again under the replacement ID
	// and withdraws the account (the unified contract; nil when off).
	Republisher Republisher
}

// Republisher sends what an erasure changed to the unified contract.
type Republisher interface {
	// Republish sends the posts and comments again, with a version above
	// every earlier one, and returns how many events went out.
	Republish(ctx context.Context, ch *Changed, at time.Time) (int, error)
	// Tombstone withdraws the account (its numeric id, 0 if unknown) and
	// the post filed under its number, if there ever was one, and forgets
	// what was sent about them and the references the account was known by
	// ("id:<n>", "v:<name>").
	Tombstone(ctx context.Context, account int64, refs []string) error
}

// Changed names the kept posts and comments an erasure pass rewrote or
// found under the replacement.
type Changed struct {
	PostCreated        []time.Time
	PostIDs            []int64
	CommentPostCreated []time.Time
	CommentPosts       []int64
	CommentIDs         []int64
}

func (c *Changed) posts(rows pgx.Rows, err error) error {
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var t time.Time
		var id int64
		if err := rows.Scan(&t, &id); err != nil {
			return err
		}
		c.PostCreated, c.PostIDs = append(c.PostCreated, t), append(c.PostIDs, id)
	}
	return rows.Err()
}

func (c *Changed) comments(rows pgx.Rows, err error) error {
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var t time.Time
		var post, id int64
		if err := rows.Scan(&t, &post, &id); err != nil {
			return err
		}
		c.CommentPostCreated, c.CommentPosts, c.CommentIDs = append(c.CommentPostCreated, t), append(c.CommentPosts, post), append(c.CommentIDs, id)
	}
	return rows.Err()
}

type request struct {
	id uuid.UUID
	// subject is author or page (the API's), or account
	// (lifecycle.erasure.v1).
	subject   string
	source    string
	authorKey []byte
	pageID    *int64
	created   time.Time
	attempts  int
	passes    int
	authorID  string // the Facebook id, when known
	// accountRef is the account as a mention reference (v:<name> or
	// id:<n>), when the request named a profile link or a handle.
	accountRef string
	// refs are the references found by the first pass, kept for the second
	// (the first deletes the rows that held them).
	refs        []string
	replacement string
}

// account is the subject of a request as a pass resolves it.
type account struct {
	key  []byte   // its AuthorKey (for a handle only, the handle's RefKey)
	id   int64    // its Facebook id; 0 when unknown
	refs []string // the references it is known by
	rep  string   // its replacement ID
	syn  int64    // SyntheticID(rep)
	// old is a replacement it had before (fbs's own, from an API request),
	// replaced by the platform's.
	old string
}

// keys are the suppression keys of the account: its key, its id's and
// those of the handles it is known by.
func (a *account) keys(secret []byte) [][]byte {
	ks := [][]byte{a.key}
	if k := AccountKey(secret, a.id); k != nil && !bytes.Equal(k, a.key) {
		ks = append(ks, k)
	}
	for _, r := range a.refs {
		if strings.HasPrefix(r, "v:") {
			if k := RefKey(secret, r); !bytes.Equal(k, a.key) {
				ks = append(ks, k)
			}
		}
	}
	return ks
}

// MaxErasureAttempts is how many times a pass is tried before the request
// is marked failed. With the backoff below that spans about 16 hours.
const MaxErasureAttempts = 12

// errInvalid marks a request that no retry can complete, and errTaken one
// whose replacement ID already stands for another account.
var (
	errInvalid = errors.New("invalid erasure request")
	errTaken   = errors.New("the replacement ID already stands for another account")
)

// retryAfter is the wait after the n-th failed attempt: 1m, 2m, 4m, ...
// up to 4h.
func retryAfter(n int) time.Duration {
	return min(time.Minute<<min(n-1, 8), 4*time.Hour)
}

// Tick runs the passes that are due, up to 10. Every step of a pass is
// idempotent, so a pass that fails part-way is retried from the start.
func (e *Eraser) Tick(ctx context.Context) error {
	_, err := e.Work(ctx)
	return err
}

// Work is Tick, reporting whether it found passes to run.
func (e *Eraser) Work(ctx context.Context) (bool, error) {
	n, err := e.tick(ctx)
	return n > 0, err
}

func (e *Eraser) pending(ctx context.Context) error {
	var n int64
	if err := e.DB.QueryRow(ctx, `SELECT count(*) FROM erasure_requests WHERE status = 'pending'`).Scan(&n); err != nil {
		return err
	}
	metrics.ErasurePending.Set(float64(n))
	return nil
}

func (e *Eraser) tick(ctx context.Context) (int, error) {
	if e.Mode != ModeApply {
		return 0, e.pending(ctx)
	}
	rows, err := e.DB.Query(ctx, `SELECT id, subject_type, source, author_key, page_id, created_at, attempts, passes,
			coalesce(input->>'author_id', ''), coalesce(input->>'account_ref', ''), coalesce(input->'refs', '[]'),
			coalesce(replacement_id, '')
		FROM erasure_requests r
		WHERE status = 'pending' AND (next_attempt_at IS NULL OR next_attempt_at <= now())
			-- The platform's requests for one account go one after the other:
			-- the later one's replacement is the one that stays.
			AND NOT EXISTS (SELECT FROM erasure_requests o WHERE r.source = 'lifecycle' AND o.source = 'lifecycle' AND o.status = 'pending'
				AND o.author_key = r.author_key AND o.created_at < r.created_at)
		ORDER BY created_at LIMIT 10`)
	if err != nil {
		return 0, err
	}
	reqs, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (request, error) {
		var q request
		var refs []byte
		if err := r.Scan(&q.id, &q.subject, &q.source, &q.authorKey, &q.pageID, &q.created, &q.attempts, &q.passes,
			&q.authorID, &q.accountRef, &refs, &q.replacement); err != nil {
			return q, err
		}
		_ = json.Unmarshal(refs, &q.refs)
		return q, nil
	})
	if err != nil {
		return 0, err
	}
	for _, r := range reqs {
		if err := e.run(ctx, r); err != nil {
			return len(reqs), err
		}
	}
	return len(reqs), e.pending(ctx)
}

// run runs a request's next pass and records the outcome. Logs carry the
// request's ID and counts, never whom it erases.
func (e *Eraser) run(ctx context.Context, r request) error {
	pass := "first"
	if r.passes >= 1 {
		pass = "second"
	}
	stats, err := e.process(ctx, r)
	if err == nil && pass == "second" {
		err = e.announce(ctx, r)
	}
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		n := r.attempts + 1
		refusal := ""
		switch {
		case errors.Is(err, errTaken):
			refusal = RefusedTaken
		case errors.Is(err, errInvalid):
			refusal = RefusedInvalid
		}
		if refusal != "" || n >= MaxErasureAttempts {
			metrics.ErasurePasses.WithLabelValues(pass, "failed").Inc()
			slog.Error("erasure failed", "request", r.id, "pass", pass, "attempts", n, "err", err)
			if r.source != "lifecycle" {
				refusal = ""
			}
			// A request of the platform's that is refused is answered, and
			// keeps no trace of its subject: it has to be sent again.
			_, _ = e.DB.Exec(ctx, `UPDATE erasure_requests SET status = 'failed', attempts = $2, error = $3, refusal = nullif($4, ''),
				completed_at = CASE WHEN $4 <> '' THEN now() END, outcome_sent_at = NULL,
				input = CASE WHEN $4 <> '' THEN input - 'author_id' - 'account_ref' - 'refs' - 'shares' ELSE input END
				WHERE id = $1`, r.id, n, err.Error(), refusal)
			return nil
		}
		metrics.ErasurePasses.WithLabelValues(pass, "retry").Inc()
		slog.Warn("erasure pass will be retried", "request", r.id, "pass", pass, "attempts", n, "err", err)
		_, _ = e.DB.Exec(ctx, `UPDATE erasure_requests SET attempts = $2, error = $3, next_attempt_at = now() + $4 * interval '1 second' WHERE id = $1`,
			r.id, n, err.Error(), int64(retryAfter(n)/time.Second))
		return nil
	}
	sb, _ := json.Marshal(stats)
	if pass == "first" {
		wait := e.SecondPass
		if wait <= 0 {
			wait = 10 * time.Minute
		}
		if _, err := e.DB.Exec(ctx, `UPDATE erasure_requests SET passes = 1, attempts = 0, error = NULL,
			stats = coalesce(stats, '{}') || jsonb_build_object('first', $2::jsonb), next_attempt_at = now() + $3 * interval '1 second'
			WHERE id = $1`, r.id, sb, int64(wait/time.Second)); err != nil {
			return err
		}
	} else if _, err := e.DB.Exec(ctx, `UPDATE erasure_requests SET status = 'done', passes = 2, error = NULL, completed_at = now(), outcome_sent_at = NULL,
		stats = coalesce(stats, '{}') || jsonb_build_object('second', $2::jsonb),
		input = input - 'author_id' - 'profile_url' - 'account_ref' - 'refs' - 'shares' WHERE id = $1`, r.id, sb); err != nil {
		// Done: the request keeps no trace of whom it erased, only the
		// replacement and the keyed hash.
		return err
	}
	metrics.ErasurePasses.WithLabelValues(pass, "done").Inc()
	slog.Info("erasure pass done", "request", r.id, "pass", pass, "stats", stats)
	return nil
}

// announce sends the request's completion on fb.erasure.v1, by keyed hash.
func (e *Eraser) announce(ctx context.Context, r request) error {
	a, err := e.subject(r)
	if err != nil {
		return err
	}
	ev := &fbv1.ErasureEvent{EventId: r.id.String(), RequestId: r.id.String(), RequestedAt: timestamppb.New(r.created),
		SubjectType: fbv1.SubjectType_SUBJECT_TYPE_AUTHOR, AuthorKey: a.key, CompletedAt: timestamppb.Now()}
	b := e.Producer.NewBatch()
	if err := b.AddProto(ctx, topics.Erasure, r.id.String(), ev); err != nil {
		return err
	}
	return b.Wait(ctx)
}

// subject resolves what the request names, before reading the database.
func (e *Eraser) subject(r request) (account, error) {
	var a account
	switch r.subject {
	case "author", "account":
		if len(r.authorKey) == 0 {
			return a, fmt.Errorf("%w: %s erasure without a key", errInvalid, r.subject)
		}
		a.key = r.authorKey
		a.id, _ = strconv.ParseInt(r.authorID, 10, 64)
	case "page":
		if r.pageID == nil || *r.pageID <= 0 {
			return a, fmt.Errorf("%w: page erasure without page id", errInvalid)
		}
		if len(e.HMACKey) == 0 {
			return a, fmt.Errorf("%w: privacy.author_hmac_key is not set", errInvalid)
		}
		a.id, a.key = *r.pageID, AccountKey(e.HMACKey, *r.pageID)
	default:
		return a, fmt.Errorf("%w: unknown subject type %q", errInvalid, r.subject)
	}
	a.refs = addRef(a.refs, r.refs...)
	a.refs = addRef(a.refs, r.accountRef)
	if a.id > 0 {
		a.refs = addRef(a.refs, "id:"+strconv.FormatInt(a.id, 10))
	}
	a.rep = r.replacement
	return a, nil
}

func addRef(refs []string, add ...string) []string {
	for _, r := range add {
		if r != "" && !slices.Contains(refs, r) {
			refs = append(refs, r)
		}
	}
	return refs
}

// NewReplacement makes a replacement ID for an account fbs erases on its
// own request (the API's); the platform's requests carry theirs.
func NewReplacement() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return replacementPrefix + hex.EncodeToString(b)
}

// process runs one pass. Under the erasure lock: the suppression entries
// (once committed, writers put the replacement in place of the account
// themselves), the deletions, and the rewrites an index finds. Then,
// without the lock: the profile pictures' files, the rewrites that need a
// scan (posts it wrote elsewhere, co-authorships, mentions), and the
// republishing.
func (e *Eraser) process(ctx context.Context, r request) (map[string]int64, error) {
	stats := map[string]int64{}
	a, err := e.subject(r)
	if err != nil {
		return nil, err
	}
	if err := e.identify(ctx, &a); err != nil {
		return nil, err
	}
	err = pgx.BeginFunc(ctx, e.DB, func(tx pgx.Tx) error {
		if err := lockExclusive(ctx, tx); err != nil {
			return err
		}
		if err := e.resolve(ctx, tx, r, &a); err != nil {
			return err
		}
		if err := e.suppress(ctx, tx, &a); err != nil {
			return err
		}
		if err := e.deletePersonal(ctx, tx, &a, stats); err != nil {
			return err
		}
		if err := e.dropAccountPosts(ctx, tx, &a, stats); err != nil {
			return err
		}
		if err := e.replaceIndexed(ctx, tx, &a, stats); err != nil {
			return err
		}
		var changed int64
		for _, n := range stats {
			changed += n
		}
		// Noted with the deletions: a pass that is tried again no longer
		// finds what the first try deleted.
		_, err := tx.Exec(ctx, `UPDATE erasure_requests SET held = true WHERE id = $1 AND ($2 OR EXISTS (SELECT FROM media WHERE `+
			fmt.Sprintf(profileMedia, "$3", "$4")+`))`, r.id, changed > 0, a.nums(), a.keys(e.HMACKey))
		return err
	})
	if err != nil {
		return nil, err
	}
	keys := a.keys(e.HMACKey)
	n, err := e.deleteMedia(ctx, fmt.Sprintf(profileMedia, "$1", "$2"), a.nums(), keys)
	if err != nil {
		return nil, err
	}
	stats["profile_media_deleted"] = n
	var ch Changed
	if err := e.replaceScanned(ctx, r, &a, &ch, stats); err != nil {
		return nil, err
	}
	if err := e.unlinkShares(ctx, r, &a, &ch, stats); err != nil {
		return nil, err
	}
	if err := e.underReplacement(ctx, &a, keys, &ch); err != nil {
		return nil, err
	}
	if len(ch.PostIDs)+len(ch.CommentIDs) > 0 {
		if _, err := e.DB.Exec(ctx, `UPDATE erasure_requests SET held = true WHERE id = $1`, r.id); err != nil {
			return nil, err
		}
	}
	for k, v := range stats {
		op := "replaced"
		if strings.HasSuffix(k, "_deleted") {
			op = "deleted"
		}
		metrics.ErasureRows.WithLabelValues(op).Add(float64(v))
	}
	if e.Republisher == nil {
		return stats, nil
	}
	sent, err := e.Republisher.Republish(ctx, &ch, time.Now())
	if err != nil {
		return nil, fmt.Errorf("republish: %w", err)
	}
	stats["republished"] = int64(sent)
	metrics.ErasureRows.WithLabelValues("republished").Add(float64(sent))
	if a.id > 0 || len(a.refs) > 0 {
		if err := e.Republisher.Tombstone(ctx, a.id, a.refs); err != nil {
			return nil, fmt.Errorf("tombstone: %w", err)
		}
	}
	return stats, nil
}

// profileMedia finds an account's profile pictures and banners, by its
// numbers and its keys.
const profileMedia = `kind IN ('profile_pic', 'cover') AND (page_id = ANY(%[1]s) OR owner_id = ANY(%[1]s) OR author_key = ANY(%[2]s))`

// identify finds the id of an account known by a hash or a handle only: as
// a commenter, a checked account or a page, and else from the profile links
// stored with commenters and posts' authors (the latest seen, when a handle
// changed hands). The last is a scan, so it runs before the erasure lock is
// taken.
func (e *Eraser) identify(ctx context.Context, a *account) error {
	if a.id > 0 {
		return nil
	}
	var stored *string
	if err := e.DB.QueryRow(ctx, `SELECT author_id FROM comment_authors WHERE author_key = $1`, a.key).
		Scan(&stored); err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if stored != nil {
		a.id, _ = strconv.ParseInt(*stored, 10, 64)
	}
	if a.id == 0 && len(a.refs) > 0 {
		if err := e.DB.QueryRow(ctx, `SELECT coalesce((SELECT account_id FROM checked_accounts WHERE account_ref = ANY($1) AND account_id > 0 LIMIT 1),
			(SELECT page_id FROM pages WHERE 'v:' || lower(vanity) = ANY($1) LIMIT 1), 0)`, a.refs).Scan(&a.id); err != nil {
			return err
		}
	}
	if a.id > 0 {
		return nil
	}
	var like []string
	for _, r := range a.refs {
		if name, ok := strings.CutPrefix(r, "v:"); ok {
			like = append(like, "%/"+name+"%")
		}
	}
	if len(like) == 0 {
		return nil
	}
	for _, sql := range []string{
		`SELECT author_id, profile_url FROM comment_authors WHERE author_id IS NOT NULL AND lower(profile_url) LIKE ANY($1) ORDER BY last_seen_at DESC`,
		`SELECT author_id, author_url FROM posts WHERE author_id IS NOT NULL AND lower(author_url) LIKE ANY($1) ORDER BY last_seen_at DESC`,
	} {
		rows, err := e.DB.Query(ctx, sql, like)
		if err != nil {
			return err
		}
		var id, link string
		if _, err := pgx.ForEachRow(rows, []any{&id, &link}, func() error {
			// LIKE only narrows: another account's handle may hold this one's.
			if a.id == 0 && fbref.ID(id) != "" && slices.Contains(a.refs, fbref.URL(link)) {
				a.id, _ = strconv.ParseInt(id, 10, 64)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

// nums are the numbers the account's own rows may still carry: its id and,
// for content an earlier replacement took, that replacement's stand-in.
func (a *account) nums() []int64 {
	var ns []int64
	if a.id > 0 {
		ns = append(ns, a.id)
	}
	return ns
}

// froms are the ids rewrites replace: the account's own (number and text)
// and an earlier replacement's.
func (a *account) froms() []from {
	var fs []from
	if a.id > 0 {
		fs = append(fs, from{a.id, strconv.FormatInt(a.id, 10)})
	}
	if a.old != "" {
		fs = append(fs, from{SyntheticID(a.old), a.old})
	}
	return fs
}

type from struct {
	num int64
	id  string
}

// resolve completes the account from the database, in the pass's
// transaction: its id from its comment author row (pii_mode full) or the
// handle it is known by, every reference the mentions and discovery flows
// knew it by, and its replacement. What it found is kept with the request,
// so the second pass finds it after the first deleted the rows.
func (e *Eraser) resolve(ctx context.Context, tx pgx.Tx, r request, a *account) error {
	if a.id > 0 {
		a.refs = addRef(a.refs, "id:"+strconv.FormatInt(a.id, 10))
	}
	rows, err := tx.Query(ctx, `SELECT 'v:' || lower(vanity) FROM pages WHERE $1::bigint > 0 AND page_id = $1 AND vanity IS NOT NULL
		UNION SELECT account_ref FROM checked_accounts WHERE ($1::bigint > 0 AND account_id = $1) OR account_ref = ANY($2)
		UNION SELECT page_ref FROM page_schedule WHERE $1::bigint > 0 AND page_id = $1
		UNION SELECT owner_ref FROM discovery_mentions WHERE $1::bigint > 0 AND owner_id = $1 AND owner_ref IS NOT NULL`, a.id, a.refs)
	if err != nil {
		return err
	}
	known, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	a.refs = addRef(a.refs, known...)
	hexKeys := make([]string, 0, 4)
	for _, k := range a.keys(e.HMACKey) {
		hexKeys = append(hexKeys, hex.EncodeToString(k))
	}
	var existing string
	if err := tx.QueryRow(ctx, `SELECT coalesce((SELECT replacement_id FROM suppression WHERE subject_type = 'author'
		AND subject_key = ANY($1) AND replacement_id IS NOT NULL ORDER BY subject_key = $2 DESC LIMIT 1), '')`,
		hexKeys, hexKeys[0]).Scan(&existing); err != nil {
		return err
	}
	if r.source == "lifecycle" {
		var taken bool
		if err := tx.QueryRow(ctx, `SELECT count(*) > 0 AND NOT coalesce(bool_or(subject_key = ANY($2)), false)
			FROM suppression WHERE replacement_id = $1`, a.rep, hexKeys).Scan(&taken); err != nil {
			return err
		}
		if taken {
			return errTaken
		}
	}
	switch {
	case existing == "" && a.rep == "":
		a.rep = NewReplacement()
	case existing == "":
	case a.rep == "" || r.source != "lifecycle":
		a.rep = existing // fbs's own requests keep the replacement the account has
	case existing != a.rep:
		a.old = existing // the platform's replacement takes over from fbs's own
	}
	a.syn = SyntheticID(a.rep)
	in := map[string]any{"refs": a.refs}
	if a.id > 0 {
		in["author_id"] = strconv.FormatInt(a.id, 10)
	}
	b, _ := json.Marshal(in)
	_, err = tx.Exec(ctx, `UPDATE erasure_requests SET replacement_id = $2, input = input || $3::jsonb WHERE id = $1`, r.id, a.rep, b)
	return err
}

// suppress records the account's keyed hashes, mapped to its replacement:
// from the commit on, writers and crawlers store and send its content
// under the replacement and never its profile again.
func (e *Eraser) suppress(ctx context.Context, tx pgx.Tx, a *account) error {
	for _, k := range a.keys(e.HMACKey) {
		if _, err := tx.Exec(ctx, `INSERT INTO suppression (subject_type, subject_key, replacement_id, synthetic_id) VALUES ('author', $1, $2, $3)
			ON CONFLICT (subject_type, subject_key) DO UPDATE SET replacement_id = EXCLUDED.replacement_id, synthetic_id = EXCLUDED.synthetic_id
			WHERE suppression.replacement_id IS DISTINCT FROM EXCLUDED.replacement_id`, hex.EncodeToString(k), a.rep, a.syn); err != nil {
			return err
		}
	}
	if a.old != "" {
		_, err := tx.Exec(ctx, `UPDATE suppression SET replacement_id = $2, synthetic_id = $3 WHERE replacement_id = $1`, a.old, a.rep, a.syn)
		return err
	}
	return nil
}

// deletePersonal deletes what describes the account: its profile and its
// history, its commenter profile, its rows in the mentions and discovery
// flows (candidates, links, notes), its schedule and crawl state. An
// erased account is never crawled again.
func (e *Eraser) deletePersonal(ctx context.Context, tx pgx.Tx, a *account, stats map[string]int64) error {
	keys := a.keys(e.HMACKey)
	for _, q := range []struct {
		name, sql string
		args      []any
	}{
		{"profile_deleted", `DELETE FROM pages WHERE ($1::bigint > 0 AND page_id = $1) OR 'v:' || lower(vanity) = ANY($2)`, []any{a.id, a.refs}},
		{"profile_history_deleted", `DELETE FROM page_snapshots WHERE $1::bigint > 0 AND page_id = $1`, []any{a.id}},
		{"commenter_profile_deleted", `DELETE FROM comment_authors WHERE author_key = ANY($1)`, []any{keys}},
		{"mention_accounts_deleted", `DELETE FROM checked_accounts WHERE ($1::bigint > 0 AND account_id = $1) OR account_ref = ANY($2)`, []any{a.id, a.refs}},
		{"mention_pages_deleted", `DELETE FROM mention_pages WHERE account_ref = ANY($1)`, []any{a.refs}},
		{"mention_events_deleted", `DELETE FROM mention_events WHERE ($1::bigint > 0 AND account_id = $1) OR account_ref = ANY($2)`, []any{a.id, a.refs}},
		{"discovery_mentions_deleted", `DELETE FROM discovery_mentions WHERE ($1::bigint > 0 AND owner_id = $1) OR owner_ref = ANY($2) OR page_ref = ANY($2)
			OR ($1::bigint > 0 AND post_fb_id = $1::bigint::text)`, []any{a.id, a.refs}},
		// Its registrations go with it.
		{"schedule_deleted", `DELETE FROM page_schedule WHERE ($1::bigint > 0 AND page_id = $1) OR page_ref = ANY($2)`, []any{a.id, a.refs}},
		{"post_refresh_deleted", `DELETE FROM post_refresh WHERE $1::bigint > 0 AND (page_id = $1 OR post_id = $1)`, []any{a.id}},
		{"crawl_cursors_deleted", `DELETE FROM crawl_cursors WHERE $1::bigint > 0 AND scope_type = 'page_timeline' AND scope_id = $1`, []any{a.id}},
	} {
		tag, err := tx.Exec(ctx, q.sql, q.args...)
		if err != nil {
			return fmt.Errorf("%s: %w", q.name, err)
		}
		stats[q.name] += tag.RowsAffected()
	}
	return nil
}

// dropAccountPosts removes what was filed as a post under the account's own
// number (a story whose post id was read as its account's, which the parser
// now leaves out): kept, its ID and the link made from it would still name
// the account. The post goes with its counts. The comments on it are other
// people's words, so they stay, under the account's stand-in number as their
// post, without the ids and the link that hold the old number; media stays
// too, naming no post (a file can be announced again, and stand-in numbers
// aren't sent). (Posts an index doesn't find: replaceScanned.)
func (e *Eraser) dropAccountPosts(ctx context.Context, tx pgx.Tx, a *account, stats map[string]int64) error {
	type step struct {
		name, sql string
		args      []any
	}
	var steps []step
	if a.id > 0 {
		steps = append(steps,
			step{"account_posts_deleted", `DELETE FROM posts WHERE post_id = $1
				AND (page_id = $1 OR post_created_at IN (SELECT post_created_at FROM post_index WHERE post_id = $1))`, []any{a.id}},
			step{"account_post_index_deleted", `DELETE FROM post_index WHERE post_id = $1`, []any{a.id}},
			step{"account_post_metrics_deleted", `DELETE FROM post_metrics WHERE post_id = $1`, []any{a.id}},
			step{"account_post_media", `UPDATE media SET post_id = NULL,
				owner_id = CASE WHEN owner_type = 'post' THEN NULL ELSE owner_id END WHERE post_id = $1`, []any{a.id}})
	}
	for _, f := range a.froms() {
		steps = append(steps,
			// Moved by the first pass and written again since: the moved one stays.
			step{"account_post_comments_deleted", `DELETE FROM comments c USING comments m WHERE c.post_id = $1 AND m.post_id = $2
				AND m.post_created_at = c.post_created_at AND m.comment_id = c.comment_id`, []any{f.num, a.syn}},
			step{"account_post_comments", `UPDATE comments SET post_id = $2, url = NULL, graph_id = NULL, feedback_id = NULL, extra = NULL
				WHERE post_id = $1`, []any{f.num, a.syn}},
			step{"mention_events", `UPDATE mention_events SET post_id = $2 WHERE post_id = $1`, []any{f.num, a.syn}},
			step{"mention_first_posts", `UPDATE checked_accounts SET first_post_id = $2 WHERE first_post_id = $1`, []any{f.num, a.syn}})
	}
	for _, s := range steps {
		tag, err := tx.Exec(ctx, s.sql, s.args...)
		if err != nil {
			return fmt.Errorf("%s: %w", s.name, err)
		}
		stats[s.name] += tag.RowsAffected()
	}
	return nil
}

// replaceIndexed puts the replacement in place of the account where an
// index finds it: its own posts (on its page) and everything that names
// its page by number, and its comments (by author key). Its posts lose
// what names it besides the number: the permalink (it holds the handle),
// the story id and the raw extras; their text is kept.
func (e *Eraser) replaceIndexed(ctx context.Context, tx pgx.Tx, a *account, stats map[string]int64) error {
	for _, f := range a.froms() {
		rows, err := tx.Query(ctx, `SELECT post_id FROM post_index WHERE page_id = $1`, f.num)
		if err != nil {
			return err
		}
		posts, err := pgx.CollectRows(rows, pgx.RowTo[int64])
		if err != nil {
			return err
		}
		for _, q := range []struct {
			name, sql string
			args      []any
		}{
			{"posts", `UPDATE posts SET page_id = $2, permalink = 'https://www.facebook.com/' || post_id, story_id = NULL, extra = NULL,
				author_id = CASE WHEN author_id = $3 THEN $4 ELSE author_id END,
				author_name = CASE WHEN author_id IS NULL OR author_id = $3 THEN NULL ELSE author_name END,
				author_url = CASE WHEN author_id IS NULL OR author_id = $3 THEN NULL ELSE author_url END
				WHERE page_id = $1`, []any{f.num, a.syn, f.id, a.rep}},
			{"post_index", `UPDATE post_index SET page_id = $2 WHERE page_id = $1`, []any{f.num, a.syn}},
			{"post_metrics", `UPDATE post_metrics SET page_id = $2 WHERE post_id = ANY($3) AND page_id = $1`, []any{f.num, a.syn, posts}},
			{"media", `UPDATE media SET page_id = $2 WHERE page_id = $1 AND kind NOT IN ('profile_pic', 'cover')`, []any{f.num, a.syn}},
			{"mention_events", `UPDATE mention_events SET page_id = $2 WHERE page_id = $1`, []any{f.num, a.syn}},
			{"mention_pages", `UPDATE mention_pages SET page_id = $2 WHERE page_id = $1`, []any{f.num, a.syn}},
			{"mention_first_pages", `UPDATE checked_accounts SET first_page_id = $2 WHERE first_page_id = $1`, []any{f.num, a.syn}},
			{"jobs", `UPDATE jobs SET page_id = $2, page_ref = $3 WHERE page_id = $1 OR page_ref = ANY($4)`, []any{f.num, a.syn, a.rep, a.refs}},
		} {
			tag, err := tx.Exec(ctx, q.sql, q.args...)
			if err != nil {
				return fmt.Errorf("%s: %w", q.name, err)
			}
			stats[q.name] += tag.RowsAffected()
		}
	}
	tag, err := tx.Exec(ctx, `UPDATE comments SET author_id = $2, extra = NULL WHERE author_key = ANY($1) AND NOT redacted
		AND (author_id IS DISTINCT FROM $2 OR extra IS NOT NULL)`, a.keys(e.HMACKey), a.rep)
	if err != nil {
		return fmt.Errorf("comments by the account: %w", err)
	}
	stats["comments"] += tag.RowsAffected()
	return nil
}

// replaceScanned puts the replacement in place of the account where only a
// scan finds it, without the erasure lock (writers already apply the
// suppression entries): posts it wrote on other pages, co-authorships,
// mentions by id in posts and comments (their names and links go too), and
// comments that name its page by number. A post filed under the account's
// number that no index found goes. What changed is republished.
func (e *Eraser) replaceScanned(ctx context.Context, r request, a *account, ch *Changed, stats map[string]int64) error {
	const mention = `jsonb_build_array(jsonb_build_object('entity_id', $1::text))`
	const ranges = `(SELECT jsonb_agg(CASE WHEN x.r->>'entity_id' = $1 THEN jsonb_set(x.r - 'url' - 'name', '{entity_id}', to_jsonb($2::text))
		ELSE x.r END ORDER BY x.i) FROM jsonb_array_elements(text_ranges) WITH ORDINALITY AS x(r, i))`
	if a.id > 0 {
		var n int64
		if err := e.DB.QueryRow(ctx, `WITH d AS (DELETE FROM posts WHERE post_id = $1 RETURNING 1),
				h AS (UPDATE erasure_requests SET held = true WHERE id = $2 AND EXISTS (SELECT FROM d))
			SELECT count(*) FROM d`, a.id, r.id).Scan(&n); err != nil {
			return fmt.Errorf("posts under the account's number: %w", err)
		}
		stats["account_posts_deleted"] += n
	}
	for _, f := range a.froms() {
		before := len(ch.PostIDs)
		if err := ch.posts(e.DB.Query(ctx, `UPDATE posts SET
			author_id = CASE WHEN author_id = $1 THEN $2 ELSE author_id END,
			author_name = CASE WHEN author_id = $1 THEN NULL ELSE author_name END,
			author_url = CASE WHEN author_id = $1 THEN NULL ELSE author_url END,
			coauthors = CASE WHEN coauthors @> jsonb_build_array(jsonb_build_object('id', $1::text)) THEN
				(SELECT jsonb_agg(CASE WHEN x.c->>'id' = $1 THEN jsonb_strip_nulls(jsonb_build_object('id', $2::text, 'type', x.c->'type'))
					ELSE x.c END ORDER BY x.i) FROM jsonb_array_elements(coauthors) WITH ORDINALITY AS x(c, i))
				ELSE coauthors END,
			text_ranges = CASE WHEN text_ranges @> `+mention+` THEN `+ranges+` ELSE text_ranges END
			WHERE author_id = $1 OR coauthors @> jsonb_build_array(jsonb_build_object('id', $1::text)) OR text_ranges @> `+mention+`
			RETURNING post_created_at, post_id`, f.id, a.rep)); err != nil {
			return fmt.Errorf("posts naming the account: %w", err)
		}
		stats["posts_naming"] += int64(len(ch.PostIDs) - before)
		before = len(ch.CommentIDs)
		if err := ch.comments(e.DB.Query(ctx, `UPDATE comments SET
			page_id = CASE WHEN page_id = $3 THEN $4 ELSE page_id END,
			url = CASE WHEN page_id = $3 AND url IS NOT NULL THEN 'https://www.facebook.com/' || post_id || '?comment_id=' || comment_id ELSE url END,
			text_ranges = CASE WHEN text_ranges @> `+mention+` THEN `+ranges+` ELSE text_ranges END
			WHERE page_id = $3 OR text_ranges @> `+mention+`
			RETURNING post_created_at, post_id, comment_id`, f.id, a.rep, f.num, a.syn)); err != nil {
			return fmt.Errorf("comments naming the account: %w", err)
		}
		stats["comments_naming"] += int64(len(ch.CommentIDs) - before)
	}
	return nil
}

// unlinkShares clears the link of every share of the account's posts, which
// holds its handle or number, and keeps the share and the shared post's ID.
// fbs doesn't store who owns a shared post, so it goes by the post (the
// account's own, or one it wrote elsewhere, under the replacement by now) and
// by the link itself (posts fbs doesn't hold). A pointer to a post filed
// under the account's number goes whole. All of them are republished, also
// one without a link: it was sent with its owner. Which ones a pass cleared
// is kept with the request, as nothing in the row tells afterwards, and a
// pass that failed to send them is retried.
func (e *Eraser) unlinkShares(ctx context.Context, r request, a *account, ch *Changed, stats map[string]int64) error {
	var like []string
	for _, ref := range a.refs {
		if _, name, _ := strings.Cut(ref, ":"); name != "" {
			like = append(like, "%"+name+"%")
		}
	}
	rows, err := e.DB.Query(ctx, `WITH own AS MATERIALIZED (SELECT post_id FROM posts WHERE author_id = $2 OR page_id = $3 AND author_id IS NULL)
		SELECT post_created_at, post_id, coalesce(shared_post_url, ''),
			coalesce(shared_post_id = ANY($1) OR shared_post_id IN (SELECT post_id FROM own), false)
		FROM posts WHERE shared_post_id = ANY($1) OR shared_post_id IN (SELECT post_id FROM own) OR lower(shared_post_url) LIKE ANY($4)`,
		a.nums(), a.rep, a.syn, like)
	if err != nil {
		return fmt.Errorf("shares: %w", err)
	}
	var found Changed
	var at time.Time
	var id int64
	var link string
	var own bool
	if _, err := pgx.ForEachRow(rows, []any{&at, &id, &link, &own}, func() error {
		// LIKE only narrows: another account's handle may hold this one's.
		if own || slices.ContainsFunc(fbref.InLink(link), func(ref string) bool { return slices.Contains(a.refs, ref) }) {
			found.PostCreated, found.PostIDs = append(found.PostCreated, at), append(found.PostIDs, id)
		}
		return nil
	}); err != nil {
		return fmt.Errorf("shares: %w", err)
	}
	var cleared int64
	if err := e.DB.QueryRow(ctx, `WITH cleared AS (
			UPDATE posts SET shared_post_url = NULL, shared_post_id = CASE WHEN shared_post_id = ANY($4) THEN NULL ELSE shared_post_id END
			WHERE (post_created_at, post_id) IN (SELECT * FROM unnest($2::timestamptz[], $3::bigint[]))
				AND (shared_post_url IS NOT NULL OR shared_post_id = ANY($4))
			RETURNING post_created_at, post_id),
		kept AS (UPDATE erasure_requests SET input = jsonb_set(input, '{shares}', coalesce(input->'shares', '[]') ||
				(SELECT jsonb_agg(jsonb_build_array(post_created_at, post_id)) FROM cleared))
			WHERE id = $1 AND EXISTS (SELECT FROM cleared))
		SELECT count(*) FROM cleared`, r.id, found.PostCreated, found.PostIDs, a.nums()).Scan(&cleared); err != nil {
		return fmt.Errorf("shares: %w", err)
	}
	stats["share_links"] += cleared
	ch.PostCreated, ch.PostIDs = append(ch.PostCreated, found.PostCreated...), append(ch.PostIDs, found.PostIDs...)
	if err := ch.posts(e.DB.Query(ctx, `SELECT (s->>0)::timestamptz, (s->>1)::bigint
		FROM erasure_requests, jsonb_array_elements(coalesce(input->'shares', '[]')) s WHERE id = $1`, r.id)); err != nil {
		return fmt.Errorf("shares: %w", err)
	}
	return nil
}

// underReplacement adds everything already under the replacement: the
// account's posts and their comments, the comments moved off a post filed
// under its number, its own comments, and the posts and comments that name
// it. Republishing all of it each pass sends what an
// earlier, failed pass rewrote but didn't send (the publisher skips what
// is unchanged).
func (e *Eraser) underReplacement(ctx context.Context, a *account, keys [][]byte, ch *Changed) error {
	var own Changed
	if err := own.posts(e.DB.Query(ctx, `SELECT post_created_at, post_id FROM post_index WHERE page_id = $1`, a.syn)); err != nil {
		return err
	}
	ch.PostCreated, ch.PostIDs = append(ch.PostCreated, own.PostCreated...), append(ch.PostIDs, own.PostIDs...)
	if len(own.PostIDs) > 0 {
		if err := ch.comments(e.DB.Query(ctx, `SELECT post_created_at, post_id, comment_id FROM comments
			WHERE (post_created_at, post_id) IN (SELECT * FROM unnest($1::timestamptz[], $2::bigint[]))`, own.PostCreated, own.PostIDs)); err != nil {
			return err
		}
	}
	if err := ch.comments(e.DB.Query(ctx, `SELECT post_created_at, post_id, comment_id FROM comments
		WHERE post_id = $2 OR author_key = ANY($1) AND NOT redacted`, keys, a.syn)); err != nil {
		return err
	}
	const mention = `jsonb_build_array(jsonb_build_object('entity_id', $1::text))`
	if err := ch.posts(e.DB.Query(ctx, `SELECT post_created_at, post_id FROM posts WHERE author_id = $1
		OR coauthors @> jsonb_build_array(jsonb_build_object('id', $1::text)) OR text_ranges @> `+mention, a.rep)); err != nil {
		return err
	}
	return ch.comments(e.DB.Query(ctx, `SELECT post_created_at, post_id, comment_id FROM comments WHERE text_ranges @> `+mention, a.rep))
}

// deleteMedia removes the stored objects matching where, announces their
// deletion, and deletes the rows.
func (e *Eraser) deleteMedia(ctx context.Context, where string, args ...any) (int64, error) {
	rows, err := e.DB.Query(ctx, `SELECT media_id::text, s3_bucket, s3_key FROM media WHERE `+where+
		` AND s3_key IS NOT NULL AND status IN ('stored','ready')`, args...)
	if err != nil {
		return 0, err
	}
	type obj struct{ id, bucket, key string }
	objs, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (obj, error) {
		var o obj
		return o, r.Scan(&o.id, &o.bucket, &o.key)
	})
	if err != nil {
		return 0, err
	}
	// Objects first, then the events, then the rows: until the events are
	// out, the rows stay stored or ready, so a retried erasure finds them
	// again and sends the events it couldn't.
	b := e.Producer.NewBatch()
	for _, o := range objs {
		if e.S3 != nil {
			if err := e.S3.RemoveObject(ctx, o.bucket, o.key, minio.RemoveObjectOptions{}); err != nil {
				return 0, err
			}
		}
		if err := b.AddProto(ctx, topics.MediaDeleted, o.id, &fbv1.MediaDeleted{EventId: o.id + ":erasure", MediaId: o.id,
			Object: &fbv1.S3Object{Bucket: o.bucket, Key: o.key}, Reason: fbv1.DeleteReason_DELETE_REASON_ERASURE,
			DeletedAt: timestamppb.Now()}); err != nil {
			return 0, err
		}
	}
	if err := b.Wait(ctx); err != nil {
		return 0, err
	}
	metrics.MediaDeleted.WithLabelValues("erasure").Add(float64(len(objs)))
	// Every matching row goes, stored or not: the erased subject's media
	// keeps no record (suppression keeps it from being downloaded again).
	if _, err := e.DB.Exec(ctx, `DELETE FROM media WHERE `+where, args...); err != nil {
		return 0, err
	}
	return int64(len(objs)), nil
}
