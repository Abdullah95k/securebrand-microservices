package gdpr

import (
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
//
// Facebook gives a commenter a new ID almost every day (D-127), so an
// account is every ID the record names and every further one the look-up
// finds (look), all under the one replacement.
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
	// Tombstone withdraws the account (by each of its numbers) and the posts
	// filed under them, if there ever were any, and forgets what was sent
	// about them and the references the account was known by ("id:<n>",
	// "v:<name>").
	Tombstone(ctx context.Context, accounts []int64, refs []string) error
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
	in        input
	// record is the hash of the platform's record this pass carries out: a
	// newer one that arrives meanwhile starts the request again.
	record      []byte
	replacement string
}

// input is what a request says of its subject, and what its passes found
// (the first deletes the rows that held it). All but Found goes once the
// request is done.
type input struct {
	AuthorID string `json:"author_id,omitempty"` // the ID, when named by one
	// AccountRef is the account as a mention reference (v:<name> or
	// id:<n>), when the request named a profile link or a handle.
	AccountRef string   `json:"account_ref,omitempty"`
	Aliases    []string `json:"aliases"` // the record's further IDs, as references
	Handle     string   `json:"handle"`  // the record's hash of the address name (HandleKey, hex)

	Refs     []string  `json:"refs,omitempty"`
	Names    []string  `json:"names,omitempty"` // HandleKeys, hex
	Pictures []picture `json:"pictures,omitempty"`
	// Collected: the subject was a page fbs collected.
	Collected bool `json:"collected,omitempty"`
	// Found are the IDs the platform's record did not name, for the answer.
	// They stay until a record names them.
	Found []string `json:"found,omitempty"`
}

// account is the subject of a request as a pass resolves it.
type account struct {
	key []byte // its AuthorKey (for a handle only, the handle's RefKey)
	// refs are the references it is known by: every ID ("id:<number>", or
	// "id:<code>" as Facebook gives commenters) and address name ("v:<name>").
	refs  []string
	own   []string // the subject's, without what the record adds to it
	named []string // the ones the request named
	// kept are the pages fbs collects that were among its references, and
	// left out (dropCollected).
	kept []string
	// hash is the record's hash of its address name, names the hashes of
	// those found (HandleKey, hex), pictures its own pictures.
	hash      string
	names     []string
	pictures  []picture
	collected bool   // a page fbs collects: never compared by name
	rep       string // its replacement ID
	syn       int64  // SyntheticID(rep)
	// olds are replacements it had before (fbs's own, from an API request,
	// or another of the platform's), which this one takes over from.
	olds []string
	// listed are the author keys the list already has for any of its
	// replacements: of IDs an earlier request named, too.
	listed [][]byte
}

// ids are every ID of the account, as items carry them.
func (a *account) ids() []string {
	out := []string{}
	for _, r := range a.refs {
		if id, ok := strings.CutPrefix(r, "id:"); ok {
			out = append(out, id)
		}
	}
	return out
}

// nums are the ones that are numbers.
func (a *account) nums() []int64 {
	out := []int64{}
	for _, id := range a.ids() {
		if n, err := strconv.ParseInt(id, 10, 64); err == nil && n > 0 {
			out = append(out, n)
		}
	}
	return out
}

// found are the IDs the request did not name.
func (a *account) found() []string {
	out := []string{}
	for _, id := range a.ids() {
		if !slices.Contains(a.named, "id:"+id) {
			out = append(out, id)
		}
	}
	return out
}

// ownKeys are the suppression keys of the account: its key and those of its
// IDs and handles.
func (a *account) ownKeys(secret []byte) [][]byte {
	ks := [][]byte{a.key}
	seen := map[string]bool{string(a.key): true}
	for _, r := range a.refs {
		if k := RefKey(secret, r); !seen[string(k)] {
			seen[string(k)] = true
			ks = append(ks, k)
		}
	}
	return ks
}

// keys are the author keys its content may carry: ownKeys, the ones listed,
// and those of its replacements, which a comment known by name or picture is
// stored with.
func (a *account) keys(secret []byte) [][]byte {
	ks := append(a.ownKeys(secret), a.listed...)
	for _, rep := range append([]string{a.rep}, a.olds...) {
		if rep != "" {
			ks = append(ks, AuthorKey(secret, rep))
		}
	}
	return ks
}

// MaxErasureAttempts is how many times a pass is tried before the request
// is marked failed. With the backoff below that spans about 16 hours.
const MaxErasureAttempts = 12

// errInvalid marks a request that no retry can complete, errTaken one whose
// replacement ID already stands for another account, and errNewer a pass
// that a newer record of its request overtook.
var (
	errInvalid = errors.New("invalid erasure request")
	errTaken   = errors.New("the replacement ID already stands for another account")
	errNewer   = errors.New("a newer record of the request arrived")
)

// sameRecord keeps a pass from writing over a request that a newer record
// started again; the parameter is request.record.
const sameRecord = ` AND record_hash IS NOT DISTINCT FROM `

// subjectInput are the keys of erasure_requests.input that name the subject.
const subjectInput = `'{author_id,profile_url,account_ref,aliases,handle,refs,names,pictures,shares,found}'::text[]`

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
			input, record_hash, coalesce(replacement_id, '')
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
		var in []byte
		if err := r.Scan(&q.id, &q.subject, &q.source, &q.authorKey, &q.pageID, &q.created, &q.attempts, &q.passes,
			&in, &q.record, &q.replacement); err != nil {
			return q, err
		}
		_ = json.Unmarshal(in, &q.in)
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
	stats, found, err := e.process(ctx, r)
	if err == nil && pass == "second" {
		err = e.announce(ctx, r)
	}
	if errors.Is(err, errNewer) {
		return nil // it is pending again, with what the newer record says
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
				input = CASE WHEN $4 <> '' THEN input - `+subjectInput+` ELSE input END
				WHERE id = $1`+sameRecord+`$5`, r.id, n, err.Error(), refusal, r.record)
			return nil
		}
		metrics.ErasurePasses.WithLabelValues(pass, "retry").Inc()
		slog.Warn("erasure pass will be retried", "request", r.id, "pass", pass, "attempts", n, "err", err)
		_, _ = e.DB.Exec(ctx, `UPDATE erasure_requests SET attempts = $2, error = $3, next_attempt_at = now() + $4 * interval '1 second' WHERE id = $1`+sameRecord+`$5`,
			r.id, n, err.Error(), int64(retryAfter(n)/time.Second), r.record)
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
			WHERE id = $1`+sameRecord+`$4`, r.id, sb, int64(wait/time.Second), r.record); err != nil {
			return err
		}
	} else {
		// Done: the request keeps no trace of whom it erased, only the
		// replacement and the keyed hash; and, for the platform's, the IDs
		// its record did not name, which the answer carries (an answer can
		// be asked for again) until a record names them.
		left := []byte("{}")
		if r.source == "lifecycle" && len(found) > 0 {
			left, _ = json.Marshal(map[string]any{"found": found})
		}
		if _, err := e.DB.Exec(ctx, `UPDATE erasure_requests SET status = 'done', passes = 2, error = NULL, completed_at = now(), outcome_sent_at = NULL,
			stats = coalesce(stats, '{}') || jsonb_build_object('second', $2::jsonb),
			input = (input - `+subjectInput+`) || $3::jsonb WHERE id = $1`+sameRecord+`$4`, r.id, sb, left, r.record); err != nil {
			return err
		}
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
		if r.in.AuthorID != "" {
			a.refs = addRef(a.refs, "id:"+r.in.AuthorID)
		}
	case "page":
		if r.pageID == nil || *r.pageID <= 0 {
			return a, fmt.Errorf("%w: page erasure without page id", errInvalid)
		}
		if len(e.HMACKey) == 0 {
			return a, fmt.Errorf("%w: privacy.author_hmac_key is not set", errInvalid)
		}
		a.key = AccountKey(e.HMACKey, *r.pageID)
		a.refs = addRef(a.refs, "id:"+strconv.FormatInt(*r.pageID, 10))
	default:
		return a, fmt.Errorf("%w: unknown subject type %q", errInvalid, r.subject)
	}
	a.refs = addRef(a.refs, r.in.AccountRef)
	a.own = slices.Clone(a.refs)
	a.refs = addRef(a.refs, r.in.Aliases...)
	a.named = slices.Clone(a.refs)
	a.refs = addRef(a.refs, r.in.Refs...)
	for _, id := range r.in.Found {
		a.refs = addRef(a.refs, "id:"+id)
	}
	a.hash, a.names, a.pictures, a.collected = r.in.Handle, r.in.Names, r.in.Pictures, r.in.Collected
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

// process runs one pass and returns its counts and the IDs it found that
// the request did not name. First the look-up. Then, under the erasure lock:
// the suppression entries (once committed, writers put the replacement in
// place of the account themselves), the deletions, and the rewrites an index
// finds. Then, without the lock: the profile pictures' files, the rewrites
// that need a scan (posts it wrote elsewhere, co-authorships, mentions), and
// the republishing.
func (e *Eraser) process(ctx context.Context, r request) (map[string]int64, []string, error) {
	stats := map[string]int64{}
	a, err := e.subject(r)
	if err != nil {
		return nil, nil, err
	}
	if err := e.dropCollected(ctx, e.DB, &a); err != nil {
		return nil, nil, fmt.Errorf("collected pages: %w", err)
	}
	if err := e.identify(ctx, &a); err != nil {
		return nil, nil, err
	}
	if err := e.look(ctx, r, &a); err != nil {
		return nil, nil, fmt.Errorf("look-up: %w", err)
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
		return nil, nil, err
	}
	stats[keptPages] = int64(len(a.kept))
	keys := a.keys(e.HMACKey)
	n, err := e.deleteMedia(ctx, fmt.Sprintf(profileMedia, "$1", "$2"), a.nums(), keys)
	if err != nil {
		return nil, nil, err
	}
	stats["profile_media_deleted"] = n
	var ch Changed
	if err := e.replaceScanned(ctx, r, &a, &ch, stats); err != nil {
		return nil, nil, err
	}
	if err := e.unlinkShares(ctx, r, &a, &ch, stats); err != nil {
		return nil, nil, err
	}
	if err := e.underReplacement(ctx, &a, keys, &ch); err != nil {
		return nil, nil, err
	}
	if len(ch.PostIDs)+len(ch.CommentIDs) > 0 {
		if _, err := e.DB.Exec(ctx, `UPDATE erasure_requests SET held = true WHERE id = $1`, r.id); err != nil {
			return nil, nil, err
		}
	}
	for k, v := range stats {
		op := "replaced"
		switch {
		case k == keptPages:
			op = "kept"
		case strings.HasSuffix(k, "_deleted"):
			op = "deleted"
		}
		metrics.ErasureRows.WithLabelValues(op).Add(float64(v))
	}
	if e.Republisher == nil {
		return stats, a.found(), nil
	}
	sent, err := e.Republisher.Republish(ctx, &ch, time.Now())
	if err != nil {
		return nil, nil, fmt.Errorf("republish: %w", err)
	}
	stats["republished"] = int64(sent)
	metrics.ErasureRows.WithLabelValues("republished").Add(float64(sent))
	if len(a.refs) > 0 {
		if err := e.Republisher.Tombstone(ctx, a.nums(), a.refs); err != nil {
			return nil, nil, fmt.Errorf("tombstone: %w", err)
		}
	}
	return stats, a.found(), nil
}

// keptPages counts, in a pass's counts, the pages fbs collects that the
// request or the look-up took for the person, and that were left alone.
const keptPages = "collected_pages_kept"

// profileMedia finds an account's profile pictures and banners, by its
// numbers and its keys.
const profileMedia = `kind IN ('profile_pic', 'cover') AND (page_id = ANY(%[1]s) OR owner_id = ANY(%[1]s) OR author_key = ANY(%[2]s))`

// identify finds the ID of an account known by a hash or a handle only: as a
// commenter, a checked account or a page. (By its address name as a
// commenter or a post's author: look.)
func (e *Eraser) identify(ctx context.Context, a *account) error {
	if len(a.ids()) > 0 {
		return nil
	}
	var stored *string
	if err := e.DB.QueryRow(ctx, `SELECT author_id FROM comment_authors WHERE author_key = $1`, a.key).
		Scan(&stored); err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if stored != nil && *stored != "" {
		a.refs = addRef(a.refs, "id:"+*stored)
	}
	if len(a.refs) == 0 || len(a.ids()) > 0 {
		return nil
	}
	// The name may have been another's when the account was checked: a page
	// fbs collects that has another one now is not the subject.
	rows, err := e.DB.Query(ctx, `SELECT 'id:' || id FROM (SELECT 1 AS n, account_id AS id FROM checked_accounts WHERE account_ref = ANY($1) AND account_id > 0
		UNION ALL SELECT 2, page_id FROM pages WHERE 'v:' || lower(vanity) = ANY($1) AND page_id > 0) x ORDER BY n, id`, a.refs)
	if err != nil {
		return err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	others, err := collectedPages(ctx, e.DB, ids, a.own)
	if err != nil {
		return err
	}
	for _, id := range ids {
		if _, other := others[id]; !other {
			a.refs = addRef(a.refs, id)
			break
		}
	}
	return nil
}

// froms are what rewrites replace: the numbers and the IDs the account's
// content may still carry, its own and those of an earlier replacement.
func (a *account) froms() (nums []int64, ids []string) {
	nums, ids = a.nums(), a.ids()
	for _, old := range a.olds {
		nums, ids = append(nums, SyntheticID(old)), append(ids, old)
	}
	return nums, ids
}

// resolve completes the account from the database, in the pass's
// transaction: every reference the mentions and discovery flows knew it by,
// and its replacement. What it found is kept with the request, so the second
// pass finds it after the first deleted the rows.
func (e *Eraser) resolve(ctx context.Context, tx pgx.Tx, r request, a *account) error {
	if err := e.known(ctx, tx, a); err != nil {
		return err
	}
	hexKeys := make([]string, 0, len(a.refs)+len(a.names)+1)
	for _, k := range a.ownKeys(e.HMACKey) {
		hexKeys = append(hexKeys, hex.EncodeToString(k))
	}
	hexKeys = append(append(hexKeys, a.names...), a.hash)
	rows, err := tx.Query(ctx, `SELECT replacement_id FROM suppression WHERE subject_type IN ('author', 'handle')
		AND subject_key = ANY($1) AND replacement_id IS NOT NULL GROUP BY 1 ORDER BY bool_or(subject_key = $2) DESC, min(created_at), 1`, hexKeys, hexKeys[0])
	if err != nil {
		return err
	}
	existing, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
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
	case len(existing) == 0 && a.rep == "":
		a.rep = NewReplacement()
	case len(existing) > 0 && (a.rep == "" || r.source != "lifecycle"):
		a.rep = existing[0] // fbs's own requests keep the replacement the account has
	}
	// The platform's replacement takes over from fbs's own, and the one of
	// its latest request from an earlier one's.
	a.olds = slices.DeleteFunc(existing, func(rep string) bool { return rep == a.rep })
	a.syn = SyntheticID(a.rep)
	rows, err = tx.Query(ctx, `SELECT decode(subject_key, 'hex') FROM suppression WHERE subject_type = 'author'
		AND replacement_id = ANY($1) AND subject_key ~ '^([0-9a-f]{2})+$'`, append(slices.Clone(a.olds), a.rep))
	if err != nil {
		return err
	}
	if a.listed, err = pgx.CollectRows(rows, pgx.RowTo[[]byte]); err != nil {
		return err
	}
	b, _ := json.Marshal(struct {
		Refs      []string  `json:"refs"`
		Names     []string  `json:"names"`
		Pictures  []picture `json:"pictures"`
		Collected bool      `json:"collected,omitempty"`
	}{a.refs, a.names, a.pictures, a.collected})
	tag, err := tx.Exec(ctx, `UPDATE erasure_requests SET replacement_id = $2, input = input || jsonb_strip_nulls($3::jsonb) WHERE id = $1`+sameRecord+`$4`,
		r.id, a.rep, b, r.record)
	if err == nil && tag.RowsAffected() == 0 {
		return errNewer
	}
	return err
}

// suppress records the account's keyed hashes, mapped to its replacement:
// from the commit on, writers and crawlers store and send its content
// under the replacement and never its profile again. That goes for its IDs
// and handles, for the hash of its address names, for its pictures (with
// the display name), and for its replacement's own key, which comments known
// by name or picture carry.
func (e *Eraser) suppress(ctx context.Context, tx pgx.Tx, a *account) error {
	var types, keys []string
	add := func(typ string, key ...string) {
		for _, k := range key {
			if k != "" {
				types, keys = append(types, typ), append(keys, k)
			}
		}
	}
	for _, k := range a.keys(e.HMACKey) {
		add("author", hex.EncodeToString(k))
	}
	add("handle", a.hash)
	add("handle", a.names...)
	for _, p := range a.pictures {
		add("picture", hex.EncodeToString(pictureKey(e.HMACKey, p)))
	}
	if len(a.olds) > 0 {
		if _, err := tx.Exec(ctx, `UPDATE suppression SET replacement_id = $2, synthetic_id = $3 WHERE replacement_id = ANY($1)`,
			a.olds, a.rep, a.syn); err != nil {
			return err
		}
	}
	// A picture is the weaker sign: one that finds another erased account
	// already goes on finding that one.
	_, err := tx.Exec(ctx, `INSERT INTO suppression (subject_type, subject_key, replacement_id, synthetic_id)
		SELECT DISTINCT t, k, $3::text, $4::bigint FROM unnest($1::text[], $2::text[]) x(t, k)
		ON CONFLICT (subject_type, subject_key) DO UPDATE SET replacement_id = EXCLUDED.replacement_id, synthetic_id = EXCLUDED.synthetic_id
		WHERE suppression.replacement_id IS DISTINCT FROM EXCLUDED.replacement_id AND suppression.subject_type <> 'picture'`,
		types, keys, a.rep, a.syn)
	return err
}

// deletePersonal deletes what describes the account: its profile and its
// history, its commenter profile, its rows in the mentions and discovery
// flows (candidates, links, notes), its schedule and crawl state. An
// erased account is never crawled again.
func (e *Eraser) deletePersonal(ctx context.Context, tx pgx.Tx, a *account, stats map[string]int64) error {
	keys, nums, ids := a.keys(e.HMACKey), a.nums(), a.ids()
	for _, q := range []struct {
		name, sql string
		args      []any
	}{
		{"profile_deleted", `DELETE FROM pages WHERE page_id = ANY($1) OR 'v:' || lower(vanity) = ANY($2)`, []any{nums, a.refs}},
		{"profile_history_deleted", `DELETE FROM page_snapshots WHERE page_id = ANY($1)`, []any{nums}},
		{"commenter_profile_deleted", `DELETE FROM comment_authors WHERE author_key = ANY($1)`, []any{keys}},
		{"mention_accounts_deleted", `DELETE FROM checked_accounts WHERE account_id = ANY($1) OR account_ref = ANY($2)`, []any{nums, a.refs}},
		{"mention_pages_deleted", `DELETE FROM mention_pages WHERE account_ref = ANY($1)`, []any{a.refs}},
		{"mention_events_deleted", `DELETE FROM mention_events WHERE account_id = ANY($1) OR account_ref = ANY($2)`, []any{nums, a.refs}},
		{"discovery_mentions_deleted", `DELETE FROM discovery_mentions WHERE owner_id = ANY($1) OR owner_ref = ANY($2) OR page_ref = ANY($2)
			OR post_fb_id = ANY($3)`, []any{nums, a.refs, ids}},
		// Its registrations go with it.
		{"schedule_deleted", `DELETE FROM page_schedule WHERE page_id = ANY($1) OR page_ref = ANY($2)`, []any{nums, a.refs}},
		{"post_refresh_deleted", `DELETE FROM post_refresh WHERE page_id = ANY($1) OR post_id = ANY($1)`, []any{nums}},
		{"crawl_cursors_deleted", `DELETE FROM crawl_cursors WHERE scope_type = 'page_timeline' AND scope_id = ANY($1)`, []any{nums}},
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
	nums := a.nums()
	from, _ := a.froms()
	var steps []step
	if len(nums) > 0 {
		steps = append(steps,
			step{"account_posts_deleted", `DELETE FROM posts WHERE post_id = ANY($1)
				AND (page_id = ANY($1) OR post_created_at IN (SELECT post_created_at FROM post_index WHERE post_id = ANY($1)))`, []any{nums}},
			step{"account_post_index_deleted", `DELETE FROM post_index WHERE post_id = ANY($1)`, []any{nums}},
			step{"account_post_metrics_deleted", `DELETE FROM post_metrics WHERE post_id = ANY($1)`, []any{nums}},
			step{"account_post_media", `UPDATE media SET post_id = NULL,
				owner_id = CASE WHEN owner_type = 'post' THEN NULL ELSE owner_id END WHERE post_id = ANY($1)`, []any{nums}})
	}
	if len(from) > 0 {
		steps = append(steps,
			// Moved by the first pass and written again since: the moved one
			// stays. So does one of two under different numbers.
			step{"account_post_comments_deleted", `DELETE FROM comments c USING comments m WHERE c.post_id = ANY($1)
				AND (m.post_id = $2 OR m.post_id = ANY($1) AND m.post_id < c.post_id)
				AND m.post_created_at = c.post_created_at AND m.comment_id = c.comment_id`, []any{from, a.syn}},
			step{"account_post_comments", `UPDATE comments SET post_id = $2, url = NULL, graph_id = NULL, feedback_id = NULL, extra = NULL
				WHERE post_id = ANY($1)`, []any{from, a.syn}},
			step{"mention_events", `UPDATE mention_events SET post_id = $2 WHERE post_id = ANY($1)`, []any{from, a.syn}},
			step{"mention_first_posts", `UPDATE checked_accounts SET first_post_id = $2 WHERE first_post_id = ANY($1)`, []any{from, a.syn}})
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
	if from, ids := a.froms(); len(from) > 0 {
		rows, err := tx.Query(ctx, `SELECT post_id FROM post_index WHERE page_id = ANY($1)`, from)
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
				author_id = CASE WHEN author_id = ANY($3) THEN $4 ELSE author_id END,
				author_name = CASE WHEN author_id IS NULL OR author_id = ANY($3) THEN NULL ELSE author_name END,
				author_url = CASE WHEN author_id IS NULL OR author_id = ANY($3) THEN NULL ELSE author_url END
				WHERE page_id = ANY($1)`, []any{from, a.syn, ids, a.rep}},
			{"post_index", `UPDATE post_index SET page_id = $2 WHERE page_id = ANY($1)`, []any{from, a.syn}},
			{"post_metrics", `UPDATE post_metrics SET page_id = $2 WHERE post_id = ANY($3) AND page_id = ANY($1)`, []any{from, a.syn, posts}},
			{"media", `UPDATE media SET page_id = $2 WHERE page_id = ANY($1) AND kind NOT IN ('profile_pic', 'cover')`, []any{from, a.syn}},
			{"mention_events", `UPDATE mention_events SET page_id = $2 WHERE page_id = ANY($1)`, []any{from, a.syn}},
			{"mention_pages", `UPDATE mention_pages SET page_id = $2 WHERE page_id = ANY($1)`, []any{from, a.syn}},
			{"mention_first_pages", `UPDATE checked_accounts SET first_page_id = $2 WHERE first_page_id = ANY($1)`, []any{from, a.syn}},
			{"jobs", `UPDATE jobs SET page_id = $2, page_ref = $3 WHERE page_id = ANY($1) OR page_ref = ANY($4)`, []any{from, a.syn, a.rep, a.refs}},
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
	if nums := a.nums(); len(nums) > 0 {
		var n int64
		if err := e.DB.QueryRow(ctx, `WITH d AS (DELETE FROM posts WHERE post_id = ANY($1) RETURNING 1),
				h AS (UPDATE erasure_requests SET held = true WHERE id = $2 AND EXISTS (SELECT FROM d))
			SELECT count(*) FROM d`, nums, r.id).Scan(&n); err != nil {
			return fmt.Errorf("posts under the account's number: %w", err)
		}
		stats["account_posts_deleted"] += n
	}
	nums, ids := a.froms()
	if len(ids) == 0 {
		return nil
	}
	const ranges = `CASE WHEN ` + mentionsAny + ` THEN (SELECT jsonb_agg(CASE WHEN x.r->>'entity_id' = ANY($1)
		THEN jsonb_set(x.r - 'url' - 'name', '{entity_id}', to_jsonb($2::text)) ELSE x.r END ORDER BY x.i)
		FROM jsonb_array_elements(text_ranges) WITH ORDINALITY AS x(r, i)) ELSE text_ranges END`
	before := len(ch.PostIDs)
	if err := ch.posts(e.DB.Query(ctx, `UPDATE posts SET
		author_id = CASE WHEN author_id = ANY($1) THEN $2 ELSE author_id END,
		author_name = CASE WHEN author_id = ANY($1) THEN NULL ELSE author_name END,
		author_url = CASE WHEN author_id = ANY($1) THEN NULL ELSE author_url END,
		coauthors = CASE WHEN `+coauthoredAny+` THEN
			(SELECT jsonb_agg(CASE WHEN x.c->>'id' = ANY($1) THEN jsonb_strip_nulls(jsonb_build_object('id', $2::text, 'type', x.c->'type'))
				ELSE x.c END ORDER BY x.i) FROM jsonb_array_elements(coauthors) WITH ORDINALITY AS x(c, i))
			ELSE coauthors END,
		text_ranges = `+ranges+`
		WHERE author_id = ANY($1) OR `+coauthoredAny+` OR `+mentionsAny+`
		RETURNING post_created_at, post_id`, ids, a.rep)); err != nil {
		return fmt.Errorf("posts naming the account: %w", err)
	}
	stats["posts_naming"] += int64(len(ch.PostIDs) - before)
	before = len(ch.CommentIDs)
	if err := ch.comments(e.DB.Query(ctx, `UPDATE comments SET
		page_id = CASE WHEN page_id = ANY($3) THEN $4 ELSE page_id END,
		url = CASE WHEN page_id = ANY($3) AND url IS NOT NULL THEN 'https://www.facebook.com/' || post_id || '?comment_id=' || comment_id ELSE url END,
		text_ranges = `+ranges+`
		WHERE page_id = ANY($3) OR `+mentionsAny+`
		RETURNING post_created_at, post_id, comment_id`, ids, a.rep, nums, a.syn)); err != nil {
		return fmt.Errorf("comments naming the account: %w", err)
	}
	stats["comments_naming"] += int64(len(ch.CommentIDs) - before)
	return nil
}

// mentionsAny and coauthoredAny: the item mentions, or names as a co-author,
// one of the IDs in $1.
const (
	mentionsAny = `EXISTS (SELECT FROM jsonb_array_elements(CASE jsonb_typeof(text_ranges) WHEN 'array' THEN text_ranges END) x
		WHERE x->>'entity_id' = ANY($1::text[]))`
	coauthoredAny = `EXISTS (SELECT FROM jsonb_array_elements(CASE jsonb_typeof(coauthors) WHEN 'array' THEN coauthors END) x
		WHERE x->>'id' = ANY($1::text[]))`
)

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
	refs := map[string]bool{}
	like := []string{"%pfbid%"} // codes, however many, by one pattern
	for _, ref := range a.refs {
		refs[ref] = true
		if _, name, _ := strings.Cut(ref, ":"); name != "" && fbref.Code(name) == "" {
			like = append(like, "%"+strings.ToLower(name)+"%")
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
		if own || slices.ContainsFunc(append(fbref.InLink(link), fbref.CodesIn(link)...), func(ref string) bool { return refs[ref] }) {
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
