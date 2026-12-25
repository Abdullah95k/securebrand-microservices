// Package gdpr implements data-subject protections: pseudonymous author
// keys, the suppression set crawlers consult before publishing, and the
// erasure workflow.
package gdpr

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	contracts "github.com/abdullah95k/securebrand-contracts"
	"github.com/jackc/pgx/v5/pgxpool"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/fbref"
)

// AuthorKey is the stable pseudonymous key of a Facebook author id.
func AuthorKey(secret []byte, authorID string) []byte {
	if authorID == "" {
		return nil
	}
	m := hmac.New(sha256.New, secret)
	m.Write([]byte(authorID))
	return m.Sum(nil)
}

// HandleKey is the suppression key of an address name (facebook.com/<name>):
// the hash the platform sends with a request (D-127), so capitals and dots
// don't count. nil without a name.
func HandleKey(name string) []byte {
	k, _ := hex.DecodeString(contracts.FacebookHandleSHA256(name))
	if len(k) == 0 {
		return nil
	}
	return k
}

// PictureKey is the suppression key of a person's own profile picture with
// the display name next to it: a keyed hash of its file name and that name,
// so neither is kept. nil without one of them, and for the picture Facebook
// shows for people without their own.
func PictureKey(secret []byte, link, name string) []byte {
	return pictureKey(secret, picture{fbref.Picture(link), displayName(name)})
}

// picture is a profile picture's file name and the display name next to it.
type picture struct{ File, Name string }

func pictureKey(secret []byte, p picture) []byte {
	if p.File == "" || p.Name == "" {
		return nil
	}
	return AuthorKey(secret, "picture|"+p.File+"|"+p.Name)
}

// displayName is a display name for comparing: spaces don't count.
func displayName(s string) string { return strings.Join(strings.Fields(s), " ") }

// Suppression is the in-memory set of erased accounts and pages.
//
// An erased account (D-098; subject type "author", keyed by its AuthorKey)
// maps to its replacement ID, "fb:account:erased:<random>": its content is
// kept, with that ID in place of the account's, and nothing describing it
// (name, handle, picture, profile) is stored or sent. A person comes back
// under another ID (D-127), so their address name (subject type "handle",
// HandleKey) and their picture with their display name ("picture",
// PictureKey) map to it too. A page erased before
// D-098 (subject type "page", by id) had its content deleted, and nothing
// of it is stored again.
type Suppression struct {
	pool    *pgxpool.Pool
	mu      sync.RWMutex
	authors map[string]string // hex AuthorKey, HandleKey or PictureKey -> replacement ID
	pages   map[int64]bool
	// synthetic maps the stand-in number of an erased account (SyntheticID)
	// to its replacement ID.
	synthetic map[int64]string
}

func NewSuppression(pool *pgxpool.Pool) *Suppression {
	return &Suppression{pool: pool, authors: map[string]string{}, pages: map[int64]bool{}, synthetic: map[int64]string{}}
}

// AuthorSuppressed reports whether the account with this AuthorKey (or
// HandleKey, or PictureKey) is erased.
func (s *Suppression) AuthorSuppressed(key []byte) bool {
	if s == nil || len(key) == 0 {
		return false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.authors[hex.EncodeToString(key)]
	return ok
}

// Replacement is the replacement ID of the erased account with this
// AuthorKey, or "" if it isn't erased.
func (s *Suppression) Replacement(key []byte) string {
	if s == nil || len(key) == 0 {
		return ""
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.authors[hex.EncodeToString(key)]
}

// Synthetic is the replacement ID of the erased account a stand-in number
// (SyntheticID) stands for, or "".
func (s *Suppression) Synthetic(id int64) string {
	if s == nil || id >= 0 {
		return ""
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.synthetic[id]
}

// Empty reports whether nothing is erased.
func (s *Suppression) Empty() bool {
	if s == nil {
		return true
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.authors) == 0 && len(s.pages) == 0
}

// PageSuppressed reports whether the page was erased before D-098 (its
// content deleted).
func (s *Suppression) PageSuppressed(id int64) bool {
	if s == nil || id == 0 {
		return false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.pages[id]
}

// add records one suppression row.
func (s *Suppression) add(typ, key, replacement string, synthetic *int64) {
	switch typ {
	case "author", "handle", "picture":
		s.authors[key] = replacement
		if synthetic != nil && replacement != "" {
			s.synthetic[*synthetic] = replacement
		}
	case "page":
		if id, err := strconv.ParseInt(key, 10, 64); err == nil {
			s.pages[id] = true
		}
	}
}

const suppressionCols = `subject_type, subject_key, coalesce(replacement_id, ''), synthetic_id`

// handleSQL is HandleKey in hex, in SQL, of the name in expr.
func handleSQL(expr string) string {
	return `encode(sha256(convert_to('fb|handle|' || replace(lower(` + expr + `), '.', ''), 'UTF8')), 'hex')`
}

// collectedNames selects the HandleKeys, in hex, of the pages fbs collects:
// a person's address name is never compared with such a page (contracts
// v1.18.0), so while one has it, it finds nobody.
var collectedNames = `SELECT ` + handleSQL("vanity") + ` FROM pages WHERE scope = '' AND vanity <> ''
	UNION ALL SELECT ` + handleSQL("substr(page_ref, 3)") + ` FROM page_schedule WHERE page_ref LIKE 'v:%'`

// inUse leaves out the address names a collected page has.
var inUse = `(subject_type <> 'handle' OR subject_key NOT IN (` + collectedNames + `))`

// Load refreshes the set from Postgres.
func (s *Suppression) Load(ctx context.Context) error {
	if s.pool == nil {
		return nil
	}
	rows, err := s.pool.Query(ctx, "SELECT "+suppressionCols+" FROM suppression WHERE "+inUse)
	if err != nil {
		return err
	}
	defer rows.Close()
	fresh := NewSuppression(nil)
	for rows.Next() {
		var typ, k, rep string
		var syn *int64
		if err := rows.Scan(&typ, &k, &rep, &syn); err != nil {
			return err
		}
		fresh.add(typ, k, rep, syn)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	s.authors, s.pages, s.synthetic = fresh.authors, fresh.pages, fresh.synthetic
	s.mu.Unlock()
	return nil
}

// Add marks an account erased locally, under its replacement ID (tests,
// and right after an erasure), or a page erased before D-098.
func (s *Suppression) Add(authorKey []byte, pageID int64) {
	s.AddReplacement(authorKey, "", pageID)
}

// AddReplacement is Add with the account's replacement ID.
func (s *Suppression) AddReplacement(authorKey []byte, replacement string, pageID int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(authorKey) > 0 {
		syn := SyntheticID(replacement)
		s.add("author", hex.EncodeToString(authorKey), replacement, &syn)
	}
	if pageID != 0 {
		s.pages[pageID] = true
	}
}

// SyntheticID is the stand-in number of an erased account where a number
// is needed in place of its id (a post's page_id): negative, so it never
// is a Facebook id, and derived from the replacement ID. The migration
// that added suppression.synthetic_id computes the same in SQL.
func SyntheticID(replacement string) int64 {
	if replacement == "" {
		return 0
	}
	sum := sha256.Sum256([]byte(replacement))
	v := int64(binary.BigEndian.Uint64(sum[:8]) >> 1)
	return -max(v, 1)
}

// Run refreshes every interval until ctx is done.
func (s *Suppression) Run(ctx context.Context, every time.Duration) error {
	if err := s.Load(ctx); err != nil {
		slog.Warn("gdpr: suppression load failed", "err", err)
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
			if err := s.Load(ctx); err != nil && ctx.Err() == nil {
				slog.Warn("gdpr: suppression load failed", "err", err)
			}
		}
	}
}

// Redact strips a comment of a page erased before D-098 down to its ids and
// the author key.
func Redact(c *fbv1.Comment) {
	c.Author = &fbv1.Author{AuthorKey: c.GetAuthor().GetAuthorKey()}
	c.Text, c.TextRanges, c.Attachments, c.Url, c.ExtraJson = "", nil, nil, "", ""
	c.Redacted = true
}

// nonPersonEntities are the text-range entity types that never name a
// person. Any other type (User, and types Facebook may add) is treated as
// a person.
var nonPersonEntities = map[string]bool{"Hashtag": true, "Page": true, "ExternalUrl": true, "Group": true, "Event": true}

// PersonEntity reports whether a text-range entity type may name a person.
func PersonEntity(entityType string) bool { return !nonPersonEntities[entityType] }

// ScrubMentions clears the id, profile URL and name of person mentions in
// text ranges (replies tag the person they answer): what links a mention
// to a Facebook profile. The text is content and stays as written, so the
// name as typed is still in it; the offsets stay too.
func ScrubMentions(rs []*fbv1.TextRange) {
	for _, r := range rs {
		if PersonEntity(r.EntityType) {
			r.EntityId, r.Url, r.Name = "", "", ""
		}
	}
}

// accountEntity reports whether an entity type may name an account, a
// person's or a page's: both can be erased (D-098).
func accountEntity(entityType string) bool { return entityType == "Page" || PersonEntity(entityType) }

// MentionedKeys returns the author keys (AuthorKey with key) of the accounts
// rs mention, in order, nil for a range that names none.
func MentionedKeys(key []byte, rs []*fbv1.TextRange) [][]byte {
	out := make([][]byte, len(rs))
	for i, r := range rs {
		if r.EntityId != "" && accountEntity(r.EntityType) {
			out[i] = AuthorKey(key, r.EntityId)
		}
	}
	return out
}

// ActorKeys returns the author keys of the actors in as, nil for one without
// an id.
func ActorKeys(key []byte, as []*fbv1.Actor) [][]byte {
	out := make([][]byte, len(as))
	for i, a := range as {
		if a.Id != "" && accountEntity(a.Type) {
			out[i] = AuthorKey(key, a.Id)
		}
	}
	return out
}

// ScrubMentionsJSON is ScrubMentions for text ranges stored as JSON (proto
// field names). Anything it cannot read comes back as nil.
func ScrubMentionsJSON(raw []byte) []byte {
	if len(raw) == 0 {
		return raw
	}
	var rs []map[string]any
	if err := json.Unmarshal(raw, &rs); err != nil {
		return nil
	}
	for _, r := range rs {
		t, _ := r["entity_type"].(string)
		if PersonEntity(t) {
			delete(r, "entity_id")
			delete(r, "url")
			delete(r, "name")
		}
	}
	out, err := json.Marshal(rs)
	if err != nil {
		return nil
	}
	return out
}

// RefKey is the suppression key of an account reference: the author key
// of its id ("id:<n>"), or of the reference itself ("v:<name>"), which an
// author erasure records for the vanity names it knows of the person, so
// a link to them is never checked again.
func RefKey(secret []byte, ref string) []byte {
	if id, ok := strings.CutPrefix(ref, "id:"); ok {
		return AuthorKey(secret, id)
	}
	return AuthorKey(secret, ref)
}
