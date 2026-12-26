package gdpr

import (
	"context"
	"encoding/hex"
	"log/slog"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/abdullah95k/securebrand-microservices/internal/fb/fbref"
)

// maxFound is how many IDs an answer may carry (contracts v1.18.0). A person
// with more is finished by the platform's next record, which names these.
const maxFound = 5000

// sharedBy is how many display names make a picture nobody's own: people
// without a picture all show Facebook's, whatever its file is called.
const sharedBy = 3

// Facebook gives a commenter a new ID (a code, "pfbid...") almost every day.
// look finds the further IDs of a request's subject (D-127), as contracts
// v1.18.0 has it: authors of comments and posts with
//
//   - the same address name, compared by its hash (HandleKey): the one the
//     record gives, and those in the links stored with the subject's IDs;
//   - the same picture file and the same display name. Never the picture
//     Facebook shows for people without one (fbref.Picture, sharedBy).
//
// What it finds may lead to more, so it goes on until nothing is new. A page
// fbs collects is never taken for a person: neither its ID, nor the name
// while the page has it (dropCollected). The API's requests for a page have
// no person to look for.
//
// It reads whole tables, so it runs before the erasure lock is taken.
// Comments stored between the two are found by the second pass.
func (e *Eraser) look(ctx context.Context, r request, a *account) error {
	if r.subject == "page" {
		return nil
	}
	if !a.collected {
		if err := e.DB.QueryRow(ctx, `SELECT EXISTS (SELECT FROM pages WHERE scope = '' AND (page_id = ANY($1) OR 'v:' || lower(vanity) = ANY($2)))
			OR EXISTS (SELECT FROM page_schedule WHERE page_id = ANY($1) OR page_ref = ANY($2))`, a.nums(), a.refs).Scan(&a.collected); err != nil {
			return err
		}
	}
	for range 20 {
		refs, names, pictures := len(a.refs), len(a.names), len(a.pictures)
		if err := e.known(ctx, e.DB, a); err != nil {
			return err
		}
		if err := e.learn(ctx, a); err != nil {
			return err
		}
		full, err := e.find(ctx, a)
		if err != nil {
			return err
		}
		if full {
			slog.Warn("an erasure found more IDs of one person than an answer may carry; the platform's next record finishes it", "request", r.id)
			break
		}
		if len(a.refs) == refs && len(a.names) == names && len(a.pictures) == pictures {
			break
		}
	}
	return nil
}

// known adds the references the mentions and discovery flows know the
// account by: its handles, and the ID of a checked account by one of them.
// The name of a page fbs collects names nobody else.
func (e *Eraser) known(ctx context.Context, q Querier, a *account) error {
	names, err := e.usable(ctx, q, a)
	if err != nil {
		return err
	}
	rows, err := q.Query(ctx, `SELECT 'v:' || lower(vanity) FROM pages WHERE page_id = ANY($1) AND vanity <> ''
		UNION SELECT account_ref FROM checked_accounts WHERE account_id = ANY($1) OR account_ref = ANY($2)
			OR account_ref LIKE 'v:%' AND `+handleSQL("substr(account_ref, 3)")+` = ANY($3)
		UNION SELECT page_ref FROM page_schedule WHERE page_id = ANY($1)
		UNION SELECT owner_ref FROM discovery_mentions WHERE owner_id = ANY($1) AND owner_ref IS NOT NULL
		UNION SELECT 'id:' || account_id FROM checked_accounts WHERE account_id > 0
			AND account_ref LIKE 'v:%' AND `+handleSQL("substr(account_ref, 3)")+` = ANY($3)
		UNION SELECT 'id:' || page_id FROM pages WHERE scope <> '' AND vanity <> '' AND `+handleSQL("vanity")+` = ANY($3)`,
		a.nums(), a.refs, names)
	if err != nil {
		return err
	}
	refs, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	a.refs = addRef(a.refs, refs...)
	return e.dropCollected(ctx, q, a)
}

// dropCollected takes the pages fbs collects out of the account's
// references, but for the subject itself: whatever the record's further IDs
// say, and whoever had the person's address name before, such a page is
// erased only by a record of its own. What goes by a reference is the page's
// row, its schedule and its posts.
func (e *Eraser) dropCollected(ctx context.Context, q Querier, a *account) error {
	pages, err := collectedPages(ctx, q, a.refs, a.own)
	if err != nil || len(pages) == 0 {
		return err
	}
	a.refs = slices.DeleteFunc(a.refs, func(ref string) bool {
		page, ok := pages[ref]
		if ok {
			a.kept = addRef(a.kept, page)
		}
		return ok
	})
	return nil
}

// collectedPages are those of refs that name a page fbs collects, by its ID,
// its name now, or the reference it is scheduled by, each with the page. A
// page that own names in one of these ways is left out.
func collectedPages(ctx context.Context, q Querier, refs, own []string) (map[string]string, error) {
	if len(refs) == 0 {
		return nil, nil
	}
	rows, err := q.Query(ctx, `WITH held AS (
			SELECT 'id:' || page_id AS id, 'v:' || lower(vanity) AS name FROM pages WHERE scope = ''
			UNION SELECT 'id:' || page_id, page_ref FROM page_schedule
		), own AS (SELECT id, name FROM held WHERE id = ANY($2) OR name = ANY($2))
		SELECT r.ref, coalesce(h.id, h.name) FROM unnest($1::text[]) r(ref) JOIN held h ON r.ref IN (h.id, h.name)
		WHERE NOT coalesce(h.name = ANY($2), false)
			AND NOT EXISTS (SELECT FROM own WHERE own.id = h.id OR h.id IS NULL AND own.name = h.name)`, refs, append([]string{}, own...))
	if err != nil {
		return nil, err
	}
	pages := map[string]string{}
	var ref, page string
	_, err = pgx.ForEachRow(rows, []any{&ref, &page}, func() error {
		if !strings.HasPrefix(pages[ref], "id:") { // by its ID where one of its rows has it: a page counts once
			pages[ref] = page
		}
		return nil
	})
	return pages, err
}

// usable are the hashes of the account's address names to compare authors
// with: not one that another page fbs collects has now.
func (e *Eraser) usable(ctx context.Context, q Querier, a *account) ([]string, error) {
	names := slices.Clone(a.names)
	if a.hash != "" && !slices.Contains(names, a.hash) {
		names = append(names, a.hash)
	}
	if len(names) == 0 {
		return []string{}, nil
	}
	rows, err := q.Query(ctx, `SELECT `+handleSQL("vanity")+` FROM pages WHERE scope = '' AND vanity <> '' AND NOT page_id = ANY($1)
		UNION SELECT `+handleSQL("substr(page_ref, 3)")+` FROM page_schedule WHERE page_ref LIKE 'v:%'
			AND NOT coalesce(page_id = ANY($1), false) AND NOT page_ref = ANY($2)`, a.nums(), a.refs)
	if err != nil {
		return nil, err
	}
	held, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(names, func(n string) bool { return slices.Contains(held, n) }), nil
}

// linkName is the hash of the address name in a profile link, in SQL, and
// pictureFile the file name of a picture's link. They only narrow: Go
// (fbref) decides.
func linkName(expr string) string {
	return handleSQL(`substring(` + expr + ` from '(?i)^https?://[^/?#]*facebook\.com/+([^/?#]+)')`)
}

func pictureFile(expr string) string { return `substring(` + expr + ` from '([^/?#]+)(?:[?#]|$)')` }

// learn takes the address names and the own pictures stored with the
// account's IDs.
func (e *Eraser) learn(ctx context.Context, a *account) error {
	rows, err := e.DB.Query(ctx, `SELECT coalesce(name, ''), coalesce(profile_url, ''), coalesce(avatar_url, '') FROM comment_authors
			WHERE author_id = ANY($1) OR author_key = ANY($2)
		UNION SELECT '', author_url, '' FROM posts WHERE author_id = ANY($1) AND author_url IS NOT NULL
		UNION SELECT '', x->>'url', '' FROM posts, jsonb_array_elements(CASE jsonb_typeof(coauthors) WHEN 'array' THEN coauthors END) x
			WHERE x->>'id' = ANY($1) AND x->>'url' IS NOT NULL`, a.ids(), a.ownKeys(e.HMACKey))
	if err != nil {
		return err
	}
	handles := map[string]string{} // by hash
	pictures := slices.Clone(a.pictures)
	var name, link, avatar string
	if _, err := pgx.ForEachRow(rows, []any{&name, &link, &avatar}, func() error {
		if h := fbref.AddressName(link); h != "" {
			handles[hex.EncodeToString(HandleKey(h))] = h
		}
		if p := (picture{fbref.Picture(avatar), displayName(name)}); p.File != "" && p.Name != "" && !slices.Contains(pictures, p) {
			pictures = append(pictures, p)
		}
		return nil
	}); err != nil {
		return err
	}
	for _, ref := range a.refs {
		if h, ok := strings.CutPrefix(ref, "v:"); ok {
			handles[hex.EncodeToString(HandleKey(h))] = h
		}
	}
	if err := e.addNames(ctx, a, handles); err != nil {
		return err
	}
	return e.ownPictures(ctx, a, pictures)
}

// addNames adds the address names to the account, unless a page fbs
// collects has them (the subject itself, too: its name is a page's).
func (e *Eraser) addNames(ctx context.Context, a *account, handles map[string]string) error {
	if a.collected || len(handles) == 0 {
		return nil
	}
	rows, err := e.DB.Query(ctx, collectedNames)
	if err != nil {
		return err
	}
	held, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, h := range held {
		delete(handles, h)
	}
	for hash, name := range handles {
		if !slices.Contains(a.names, hash) {
			a.names = append(a.names, hash)
		}
		a.refs = addRef(a.refs, fbref.Vanity(name))
	}
	return nil
}

// ownPictures keeps the pictures that are the person's own: one that
// commenters of several names have is the picture shown for people without
// one, or nobody's in particular; and one of a page fbs collects is the
// page's.
func (e *Eraser) ownPictures(ctx context.Context, a *account, pictures []picture) error {
	if len(pictures) == 0 {
		return nil
	}
	files := make([]string, len(pictures))
	for i, p := range pictures {
		files[i] = p.File
	}
	rows, err := e.DB.Query(ctx, `SELECT file FROM (SELECT `+pictureFile("avatar_url")+` AS file, regexp_replace(btrim(name), '\s+', ' ', 'g') AS name FROM comment_authors) x
			WHERE file = ANY($1) GROUP BY file HAVING count(DISTINCT name) >= $2
		UNION SELECT `+pictureFile("p.profile_pic_url")+` FROM pages p WHERE p.scope = '' AND `+pictureFile("p.profile_pic_url")+` = ANY($1)
		UNION SELECT `+pictureFile("a.avatar_url")+` FROM comment_authors a JOIN pages p ON a.author_id = p.page_id::text
			WHERE p.scope = '' AND `+pictureFile("a.avatar_url")+` = ANY($1)`, files, sharedBy)
	if err != nil {
		return err
	}
	shared, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	a.pictures = slices.DeleteFunc(pictures, func(p picture) bool { return slices.Contains(shared, p.File) })
	return nil
}

// find adds the IDs of the authors of comments and posts with one of the
// account's address names, or with one of its pictures and the display name
// next to it. It reports whether it left some out (maxFound).
func (e *Eraser) find(ctx context.Context, a *account) (full bool, err error) {
	names, err := e.usable(ctx, e.DB, a)
	if err != nil || len(names)+len(a.pictures) == 0 {
		return false, err
	}
	files := []string{}
	for _, p := range a.pictures {
		files = append(files, p.File)
	}
	rows, err := e.DB.Query(ctx, `SELECT author_id, coalesce(name, ''), coalesce(profile_url, ''), coalesce(avatar_url, '') FROM comment_authors
			WHERE author_id <> '' AND NOT author_id = ANY($1) AND (`+linkName("profile_url")+` = ANY($2) OR `+pictureFile("avatar_url")+` = ANY($3))
		UNION SELECT author_id, '', author_url, '' FROM posts
			WHERE author_id <> '' AND NOT author_id = ANY($1) AND `+linkName("author_url")+` = ANY($2)
		UNION SELECT x->>'id', '', x->>'url', '' FROM posts, jsonb_array_elements(CASE jsonb_typeof(coauthors) WHEN 'array' THEN coauthors END) x
			WHERE x->>'id' <> '' AND NOT x->>'id' = ANY($1) AND `+linkName("x->>'url'")+` = ANY($2)`, a.ids(), names, files)
	if err != nil {
		return false, err
	}
	var ids []string
	var id, name, link, avatar string
	if _, err := pgx.ForEachRow(rows, []any{&id, &name, &link, &avatar}, func() error {
		same := slices.Contains(names, hex.EncodeToString(HandleKey(fbref.AddressName(link)))) ||
			slices.Contains(a.pictures, picture{fbref.Picture(avatar), displayName(name)})
		if same && !IsReplacement(id) && !slices.Contains(ids, id) {
			ids = append(ids, id)
		}
		return nil
	}); err != nil || len(ids) == 0 {
		return false, err
	}
	refs := make([]string, len(ids))
	for i, id := range ids {
		refs[i] = "id:" + id
	}
	collected, err := collectedPages(ctx, e.DB, refs, a.own)
	if err != nil {
		return false, err
	}
	room := maxFound - len(a.found())
	for _, ref := range refs {
		if page, ok := collected[ref]; ok {
			a.kept = addRef(a.kept, page)
			continue
		}
		if room <= 0 {
			return true, nil
		}
		a.refs = addRef(a.refs, ref)
		room--
	}
	return false, nil
}
