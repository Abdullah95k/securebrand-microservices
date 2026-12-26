package gdpr

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	contracts "github.com/abdullah95k/securebrand-contracts"
	"github.com/abdullah95k/securebrand-contracts/conformance"
	lifecyclev1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/lifecycle/v1"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices/internal/store"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
)

// aliasRecord is a record of contracts v1.18.0: with the person's further
// IDs and the hash of their address name.
func aliasRecord(t *testing.T, id, subject, rep, handle string, aliases ...string) []byte {
	t.Helper()
	m := &lifecyclev1.Erasure{EventId: uuid.NewString(), RequestId: id, Platform: "fb", SubjectType: fbAccount, SubjectId: "fb:account:" + subject,
		OwnerOrderRef: "D-098/r1", RequestedAt: timestamppb.Now(), Scope: lifecyclev1.ErasureScope_ERASURE_SCOPE_PERSONAL_DATA, ReplacementId: rep}
	if handle != "" {
		m.SubjectHandleSha256 = contracts.FacebookHandleSHA256(handle)
	}
	for _, a := range aliases {
		m.SubjectAliases = append(m.SubjectAliases, "fb:account:"+a)
	}
	if err := conformance.Erasure(m, conformance.Options{Production: true}); err != nil {
		t.Fatal(err)
	}
	b, err := proto.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// people is a database with commenters, for requests of the platform's.
type people struct {
	t       *testing.T
	db      *pgxpool.Pool
	key     []byte
	created time.Time
	l       *Lifecycle
	e       *Eraser
	rec     *recorder
	n       int64
}

func newPeople(t *testing.T) *people {
	db := testenv.Postgres(t)
	prod, err := kafka.NewProducer(kafka.ClientConfig{Brokers: testenv.Kafka(t), TopicPrefix: testenv.TopicPrefix()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(prod.Close)
	p := &people{t: t, db: db, key: []byte("secret"), created: time.Now().UTC().Add(-time.Hour).Truncate(time.Second), rec: &recorder{}}
	for _, table := range []string{"posts", "comments"} {
		if err := store.EnsurePartitionFor(context.Background(), db, table, p.created); err != nil {
			t.Fatal(err)
		}
	}
	p.l = &Lifecycle{DB: db, HMACKey: p.key, Mode: ModeApply, Production: true}
	p.e = &Eraser{DB: db, Producer: prod, HMACKey: p.key, Mode: ModeApply, Republisher: p.rec}
	return p
}

// author stores a commenter with one comment, and returns its ID.
func (p *people) author(id, name, link, picture string) int64 {
	p.t.Helper()
	p.n++
	run(p.t, p.db,
		query{`INSERT INTO comment_authors (author_key, author_id, name, profile_url, avatar_url, first_seen_at, last_seen_at)
			VALUES ($1, $2, nullif($3, ''), nullif($4, ''), nullif($5, ''), now(), now())`, []any{AuthorKey(p.key, id), id, name, link, picture}},
		query{`INSERT INTO comments (post_created_at, post_id, comment_id, page_id, depth, author_key, author_id, text, content_hash, first_seen_at, last_seen_at)
			VALUES ($1, 2, $2, 7, 0, $3, $4, 'words', '\x01', now(), now())`, []any{p.created, p.n, AuthorKey(p.key, id), id}})
	return p.n
}

func (p *people) take(b []byte, want string) {
	p.t.Helper()
	if got, err := p.l.take(context.Background(), b); err != nil || got != want {
		p.t.Fatalf("take = %q (%v), want %q", got, err, want)
	}
}

// under lists the comments under rep.
func (p *people) under(rep string) []int64 {
	p.t.Helper()
	var ids []int64
	if err := p.db.QueryRow(context.Background(), `SELECT coalesce(array_agg(comment_id ORDER BY comment_id), '{}') FROM comments WHERE author_id = $1`, rep).
		Scan(&ids); err != nil {
		p.t.Fatal(err)
	}
	return ids
}

// found lists the IDs a request is answered with.
func (p *people) found(request string) []string {
	p.t.Helper()
	var ids []string
	if err := p.db.QueryRow(context.Background(), `SELECT ARRAY(SELECT jsonb_array_elements_text(input->'found') ORDER BY 1) FROM erasure_requests WHERE request_id = $1`,
		request).Scan(&ids); err != nil {
		p.t.Fatal(err)
	}
	return ids
}

func same[T comparable](t *testing.T, what string, got, want []T) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("%s: %v, want %v", what, got, want)
	}
}

const (
	pictures = "https://scontent-a.xx.example/v/t39.30808-1/"
	fbLink   = "https://www.facebook.com/"
)

// Facebook gives a commenter a new code almost every day. A request erases
// the subject, the IDs it names, and those with the same address name
// (however written) or with the same picture and display name, and answers
// with the ones it found. Nobody else: not by the picture shown for people
// without one, nor by a page fbs collects.
func TestErasureFindsEveryID(t *testing.T) {
	p := newPeople(t)
	var logs bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(old)

	const none = "https://scontent-a.xx.example/v/t1.30497-1/default_n.jpg" // the default picture, in its folder
	const grey = pictures + "grey_n.jpg"                                    // and one that nothing but its use tells
	run(t, p.db, query{`INSERT INTO pages (page_id, name, vanity, profile_pic_url) VALUES (500, 'Ahmad Demo', 'Ahmad.Page', $1), (7, 'P', 'the.page', NULL)`,
		[]any{pictures + "page_n.jpg?stp=x"}},
		query{`INSERT INTO page_schedule (page_ref, page_id, interval_seconds, next_run_at) VALUES ('v:watched.page', 800, 3600, now())`, nil})
	want := []int64{
		p.author("pfbid0DemoA", "Ahmad Demo", fbLink+"people/Ahmad-Demo/pfbid0DemoA/", pictures+"one_n.jpg?stp=dst-jpg_s100&oh=1"), // the subject
		p.author("pfbid0DemoB", "Ahmad Demo", fbLink+"ahmad.page", none),                                                           // named by the record, with a page's old name
		p.author("pfbid0DemoC", "Ahmad D", "https://m.facebook.com/ahmaddemo7?x=1", grey),                                          // the address name, without dots
		p.author("100000000000004", " Ahmad  Demo", fbLink+"Second.Name", pictures+"one_n.jpg?stp=cp0&oh=2"),                       // the picture and the name
		p.author("pfbid0DemoE", "Other Name", fbLink+"second.name", ""),                                                            // the address name of the one before
		p.author("pfbid0DemoF", "Ahmad Demo", "", pictures+"page_n.jpg"),                                                           // named: has the collected page's picture
		p.author("pfbid0DemoG", "Ahmad Demo", "", pictures+"page2_n.jpg"),                                                          // named: the one the page comments with
	}
	p.author("pfbid0demoa", "Capitals", "", "") // another code: capitals count
	p.author("pfbid0Two", "Someone Else", fbLink+"someone.else", pictures+"one_n.jpg")
	p.author("pfbid0Three", "Ahmad Demo", fbLink+"ahmad.demo.70", none)
	p.author("pfbid0Four", "Ahmad D", "", grey)
	p.author("pfbid0Five", "X", "", grey)
	p.author("pfbid0Six", "Y", "", grey)
	p.author("pfbid0Seven", "Z", fbLink+"ahmad.page", "")
	p.author("pfbid0Eight", "Ahmad Demo", "", pictures+"page_n.jpg?a=1")
	p.author("pfbid0Ten", "Ahmad Demo", "", pictures+"page2_n.jpg?a=1")
	p.author("500", "Ahmad Demo", fbLink+"Ahmad.Page", pictures+"page2_n.jpg")
	// Pages, last seen commenting while they had the person's address name.
	p.author("7", "P", fbLink+"ahmad.demo.7", "")
	p.author("800", "W", fbLink+"Ahmad.Demo.7", "")
	p.author("pfbid0Nine", "Ahmad Demo", fbLink+"people/Ahmad-Demo/pfbid0Nine/", pictures+"other_n.jpg")
	run(t, p.db, query{`INSERT INTO posts (post_created_at, post_id, page_id, post_type, author_id, author_url, coauthors, content_hash, first_seen_at, last_seen_at) VALUES
		($1, 5, 7, 'status', 'pfbid0DemoP', 'https://www.facebook.com/Ahmad.Demo.7', NULL, '\x01', now(), now()),
		($1, 6, 7, 'status', '7', 'https://www.facebook.com/the.page', '[{"id":"7","type":"Page"},{"id":"100000000000009","name":"A","url":"https://www.facebook.com/ahmad.demo.7","type":"User"}]', '\x01', now(), now()),
		($1, 8, 7, 'status', '500', 'https://www.facebook.com/Ahmad.Page', 'null', '\x01', now(), now())`, []any{p.created}})

	rep := NewReplacement()
	p.take(aliasRecord(t, "er-1", "pfbid0DemoA", rep, "Ahmad.Demo.7", "pfbid0DemoB", "pfbid0DemoF", "pfbid0DemoG"), "queued")
	pass(t, p.db, p.e)
	same(t, "comments under the replacement", p.under(rep), want)
	// Stored between the look-up and the cleaning, under a new code: the
	// second pass finds it and sends it again.
	late := p.author("pfbid0Late", "Ahmad", fbLink+"ahmad.demo.7", "")
	later := p.author("pfbid0Later", "Ahmad Demo", "", pictures+"one_n.jpg")
	p.rec.comments = nil
	pass(t, p.db, p.e)
	same(t, "comments after the second pass", p.under(rep), append(want, late, later))
	for _, id := range append(want, late, later) {
		if !slices.Contains(p.rec.comments, id) {
			t.Errorf("comment %d not sent again under the replacement", id)
		}
	}
	found := []string{"100000000000004", "100000000000009", "pfbid0DemoC", "pfbid0DemoE", "pfbid0DemoP", "pfbid0Late", "pfbid0Later"}
	same(t, "found", p.found("er-1"), found)
	check(t, p.db, 1,
		query{`SELECT count(*) FROM erasure_requests WHERE status = 'done' AND held AND (SELECT count(*) FROM jsonb_object_keys(input)) = 1`, nil},
		query{`SELECT count(*) FROM posts WHERE post_id = 5 AND author_id = $1 AND author_url IS NULL`, []any{rep}},
		query{`SELECT count(*) FROM posts WHERE post_id = 6 AND author_id = '7' AND coauthors->1 = jsonb_build_object('id', $1::text, 'type', 'User')`, []any{rep}},
		query{`SELECT count(*) FROM posts WHERE post_id = 8 AND author_id = '500'`, nil})
	check(t, p.db, 0, query{`SELECT count(*) FROM comment_authors WHERE author_id = ANY($1) OR author_id IN ('pfbid0DemoA', 'pfbid0DemoB', 'pfbid0DemoF', 'pfbid0DemoG')`, []any{found}})
	check(t, p.db, 13, query{`SELECT count(*) FROM comment_authors`, nil})
	m := Outcome("er-1", "", true, p.found("er-1"), time.Now())
	if err := conformance.ErasureOutcome(m, conformance.Options{Production: true}); err != nil || len(m.SubjectAliases) != len(found) {
		t.Errorf("the answer: %v, %d IDs", err, len(m.SubjectAliases))
	}
	if refused := Outcome("er-1", RefusedTaken, true, found, time.Now()); len(refused.SubjectAliases) != 0 {
		t.Error("a refusal lists IDs")
	}
	for _, s := range append(found, "pfbid0Demo", "one_n", "Ahmad", "ahmaddemo", contracts.FacebookHandleSHA256("Ahmad.Demo.7"), strings.TrimPrefix(rep, "fb:account:erased:")) {
		if strings.Contains(logs.String(), s) {
			t.Errorf("a log line names %q", s)
		}
	}
	// Later content is known at the source by every one of them, and no
	// picture's name is kept anywhere.
	sup := NewSuppression(p.db)
	if err := sup.Load(context.Background()); err != nil {
		t.Fatal(err)
	}
	for what, k := range map[string][]byte{
		"the record's address name": HandleKey("AhmadDemo.7"), "a found one": HandleKey("Second.Name"),
		"the picture": PictureKey(p.key, pictures+"one_n.jpg?z", "Ahmad Demo"), "a found ID": AuthorKey(p.key, "pfbid0Late"), "the replacement": AuthorKey(p.key, rep)} {
		if sup.Replacement(k) != rep {
			t.Errorf("%s is not on the list", what)
		}
	}
	for what, k := range map[string][]byte{"the page's name": HandleKey("ahmad.page"), "the picture with another name": PictureKey(p.key, pictures+"one_n.jpg", "Someone Else"),
		"the default picture": PictureKey(p.key, none, "Ahmad Demo"), "the grey picture": PictureKey(p.key, grey, "Ahmad D"), "the page's picture": PictureKey(p.key, pictures+"page_n.jpg", "Ahmad Demo"),
		"the picture the page comments with": PictureKey(p.key, pictures+"page2_n.jpg", "Ahmad Demo")} {
		if sup.AuthorSuppressed(k) {
			t.Errorf("%s is on the list", what)
		}
	}
	check(t, p.db, 0, query{`SELECT count(*) FROM (SELECT input::text x FROM erasure_requests UNION ALL SELECT stats::text FROM erasure_requests
		UNION ALL SELECT subject_key FROM suppression) y WHERE x LIKE '%\_n.jpg%' OR x LIKE '%Ahmad%'`, nil})
}

// An address name is never compared with a page fbs collects: while one has
// it, it finds nobody, in the look-up or later; and a page that is itself
// the subject is not taken for the people who had its name.
func TestErasureNameOfACollectedPage(t *testing.T) {
	p := newPeople(t)
	ctx := context.Background()
	run(t, p.db, query{`INSERT INTO pages (page_id, name, vanity) VALUES (500, 'P', 'Demo.Page'), (600, 'Q', 'erased.page')`, nil},
		query{`INSERT INTO page_schedule (page_ref, interval_seconds, next_run_at) VALUES ('v:watched.page', 3600, now())`, nil})
	subject := p.author("pfbid0DemoA", "A", "", "")
	p.author("pfbid0DemoB", "B", fbLink+"demopage", "")
	watched := p.author("pfbid0DemoC", "C", fbLink+"Watched.Page", "")
	p.author("pfbid0DemoD", "D", fbLink+"erased.page", "")
	rep, rep2, rep3 := NewReplacement(), NewReplacement(), NewReplacement()
	p.take(aliasRecord(t, "er-1", "pfbid0DemoA", rep, "Demo.Page"), "queued")
	p.take(aliasRecord(t, "er-2", "pfbid0DemoC", rep2, "watched.page"), "queued")
	p.take(aliasRecord(t, "er-3", "erased.page", rep3, ""), "queued")
	p.rec.fail = context.DeadlineExceeded // the first try deletes the page's row, and is tried again
	pass(t, p.db, p.e)
	p.rec.fail = nil
	pass(t, p.db, p.e)
	pass(t, p.db, p.e)
	check(t, p.db, 3, query{`SELECT count(*) FROM erasure_requests WHERE status = 'done'`, nil})
	same(t, "comments", p.under(rep), []int64{subject})
	same(t, "comments", p.under(rep2), []int64{watched})
	same(t, "comments", p.under(rep3), []int64{})
	same(t, "found", p.found("er-1"), []string{})
	same(t, "found", p.found("er-3"), []string{"600"})
	listed := func() bool {
		t.Helper()
		all := NewSuppression(p.db)
		if err := all.Load(ctx); err != nil {
			t.Fatal(err)
		}
		some, err := Lookup(ctx, p.db, [][]byte{HandleKey("demo.page")}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if a, b := all.AuthorSuppressed(HandleKey("demo.page")), some.AuthorSuppressed(HandleKey("demo.page")); a != b {
			t.Fatalf("Load says %v, Lookup %v", a, b)
		}
		return some.AuthorSuppressed(HandleKey("demo.page"))
	}
	if listed() {
		t.Error("the name of a collected page is in use")
	}
	run(t, p.db, query{`UPDATE pages SET vanity = 'new.name' WHERE page_id = 500`, nil})
	if !listed() {
		t.Error("the page gave the name up: it is the person's again")
	}
	// Sent again, the page's own request still finds none of them.
	p.take(aliasRecord(t, "er-3", "erased.page", rep3, "", "600"), "queued")
	pass(t, p.db, p.e)
	pass(t, p.db, p.e)
	same(t, "comments, sent again", p.under(rep3), []int64{})
	same(t, "found, sent again", p.found("er-3"), []string{})
}

// A page fbs collects is erased only by a record of its own. Whatever else
// leads to it, its row, its schedule and its posts stay, and are counted: a
// record's further ID or name, the name it had when it was checked, and what
// an earlier pass kept. The person is erased all the same, by their address
// name too.
func TestErasureLeavesCollectedPages(t *testing.T) {
	p := newPeople(t)
	ctx := context.Background()
	var logs bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(old)
	const renamed, scheduled, named, itself, byName = 100000000000500, 100000000000600, 100000000000700, 100000000000800, 100000000000900
	run(t, p.db,
		// renamed was checked under a name a person has now, and named under
		// one that is its own; scheduled was never read yet.
		query{`INSERT INTO pages (page_id, name, vanity) VALUES ($1, 'Renamed', 'new.name'), ($2, 'Named', 'Named.Page'), ($3, 'Itself', 'its.own'), ($4, 'By name', 'by.name')`,
			[]any{renamed, named, itself, byName}},
		query{`INSERT INTO page_schedule (page_ref, page_id, interval_seconds, next_run_at) VALUES ('v:new.name', $1, 3600, now()), ('id:100000000000600', $2, 3600, now()),
			('v:named.page', NULL, 3600, now()), ('v:its.own', $3, 3600, now()), ('v:by.name', $4, 3600, now())`, []any{renamed, scheduled, itself, byName}},
		query{`INSERT INTO checked_accounts (account_ref, account_id, source, status, first_seen_at, last_seen_at) VALUES
			('v:old.name', $1, 'mention', 'listed', now(), now()), ('v:person.checked', 100000000000001, 'mention', 'private', now(), now())`, []any{renamed}},
		query{`INSERT INTO posts (post_created_at, post_id, page_id, post_type, author_id, text, content_hash, first_seen_at, last_seen_at)
			SELECT $1, id + 1, id, 'status', id::text, 'words', '\x01', now(), now() FROM unnest($2::bigint[]) id`,
			[]any{p.created, []int64{renamed, scheduled, named, itself, byName}}})
	pages := func(what string, want ...int64) {
		t.Helper()
		for table, sql := range map[string]string{
			// (One was never read, and one is scheduled by its name only.)
			"pages":    `SELECT array_agg(id ORDER BY id) FROM (SELECT page_id AS id FROM pages UNION SELECT 100000000000600) x`,
			"schedule": `SELECT array_agg(id ORDER BY id) FROM (SELECT coalesce(s.page_id, p.page_id) AS id FROM page_schedule s LEFT JOIN pages p ON 'v:' || lower(p.vanity) = s.page_ref) x`,
			"posts":    `SELECT coalesce(array_agg(page_id ORDER BY page_id), '{}') FROM posts WHERE author_id = page_id::text AND text = 'words' AND post_id = page_id + 1`,
		} {
			var got []int64
			if err := p.db.QueryRow(ctx, sql).Scan(&got); err != nil {
				t.Fatal(err)
			}
			same(t, what+": "+table, got, want)
		}
	}
	kept := func(request string, first, second int64) {
		t.Helper()
		check(t, p.db, 1, query{`SELECT count(*) FROM erasure_requests WHERE request_id = $1 AND status = 'done' AND held
			AND (stats->'first'->>'collected_pages_kept')::int = $2 AND (stats->'second'->>'collected_pages_kept')::int = $3`, []any{request, first, second}})
	}
	finish := func() {
		t.Helper()
		pass(t, p.db, p.e)
		pass(t, p.db, p.e)
	}

	// The page's old name is the person's now.
	one := []int64{p.author("pfbid0DemoA", "A", fbLink+"old.name", ""), p.author("pfbid0DemoB", "A B", fbLink+"Old.Name", "")}
	rep := NewReplacement()
	p.take(aliasRecord(t, "er-1", "pfbid0DemoA", rep, "old.name"), "queued")
	finish()
	pages("by its old name", renamed, scheduled, named, itself, byName)
	same(t, "comments", p.under(rep), one)
	same(t, "found", p.found("er-1"), []string{"pfbid0DemoB"})
	kept("er-1", 1, 0) // the check under the old name went with the first

	// The record names pages among the person's IDs, by ID and by name.
	two := []int64{p.author("pfbid0DemoC", "C", fbLink+"person.two", ""), p.author("pfbid0DemoD", "D", "", ""), p.author("pfbid0DemoE", "E", fbLink+"persontwo", "")}
	rep = NewReplacement()
	p.take(aliasRecord(t, "er-2", "pfbid0DemoC", rep, "", "pfbid0DemoD", fmt.Sprint(renamed), fmt.Sprint(scheduled), fmt.Sprint(named), "named.page"), "queued") // one of them twice
	finish()
	pages("among the IDs", renamed, scheduled, named, itself, byName)
	same(t, "comments", p.under(rep), two)
	same(t, "found", p.found("er-2"), []string{"pfbid0DemoE"})
	kept("er-2", 3, 3)

	// The record knows the person by the address name only, and an earlier
	// pass, or answer, took the page for them.
	run(t, p.db, query{`INSERT INTO checked_accounts (account_ref, account_id, source, status, first_seen_at, last_seen_at)
		VALUES ('v:old.name', $1, 'mention', 'listed', now(), now())`, []any{renamed}})
	three := p.author("pfbid0DemoF", "F", fbLink+"old.name", "")
	rep = NewReplacement()
	p.take(aliasRecord(t, "er-3", "old.name", rep, ""), "queued")
	run(t, p.db, query{`UPDATE erasure_requests SET input = input || '{"refs": ["id:100000000000500", "v:new.name"], "found": ["100000000000600"]}' WHERE request_id = 'er-3'`, nil})
	finish()
	pages("known by a name", renamed, scheduled, named, itself, byName)
	same(t, "comments", p.under(rep), append(one, three)) // the same name, so the same person
	kept("er-3", 2, 1)

	// The subject itself goes, also when the record names it twice.
	p.take(aliasRecord(t, "er-4", fmt.Sprint(itself), NewReplacement(), "", "its.own"), "queued")
	p.take(aliasRecord(t, "er-5", "by.name", NewReplacement(), "", fmt.Sprint(byName)), "queued")
	finish()
	pages("the page's own record", renamed, scheduled, named)
	kept("er-4", 0, 0)
	kept("er-5", 0, 0)

	for _, s := range []string{"old.name", "new.name", "Named", "100000000000500", "100000000000600", "pfbid0Demo"} {
		if strings.Contains(logs.String(), s) {
			t.Errorf("a log names %q", s)
		}
	}
}

// The same request comes again with a new event ID and more IDs: it is
// carried out and answered again, also when the newer record arrives while
// a pass runs. The same record again, or an older one, is only answered.
func TestErasureSentAgain(t *testing.T) {
	p := newPeople(t)
	ctx := context.Background()
	rep := NewReplacement()
	a := p.author("pfbid0DemoA", "Ahmad", fbLink+"ahmad.demo", "")
	b := p.author("pfbid0DemoB", "Ahmad", fbLink+"ahmad.demo", "")
	c := p.author("pfbid0DemoC", "C", "", "")
	d := p.author("pfbid0DemoD", "D", "", "")
	answered := func() {
		t.Helper()
		run(t, p.db, query{`UPDATE erasure_requests SET outcome_sent_at = now(), raw_done_at = now()`, nil})
	}
	is := func(want string) {
		t.Helper()
		check(t, p.db, 1, query{`SELECT count(*) FROM erasure_requests WHERE status || ' ' || passes = $1 AND outcome_sent_at IS NULL`, []any{want}})
	}
	first := aliasRecord(t, "er-1", "pfbid0DemoA", rep, "")
	p.take(first, "queued")
	pass(t, p.db, p.e)
	pass(t, p.db, p.e)
	is("done 2")
	same(t, "comments", p.under(rep), []int64{a, b})
	same(t, "found", p.found("er-1"), []string{"pfbid0DemoB"})
	answered()

	// With what was found, and one more.
	second := aliasRecord(t, "er-1", "pfbid0DemoA", rep, "", "pfbid0DemoB", "pfbid0DemoC")
	p.take(second, "queued")
	is("pending 0")
	check(t, p.db, 1, query{`SELECT count(*) FROM erasure_requests WHERE raw_done_at IS NULL AND completed_at IS NULL AND held`, nil})
	pass(t, p.db, p.e)
	// A third one while the second pass runs.
	third := aliasRecord(t, "er-1", "pfbid0DemoA", rep, "", "pfbid0DemoB", "pfbid0DemoC", "pfbid0DemoD")
	p.rec.during = func() { p.take(third, "queued") }
	pass(t, p.db, p.e)
	is("pending 0")
	same(t, "comments", p.under(rep), []int64{a, b, c})
	pass(t, p.db, p.e)
	pass(t, p.db, p.e)
	is("done 2")
	same(t, "comments", p.under(rep), []int64{a, b, c, d})
	same(t, "found", p.found("er-1"), []string{})
	check(t, p.db, 1, query{`SELECT count(*) FROM erasure_requests WHERE input = '{}' AND replacement_id = $1`, []any{rep}})
	answered()

	// The topic read from its start: nothing is carried out again.
	for _, r := range [][]byte{first, second, third} {
		if got, err := p.l.takeAt(ctx, r, time.Now().Add(-time.Minute)); err != nil || got != "replay" {
			t.Errorf("replay: %q (%v)", got, err)
		}
	}
	is("done 2")
	// Unless it is the newest record of one that had failed.
	run(t, p.db, query{`UPDATE erasure_requests SET status = 'failed', attempts = 12`, nil})
	if got, err := p.l.takeAt(ctx, second, time.Now().Add(-time.Minute)); err != nil || got != "replay" {
		t.Errorf("an older record of a failed one: %q (%v)", got, err)
	}
	p.take(third, "queued")
	is("pending 0")

	// A first pass overtaken in its transaction writes nothing of the older
	// record over the newer.
	fourth := aliasRecord(t, "er-1", "pfbid0DemoA", rep, "Ahmad.Demo")
	p.author("pfbid0DemoE", "E", fbLink+"ahmad.demo", "")
	var q request
	q.record = []byte("an older record")
	if err := p.db.QueryRow(ctx, `SELECT id, author_key, replacement_id FROM erasure_requests`).Scan(&q.id, &q.authorKey, &q.replacement); err != nil {
		t.Fatal(err)
	}
	q.subject, q.source, q.in = "account", "lifecycle", input{AuthorID: "pfbid0DemoA", Handle: contracts.FacebookHandleSHA256("ahmad.demo")}
	p.take(fourth, "queued")
	if err := p.e.run(ctx, q); err != nil {
		t.Fatal(err)
	}
	is("pending 0")
	check(t, p.db, 0, query{`SELECT count(*) FROM erasure_requests WHERE attempts > 0 OR input ? 'refs'`, nil})
	same(t, "comments, overtaken", p.under(rep), []int64{a, b, c, d})
}

// Two requests for one person, by different IDs: the later one's
// replacement takes over all of it. A picture alone does not join two.
func TestErasureOfOnePersonTwice(t *testing.T) {
	p := newPeople(t)
	rep1, rep2, rep3 := NewReplacement(), NewReplacement(), NewReplacement()
	a := p.author("pfbid0DemoA", "Ahmad", fbLink+"ahmad.demo", pictures+"one_n.jpg")
	p.take(aliasRecord(t, "er-1", "pfbid0DemoA", rep1, "ahmad.demo"), "queued")
	pass(t, p.db, p.e)
	pass(t, p.db, p.e)
	// Stored since, as the writer does with a comment known by its author's
	// name: the replacement, with its own key.
	run(t, p.db, query{`INSERT INTO comments (post_created_at, post_id, comment_id, page_id, depth, author_key, author_id, text, content_hash, first_seen_at, last_seen_at)
		VALUES ($1, 2, 90, 7, 0, $2, $3, 'words', '\x01', now(), now())`, []any{p.created, AuthorKey(p.key, rep1), rep1}})
	b := p.author("pfbid0DemoB", "B", "", "")
	p.take(aliasRecord(t, "er-2", "pfbid0DemoB", rep2, "AhmadDemo"), "queued")
	pass(t, p.db, p.e)
	pass(t, p.db, p.e)
	same(t, "comments", p.under(rep2), []int64{a, b, 90})
	check(t, p.db, 0, query{`SELECT count(*) FROM suppression WHERE replacement_id = $1`, []any{rep1}})

	c := p.author("pfbid0DemoC", "Ahmad", "", pictures+"one_n.jpg")
	p.take(aliasRecord(t, "er-3", "pfbid0DemoC", rep3, ""), "queued")
	pass(t, p.db, p.e)
	pass(t, p.db, p.e)
	same(t, "comments", p.under(rep3), []int64{c})
	same(t, "comments", p.under(rep2), []int64{a, b, 90})
	check(t, p.db, 1, query{`SELECT count(*) FROM suppression WHERE subject_type = 'picture' AND replacement_id = $1`, []any{rep2}})
}

// As many IDs as a record may name, and more to find than an answer may
// carry: the rest wait for the platform's next record.
func TestErasureOfManyIDs(t *testing.T) {
	p := newPeople(t)
	rep := NewReplacement()
	fill := func(prefix string, n int, link string) {
		t.Helper()
		var ids []string
		var keys [][]byte
		for i := range n {
			ids = append(ids, fmt.Sprintf("%s%04d", prefix, i))
			keys = append(keys, AuthorKey(p.key, ids[i]))
		}
		run(t, p.db,
			query{`INSERT INTO comment_authors (author_key, author_id, name, profile_url, first_seen_at, last_seen_at)
				SELECT k, i, 'N', nullif($3, ''), now(), now() FROM unnest($1::bytea[], $2::text[]) x(k, i)`, []any{keys, ids, link}},
			query{`INSERT INTO comments (post_created_at, post_id, comment_id, page_id, depth, author_key, author_id, text, content_hash, first_seen_at, last_seen_at)
				SELECT $3, 2, hashtextextended(i, 0), 7, 0, k, i, 'w', '\x01', now(), now() FROM unnest($1::bytea[], $2::text[]) x(k, i)`, []any{keys, ids, p.created}})
	}
	fill("pfbid0Named", 5000, "")
	fill("pfbid0Found", 5100, fbLink+"ahmad.demo")
	aliases := func(prefix string, n int) (out []string) {
		for i := range n {
			out = append(out, fmt.Sprintf("%s%04d", prefix, i))
		}
		return out
	}
	p.take(aliasRecord(t, "er-1", "100001", rep, "ahmad.demo", aliases("pfbid0Named", 5000)...), "queued")
	start := time.Now()
	pass(t, p.db, p.e)
	pass(t, p.db, p.e)
	if d := time.Since(start); d > 30*time.Second {
		t.Errorf("two passes over 10,000 IDs took %v", d)
	}
	found := p.found("er-1")
	if n := len(p.under(rep)); n != 10000 || len(found) != 5000 {
		t.Fatalf("%d comments under the replacement, %d IDs found", n, len(found))
	}
	if err := conformance.ErasureOutcome(Outcome("er-1", "", true, found, time.Now()), conformance.Options{Production: true}); err != nil {
		t.Error("the answer fails the contract's checks")
	}
	p.take(aliasRecord(t, "er-1", "100001", rep, "ahmad.demo", found...), "queued")
	pass(t, p.db, p.e)
	pass(t, p.db, p.e)
	if n, left := len(p.under(rep)), len(p.found("er-1")); n != 10100 || left != 100 {
		t.Fatalf("sent again: %d comments under the replacement, %d IDs found", n, left)
	}
}
