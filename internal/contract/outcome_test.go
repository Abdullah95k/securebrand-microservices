package contract_test

import (
	"bytes"
	"context"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/abdullah95k/securebrand-contracts/conformance"
	lifecyclev1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/lifecycle/v1"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/abdullah95k/securebrand-microservices/internal/contract"
	"github.com/abdullah95k/securebrand-microservices/internal/gdpr"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
)

func exec(t *testing.T, db *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := db.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

// answers reads fbs's answers as sent, "<request_id> <result> <reason>",
// each with its key, headers and the contract's checks verified and none of
// secrets in it.
func answers(t *testing.T, rs []*kgo.Record, secrets ...string) []string {
	t.Helper()
	var out []string
	for _, r := range rs {
		m := &lifecyclev1.ErasureOutcome{}
		if err := proto.Unmarshal(r.Value, m); err != nil {
			t.Fatal(err)
		}
		if err := conformance.ErasureOutcome(m, conformance.Options{Production: true}); err != nil {
			t.Errorf("%s: %v", m.RequestId, err)
		}
		if string(r.Key) != m.RequestId+":fbs" || m.Service != "fbs" || m.Platform != "fb" || time.Since(m.FinishedAt.AsTime()).Abs() > time.Minute {
			t.Errorf("key %q, answer %+v", r.Key, m)
		}
		h := map[string]string{}
		all := strings.ToLower(string(r.Key) + string(r.Value))
		for _, kv := range r.Headers {
			h[kv.Key] = string(kv.Value)
			all += strings.ToLower(string(kv.Value))
		}
		if h[contract.HeaderType] != "securebrand.lifecycle.v1.ErasureOutcome" || h[contract.HeaderContract] == "" || h[kafka.HeaderContentType] != kafka.ContentTypeProto {
			t.Errorf("headers %v", h)
		}
		for _, s := range secrets {
			if strings.Contains(all, strings.ToLower(s)) {
				t.Errorf("the answer to %s names %q", m.RequestId, s)
			}
		}
		out = append(out, strings.TrimSpace(m.RequestId+" "+strings.TrimPrefix(m.Result.String(), "ERASURE_RESULT_")+" "+
			strings.TrimPrefix(strings.TrimPrefix(m.Reason.String(), "ERASURE_REFUSAL_"), "UNSPECIFIED")))
	}
	return out
}

// Each of the platform's requests for a Facebook account is answered once
// it is over, in apply mode only: a refused one at once, one carried out
// after its second pass and the raw files' sweep. An answer that wasn't
// delivered is sent later, one asked for again is sent again, and none of
// them, and no log line, says whom a request names.
func TestErasureOutcomes(t *testing.T) {
	db := testenv.Postgres(t)
	brokers, prefix := testenv.Kafka(t), testenv.TopicPrefix()
	ctx := context.Background()
	prod := newProducer(t, brokers, prefix)
	down, err := kafka.NewProducer(kafka.ClientConfig{Brokers: []string{"127.0.0.1:1"}, TopicPrefix: prefix}, kgo.RecordDeliveryTimeout(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer down.Close()
	var logs bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(old)

	key := []byte("secret")
	const (
		person, stranger, second, handle = "100064000000777", "100064000000888", "100064000000999", "the.person"
		account                          = lifecyclev1.SubjectType_SUBJECT_TYPE_ACCOUNT
	)
	rep, repTaken := gdpr.NewReplacement(), gdpr.NewReplacement()
	secrets := []string{person, stranger, second, handle, rep, repTaken, strings.TrimPrefix(rep, "fb:account:erased:"),
		strings.TrimPrefix(repTaken, "fb:account:erased:"), "D-098/r7", "Some Name"}
	exec(t, db, `INSERT INTO comment_authors (author_key, author_id, name, first_seen_at, last_seen_at) VALUES ($1, $2, 'Some Name', now(), now())`,
		gdpr.AuthorKey(key, person), person)
	exec(t, db, `INSERT INTO suppression (subject_type, subject_key, replacement_id) VALUES ('author', 'another account''s', $1)`, repTaken)

	request := func(id, platform string, st lifecyclev1.SubjectType, subject, rep string) *kgo.Record {
		b, err := proto.Marshal(&lifecyclev1.Erasure{EventId: uuid.NewString(), RequestId: id, Platform: platform, SubjectType: st, SubjectId: subject,
			ReplacementId: rep, OwnerOrderRef: "D-098/r7", RequestedAt: timestamppb.Now(), Scope: lifecyclev1.ErasureScope_ERASURE_SCOPE_PERSONAL_DATA})
		if err != nil {
			t.Fatal(err)
		}
		return &kgo.Record{Value: b}
	}
	requests := []*kgo.Record{
		request("er-done", "fb", account, "fb:account:"+person, rep),
		request("er-nothing", "fb", account, "fb:account:"+stranger, gdpr.NewReplacement()),
		request("er-taken", "fb", account, "fb:account:"+second, repTaken),
		request("er-bad-id", "fb", account, "fb:account:0"+person, gdpr.NewReplacement()),
		request("er-bad-record", "fb", account, "fb:account:"+handle, ""),
		// Not fbs's to answer.
		request("er-other", "ig", account, "ig:account:"+person, "ig:account:erased:0a1b2c3d4e5f"),
		request("er-other-bad", "ig", account, "ig:account:"+person, ""),
		request("er-face", "", lifecyclev1.SubjectType_SUBJECT_TYPE_PERSON, "person:7", ""),
		{Value: []byte("not a record")}, {},
	}
	take := func(mode string, rs ...*kgo.Record) {
		t.Helper()
		l := &gdpr.Lifecycle{DB: db, HMACKey: key, Mode: mode, Production: true}
		for _, r := range rs {
			if err := l.Handle(ctx, r); err != nil {
				t.Fatal(err)
			}
		}
	}
	pub := &contract.Publisher{DB: db, Producer: prod, Meta: backfillMeta, Production: true}
	e := &gdpr.Eraser{DB: db, Producer: prod, HMACKey: key, Mode: gdpr.ModeApply, Republisher: &contract.Erasures{Pub: pub, HMACKey: key}}
	pass := func() {
		t.Helper()
		if err := e.Tick(ctx); err != nil {
			t.Fatal(err)
		}
		exec(t, db, `UPDATE erasure_requests SET next_attempt_at = now() - interval '1 second'`)
	}
	o := &contract.ErasureOutcomes{Pub: pub, Mode: gdpr.ModeApply, Raw: true}
	var sent []string
	want := func(when string, news ...string) {
		t.Helper()
		worked, err := o.Work(ctx)
		if err != nil || worked != (len(news) > 0) {
			t.Fatalf("%s: worked %v, %v", when, worked, err)
		}
		got := answers(t, records(t, brokers, prod, prefix)[contract.TopicErasureOutcomes], secrets...)
		fresh := slices.Clone(got[len(sent):])
		slices.Sort(fresh)
		if !slices.Equal(fresh, news) {
			t.Fatalf("%s: sent %q, want %q", when, fresh, news)
		}
		sent = got
	}

	take(gdpr.ModeRecord, requests...)
	want("record mode")
	take(gdpr.ModeApply, requests...)
	o.Mode = gdpr.ModeRecord // switched back: nothing goes out
	want("record mode, with requests stored")
	o.Mode = gdpr.ModeApply
	want("taken", "er-bad-id REFUSED INVALID", "er-bad-record REFUSED INVALID")
	want("sent once")
	pass()
	want("first pass", "er-taken REFUSED REPLACEMENT_TAKEN")
	pass()
	want("raw files not cleaned yet")
	exec(t, db, `UPDATE erasure_requests SET raw_done_at = now() WHERE status = 'done'`)

	o.Pub = &contract.Publisher{DB: db, Producer: down, Meta: backfillMeta, Production: true}
	if worked, err := o.Work(ctx); err == nil || worked {
		t.Fatalf("with Kafka down: worked %v, %v", worked, err)
	}
	o.Pub = pub
	want("Kafka back", "er-done DONE", "er-nothing NOTHING_HELD")
	want("sent once")

	// The topic read from its start again: every one is answered again, the
	// same way (a refused one after it was tried again).
	take(gdpr.ModeApply, requests...)
	want("replay", "er-bad-id REFUSED INVALID", "er-bad-record REFUSED INVALID", "er-done DONE", "er-nothing NOTHING_HELD")
	pass()
	want("replay, passed", "er-taken REFUSED REPLACEMENT_TAKEN")

	for _, s := range secrets {
		if strings.Contains(strings.ToLower(logs.String()), strings.ToLower(s)) {
			t.Errorf("a log line names %q", s)
		}
	}
	var kept int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM erasure_requests WHERE refusal IS NOT NULL AND (input <> '{}' OR author_key IS NOT NULL AND refusal = 'invalid')`).
		Scan(&kept); err != nil || kept != 0 {
		t.Errorf("%d refused requests keep their subject (%v)", kept, err)
	}
}

// An answer carries the person's further IDs that fbs found and the request
// did not name (D-127); sent again with them, the request is answered anew,
// without. A refusal carries none.
func TestErasureOutcomeNamesFoundIDs(t *testing.T) {
	db := testenv.Postgres(t)
	brokers, prefix := testenv.Kafka(t), testenv.TopicPrefix()
	ctx := context.Background()
	prod := newProducer(t, brokers, prefix)
	key := []byte("secret")
	for _, id := range []string{"pfbid0DemoA", "pfbid0DemoB", "100000000000003"} {
		exec(t, db, `INSERT INTO comment_authors (author_key, author_id, name, profile_url, first_seen_at, last_seen_at)
			VALUES ($1, $2, 'N', 'https://www.facebook.com/ahmad.demo', now(), now())`, gdpr.AuthorKey(key, id), id)
	}
	pub := &contract.Publisher{DB: db, Producer: prod, Meta: backfillMeta, Production: true}
	l := &gdpr.Lifecycle{DB: db, HMACKey: key, Mode: gdpr.ModeApply, Production: true}
	e := &gdpr.Eraser{DB: db, Producer: prod, HMACKey: key, Mode: gdpr.ModeApply, Republisher: &contract.Erasures{Pub: pub, HMACKey: key}}
	o := &contract.ErasureOutcomes{Pub: pub, Mode: gdpr.ModeApply}
	rep := gdpr.NewReplacement()
	sent := 0
	answer := func(rep string, aliases ...string) string {
		t.Helper()
		b, err := proto.Marshal(&lifecyclev1.Erasure{EventId: uuid.NewString(), RequestId: "er-1", Platform: "fb", SubjectType: lifecyclev1.SubjectType_SUBJECT_TYPE_ACCOUNT,
			SubjectId: "fb:account:pfbid0DemoA", SubjectAliases: aliases, ReplacementId: rep, OwnerOrderRef: "D-098/r1", RequestedAt: timestamppb.Now(),
			Scope: lifecyclev1.ErasureScope_ERASURE_SCOPE_PERSONAL_DATA})
		if err != nil {
			t.Fatal(err)
		}
		if err := l.Handle(ctx, &kgo.Record{Value: b, Timestamp: time.Now()}); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if err := e.Tick(ctx); err != nil {
				t.Fatal(err)
			}
			exec(t, db, `UPDATE erasure_requests SET next_attempt_at = now() - interval '1 second'`)
		}
		if worked, err := o.Work(ctx); err != nil || !worked {
			t.Fatalf("worked %v, %v", worked, err)
		}
		rs := records(t, brokers, prod, prefix)[contract.TopicErasureOutcomes]
		if sent++; len(rs) != sent {
			t.Fatalf("%d answers, want %d", len(rs), sent)
		}
		_ = answers(t, rs[sent-1:], rep, "pfbid0DemoA", "ahmad.demo")
		m := &lifecyclev1.ErasureOutcome{}
		if err := proto.Unmarshal(rs[sent-1].Value, m); err != nil {
			t.Fatal(err)
		}
		slices.Sort(m.SubjectAliases)
		return strings.TrimPrefix(m.Result.String(), "ERASURE_RESULT_") + " " + strings.Join(m.SubjectAliases, " ")
	}
	if got := answer(rep); got != "DONE fb:account:100000000000003 fb:account:pfbid0DemoB" {
		t.Errorf("answer: %s", got)
	}
	if got := answer(rep, "fb:account:pfbid0DemoB"); got != "DONE fb:account:100000000000003" {
		t.Errorf("sent again with one of them: %s", got)
	}
	if got := answer(rep, "fb:account:pfbid0DemoB", "fb:account:100000000000003"); got != "DONE " {
		t.Errorf("sent again with both: %s", got)
	}
	taken := gdpr.NewReplacement()
	exec(t, db, `INSERT INTO suppression (subject_type, subject_key, replacement_id) VALUES ('author', 'ab', $1)`, taken)
	if got := answer(taken, "fb:account:pfbid0DemoB"); got != "REFUSED " {
		t.Errorf("sent again with another's replacement: %s", got)
	}
}

// What is due, and what it says, from the requests and the sweeps stored.
func TestErasureOutcomesDue(t *testing.T) {
	db := testenv.Postgres(t)
	brokers, prefix := testenv.Kafka(t), testenv.TopicPrefix()
	ctx := context.Background()
	prod := newProducer(t, brokers, prefix)
	pub := &contract.Publisher{DB: db, Producer: prod, Meta: backfillMeta, Production: true}
	add := func(id, source, status, created, rawDone string, held bool) {
		t.Helper()
		exec(t, db, `INSERT INTO erasure_requests (id, subject_type, source, request_id, author_key, input, status, created_at, completed_at, raw_done_at, held)
			VALUES (gen_random_uuid(), 'account', $1, $2, decode(md5(random()::text), 'hex'), '{}', $3, now() - $4::interval,
				CASE WHEN $3 = 'done' THEN now() END, now() - nullif($5, '')::interval, $6)`, source, id, status, created, rawDone, held)
	}
	add("er-1", "lifecycle", "done", "1 hour", "0", false)         // only the sweep of two hours ago changed a file
	add("er-2", "lifecycle", "done", "3 hours", "0", false)        // that sweep ran after it came
	add("er-3", "lifecycle", "done", "1 hour", "", true)           // no sweep yet
	add("er-4", "lifecycle", "failed", "1 hour", "", true)         // given up: no reason fits
	add("er-5", "lifecycle", "pending", "1 hour", "", true)        // not over
	add("er-6", "lifecycle", "done", "1 hour", "0", true)          // shares its reference
	add("er-6", "lifecycle", "pending", "1 hour", "", true)        // with one not over
	add("", "lifecycle", "done", "1 hour", "0", true)              // no reference to answer
	add("er-api", "api", "done", "1 hour", "0", true)              // not the platform's
	add("er:account:9", "lifecycle", "done", "9 hours", "0", true) // refused by the contract: never holds the others up
	exec(t, db, `INSERT INTO raw_erasure_sweeps (started_at, finished_at, lines_rewritten) VALUES (now() - interval '2 hours', now() - interval '2 hours', 1),
		(now() - interval '1 minute', now(), 0)`)

	due := func(o *contract.ErasureOutcomes) []string {
		t.Helper()
		before := len(records(t, brokers, prod, prefix)[contract.TopicErasureOutcomes])
		if _, err := o.Work(ctx); err == nil || !strings.Contains(err.Error(), "fails the contract's checks") || strings.Contains(err.Error(), "account:9") {
			t.Errorf("error %v", err)
		}
		got := answers(t, records(t, brokers, prod, prefix)[contract.TopicErasureOutcomes][before:])
		slices.Sort(got)
		return got
	}
	if got := due(&contract.ErasureOutcomes{Pub: pub, Mode: gdpr.ModeApply, Raw: true}); !slices.Equal(got, []string{"er-1 NOTHING_HELD", "er-2 DONE"}) {
		t.Errorf("sent %q", got)
	}
	// A sweep still running that changed a file.
	exec(t, db, `UPDATE erasure_requests SET outcome_sent_at = NULL WHERE request_id = 'er-1'`)
	exec(t, db, `INSERT INTO raw_erasure_sweeps (lines_dropped) VALUES (1)`)
	if got := due(&contract.ErasureOutcomes{Pub: pub, Mode: gdpr.ModeApply, Raw: true}); !slices.Equal(got, []string{"er-1 DONE"}) {
		t.Errorf("sent %q", got)
	}
	// No raw files are kept: nothing waits for a sweep.
	exec(t, db, `UPDATE erasure_requests SET outcome_sent_at = NULL WHERE request_id = 'er-2'`)
	if got := due(&contract.ErasureOutcomes{Pub: pub, Mode: gdpr.ModeApply}); !slices.Equal(got, []string{"er-2 NOTHING_HELD", "er-3 DONE"}) {
		t.Errorf("sent %q", got)
	}
}
