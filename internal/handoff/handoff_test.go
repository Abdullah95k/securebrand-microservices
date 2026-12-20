package handoff

import (
	"context"
	"testing"
	"time"

	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	discoveryv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/discovery/v1"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/abdullah95k/securebrand-microservices/internal/contract"
	"github.com/abdullah95k/securebrand-microservices/internal/mentions"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
)

// Synthetic accounts only.
var meta = contract.Meta{Collector: "fbs", CollectorVersion: "test", Acquisition: contentv1.Acquisition_ACQUISITION_SCRAPED_LOGGED_OUT}

// fromYouTube is the contract's sample: a Facebook link in a YouTube
// channel's About panel.
func fromYouTube() *discoveryv1.Candidate {
	return &discoveryv1.Candidate{EventId: "evt-cand-0001", TargetPlatform: "fb",
		Account: &contentv1.AccountRef{Platform: "fb", Handle: "fake.other", Url: "https://www.facebook.com/fake.other"},
		FoundAt: timestamppb.Now(), FoundBy: "yts", SourcePlatform: "yt", Source: discoveryv1.Source_SOURCE_PROFILE_LINK,
		Evidence: []*discoveryv1.Evidence{{ContentId: "yt:account:UCfake0000000000000001",
			Url: "https://www.youtube.com/@fake_channel_1/about", Via: "about_panel", Keyword: "بغداد"}},
		Outcome: discoveryv1.Outcome_OUTCOME_PENDING}
}

// Candidates aimed at Facebook join the mentions flow with the collector
// as their source and how it found them; the rest are skipped.
func TestIntake(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	in := &Intake{DB: db, HMACKey: []byte("test-key"), Weight: 5}
	take := func(c *discoveryv1.Candidate, want string) {
		t.Helper()
		if got, err := in.Take(ctx, c); err != nil || got != want {
			t.Fatalf("%v: %q %v, want %q", c.GetAccount(), got, err, want)
		}
	}
	take(fromYouTube(), "new")
	take(fromYouTube(), "counted")
	a, err := mentions.Get(ctx, db, "v:fake.other")
	if err != nil || a.Source != "yts" || !a.InQueue || a.Mentions != 2 || a.Keyword == nil || *a.Keyword != "بغداد" ||
		a.EvidenceURL == nil || *a.EvidenceURL != "https://www.youtube.com/@fake_channel_1/about" {
		t.Fatalf("%+v %v", a, err)
	}
	var found string
	if err := db.QueryRow(ctx, `SELECT found_source FROM checked_accounts WHERE account_ref = 'v:fake.other'`).Scan(&found); err != nil ||
		found != "SOURCE_PROFILE_LINK" {
		t.Fatalf("found_source %q %v", found, err)
	}

	byID := fromYouTube()
	byID.Account = &contentv1.AccountRef{Platform: "fb", NativeId: "100064000000777"}
	byID.FoundBy = "API"
	take(byID, "new")
	if a, err := mentions.Get(ctx, db, "id:100064000000777"); err != nil || a.Source != "contract" {
		t.Fatalf("by id: %+v %v", a, err)
	}

	other := fromYouTube()
	other.TargetPlatform = "ig"
	take(other, "skipped")
	own := fromYouTube()
	own.FoundBy = "fbs"
	take(own, "skipped")
	decided := fromYouTube()
	decided.Outcome = discoveryv1.Outcome_OUTCOME_ADDED
	take(decided, "skipped")
	empty := fromYouTube()
	empty.Account = &contentv1.AccountRef{Platform: "fb"}
	take(empty, "invalid")
	elsewhere := fromYouTube()
	elsewhere.Account = &contentv1.AccountRef{Platform: "yt", Handle: "fake.other"}
	take(elsewhere, "invalid")
}

func TestResultAndSource(t *testing.T) {
	for _, c := range []struct {
		d       Decision
		outcome discoveryv1.Outcome
		scope   contentv1.CollectionScope
		src     discoveryv1.Source
	}{
		{Decision{Status: mentions.StatusListed, Added: true, Source: mentions.SourceMention, Vias: []string{"author", "tag"}},
			discoveryv1.Outcome_OUTCOME_ADDED, contentv1.CollectionScope_COLLECTION_SCOPE_FULL, discoveryv1.Source_SOURCE_TAG},
		{Decision{Status: mentions.StatusListed, Source: mentions.SourceMention, Vias: []string{"coauthor", "tag"}},
			discoveryv1.Outcome_OUTCOME_ALREADY_LISTED, contentv1.CollectionScope_COLLECTION_SCOPE_FULL, discoveryv1.Source_SOURCE_COAUTHOR},
		{Decision{Status: mentions.StatusPrivate, Source: mentions.SourceMention, Vias: []string{"author"}},
			discoveryv1.Outcome_OUTCOME_SECOND_LIST, contentv1.CollectionScope_COLLECTION_SCOPE_PROFILE_ONLY, discoveryv1.Source_SOURCE_COMMENTER},
		{Decision{Status: mentions.StatusUnavailable, Source: "yts", Found: "SOURCE_PROFILE_LINK"},
			discoveryv1.Outcome_OUTCOME_UNAVAILABLE, contentv1.CollectionScope_COLLECTION_SCOPE_UNSPECIFIED, discoveryv1.Source_SOURCE_PROFILE_LINK},
		{Decision{Status: mentions.StatusPublic, Source: "igs", Found: "SOURCE_LINK_IN_CONTENT"},
			discoveryv1.Outcome_OUTCOME_PENDING, contentv1.CollectionScope_COLLECTION_SCOPE_UNSPECIFIED, discoveryv1.Source_SOURCE_LINK_IN_CONTENT},
		{Decision{Status: mentions.StatusPublic, Added: true, Source: "some-tool"},
			discoveryv1.Outcome_OUTCOME_ADDED, contentv1.CollectionScope_COLLECTION_SCOPE_FULL, discoveryv1.Source_SOURCE_PROFILE_LINK},
		{Decision{Status: mentions.StatusPrivate, Source: mentions.SourceMention, Vias: []string{"link", "share"}},
			discoveryv1.Outcome_OUTCOME_SECOND_LIST, contentv1.CollectionScope_COLLECTION_SCOPE_PROFILE_ONLY, discoveryv1.Source_SOURCE_SHARE},
	} {
		outcome, scope, _ := Result(c.d)
		src, _ := Source(c.d)
		if outcome != c.outcome || scope != c.scope || src != c.src {
			t.Errorf("%+v: %v %v %v", c.d, outcome, scope, src)
		}
	}
}

// Every decision in the list goes out once, with what fbs read of the
// account; a changed decision goes out again; an unchecked account waits.
func TestOutcomes(t *testing.T) {
	db := testenv.Postgres(t)
	brokers := testenv.Kafka(t)
	prefix := testenv.TopicPrefix()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	prod, err := kafka.NewProducer(kafka.ClientConfig{Brokers: brokers, TopicPrefix: prefix})
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	defer func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer ccancel()
		_, _ = kadm.NewClient(prod.Client()).DeleteTopics(cctx, prefix+contract.TopicCandidate)
	}()
	if _, err := db.Exec(ctx, `
		INSERT INTO pages (page_id, name, kind, verified, profile_pic_url, scope, relevance_score, relevance_rules)
		VALUES (100000000000901, 'Priv Person', 'profile', false, 'https://example.org/p.jpg', 'profile_only', 5, '{phone-964,place-basra}');
		INSERT INTO checked_accounts (account_ref, account_id, kind, source, status, reason, vias, mentions, pages,
			first_seen_at, last_seen_at, in_queue, checked_at, first_post_id, first_comment_id)
		VALUES ('v:priv.person', 100000000000901, 'profile', 'mention', 'private', 'no_public_posts', '{author}', 3, 2,
			now() - interval '1 day', now(), false, now(), 900001, 500001),
		       ('v:waiting.one', NULL, 'unknown', 'mention', 'unchecked', NULL, '{tag}', 1, 1, now(), now(), true, NULL, NULL, NULL);
		INSERT INTO checked_accounts (account_ref, kind, source, status, found_source, first_seen_at, last_seen_at, in_queue, checked_at)
		VALUES ('v:gone.page', 'unknown', 'yts', 'unavailable', 'SOURCE_PROFILE_LINK', now(), now(), false, now())`); err != nil {
		t.Fatal(err)
	}
	pub := &contract.Publisher{DB: db, Producer: prod, Meta: meta, Production: true}
	out := &Outcomes{DB: db, Pub: pub}
	if more, err := out.Work(ctx); err != nil || more {
		t.Fatalf("first: %v %v", more, err)
	}
	var unsent int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM checked_accounts
		WHERE decided_at IS NOT NULL AND (outcome_sent_at IS NULL OR outcome_sent_at < decided_at)`).Scan(&unsent); err != nil || unsent != 0 {
		t.Fatalf("unsent %d %v", unsent, err)
	}
	// Nothing changed: nothing goes out.
	if more, err := out.Work(ctx); err != nil || more {
		t.Fatalf("again: %v %v", more, err)
	}
	// A recheck finds the private account gone: its decision goes out again.
	if err := mentions.RecordNotPublic(ctx, db, "v:priv.person", mentions.Verdict{Status: mentions.StatusUnavailable, Reason: "not_found",
		Kind: mentions.KindProfile, ID: 100000000000901}, time.Hour); err != nil {
		t.Fatal(err)
	}
	if _, err := out.Work(ctx); err != nil {
		t.Fatal(err)
	}

	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(prefix+contract.TopicCandidate),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	var got []*discoveryv1.Candidate
	keys := map[string]int{}
	for len(got) < 3 {
		fs := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("timed out with %d", len(got))
		}
		fs.EachRecord(func(r *kgo.Record) {
			var c discoveryv1.Candidate
			if err := proto.Unmarshal(r.Value, &c); err != nil {
				t.Fatal(err)
			}
			got = append(got, &c)
			keys[string(r.Key)]++
		})
	}
	if len(got) != 3 || keys["fb:priv.person"] != 2 || keys["fb:gone.page"] != 1 {
		t.Fatalf("keys %v", keys)
	}
	var priv, gone, again *discoveryv1.Candidate
	for _, c := range got {
		switch {
		case c.Account.Handle == "gone.page":
			gone = c
		case priv == nil:
			priv = c
		default:
			again = c
		}
	}
	if priv.Outcome != discoveryv1.Outcome_OUTCOME_SECOND_LIST || priv.Scope != contentv1.CollectionScope_COLLECTION_SCOPE_PROFILE_ONLY ||
		!priv.GetIsPrivate() || priv.Source != discoveryv1.Source_SOURCE_COMMENTER || priv.FoundBy != "fbs" || priv.SourcePlatform != "fb" ||
		priv.Account.DisplayName != "Priv Person" || priv.Account.NativeId != "100000000000901" || priv.Account.PictureUrl == "" ||
		priv.Evidence[0].ContentId != "fb:comment:500001" || priv.Evidence[0].Sightings != 3 || priv.OutcomeReason != "no_public_posts" {
		t.Errorf("private: %v", priv)
	}
	if r := priv.Relevance; !r.GetRelevant() || r.GetScore() != 5 || len(r.MatchedRules) != 2 || gone.Relevance != nil {
		t.Errorf("relevance: %v, %v", r, gone.Relevance)
	}
	if again.Outcome != discoveryv1.Outcome_OUTCOME_UNAVAILABLE || again.EventId == priv.EventId {
		t.Errorf("recheck: %v", again)
	}
	if gone.Outcome != discoveryv1.Outcome_OUTCOME_UNAVAILABLE || gone.FoundBy != "yts" || gone.SourcePlatform != "yt" ||
		gone.Source != discoveryv1.Source_SOURCE_PROFILE_LINK {
		t.Errorf("candidate: %v", gone)
	}
}
