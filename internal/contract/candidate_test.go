package contract

import (
	"context"
	"testing"
	"time"

	discoveryv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/discovery/v1"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
)

// A page's links elsewhere, and links in posts and comments, become
// candidates for the other platforms' collectors: each account once per
// item, links to posts and videos and to networks with no collector left
// out, a redacted comment's links too. Synthetic accounts only.
func TestCandidatesFromLinks(t *testing.T) {
	page := &fbv1.Page{Obs: obs(), PageId: 100064000000001, Url: "https://www.facebook.com/examplepage",
		SocialLinks: []*fbv1.SocialLink{
			{Network: "instagram", Url: "https://www.instagram.com/fake_brand/", Handle: "fake_brand"},
			{Network: "youtube", Url: "https://www.youtube.com/channel/UCfake000000000000000001", Handle: "UCfake000000000000000001"},
			{Network: "x", Url: "https://x.com/fake_brand", Handle: "fake_brand"},
		}}
	post := samplePost()
	post.Text += " watch instagram.com/Fake_Brand and https://www.tiktok.com/@fake.tok/video/7300000000000000001 or https://youtu.be/abc"
	post.Links = append(post.Links, &fbv1.LinkAttachment{Url: "https://l.facebook.com/l.php?u=https%3A%2F%2Fwww.instagram.com%2Ffake_brand%2F&h=x"})
	comment := sampleComment(0)
	comment.Text = "from Basra, see https://www.youtube.com/@FakeChannel"
	redacted := sampleComment(0)
	redacted.CommentId, redacted.Redacted, redacted.Text = 500009, true, "https://www.instagram.com/fake_other"

	evs := Candidates(Batch{Pages: []*fbv1.Page{page}, Posts: []*fbv1.Post{post}, Comments: []*fbv1.Comment{comment, redacted}}, meta)
	got := map[string]*discoveryv1.Candidate{}
	for _, e := range evs {
		c := e.Msg.(*discoveryv1.Candidate)
		if err := Check(e, true); err != nil {
			t.Errorf("%s: %v", e.ID, err)
		}
		if e.Topic != TopicCandidate || c.FoundBy != "fbs" || c.SourcePlatform != "fb" || c.Outcome != discoveryv1.Outcome_OUTCOME_PENDING ||
			c.EventId == "" || c.FoundAt.AsTime() != seen {
			t.Errorf("%s: %v", e.ID, c)
		}
		got[e.Key+"|"+c.Evidence[0].ContentId] = c
	}
	want := map[string]discoveryv1.Source{
		"ig:fake_brand|fb:account:100064000000001":               discoveryv1.Source_SOURCE_PROFILE_LINK,
		"yt:UCfake000000000000000001|fb:account:100064000000001": discoveryv1.Source_SOURCE_PROFILE_LINK,
		"ig:fake_brand|fb:post:900001":                           discoveryv1.Source_SOURCE_LINK_IN_CONTENT, // the shim and the text, once
		"tt:fake.tok|fb:post:900001":                             discoveryv1.Source_SOURCE_LINK_IN_CONTENT,
		"yt:fakechannel|fb:comment:500001":                       discoveryv1.Source_SOURCE_LINK_IN_CONTENT,
	}
	if len(got) != len(want) || len(evs) != len(want) {
		t.Fatalf("got %d events %v, want %v", len(evs), keys(got), want)
	}
	for k, src := range want {
		if c := got[k]; c == nil || c.Source != src {
			t.Errorf("%s: %v", k, c)
		}
	}
	yt := got["yt:UCfake000000000000000001|fb:account:100064000000001"].Account
	if yt.NativeId != "UCfake000000000000000001" || yt.Id != "yt:account:UCfake000000000000000001" || yt.Handle != "" {
		t.Errorf("channel ID: %v", yt)
	}
	if c := got["ig:fake_brand|fb:post:900001"]; c.Account.Handle == "" || c.Evidence[0].Url != post.Permalink ||
		c.Evidence[0].ContentTime.GetAt().AsTime() != seen.Add(-time.Hour) {
		t.Errorf("post evidence: %v", c)
	}
	// Relevance comes from the item the account was seen in: the comment
	// names an Iraqi city, the page shows nothing Iraqi.
	if r := got["yt:fakechannel|fb:comment:500001"].Relevance; len(r.GetMatchedRules()) != 1 || r.MatchedRules[0] != "place-basra" {
		t.Errorf("comment relevance: %v", r)
	}
	if r := got["ig:fake_brand|fb:account:100064000000001"].Relevance; r != nil {
		t.Errorf("page relevance: %v", r)
	}
	// The same sighting read again has the same ID, event ID and hash.
	again := Candidates(Batch{Pages: []*fbv1.Page{page}}, meta)
	if again[0].ID != evs[0].ID || string(again[0].Hash) != string(evs[0].Hash) ||
		again[0].Msg.(*discoveryv1.Candidate).EventId != evs[0].Msg.(*discoveryv1.Candidate).EventId {
		t.Error("a repeat sighting differs")
	}
}

func keys(m map[string]*discoveryv1.Candidate) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	return out
}

func TestFacebookRef(t *testing.T) {
	for _, c := range []struct {
		ref    string
		id     int64
		handle string
		native string
		url    string
	}{
		{"v:fake.page", 0, "fake.page", "", "https://www.facebook.com/fake.page"},
		{"v:fake.page", 100064000000001, "fake.page", "100064000000001", "https://www.facebook.com/fake.page"},
		{"id:100000000000001", 0, "", "100000000000001", "https://www.facebook.com/profile.php?id=100000000000001"},
	} {
		r := FacebookRef(c.ref, c.id)
		if r.Platform != "fb" || r.Handle != c.handle || r.NativeId != c.native || r.Url != c.url ||
			(c.native != "" && r.Id != "fb:account:"+c.native) {
			t.Errorf("%s %d: %v", c.ref, c.id, r)
		}
	}
}

// With contract.candidates on, a batch's candidates go to their own topic,
// once: a repeat is unchanged.
func TestPublisherSendsCandidates(t *testing.T) {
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
		_, _ = kadm.NewClient(prod.Client()).DeleteTopics(cctx, prefix+TopicAccount, prefix+TopicAccountSnapshot, prefix+TopicCandidate)
	}()
	pub := &Publisher{DB: db, Producer: prod, Meta: meta, Production: true, Candidates: true, now: func() time.Time { return seen }}
	page := &fbv1.Page{Obs: obs(), PageId: 100064000000001, Name: "Example Page", Kind: "page", FollowersCount: i64(10),
		Url: "https://www.facebook.com/examplepage", Status: fbv1.PageStatus_PAGE_STATUS_ACTIVE,
		SocialLinks: []*fbv1.SocialLink{{Network: "tiktok", Url: "https://www.tiktok.com/@fake.tok", Handle: "fake.tok"}}}
	b := Batch{Pages: []*fbv1.Page{page}}
	if r := pub.Publish(ctx, b); r.Published != 3 || r.Failed+r.Invalid != 0 { // account, snapshot, candidate
		t.Fatalf("first: %+v", r)
	}
	if r := pub.Publish(ctx, b); r.Unchanged != 3 || r.Published != 0 {
		t.Fatalf("repeat: %+v", r)
	}
	pub.Candidates = false
	page.SocialLinks[0].Handle, page.SocialLinks[0].Url = "fake.other", "https://www.tiktok.com/@fake.other"
	if r := pub.Publish(ctx, b); r.Published != 1 || r.Unchanged != 1 { // the account's links changed; no candidate
		t.Fatalf("candidates off: %+v", r)
	}

	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(prefix+TopicCandidate),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	for n := 0; n < 1; {
		fs := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatal("timed out")
		}
		fs.EachRecord(func(r *kgo.Record) {
			n++
			var c discoveryv1.Candidate
			if err := proto.Unmarshal(r.Value, &c); err != nil || string(r.Key) != "tt:fake.tok" || c.Account.GetHandle() != "fake.tok" ||
				kafka.HeaderValue(r, HeaderType) != "securebrand.discovery.v1.Candidate" {
				t.Errorf("%q %v %v", r.Key, &c, err)
			}
		})
	}
}
