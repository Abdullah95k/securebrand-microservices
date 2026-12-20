package graphql_test

import (
	"context"
	"encoding/json"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/abdullah95k/securebrand-microservices/internal/fb/fbtest"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/graphql"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/parse"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/transport"
)

type bodies struct {
	transport.Doer
	mu  *sync.Mutex
	got *[]string
}

func (b bodies) Do(ctx context.Context, req *transport.Request) (*transport.Response, error) {
	if strings.HasSuffix(req.URL, "/api/graphql/") {
		b.mu.Lock()
		*b.got = append(*b.got, string(req.Body))
		b.mu.Unlock()
	}
	return b.Doer.Do(ctx, req)
}

// Each identity sends its own screen: the dpr parameter and the scale
// variable of the comment and timeline queries are its fingerprint's pixel
// ratio, the same on every request.
func TestRequestsCarryTheIdentitysScreen(t *testing.T) {
	var mu sync.Mutex
	var got []string
	env := fbtest.New(t, fbtest.Options{Doers: func(transport.Options) (transport.Doer, error) {
		return bodies{Doer: transport.NewStd(10 * time.Second), mu: &mu, got: &got}, nil
	}})
	ctx := context.Background()
	id, _ := env.Pool.Acquire(ctx, "direct")
	defer env.Pool.Release(id)
	if dpr := id.DPR(); !slices.Contains([]float64{1, 1.5, 2}, dpr) {
		t.Fatalf("a chrome_146 (Windows) identity has a %v screen", dpr)
	}
	p := env.World.Pages()[0]
	if _, err := env.Loader.Bootstrap(ctx, id, env.HTTP.URL+"/"+p.Vanity); err != nil {
		t.Fatal(err)
	}
	for _, r := range []graphql.Request{
		{Query: "timeline", Vars: map[string]any{"page_id": p.ID, "count": 3}},
		{Query: "comments", Vars: map[string]any{"feedback_id": parse.FeedbackID(p.Posts[0].ID)}},
		{Query: "replies", Vars: map[string]any{"feedback_id": parse.FeedbackID(p.Posts[0].ID), "expansion_token": "x"}},
	} {
		if _, err := env.GQL.Do(ctx, id, r); err != nil {
			t.Fatalf("%s: %v", r.Query, err)
		}
	}
	if len(got) != 3 {
		t.Fatalf("%d GraphQL requests, want 3", len(got))
	}
	want := strconv.FormatFloat(id.DPR(), 'f', -1, 64)
	for _, b := range got {
		f, err := url.ParseQuery(b)
		if err != nil {
			t.Fatal(err)
		}
		var vars struct {
			Scale json.Number `json:"scale"`
		}
		if err := json.Unmarshal([]byte(f.Get("variables")), &vars); err != nil {
			t.Fatal(err)
		}
		if f.Get("dpr") != want || vars.Scale.String() != want {
			t.Fatalf("%s: dpr %q, scale %q; want %s for the identity's screen", f.Get("fb_api_req_friendly_name"), f.Get("dpr"), vars.Scale, want)
		}
	}
}
