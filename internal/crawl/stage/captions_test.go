package stage

import (
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/parse"
	"github.com/abdullah95k/securebrand-microservices/internal/store"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
)

// Captions are read once, also when Facebook gives the video another
// creation time than it is stored under.
func TestStoredCaptionsOfAPostReadWithAnotherTime(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	if _, err := store.EnsurePartitions(ctx, db, now, store.PartitionWindow{MonthsBack: 2, MonthsAhead: 1, DaysBack: 1, DaysAhead: 1}); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		`INSERT INTO posts (post_created_at, post_id, page_id, post_type, content_hash, first_seen_at, last_seen_at, captions, captions_state)
			SELECT $1, n, 7, 'video', '\x01', $1, $1, '[{"locale":"ar_AR","text":"kept"}]', 'fetched' FROM generate_series(1, 2) n`,
		`INSERT INTO post_index (post_id, page_id, post_created_at) VALUES (1, 7, $1)`,
	} {
		if _, err := db.Exec(ctx, q, now); err != nil {
			t.Fatal(err)
		}
	}
	due := []parse.PostBundle{
		{Post: &fbv1.Post{PostId: 1, CreatedAt: timestamppb.New(now.Add(-26 * time.Hour))}},
		{Post: &fbv1.Post{PostId: 2, CreatedAt: timestamppb.New(now)}}, // not in post_index
		{Post: &fbv1.Post{PostId: 3, CreatedAt: timestamppb.New(now)}},
	}
	got := (&Deps{DB: db}).storedCaptions(ctx, due)
	if len(got) != 2 || got[1].state != "fetched" || len(got[1].tracks) != 1 || got[1].tracks[0].Text != "kept" || got[2].state != "fetched" {
		t.Fatalf("stored captions: %+v", got)
	}
}

func TestCaptionText(t *testing.T) {
	srt := "\ufeff1\r\n00:00:00,000 --> 00:00:02,500\r\nFirst line\r\n\r\n2\r\n00:00:02,500 --> 00:00:05,000\r\n<i>Second</i> line\r\nSecond line\r\n"
	if got := captionText([]byte(srt)); got != "First line\nSecond line" {
		t.Fatalf("srt: %q", got)
	}
	vtt := "WEBVTT\n\nNOTE synthetic\n\n00:00.000 --> 00:02.000 align:start\n<c.yellow>One</c>\n\n00:02.000 --> 00:04.000\nTwo\n"
	if got := captionText([]byte(vtt)); got != "One\nTwo" {
		t.Fatalf("vtt: %q", got)
	}
	if got := captionText([]byte("<!DOCTYPE html><html><body>Log in to continue</body></html>")); got != "" {
		t.Fatalf("a login page read as captions: %q", got)
	}
}
