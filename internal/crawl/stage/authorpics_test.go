package stage

import (
	"context"
	"testing"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/emit"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/parse"
	"github.com/abdullah95k/securebrand-microservices/internal/gdpr"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
)

// Commenters' pictures (D-097) are queued once per picture: a repeat on the
// same page, a picture already downloaded, a redacted comment and an erased
// author are left out, a picture whose download failed is tried again, and
// nothing is queued with the switch off.
func TestAuthorPicturesQueueEachPictureOnce(t *testing.T) {
	d, _ := workerDeps(t)
	db := testenv.Postgres(t)
	ctx := context.Background()
	key := []byte("synthetic-hmac-key")
	sup := gdpr.NewSuppression(nil)
	sup.Add(gdpr.AuthorKey(key, "105"), 0)
	sup.Add(nil, 106)
	d.DB = db
	d.Cfg = &config.Config{}
	d.Cfg.Privacy.DownloadAuthorAvatars = true
	d.Emit = &emit.Emitter{Producer: d.Producer, HMACKey: key, Suppression: sup}

	pic := func(n string) string { return "https://scontent.example/v/t39/" + n + "_n.jpg?stp=c0&oe=AAAA" }
	comment := func(author, url string) parse.CommentBundle {
		return parse.CommentBundle{Comment: &fbv1.Comment{CommentId: 1, PostId: 2, PageId: 9,
			Author: &fbv1.Author{Id: author, AvatarUrl: url, AuthorKey: gdpr.AuthorKey(key, author)}}}
	}
	cs := []parse.CommentBundle{
		comment("101", pic("a")), // new
		comment("101", pic("a")), // the same picture again
		comment("102", pic("b")), // downloaded already
		comment("103", pic("c")), // failed before: tried again
		comment("105", pic("e")), // erased author
		comment("106", pic("f")), // erased account
		comment("107", ""),       // no picture (pseudonymised)
	}
	red := comment("104", pic("d"))
	red.Comment.Redacted = true
	cs = append(cs, red)

	for status, n := range map[string]string{"ready": "b", "failed": "c"} {
		m := parse.AuthorPicture(&fbv1.Author{Id: "1", AvatarUrl: pic(n)})
		if _, err := db.Exec(ctx, `INSERT INTO media (media_id, fb_media_id, variant, kind, owner_type, status)
			VALUES ($1, $2, 'profile', 'profile_pic', 'account', $3)`, m.MediaId, m.FbMediaId, status); err != nil {
			t.Fatal(err)
		}
	}
	b := d.Producer.NewBatch()
	n, err := d.authorPictures(ctx, b, postTask("job-pics", 2), emit.Source{JobID: "job-pics"}, cs)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Fatalf("queued %d pictures, want 2 (a new one and a failed one)", n)
	}

	d.Cfg.Privacy.DownloadAuthorAvatars = false
	if n, err := d.authorPictures(ctx, b, postTask("job-pics", 2), emit.Source{JobID: "job-pics"}, cs); err != nil || n != 0 {
		t.Fatalf("switched off: queued %d, %v", n, err)
	}
}
