package rawsink

import (
	"bytes"
	"context"
	"encoding/hex"
	"io"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"
	"github.com/minio/minio-go/v7"

	"github.com/abdullah95k/securebrand-microservices/internal/fb/detect"
	"github.com/abdullah95k/securebrand-microservices/internal/gdpr"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/s3x"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
)

func testS3(t *testing.T) *minio.Client {
	t.Helper()
	srv := httptest.NewServer(gofakes3.New(s3mem.New()).Server())
	t.Cleanup(srv.Close)
	u, _ := url.Parse(srv.URL)
	s3, err := s3x.Open(context.Background(), u.Host, "k", "secretsecret", "us-east-1", false, "raw")
	if err != nil {
		t.Fatal(err)
	}
	return s3
}

func putRaw(t *testing.T, s3 *minio.Client, key string, lines ...string) {
	t.Helper()
	b, err := zstdEncode([]byte(strings.Join(lines, "\n") + "\n"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.HasSuffix(key, ".txt") {
		b = []byte(strings.Join(lines, "\n"))
	}
	if _, err := s3.PutObject(context.Background(), "raw", key, bytes.NewReader(b), int64(len(b)), minio.PutObjectOptions{}); err != nil {
		t.Fatal(err)
	}
}

// getRaw returns an object's lines, or nil when it is gone.
func getRaw(t *testing.T, s3 *minio.Client, key string) []string {
	t.Helper()
	o, err := s3.GetObject(context.Background(), "raw", key, minio.GetObjectOptions{})
	if err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(o)
	if minio.ToErrorResponse(err).Code == "NoSuchKey" {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	if strings.HasSuffix(key, ".txt") {
		return []string{string(b)}
	}
	p, err := zstdDecode(b)
	if err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimSuffix(string(p), "\n"), "\n")
}

func line(body string) string {
	return `{"at":"2026-12-20T10:00:00Z","query":"Q","class":"ok","body":` + body + `}`
}

func htmlLine(text string) string {
	return `{"at":"2026-12-20T10:00:00Z","query":"Q","class":"login_wall","text":"` + text + `"}`
}

// The sweep rewrites, in place, the raw files written before it that name
// an erased account, once per request, only in apply mode.
func TestSweepCleansRawFiles(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	s3 := testS3(t)
	key := []byte(testKey)

	named := line(`{"author":{"__typename":"User","id":"` + erasedID + `","name":"Synthetic Person"},"text":"kept as written"}`)
	other := line(`{"author":{"__typename":"User","id":"` + otherID + `","name":"Other Person"}}`)
	const (
		mixed   = "fbs/keep/failures/Q/2026/12/20/10/pod-000001.jsonl.zst"
		onlyWeb = "fbs/30d/all/Q/2026/12/20/10/pod-000002.jsonl.zst"
		clean   = "fbs/keep/sample/Q/2026/12/20/10/pod-000003.jsonl.zst"
		outside = "other/Q/pod-000004.jsonl.zst"
		broken  = "fbs/keep/failures/Q/2026/12/20/10/notes.txt"
	)
	putRaw(t, s3, mixed, named, other)
	putRaw(t, s3, onlyWeb, htmlLine(`<html>`+erasedID+`</html>`))
	putRaw(t, s3, clean, other)
	putRaw(t, s3, outside, named)
	putRaw(t, s3, broken, "not zstd "+erasedID)
	time.Sleep(1100 * time.Millisecond) // the files are older than the sweep, to the second

	// The erased person, and a request finished an hour ago.
	for _, k := range [][]byte{gdpr.AuthorKey(key, erasedID)} {
		if _, err := db.Exec(ctx, `INSERT INTO suppression (subject_type, subject_key, replacement_id) VALUES ('author', $1, $2)`,
			hex.EncodeToString(k), rep); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(ctx, `INSERT INTO erasure_requests (id, subject_type, input, status, completed_at, source)
		VALUES (gen_random_uuid(), 'account', '{}', 'done', now() - interval '1 hour', 'lifecycle')`); err != nil {
		t.Fatal(err)
	}
	w := &Sweeper{DB: db, S3: s3, Bucket: "raw", Prefix: "fbs", Key: key, Mode: gdpr.ModeRecord, Every: 24 * time.Hour,
		BytesPerSecond: 5_000_000}

	// Record mode counts, and changes nothing.
	if err := w.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if got := getRaw(t, s3, mixed); len(got) != 2 || got[0] != named {
		t.Fatalf("record mode changed a file: %v", got)
	}
	var sweeps int
	_ = db.QueryRow(ctx, `SELECT count(*) FROM raw_erasure_sweeps`).Scan(&sweeps)
	if sweeps != 0 {
		t.Fatal("record mode started a sweep")
	}

	w.Mode = gdpr.ModeApply
	if err := w.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	got := getRaw(t, s3, mixed)
	if len(got) != 2 || got[1] != other || strings.Contains(got[0], erasedID) || strings.Contains(got[0], "Synthetic Person") ||
		!strings.Contains(got[0], rep) || !strings.Contains(got[0], "kept as written") {
		t.Errorf("rewritten file: %v", got)
	}
	if got := getRaw(t, s3, onlyWeb); got != nil {
		t.Errorf("a file of one page load naming the person is kept: %v", got)
	}
	if got := getRaw(t, s3, clean); len(got) != 1 || got[0] != other {
		t.Errorf("clean file: %v", got)
	}
	if got := getRaw(t, s3, outside); len(got) != 1 || got[0] != named {
		t.Errorf("a file outside fbs's folders was changed: %v", got)
	}
	if got := getRaw(t, s3, broken); len(got) != 1 || !strings.HasPrefix(got[0], "not zstd") {
		t.Errorf("an unreadable file was changed: %v", got)
	}
	var scanned, rewritten, removed, failed, linesRewritten, linesDropped int64
	var finished *time.Time
	if err := db.QueryRow(ctx, `SELECT objects_scanned, objects_rewritten, objects_removed, objects_failed, lines_rewritten, lines_dropped, finished_at
		FROM raw_erasure_sweeps`).Scan(&scanned, &rewritten, &removed, &failed, &linesRewritten, &linesDropped, &finished); err != nil {
		t.Fatal(err)
	}
	if scanned != 4 || rewritten != 1 || removed != 1 || failed != 1 || linesRewritten != 1 || linesDropped != 1 || finished == nil {
		t.Errorf("counts %d %d %d %d %d %d, finished %v", scanned, rewritten, removed, failed, linesRewritten, linesDropped, finished)
	}
	var waiting int
	_ = db.QueryRow(ctx, `SELECT count(*) FROM erasure_requests WHERE raw_done_at IS NULL`).Scan(&waiting)
	if waiting != 0 {
		t.Error("the request is not marked done")
	}

	// Nothing waits: no new sweep. A new request waits for the interval.
	putRaw(t, s3, mixed, named)
	if _, err := db.Exec(ctx, `INSERT INTO erasure_requests (id, subject_type, input, status, completed_at, source)
		VALUES (gen_random_uuid(), 'account', '{}', 'done', now(), 'lifecycle')`); err != nil {
		t.Fatal(err)
	}
	if err := w.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	_ = db.QueryRow(ctx, `SELECT count(*) FROM raw_erasure_sweeps`).Scan(&sweeps)
	if sweeps != 1 || getRaw(t, s3, mixed)[0] != named {
		t.Errorf("a second sweep within the interval: %d sweeps", sweeps)
	}
}

// A sweep cut short goes on from its cursor, and leaves files written
// after it started alone.
func TestSweepResumes(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	s3 := testS3(t)
	key := []byte(testKey)
	named := line(`{"id":"` + erasedID + `","name":"Synthetic Person"}`)
	const (
		a = "raw-failures/Q/2026/12/20/10/pod-000001.jsonl.zst" // before the cursor
		b = "raw-sample/Q/2026/12/20/10/pod-000002.jsonl.zst"
		c = "raw/Q/2026/12/20/10/pod-000003.jsonl.zst"
	)
	for _, k := range []string{a, b, c} {
		putRaw(t, s3, k, named)
	}
	if _, err := db.Exec(ctx, `INSERT INTO suppression (subject_type, subject_key, replacement_id) VALUES ('author', $1, $2)`,
		hex.EncodeToString(gdpr.AuthorKey(key, erasedID)), rep); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO raw_erasure_sweeps (started_at, cursor) VALUES (now() + interval '1 minute', $1)`, a); err != nil {
		t.Fatal(err)
	}
	w := &Sweeper{DB: db, S3: s3, Bucket: "raw", Key: key, Mode: gdpr.ModeApply, Every: 24 * time.Hour, BytesPerSecond: 5_000_000}
	if err := w.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if got := getRaw(t, s3, a); got[0] != named {
		t.Error("a file before the cursor was read again")
	}
	for _, k := range []string{b, c} {
		if got := getRaw(t, s3, k); strings.Contains(got[0], erasedID) {
			t.Errorf("%s not cleaned: %v", k, got)
		}
	}

	// A sweep that started before the files were written leaves them.
	for _, k := range []string{a, b, c} {
		putRaw(t, s3, k, named)
	}
	if _, err := db.Exec(ctx, `INSERT INTO raw_erasure_sweeps (started_at) VALUES (now() - interval '1 hour')`); err != nil {
		t.Fatal(err)
	}
	if err := w.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{a, b, c} {
		if got := getRaw(t, s3, k); got[0] != named {
			t.Errorf("%s written after the sweep started was changed", k)
		}
	}
}

// Crawlers clean a response before keeping it.
func TestCaptureCleans(t *testing.T) {
	s3 := testS3(t)
	sink := New(s3, "raw")
	sink.Prefix = "fbs"
	sink.Scrub = testScrubber()
	ctx := context.Background()
	sink.Capture(ctx, Response{Query: "Q", Class: detect.SchemaDrift,
		Body: []byte(`{"author":{"__typename":"User","id":"` + erasedID + `","name":"Synthetic Person"},"text":"as written"}`)})
	sink.Capture(ctx, Response{Query: "Q", Class: detect.LoginWall, Body: []byte(`<html>` + erasedID + `</html>`)})
	sink.FlushAll(ctx)
	var keys []string
	for o := range s3.ListObjects(ctx, "raw", minio.ListObjectsOptions{Prefix: "fbs/", Recursive: true}) {
		keys = append(keys, o.Key)
	}
	if len(keys) != 1 {
		t.Fatalf("objects %v", keys)
	}
	got := getRaw(t, s3, keys[0])
	if len(got) != 1 || strings.Contains(got[0], erasedID) || strings.Contains(got[0], "Synthetic Person") ||
		!strings.Contains(got[0], rep) || !strings.Contains(got[0], "as written") {
		t.Errorf("kept %v", got)
	}
}
