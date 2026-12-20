package rawsink

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/klauspost/compress/zstd"
	"github.com/minio/minio-go/v7"
	"golang.org/x/time/rate"

	"github.com/abdullah95k/securebrand-microservices/internal/gdpr"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
)

// Sweeper cleans erased accounts out of the raw files written before an
// erasure finished (D-098 item e). Crawlers clean what they capture once
// their suppression set has the account (Sink.Scrub), so only the files
// written before a request's second pass need it.
//
// A sweep starts when finished requests wait for it and the last sweep
// finished at least Every ago (or at once, to go on with one cut short).
// It reads every raw file written before it started, rewrites in place
// each that names an erased account (removing it if nothing is left), and
// then marks every request finished before it started as done. It reads
// and writes at most BytesPerSecond, and runs only in apply mode. Logs
// carry counts only.
//
// A file is rewritten in place. The platform's raw bucket (Garage) keeps
// no old versions, so no older copy is left behind in it; the nightly copy
// elsewhere is the platform's to handle.
type Sweeper struct {
	DB *pgxpool.Pool
	S3 *minio.Client
	// Bucket and Prefix are the raw files' (s3.raw_bucket, s3.raw_prefix).
	Bucket, Prefix string
	// Key is privacy.author_hmac_key.
	Key  []byte
	Mode string
	// Every is the least time between two sweeps.
	Every          time.Duration
	BytesPerSecond int
}

// sweep is one row of raw_erasure_sweeps.
type sweep struct {
	id                                  int64
	started                             time.Time
	cursor                              string
	scanned, rewritten, removed, failed int64
	linesRewritten, linesDropped        int64
}

// Folders are the raw folders a sweep reads, in key order.
func (w *Sweeper) Folders() []string {
	var f []string
	if w.Prefix == "" {
		f = []string{"raw/", "raw-failures/", "raw-sample/"}
	} else {
		f = []string{w.Prefix + "/keep/", w.Prefix + "/30d/"}
	}
	sort.Strings(f)
	return f
}

// Tick starts or goes on with a sweep when one is due.
func (w *Sweeper) Tick(ctx context.Context) error {
	var pending int64
	if err := w.DB.QueryRow(ctx, `SELECT count(*) FROM erasure_requests WHERE status = 'done' AND raw_done_at IS NULL`).Scan(&pending); err != nil {
		return err
	}
	metrics.RawErasurePending.Set(float64(pending))
	if w.Mode != gdpr.ModeApply {
		return nil
	}
	sw, err := w.due(ctx, pending)
	if err != nil || sw == nil {
		return err
	}
	// The set as it is now: every account erased before the sweep started,
	// and any erased since.
	supp := gdpr.NewSuppression(w.DB)
	if err := supp.Load(ctx); err != nil {
		return err
	}
	return w.run(ctx, sw, &Scrubber{Key: w.Key, Supp: supp})
}

// due returns the sweep to go on with or start, or nil.
func (w *Sweeper) due(ctx context.Context, pending int64) (*sweep, error) {
	sw := &sweep{}
	err := w.DB.QueryRow(ctx, `SELECT id, started_at, cursor, objects_scanned, objects_rewritten, objects_removed, objects_failed,
			lines_rewritten, lines_dropped
		FROM raw_erasure_sweeps WHERE finished_at IS NULL ORDER BY id LIMIT 1`).
		Scan(&sw.id, &sw.started, &sw.cursor, &sw.scanned, &sw.rewritten, &sw.removed, &sw.failed, &sw.linesRewritten, &sw.linesDropped)
	if err == nil {
		return sw, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	if pending == 0 {
		return nil, nil
	}
	var last *time.Time
	if err := w.DB.QueryRow(ctx, `SELECT max(finished_at) FROM raw_erasure_sweeps`).Scan(&last); err != nil {
		return nil, err
	}
	if last != nil && time.Since(*last) < w.Every {
		return nil, nil
	}
	if err := w.DB.QueryRow(ctx, `INSERT INTO raw_erasure_sweeps DEFAULT VALUES RETURNING id, started_at`).Scan(&sw.id, &sw.started); err != nil {
		return nil, err
	}
	slog.Info("raw erasure: sweep started", "requests", pending)
	return sw, nil
}

func (w *Sweeper) run(ctx context.Context, sw *sweep, sc *Scrubber) error {
	bps := max(w.BytesPerSecond, 1)
	lim := rate.NewLimiter(rate.Limit(bps), bps)
	saved := time.Now()
	for _, folder := range w.Folders() {
		if !strings.HasPrefix(sw.cursor, folder) && sw.cursor > folder {
			continue // read through already
		}
		if err := w.folder(ctx, folder, lim, sc, sw, &saved); err != nil {
			return errors.Join(err, w.save(context.WithoutCancel(ctx), sw))
		}
	}
	return w.finish(ctx, sw)
}

// folder reads one folder from the cursor on.
func (w *Sweeper) folder(ctx context.Context, folder string, lim *rate.Limiter, sc *Scrubber, sw *sweep, saved *time.Time) error {
	ctx, cancel := context.WithCancel(ctx) // stops the listing on an early return
	defer cancel()
	opts := minio.ListObjectsOptions{Prefix: folder, Recursive: true}
	if strings.HasPrefix(sw.cursor, folder) {
		opts.StartAfter = sw.cursor
	}
	for obj := range w.S3.ListObjects(ctx, w.Bucket, opts) {
		if obj.Err != nil {
			return fmt.Errorf("raw erasure: list: %w", obj.Err)
		}
		// Written since the sweep started: cleaned when captured (or by
		// this sweep, before it was cut short).
		if obj.LastModified.Before(sw.started) {
			if err := w.object(ctx, lim, sc, obj, sw); err != nil {
				return err
			}
		}
		sw.cursor = obj.Key
		if time.Since(*saved) > 30*time.Second {
			if err := w.save(ctx, sw); err != nil {
				return err
			}
			*saved = time.Now()
		}
	}
	return ctx.Err()
}

// object cleans one raw file.
func (w *Sweeper) object(ctx context.Context, lim *rate.Limiter, sc *Scrubber, obj minio.ObjectInfo, sw *sweep) error {
	sw.scanned++
	metrics.RawErasureObjects.WithLabelValues("scanned").Inc()
	if err := wait(ctx, lim, obj.Size); err != nil {
		return err
	}
	data, err := w.get(ctx, obj.Key)
	if err != nil {
		if minio.ToErrorResponse(err).Code == "NoSuchKey" {
			return nil // expired meanwhile
		}
		return fmt.Errorf("raw erasure: get: %w", err)
	}
	plain, err := zstdDecode(data)
	if err != nil {
		// Not a file fbs wrote, or a damaged one: it is left as it is, and
		// counted.
		sw.failed++
		metrics.RawErasureObjects.WithLabelValues("failed").Inc()
		slog.Warn("raw erasure: file not readable", "object", obj.Key, "err", err)
		return nil
	}
	var out bytes.Buffer
	changed, kept, unreadable := false, 0, 0
	for _, line := range bytes.Split(plain, []byte("\n")) {
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		nl, o, err := sc.Raw(line)
		if err != nil {
			unreadable++
		}
		switch o {
		case Dropped:
			sw.linesDropped++
			metrics.RawErasureLines.WithLabelValues("sweep", "dropped").Inc()
			changed = true
			continue
		case Rewritten:
			sw.linesRewritten++
			metrics.RawErasureLines.WithLabelValues("sweep", "rewritten").Inc()
			changed = true
		}
		out.Write(nl)
		out.WriteByte('\n')
		kept++
	}
	if unreadable > 0 {
		slog.Warn("raw erasure: lines not readable, kept as they are", "object", obj.Key, "lines", unreadable)
	}
	if !changed {
		return nil
	}
	if kept == 0 {
		if err := w.S3.RemoveObject(ctx, w.Bucket, obj.Key, minio.RemoveObjectOptions{}); err != nil {
			return fmt.Errorf("raw erasure: remove: %w", err)
		}
		sw.removed++
		metrics.RawErasureObjects.WithLabelValues("removed").Inc()
		return nil
	}
	enc, err := zstdEncode(out.Bytes())
	if err != nil {
		return err
	}
	if err := wait(ctx, lim, int64(len(enc))); err != nil {
		return err
	}
	_, err = w.S3.PutObject(ctx, w.Bucket, obj.Key, bytes.NewReader(enc), int64(len(enc)),
		minio.PutObjectOptions{ContentType: "application/zstd"})
	if err != nil {
		return fmt.Errorf("raw erasure: put: %w", err)
	}
	sw.rewritten++
	metrics.RawErasureObjects.WithLabelValues("rewritten").Inc()
	return nil
}

func (w *Sweeper) get(ctx context.Context, key string) ([]byte, error) {
	o, err := w.S3.GetObject(ctx, w.Bucket, key, minio.GetObjectOptions{})
	if err != nil {
		return nil, err
	}
	defer func() { _ = o.Close() }()
	return io.ReadAll(o)
}

func (w *Sweeper) save(ctx context.Context, sw *sweep) error {
	_, err := w.DB.Exec(ctx, `UPDATE raw_erasure_sweeps SET cursor = $2, objects_scanned = $3, objects_rewritten = $4,
			objects_removed = $5, objects_failed = $6, lines_rewritten = $7, lines_dropped = $8
		WHERE id = $1`, sw.id, sw.cursor, sw.scanned, sw.rewritten, sw.removed, sw.failed, sw.linesRewritten, sw.linesDropped)
	return err
}

// finish closes the sweep and marks the requests it covered.
func (w *Sweeper) finish(ctx context.Context, sw *sweep) error {
	if err := w.save(ctx, sw); err != nil {
		return err
	}
	tag, err := w.DB.Exec(ctx, `WITH s AS (UPDATE raw_erasure_sweeps SET finished_at = now() WHERE id = $1)
		UPDATE erasure_requests SET raw_done_at = now()
		WHERE status = 'done' AND raw_done_at IS NULL AND completed_at <= $2`, sw.id, sw.started)
	if err != nil {
		return err
	}
	slog.Info("raw erasure: sweep finished", "requests", tag.RowsAffected(), "files_read", sw.scanned,
		"files_rewritten", sw.rewritten, "files_removed", sw.removed, "files_failed", sw.failed,
		"responses_rewritten", sw.linesRewritten, "responses_dropped", sw.linesDropped)
	var left int64
	if err := w.DB.QueryRow(ctx, `SELECT count(*) FROM erasure_requests WHERE status = 'done' AND raw_done_at IS NULL`).Scan(&left); err == nil {
		metrics.RawErasurePending.Set(float64(left))
	}
	return nil
}

// wait takes n bytes from the limiter, a burst at a time.
func wait(ctx context.Context, lim *rate.Limiter, n int64) error {
	for n > 0 {
		k := min(n, int64(lim.Burst()))
		if err := lim.WaitN(ctx, int(k)); err != nil {
			return err
		}
		n -= k
	}
	return nil
}

func zstdDecode(b []byte) ([]byte, error) {
	d, err := zstd.NewReader(nil)
	if err != nil {
		return nil, err
	}
	defer d.Close()
	return d.DecodeAll(b, nil)
}

func zstdEncode(b []byte) ([]byte, error) {
	e, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault))
	if err != nil {
		return nil, err
	}
	defer func() { _ = e.Close() }()
	return e.EncodeAll(b, nil), nil
}
