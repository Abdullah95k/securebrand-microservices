package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/abdullah95k/securebrand-microservices/internal/app"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/task"
	"github.com/abdullah95k/securebrand-microservices/internal/dispatch"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/registry"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/pg"
	"github.com/abdullah95k/securebrand-microservices/internal/spike"
)

// pagesImport registers the pages of a file through the API: one page per
// line (URL, vanity name or id), or CSV with a "page" column. A page
// registered before keeps its schedule and is not backfilled again, so an
// interrupted import is simply run again.
func pagesImport(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("pages import", flag.ExitOnError)
	apiURL := fs.String("api", os.Getenv("FBS_API_URL"), "fbs API base URL (default $FBS_API_URL)")
	key := fs.String("key", os.Getenv("FBS_API_KEY"), "API key with pages:write (default $FBS_API_KEY)")
	interval := fs.Int("interval-hours", 0, "fixed re-scrape interval in hours (0 = adaptive tiers)")
	rps := fs.Float64("rps", 5, "registrations per second")
	backfill := fs.Bool("backfill", true, "backfill pages not registered before")
	_ = fs.Parse(args)
	if fs.NArg() != 1 || *apiURL == "" || *key == "" || *rps <= 0 || *rps > 1000 {
		return errors.New("usage: fbctl pages import --api URL --key KEY [--interval-hours N] [--rps 5 (at most 1000)] [--backfill=false] FILE")
	}
	pages, err := spike.ReadPagesFile(fs.Arg(0))
	if err != nil {
		return err
	}
	im := importer{url: strings.TrimRight(*apiURL, "/") + "/v1/pages", key: *key, http: &http.Client{Timeout: 30 * time.Second}}
	tick := time.NewTicker(time.Duration(float64(time.Second) / *rps))
	defer tick.Stop()
	var res importResult
	for i, p := range pages {
		select {
		case <-ctx.Done():
			printJSON(res) // what was done, and which pages failed, before the interruption
			return fmt.Errorf("interrupted after %d of %d pages: %w", i, len(pages), ctx.Err())
		case <-tick.C:
		}
		body := map[string]any{"page": p.Ref}
		if *interval > 0 {
			body["schedule"] = map[string]any{"interval_hours": *interval}
		}
		if !*backfill {
			body["backfill"] = false
		}
		created, err := im.register(ctx, body)
		switch {
		case err != nil:
			res.Failed = append(res.Failed, importFailure{Page: p.Ref, Error: err.Error()})
		case created:
			res.Created++
		default:
			res.Existing++
		}
		if (i+1)%100 == 0 {
			slog.Info("pages import", "done", i+1, "of", len(pages), "created", res.Created, "existing", res.Existing, "failed", len(res.Failed))
		}
	}
	printJSON(res)
	if len(res.Failed) > 0 {
		return fmt.Errorf("%d of %d pages failed", len(res.Failed), len(pages))
	}
	return nil
}

type importResult struct {
	Created  int             `json:"created"`
	Existing int             `json:"existing"`
	Failed   []importFailure `json:"failed,omitempty"`
}

type importFailure struct {
	Page  string `json:"page"`
	Error string `json:"error"`
}

type importer struct {
	url, key string
	http     *http.Client
	sleep    func(time.Duration) // tests
}

// register posts one page; rate limits, server errors and network errors
// are retried with backoff (Retry-After when given), other refusals are not.
func (im importer) register(ctx context.Context, body map[string]any) (created bool, err error) {
	b, _ := json.Marshal(body)
	backoff := time.Second
	for attempt := 1; ; attempt++ {
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, im.url, bytes.NewReader(b))
		req.Header.Set("Authorization", "Bearer "+im.key)
		req.Header.Set("Content-Type", "application/json")
		resp, err := im.http.Do(req)
		var status int
		var msg []byte
		wait := backoff
		if err == nil {
			status = resp.StatusCode
			msg, _ = io.ReadAll(io.LimitReader(resp.Body, 1<<16))
			_ = resp.Body.Close()
			if s, perr := strconv.Atoi(resp.Header.Get("Retry-After")); perr == nil && s > 0 {
				wait = time.Duration(s) * time.Second
			}
		}
		switch {
		case err == nil && status == http.StatusCreated:
			var r struct {
				Created bool `json:"created"`
			}
			_ = json.Unmarshal(msg, &r)
			return r.Created, nil
		case err == nil && status != http.StatusTooManyRequests && status < 500:
			return false, fmt.Errorf("%d: %s", status, bytes.TrimSpace(msg))
		case attempt >= 5:
			if err != nil {
				return false, err
			}
			return false, fmt.Errorf("%d after %d attempts: %s", status, attempt, bytes.TrimSpace(msg))
		}
		if im.sleep != nil {
			im.sleep(wait)
		} else {
			select {
			case <-ctx.Done():
				return false, ctx.Err()
			case <-time.After(wait):
			}
		}
		backoff *= 2
	}
}

// pagesSeed registers the pages of the config's pages.seed, without the API
// or a client: the Helm hook hooks.seedPages runs it on every install and
// upgrade. A page already scheduled is left as it is, and only the pages it
// adds are backfilled (pages.seed_backfill), so it runs any number of times.
// Page references that aren't valid fail it, after the valid ones are in.
//
// Against real Facebook every query needs a real doc_id first, or every
// request would fail. `fbctl migrate up` puts them in; if some are missing
// all the same, it waits (--wait) for fbs-registry-sync to bring them. When
// registry-sync doesn't run (--registry-sync=false) nothing will: it says so,
// registers no page and succeeds, so a paused deployment doesn't hold up
// the deploys after it. The next run registers the pages.
func pagesSeed(ctx context.Context, cfg *config.Config, args []string) error {
	fs := flag.NewFlagSet("pages seed", flag.ContinueOnError)
	wait := fs.Duration("wait", 25*time.Minute, "how long to wait for real doc_ids (real Facebook only)")
	syncs := fs.Bool("registry-sync", true, "whether fbs-registry-sync runs; if not, don't wait for it")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if len(cfg.Pages.Seed) == 0 {
		printJSON(dispatch.SeedResult{})
		return nil
	}
	db, err := pg.OpenWaiting(ctx, cfg.Postgres.DSN, 2, hookSlotWait)
	if err != nil {
		return err
	}
	defer db.Close()
	if spike.IsFacebook(cfg.FB.BaseURL) {
		list := func(ctx context.Context) ([]registry.Query, error) { return registry.List(ctx, db) }
		if !*syncs {
			*wait = 0
		}
		err := waitRegistryReady(ctx, list, 15*time.Second, *wait)
		var notReady *notReadyError
		if !*syncs && errors.As(err, &notReady) {
			slog.Error("pages seed: NO PAGE WAS REGISTERED: queries have no real doc_id, and fbs-registry-sync, which would "+
				"find them, is off. Run `fbctl migrate up`, or turn registry-sync on; the next deploy registers the pages",
				"queries", notReady.missing, "pages", len(cfg.Pages.Seed))
			return nil
		}
		if err != nil {
			return err
		}
	}
	rdb, err := app.OpenRedis(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() { _ = rdb.Close() }()
	kcfg, err := app.KafkaClient(cfg, "-fbctl")
	if err != nil {
		return err
	}
	producer, err := kafka.NewProducer(kcfg)
	if err != nil {
		return err
	}
	defer producer.Close()
	d := &dispatch.Dispatcher{DB: db, Jobs: jobs.New(rdb), Producer: producer, BaseURL: cfg.FB.BaseURL, NewPosts: cfg.Crawler.NewPosts, JoinQueued: cfg.Crawler.JoinQueuedPosts, OneReading: cfg.Crawler.OneReadingPerPost}
	opts := dispatch.SeedOptions{Interval: cfg.Scheduler.DefaultInterval}
	if cfg.Pages.SeedBackfill {
		opts.Backfill = task.DefaultLimits(cfg.Limits, true)
	}
	res, err := d.Seed(ctx, cfg.Pages.Seed, opts)
	printJSON(res)
	if err != nil {
		return err
	}
	if len(res.Invalid) > 0 {
		return fmt.Errorf("pages.seed: %d entries aren't page references: %q", len(res.Invalid), res.Invalid)
	}
	return nil
}

// notReadyError: queries without an active, real doc_id.
type notReadyError struct {
	missing []string
	after   time.Duration
}

func (e *notReadyError) Error() string {
	return fmt.Sprintf("after %s the registry still has no real doc_id for %v: check fbs-registry-sync's runs "+
		"(GET /v1/admin/registry-sync/runs) and registry_sync.canary_pages; the pages are seeded on the next deploy", e.after, e.missing)
}

// waitRegistryReady polls the registry until every query has an active,
// real doc_id, or gives up after timeout naming the queries still missing.
func waitRegistryReady(ctx context.Context, list func(context.Context) ([]registry.Query, error), every, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		qs, err := list(ctx)
		if err != nil {
			return err
		}
		missing := registry.NotReady(qs)
		if len(missing) == 0 {
			return nil
		}
		if !time.Now().Before(deadline) {
			return &notReadyError{missing: missing, after: timeout}
		}
		slog.Info("pages seed: waiting for real doc_ids from fbs-registry-sync", "queries", missing)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(every):
		}
	}
}
