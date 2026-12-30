// Command fbs-scheduler runs the leader-elected control loops.
package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/abdullah95k/securebrand-microservices/internal/app"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/contract"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/checkpoint"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/rawsink"
	"github.com/abdullah95k/securebrand-microservices/internal/discovery"
	"github.com/abdullah95k/securebrand-microservices/internal/dispatch"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/ratelimit"
	"github.com/abdullah95k/securebrand-microservices/internal/gdpr"
	"github.com/abdullah95k/securebrand-microservices/internal/handoff"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/httpserver"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/leader"
	plog "github.com/abdullah95k/securebrand-microservices/internal/platform/log"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/pg"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/run"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/s3x"
	"github.com/abdullah95k/securebrand-microservices/internal/scheduler"
)

// leaderLease names the scheduler's leader lease (internal/platform/leader).
const leaderLease = "scheduler"

// version is set at build time (-X main.version).
var version = "dev"

func main() {
	fs := flag.NewFlagSet("fbs-scheduler", flag.ExitOnError)
	cfg := config.MustLoadFromFlags(fs, os.Args[1:])
	plog.Setup("fbs-scheduler", cfg.Log.Level, cfg.Log.Format)
	if err := runScheduler(context.Background(), cfg); err != nil {
		slog.Error("fbs-scheduler exited", "err", err)
		os.Exit(1)
	}
}

func runScheduler(ctx context.Context, cfg *config.Config) error {
	db, err := pg.Open(ctx, cfg.Postgres.DSN, cfg.Postgres.MaxConns)
	if err != nil {
		return err
	}
	defer db.Close()
	rdb, err := app.OpenRedis(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() { _ = rdb.Close() }()
	kcfg, err := app.KafkaClient(cfg, "-scheduler")
	if err != nil {
		return err
	}
	producer, err := kafka.NewProducer(kcfg)
	if err != nil {
		return err
	}
	defer producer.Close()
	s3, err := s3x.Open(ctx, cfg.S3.Endpoint, cfg.S3.AccessKey, cfg.S3.SecretKey, cfg.S3.Region, cfg.S3.UseSSL, cfg.S3.MediaBucket)
	if err != nil {
		return err
	}
	tracker := jobs.New(rdb)
	disp := &dispatch.Dispatcher{DB: db, Jobs: tracker, Producer: producer, BaseURL: cfg.FB.BaseURL, NewPosts: cfg.Crawler.NewPosts, JoinQueued: cfg.Crawler.JoinQueuedPosts, OneReading: cfg.Crawler.OneReadingPerPost}
	adaptive := &scheduler.Adaptive{DB: db, Cfg: cfg}
	fin := &scheduler.Finalizer{DB: db, Jobs: tracker, Producer: producer, Timeout: cfg.Scheduler.FinalizeTimeout, Adaptive: adaptive,
		Deletions: scheduler.DeletionsFrom(cfg), Marks: checkpoint.New(rdb)}
	planner := &scheduler.Planner{DB: db, Dispatch: disp, Cfg: cfg, Adaptive: adaptive}
	admin := kadm.NewClient(producer.Client())
	reaper := &scheduler.Reaper{DB: db, Jobs: tracker, Producer: producer, After: cfg.Scheduler.ReaperAfter, MaxAge: cfg.Scheduler.ReaperMaxAge,
		BackfillMaxAge: cfg.Scheduler.ReaperMaxAgeBackfill,
		Backlog: func(ctx context.Context) (map[int16]int64, error) {
			return scheduler.TaskBacklog(ctx, admin, cfg.Kafka.TopicPrefix)
		}}
	// One coverage record for each page job that ends, and one for each post
	// it read.
	if cfg.Contract.PublishesCoverage() {
		pub, err := app.ContractPublisher(cfg, db, version)
		if err != nil {
			return err
		}
		defer pub.Producer.Close()
		fin.Coverage, reaper.Coverage = pub, pub
	}
	maint := &scheduler.Maintenance{DB: db, Cfg: cfg}
	eraser := &gdpr.Eraser{DB: db, S3: s3, Producer: producer, HMACKey: []byte(cfg.Privacy.AuthorHMACKey),
		Mode: cfg.Privacy.ErasureMode, SecondPass: cfg.Privacy.ErasureSecondPass}

	ops := httpserver.NewOps(cfg.HTTP.OpsAddr)
	ops.AddCheck("postgres", db.Ping)
	leaderLoops := []run.Func{
		func(ctx context.Context) error {
			return scheduler.Every(ctx, "tier-gauges", 5*time.Minute, planner.TierGauges)
		},
		func(ctx context.Context) error {
			lag := &scheduler.LagGauges{Admin: admin, Prefix: cfg.Kafka.TopicPrefix}
			return scheduler.Every(ctx, "consumer-lag", 30*time.Second, lag.Tick)
		},
	}
	if b := cfg.Scheduler.Budget; b.Enabled && (b.RequestsPerDay > 0 || b.BytesPerDay > 0) {
		budget := ratelimit.NewBudgetController(rdb, cfg.Kafka.TopicPrefix, b)
		planner.Budget = func(ctx context.Context) ratelimit.BudgetState {
			st, err := ratelimit.LoadBudgetState(ctx, rdb, cfg.Kafka.TopicPrefix)
			if err != nil {
				slog.Warn("planner: budget state", "err", err)
			}
			return st
		}
		leaderLoops = append(leaderLoops, func(ctx context.Context) error {
			return scheduler.Every(ctx, "budget", b.Interval, budget.Tick)
		})
	}
	if cfg.Mentions.Enabled {
		ment := scheduler.NewMentions(db, producer, cfg)
		ment.Budget = planner.Budget
		leaderLoops = append(leaderLoops,
			func(ctx context.Context) error {
				return scheduler.EveryIdle(ctx, "mentions-aggregate", 5*time.Second, 30*time.Second, ment.AggregateWork)
			},
			func(ctx context.Context) error {
				return scheduler.Every(ctx, "mentions-queue", time.Minute, ment.Queue)
			},
			func(ctx context.Context) error {
				return scheduler.Every(ctx, "mentions-gauges", 15*time.Minute, ment.Gauges)
			},
		)
	}
	// Every replica reads the candidates other collectors aim at Facebook
	// (the group shares them out); the leader sends fbs's decisions.
	var groupLoops []run.Func
	if cfg.Mentions.Enabled && cfg.Contract.Enabled && cfg.Contract.Candidates {
		pub, err := app.ContractPublisher(cfg, db, version)
		if err != nil {
			return err
		}
		defer pub.Producer.Close()
		out := &handoff.Outcomes{DB: db, Pub: pub}
		leaderLoops = append(leaderLoops, func(ctx context.Context) error {
			return scheduler.EveryIdle(ctx, "candidate-outcomes", 2*time.Second, 30*time.Second, out.Work)
		})
		in, err := app.CandidateConsumer(cfg, &handoff.Intake{DB: db, HMACKey: []byte(cfg.Privacy.AuthorHMACKey),
			Weight: cfg.Mentions.CandidateWeight})
		if err != nil {
			return err
		}
		groupLoops = append(groupLoops, in.Run)
	}
	// Erasure (D-098): the eraser republishes the content it rewrites when
	// fbs publishes content; every replica reads the platform's requests,
	// and the leader answers them once they are carried out.
	answer := cfg.Contract.Erasures && cfg.Privacy.ErasureMode == gdpr.ModeApply
	if cfg.Contract.Enabled || answer {
		pub, err := app.ContractPublisher(cfg, db, version)
		if err != nil {
			return err
		}
		defer pub.Producer.Close()
		if cfg.Contract.Enabled {
			eraser.Republisher = &contract.Erasures{Pub: pub, HMACKey: []byte(cfg.Privacy.AuthorHMACKey)}
		}
		if answer {
			raw := cfg.S3.RawBucket != ""
			if raw && !cfg.Privacy.RawErasure.Enabled {
				slog.Warn("erasure requests won't be answered as done: raw files are kept, and privacy.raw_erasure is off")
			}
			answers := &contract.ErasureOutcomes{Pub: pub, Mode: cfg.Privacy.ErasureMode, Raw: raw}
			leaderLoops = append(leaderLoops, func(ctx context.Context) error {
				return scheduler.EveryIdle(ctx, "erasure-outcomes", 2*time.Second, time.Minute, answers.Work)
			})
		}
	}
	if cfg.Contract.Erasures {
		c, err := app.ErasureConsumer(cfg, &gdpr.Lifecycle{DB: db, HMACKey: []byte(cfg.Privacy.AuthorHMACKey),
			Mode: cfg.Privacy.ErasureMode, Production: cfg.Service.Env == "prod"})
		if err != nil {
			return err
		}
		groupLoops = append(groupLoops, c.Run)
	}
	// The platform's account requests: which pages are hot (D-088).
	if h := cfg.Scheduler.HotPages; h.Enabled {
		c, err := app.KeywordConsumer(cfg, app.AccountRequestsGroup, scheduler.TopicAccountRequest, (&scheduler.AccountRequests{DB: db, Cfg: h, Refresh: cfg.Scheduler.PostRefresh}).Handle)
		if err != nil {
			return err
		}
		groupLoops = append(groupLoops, c.Run)
	}
	// Keyword sources: the shared list (the leader syncs the file) and
	// analysis's variants and discovered keywords (every replica reads; the
	// group shares the partitions out).
	if cfg.Discovery.KeywordListFile != "" {
		ls := &discovery.ListSync{DB: db, Path: cfg.Discovery.KeywordListFile}
		leaderLoops = append(leaderLoops, func(ctx context.Context) error {
			return scheduler.Every(ctx, "keyword-list", cfg.Discovery.KeywordListInterval, ls.Tick)
		})
	}
	ai := &discovery.AnalysisIntake{DB: db, Production: cfg.Service.Env == "prod"}
	for _, kt := range []struct {
		on           bool
		group, topic string
		handle       func(context.Context, *kgo.Record) error
	}{
		{cfg.Contract.KeywordVariants, app.KeywordVariantsGroup, app.TopicKeywordVariants, ai.Variants},
		{cfg.Contract.DiscoveredKeywords, app.DiscoveredKeywordsGroup, app.TopicDiscoveredKeywords, ai.Discovered},
	} {
		if !cfg.Contract.Enabled || !kt.on {
			continue
		}
		c, err := app.KeywordConsumer(cfg, kt.group, kt.topic, kt.handle)
		if err != nil {
			return err
		}
		groupLoops = append(groupLoops, c.Run)
	}
	if cfg.Discovery.Enabled {
		disc := &scheduler.Discovery{DB: db, Producer: producer, Cfg: cfg.Discovery}
		leaderLoops = append(leaderLoops, func(ctx context.Context) error {
			return scheduler.Every(ctx, "discovery", cfg.Discovery.Interval, disc.Tick)
		})
	}
	// The raw files written before an erasure finished (D-098 item e): the
	// same keys reach the raw bucket (s3.raw_bucket).
	if r := cfg.Privacy.RawErasure; r.Enabled && cfg.S3.RawBucket != "" {
		sweeper := &rawsink.Sweeper{DB: db, S3: s3, Bucket: cfg.S3.RawBucket, Prefix: cfg.S3.RawPrefix,
			Key: []byte(cfg.Privacy.AuthorHMACKey), Mode: cfg.Privacy.ErasureMode, Every: r.Interval,
			BytesPerSecond: r.BytesPerSecond}
		leaderLoops = append(leaderLoops, func(ctx context.Context) error {
			return scheduler.Every(ctx, "raw-erasure", time.Hour, sweeper.Tick)
		})
	}
	if cfg.FB.AIMD.Enabled {
		aimd := ratelimit.NewController(rdb, cfg.Kafka.TopicPrefix, cfg.FB.AIMD, cfg.FB.GlobalRPS)
		leaderLoops = append(leaderLoops, func(ctx context.Context) error {
			return scheduler.Every(ctx, "aimd", cfg.FB.AIMD.Interval, aimd.Tick)
		})
	}
	return run.Group(ctx, append(groupLoops, ops.Run, func(ctx context.Context) error {
		return leader.Run(ctx, db, leaderLease, func(ctx context.Context) error {
			// A former leader clears the leader-only gauges, so a plain sum()
			// counts the leader's alone; dashboards also join them on
			// fbs_scheduler_leader.
			metrics.SchedulerLeader.Set(1)
			defer func() {
				metrics.SchedulerLeader.Set(0)
				metrics.ResetLeaderGauges()
			}()
			return run.Group(ctx, append(leaderLoops,
				func(ctx context.Context) error { return scheduler.Every(ctx, "maintenance", time.Hour, maint.Tick) },
				func(ctx context.Context) error {
					return scheduler.Every(ctx, "planner", cfg.Scheduler.PlannerInterval, planner.Tick)
				},
				func(ctx context.Context) error {
					return scheduler.Every(ctx, "finalizer", cfg.Scheduler.FinalizerInterval, fin.Tick)
				},
				func(ctx context.Context) error { return scheduler.Every(ctx, "reaper", time.Minute, reaper.Tick) },
				func(ctx context.Context) error {
					return scheduler.EveryIdle(ctx, "erasure", 2*time.Second, 30*time.Second, eraser.Work)
				},
			)...)
		})
	})...)
}
