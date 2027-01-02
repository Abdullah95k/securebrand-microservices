// Package config defines the configuration shared by every fbs binary.
package config

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"time"
	// The caps' day starts in mentions.time_zone, also where the image
	// has no zoneinfo.
	_ "time/tzdata"

	"github.com/abdullah95k/securebrand-microservices/configs"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/breaker"
	pconfig "github.com/abdullah95k/securebrand-microservices/internal/platform/config"
)

// EnvPrefix is the prefix of environment variable overrides.
const EnvPrefix = "FBS_"

type Config struct {
	Service   Service   `koanf:"service"`
	Log       Log       `koanf:"log"`
	HTTP      HTTP      `koanf:"http"`
	Postgres  Postgres  `koanf:"postgres"`
	Redis     Redis     `koanf:"redis"`
	Kafka     Kafka     `koanf:"kafka"`
	S3        S3        `koanf:"s3"`
	FB        FB        `koanf:"fb"`
	Crawler   Crawler   `koanf:"crawler"`
	Limits    Limits    `koanf:"limits"`
	Scheduler Scheduler `koanf:"scheduler"`
	Media     Media     `koanf:"media"`
	API       API       `koanf:"api"`
	Privacy   Privacy   `koanf:"privacy"`
	// RegistrySync follows Facebook's doc_id rotations (fbs-registry-sync).
	RegistrySync RegistrySync `koanf:"registry_sync"`
	// Discovery searches keywords for recent posts and adds the pages and
	// profiles posting them to the schedule.
	Discovery Discovery `koanf:"discovery"`
	// Mentions finds the accounts our posts and comments mention, checks
	// whether those not on the main list are public, and adds the public
	// ones (docs/runbooks/operations.md, "Mentions").
	Mentions Mentions `koanf:"mentions"`
	// Contract publishes what fbs stores on the unified contract's topics
	// (content.*; docs/master/fbs-contract-adoption.md).
	Contract Contract `koanf:"contract"`
	// Platform: the shared production platform's conventions.
	Platform Platform `koanf:"platform"`
	Pages    Pages    `koanf:"pages"`
}

// Platform holds what the SecureBrand platform provides.
// Pages are pages registered from configuration (`fbctl pages seed`, run
// by the Helm hook hooks.seedPages), besides those clients register.
type Pages struct {
	// Seed lists page references (URLs, vanity names, ids). A page already
	// scheduled is left as it is.
	Seed []string `koanf:"seed"`
	// SeedBackfill backfills each page a seed adds, as a registration does;
	// off, the planner crawls it right away instead.
	SeedBackfill bool `koanf:"seed_backfill"`
}

type Platform struct {
	// CredentialsDir is where the platform's credentials secret is mounted,
	// one file per key (POSTGRES_*, KAFKA_*, VALKEY_*, S3_*, *_CA_CERT as
	// PEM). When set, the connections are built from it (ApplyPlatform)
	// and win over the config files. Empty: not on the platform.
	CredentialsDir string `koanf:"credentials_dir"`
}

// Mentions configures the mentions flow: the persister records the
// accounts new posts and comments mention, the scheduler leader queues
// checks of those not on the main list (highest priority first, under a
// daily cap), and the crawler's check stage loads each one logged out
// through the identity pool and the page-load gate. Public ones are added
// to the schedule (source "mention"), under their own daily cap.
// Contract configures the unified contract's topics (REQ-018).
type Contract struct {
	// Enabled makes the persister publish what it stores on content.*.
	// Off until the platform has created the topics: fbs creates none.
	Enabled bool `koanf:"enabled"`
	// TopicPrefix goes before content.* (tests isolate their topics with
	// it); empty in production, where the topics are the platform's.
	TopicPrefix string `koanf:"topic_prefix"`
	// Candidates adds discovery.candidate.v1, with Enabled: the persister
	// sends the accounts on Instagram, TikTok and YouTube that pages, posts
	// and comments link to; with mentions on, the scheduler takes in the
	// candidates other collectors aim at Facebook and sends fbs's decision
	// on every account it checks. Off until the platform has created the
	// topic.
	Candidates bool `koanf:"candidates"`
	// KeywordVariants takes in analysis.keyword_variants.v1, with Enabled:
	// the variants analysis makes for each keyword of the shared list
	// (dialect spellings, Arabizi, Kurdish forms, hashtags) become search
	// keywords, and those of the Iraq list's places feed the Iraq filter.
	// The scheduler reads it from the start (group fbs-keyword-variants).
	KeywordVariants bool `koanf:"keyword_variants"`
	// DiscoveredKeywords takes in analysis.discovered_keywords.v1, with
	// Enabled: the keywords analysis finds next to tracked brands become
	// search keywords (group fbs-discovered-keywords). Off until the
	// platform confirms the topic.
	DiscoveredKeywords bool `koanf:"discovered_keywords"`
	// Erasures takes in lifecycle.erasure.v1 (D-098): the people's requests
	// the client portal sends, queued for the eraser as privacy.erasure_mode
	// says (group fbs-erasure; fbs-erasure-record while recording). It
	// doesn't need Enabled: a request is honoured whether or not fbs
	// publishes content.
	Erasures bool `koanf:"erasures"`
	// Coverage adds collection.coverage.v1, with Enabled: one record for
	// each page job that ends, saying how it went, what it missed and why,
	// and how far back it looked. Needed by the crawler (which notes how far
	// a job looked) and the scheduler (which sends the record).
	Coverage bool `koanf:"coverage"`
}

// PublishesCoverage reports whether jobs' coverage records are sent.
func (c Contract) PublishesCoverage() bool { return c.Enabled && c.Coverage }

type Mentions struct {
	Enabled bool `koanf:"enabled"`
	// IncludeCommentAuthors counts every comment's author as mentioned by
	// it (a large volume, mostly private people).
	IncludeCommentAuthors bool `koanf:"include_comment_authors"`
	// MaxChecksPerDay caps the checks (each one page load) per day;
	// MaxNewPerDay the pages added per day. 0 or unset = no limit; a
	// positive number caps (tests, a canary).
	MaxChecksPerDay int `koanf:"max_checks_per_day"`
	MaxNewPerDay    int `koanf:"max_new_per_day"`
	// PageLoadShare is the most of the page-load capacity of the check
	// tier's exits (each one page load per fb.proxy.page_loads.interval)
	// checks may use, fleet-wide, in each ShareWindow: collection always
	// keeps the rest. 0 = no share limit.
	PageLoadShare float64       `koanf:"page_load_share"`
	ShareWindow   time.Duration `koanf:"share_window"`
	// TimeZone is where a day starts for both caps (IANA name).
	TimeZone string `koanf:"time_zone"`
	// RecheckAfter is how long a check that found an account not public
	// holds: it is checked again when mentioned after that.
	RecheckAfter time.Duration `koanf:"recheck_after"`
	// A failed check (a wall, a rate limit, a proxy error) says nothing
	// about the account: it is retried after RetryBackoff, doubling up to
	// RetryMaxBackoff.
	RetryBackoff    time.Duration `koanf:"retry_backoff"`
	RetryMaxBackoff time.Duration `koanf:"retry_max_backoff"`
	// MaxFailures failed checks in a row park an account, still unchecked,
	// until a mention after RecheckAfter (or a recheck asked for): one
	// that walls every time costs no page load a week forever. 0 = never.
	MaxFailures int `koanf:"max_failures"`
	// Concurrency is how many checks a crawler runs at once.
	Concurrency int `koanf:"concurrency"`
	// CandidateWeight is the priority a candidate from another tool
	// (POST /v1/discovery/candidates) starts with, on the scale of
	// mention_priority (2 ≈ being mentioned by one more of our pages).
	CandidateWeight float64 `koanf:"candidate_weight"`
	// RetentionDays removes an account nobody mentioned or checked for
	// that long (0 = kept for good).
	RetentionDays int `koanf:"retention_days"`
}

// Location returns the time zone of the daily caps.
func (m Mentions) Location() *time.Location {
	if l, err := time.LoadLocation(m.TimeZone); err == nil && m.TimeZone != "" {
		return l
	}
	return time.FixedZone("UTC+3", 3*3600)
}

// Discovery configures keyword discovery: every Interval the scheduler
// queues one search per enabled keyword for posts of the last Window; the
// crawler's search stage runs them and records each mention, adding the
// posters not yet scheduled.
type Discovery struct {
	Enabled  bool          `koanf:"enabled"`
	Interval time.Duration `koanf:"interval"`
	// Window is how far back each search reaches; at least Interval, so
	// consecutive searches overlap rather than leave gaps.
	Window time.Duration `koanf:"window"`
	// MaxNewPerDay caps the pages and profiles added per UTC day; mentions
	// past it are recorded without adding their poster. 0 or unset = no
	// limit.
	MaxNewPerDay int `koanf:"max_new_per_day"`
	// IncludeProfiles adds people's public profiles as well as pages.
	IncludeProfiles bool `koanf:"include_profiles"`
	// Concurrency is how many searches a crawler runs at once.
	Concurrency int `koanf:"concurrency"`
	// MentionsDays is how long mentions are kept (0 = for good).
	MentionsDays int `koanf:"mentions_days"`
	// KeywordListFile is the shared keyword list (keywords.tsv of the
	// Secret keyword-list: term, language and an optional group per line);
	// the scheduler syncs it into the keyword table every
	// KeywordListInterval. "" = not read.
	KeywordListFile     string        `koanf:"keyword_list_file"`
	KeywordListInterval time.Duration `koanf:"keyword_list_interval"`
}

// RegistrySync configures the service that discovers rotated doc_ids on
// canary pages, validates them and promotes them in fb_queries.
type RegistrySync struct {
	Interval time.Duration `koanf:"interval"`
	// CanaryPages are public pages with regular posts, comments and reply
	// threads; validation reads one timeline page and a few comment pages
	// of each, in order, until every query has a verdict.
	CanaryPages []string `koanf:"canary_pages"`
	// Tier is the proxy tier page loads and probes use; "" = the first one.
	Tier string `koanf:"tier"`
	// MaxBundles caps the JS bundles fetched per canary page and run.
	MaxBundles int `koanf:"max_bundles"`
	// BundlesViaProxy fetches bundles through the tier instead of direct
	// egress (bundles are public and immutable, so direct is the default).
	BundlesViaProxy bool `koanf:"bundles_via_proxy"`
	// Promote switches promotion on; false records candidates and checks
	// only (dry run).
	Promote bool `koanf:"promote"`
	// KeepFallbacks is how many former active entries stay as fallbacks;
	// older ones are retired.
	KeepFallbacks int `koanf:"keep_fallbacks"`
	// RetireAfter retires a candidate after this many failed checks.
	RetireAfter int `koanf:"retire_after"`
	// RecheckRetired re-validates a retired candidate discovered again after
	// this long (a parser fix may have made it usable).
	RecheckRetired time.Duration `koanf:"recheck_retired"`
	// Timeout bounds one run.
	Timeout time.Duration `koanf:"timeout"`
	// CanaryWait is how long a run keeps trying canary page loads the exits
	// put off (they pace page loads, which the crawlers keep busy); 0: one
	// try each.
	CanaryWait time.Duration `koanf:"canary_wait"`
}

type Service struct {
	Name string `koanf:"name"`
	Env  string `koanf:"env"`
}

type Log struct {
	Level  string `koanf:"level"`
	Format string `koanf:"format"`
}

type HTTP struct {
	Addr         string        `koanf:"addr"`
	OpsAddr      string        `koanf:"ops_addr"`
	ReadTimeout  time.Duration `koanf:"read_timeout"`
	WriteTimeout time.Duration `koanf:"write_timeout"`
}

type Postgres struct {
	DSN      string `koanf:"dsn"`
	ReadDSN  string `koanf:"read_dsn"`
	MaxConns int32  `koanf:"max_conns"`
}

type Redis struct {
	Addr     string `koanf:"addr"`
	Password string `koanf:"password"`
	DB       int    `koanf:"db"`
	TLS      TLS    `koanf:"tls"`
}

type Kafka struct {
	Brokers       []string      `koanf:"brokers"`
	ClientID      string        `koanf:"client_id"`
	TopicPrefix   string        `koanf:"topic_prefix"`
	ProduceLinger time.Duration `koanf:"produce_linger"`
	Compression   string        `koanf:"compression"`
	// AutoCreateTopics lets a produce create a missing topic.
	AutoCreateTopics bool `koanf:"auto_create_topics"`
	TLS              TLS  `koanf:"tls"`
	SASL             SASL `koanf:"sasl"`
	// SchemaRegistry receives the fb.v1 schemas (`fbctl schemas apply`).
	SchemaRegistry SchemaRegistry `koanf:"schema_registry"`
}

// SASL authenticates to Kafka: Mechanism is plain, scram-sha-256 or
// scram-sha-512 ("" = none).
type SASL struct {
	Mechanism string `koanf:"mechanism"`
	Username  string `koanf:"username"`
	Password  string `koanf:"password"`
}

// SchemaRegistry is a Confluent-compatible registry (Redpanda's on :8081).
type SchemaRegistry struct {
	URL      string `koanf:"url"`
	Username string `koanf:"username"`
	Password string `koanf:"password"`
}

type S3 struct {
	Endpoint    string `koanf:"endpoint"`
	AccessKey   string `koanf:"access_key"`
	SecretKey   string `koanf:"secret_key"`
	UseSSL      bool   `koanf:"use_ssl"`
	Region      string `koanf:"region"`
	MediaBucket string `koanf:"media_bucket"`
	RawBucket   string `koanf:"raw_bucket"`
	// MediaPrefix is where media files go in the media bucket ("media/";
	// "fbs/media/" on the platform's shared bucket). The janitor only ever
	// lists and deletes under it.
	MediaPrefix string `koanf:"media_prefix"`
	// RawPrefix lays out raw responses in the raw bucket. Empty: raw/ and
	// raw-failures/. "fbs" (the platform): fbs/keep/failures/ (kept for
	// good) and fbs/30d/all/ (the platform's 30-day rule).
	RawPrefix string `koanf:"raw_prefix"`
	// BucketLifecycle lets fbs install lifecycle rules (the media TTL
	// safety net, raw_payload_days). Off on a bucket shared with other
	// services: a lifecycle configuration replaces every rule of the
	// bucket, other services' included.
	BucketLifecycle bool `koanf:"bucket_lifecycle"`
}

type FB struct {
	BaseURL                string        `koanf:"base_url"`
	RegistrySeed           string        `koanf:"registry_seed"`
	RegistryRefresh        time.Duration `koanf:"registry_refresh"`
	FingerprintProfile     string        `koanf:"fingerprint_profile"`
	Locale                 string        `koanf:"locale"`
	AcceptLanguage         string        `koanf:"accept_language"`
	RequestTimeout         time.Duration `koanf:"request_timeout"`
	IdentityRPS            float64       `koanf:"identity_rps"`
	IdentityBurst          int           `koanf:"identity_burst"`
	IdentityMaxRequestsMin int           `koanf:"identity_max_requests_min"`
	IdentityMaxRequestsMax int           `koanf:"identity_max_requests_max"`
	PageRPS                int           `koanf:"page_rps"`
	PageRPSP0              int           `koanf:"page_rps_p0"`
	GlobalRPS              int           `koanf:"global_rps"`
	BootstrapAttempts      int           `koanf:"bootstrap_attempts"`
	CaptureRaw             string        `koanf:"capture_raw"`
	// ExitRPS caps the requests each static exit (one IP) sends a second,
	// fleet-wide, whatever the number of identities on it; 0 = identity_rps,
	// so an IP sends no more than one identity would.
	ExitRPS float64 `koanf:"exit_rps"`
	// RawSample is the share of good responses kept besides the failures
	// (with capture_raw: failures), with their parser versions.
	RawSample float64 `koanf:"raw_sample"`
	Proxy     Proxy   `koanf:"proxy"`
	// QueryBreaker stops sending a (query, doc_id) whose responses keep
	// being rejected or failing to parse.
	QueryBreaker breaker.Config `koanf:"query_breaker"`
	// AIMD moves the fleet-wide ceiling (starting at GlobalRPS) with the
	// block rate the whole fleet sees.
	AIMD AIMD `koanf:"aimd"`
	// Browser is the headless-Chromium fallback (internal/fb/browser).
	Browser Browser `koanf:"browser"`
	// ShadowRate is the share of responses a registered candidate parser
	// also parses (internal/crawl/shadow); nothing runs without one.
	ShadowRate float64 `koanf:"shadow_rate"`
}

// Browser configures the headless-Chromium fallback: bootstraps of pages
// whose HTML carries no tokens, and doc_id discovery from the requests a
// rendered page makes.
type Browser struct {
	Enabled bool   `koanf:"enabled"`
	Binary  string `koanf:"binary"` // "" = $FBS_BROWSER_BINARY, PATH, /opt/pw-browsers/chromium
	// MaxConcurrent caps the browsers a process runs at once; MaxShare the
	// share of HTML loads that may fall back to a browser.
	MaxConcurrent int           `koanf:"max_concurrent"`
	MaxShare      float64       `koanf:"max_share"`
	Timeout       time.Duration `koanf:"timeout"`
	// NoSandbox runs Chromium without its sandbox, for containers that do
	// not allow it (it is always off as root).
	NoSandbox bool `koanf:"no_sandbox"`
}

// AIMD tunes the fleet ceiling controller (internal/fb/ratelimit).
type AIMD struct {
	Enabled        bool          `koanf:"enabled"`
	Interval       time.Duration `koanf:"interval"`
	MinRPS         int           `koanf:"min_rps"`
	MaxRPS         int           `koanf:"max_rps"`
	Increase       float64       `koanf:"increase"` // share added per step while blocks stay low
	Decrease       float64       `koanf:"decrease"` // factor applied when blocks are high
	LowBlockRate   float64       `koanf:"low_block_rate"`
	HighBlockRate  float64       `koanf:"high_block_rate"`
	MinSamples     int           `koanf:"min_samples"`
	MinUtilization float64       `koanf:"min_utilization"` // raise only when the fleet uses the ceiling
}

type Proxy struct {
	Tiers   []ProxyTier         `koanf:"tiers"`
	Routing map[string][]string `koanf:"routing"`
	// Breaker opens an exit bucket (a static /24, or a gateway and country)
	// that is blocked too often.
	Breaker breaker.Config `koanf:"breaker"`
	// PageLoads paces page loads on each static exit, apart from GraphQL.
	PageLoads PageLoads `koanf:"page_loads"`
}

// PageLoads paces page loads (HTML), the requests Facebook walls for
// logged-out sessions that view many pages, on each static exit. Zero
// values turn the pacing off.
type PageLoads struct {
	// Interval is the least time between two page loads on one exit.
	Interval time.Duration `koanf:"interval"`
	// Backoff pauses an exit's page loads after one is walled or fails,
	// doubling up to MaxBackoff; a page that loads resets it.
	Backoff    time.Duration `koanf:"backoff"`
	MaxBackoff time.Duration `koanf:"max_backoff"`
	// Shared paces each exit together with every process that shares
	// Valkey (crawler pods, registry-sync); off, each process paces alone.
	Shared bool `koanf:"shared"`
}

// StaticExits is how many static exits the first tier routed for class
// has (fb.proxy.routing, else its default): the exits whose page loads the
// gate paces. 0 for a gateway or direct tier.
func (p Proxy) StaticExits(class string) int {
	tiers := p.Routing[class]
	if len(tiers) == 0 {
		tiers = p.Routing["default"]
	}
	if len(tiers) == 0 {
		return 0
	}
	for _, t := range p.Tiers {
		if t.Name == tiers[0] && t.Kind == "static_list" {
			return len(t.Endpoints)
		}
	}
	return 0
}

type ProxyTier struct {
	Name             string        `koanf:"name"`
	Kind             string        `koanf:"kind"` // static_list | gateway | direct
	Endpoints        []string      `koanf:"endpoints"`
	Gateway          string        `koanf:"gateway"`
	Username         string        `koanf:"username"`
	Password         string        `koanf:"password"`
	UsernameTemplate string        `koanf:"username_template"`
	StickyTTL        time.Duration `koanf:"sticky_ttl"`
	Country          string        `koanf:"country"`
	CostPerGBUSD     float64       `koanf:"cost_per_gb_usd"`
}

type Crawler struct {
	Stages []string `koanf:"stages"`
	// Slots is the in-flight tasks per pod and stage, shared by the lanes in
	// priority order (p0 > p1 > p2). Lanes caps each lane and LaneMin is
	// the share a waiting lane always gets. Slots 0 gives every lane its
	// own fixed Lanes[lane] slots instead.
	Slots                   int            `koanf:"slots"`
	Lanes                   map[string]int `koanf:"lanes"`
	LaneMin                 int            `koanf:"lane_min"`
	MaxInflightPerPartition int            `koanf:"max_inflight_per_partition"`
	YieldPages              int            `koanf:"yield_pages"`
	YieldAfter              time.Duration  `koanf:"yield_after"`
	TimelinePageSize        int            `koanf:"timeline_page_size"`
	CommentsPageSize        int            `koanf:"comments_page_size"`
	ConsecutiveOldStop      int            `koanf:"consecutive_old_stop"`
	MaxAttempts             int            `koanf:"max_attempts"`
	MaxTotalAttempts        int            `koanf:"max_total_attempts"`
	MaxWaits                int            `koanf:"max_waits"`
	LeaseTTL                time.Duration  `koanf:"lease_ttl"`
	FreshnessP0             time.Duration  `koanf:"freshness_p0"`
	FreshnessP1             time.Duration  `koanf:"freshness_p1"`
	SuppressionRefresh      time.Duration  `koanf:"suppression_refresh"`
	// ProfileRefresh is how often a scheduled run reads the page's HTML for
	// its profile; in between it goes straight to GraphQL when its identity
	// already has tokens. 0 reads the HTML on every run.
	ProfileRefresh time.Duration `koanf:"profile_refresh"`
	NewPosts       NewPosts      `koanf:"new_posts"`
	// SkipReadPosts ends a comments task without a request when the post was
	// read after the task was queued: the read has what the task would bring.
	SkipReadPosts bool `koanf:"skip_read_posts"`
	// JoinQueuedPosts leaves a post's new comment count with the scheduled
	// task that already waits to read it, instead of queueing it again.
	JoinQueuedPosts bool `koanf:"join_queued_posts"`
	// OneReadingPerPost leaves a post whose comments are being read to that
	// reading, however many segments it takes, instead of reading it again
	// from the start beside it.
	OneReadingPerPost bool `koanf:"one_reading_per_post"`
	// FullLookEvery is how often a scheduled check of a page reads its
	// timeline back through the last three days; the checks in between stop
	// at the posts already known, and leave those posts' new comments to the
	// next one that goes back. Hot pages' checks always go back. 0: so do all.
	FullLookEvery time.Duration `koanf:"full_look_every"`
	// SkipReadThreads leaves a reply thread out of a whole re-reading of its
	// post too, not only of a reading of what is new, when Facebook counts no
	// more replies in it than when it was last read.
	SkipReadThreads bool          `koanf:"skip_read_threads"`
	LessImportant   LessImportant `koanf:"less_important"`
	// GonePosts asks after posts that are missing, and marks the ones that
	// Facebook says aren't there as unavailable.
	GonePosts bool `koanf:"gone_posts"`
	// SessionWait is how long a task waits for a session before it goes to
	// the back of its line (0, or under 30s: 30s).
	SessionWait time.Duration `koanf:"session_wait"`
	// ResumeByNeed shares the sessions a stopped crawler left: each crawler
	// takes a few as it starts and then one for each task that waits for a
	// session, and one that uses none takes none. Off: the first crawler to
	// look takes all it may hold.
	ResumeByNeed bool `koanf:"resume_by_need"`
	// ShareSessions shares the sessions of the crawlers that read pages,
	// posts and replies, all the time and not only at a restart, by
	// SessionWeights (stage to weight, 1 when missing). It needs ResumeByNeed.
	ShareSessions  bool           `koanf:"share_sessions"`
	SessionWeights map[string]int `koanf:"session_weights"`
	// ExitRest keeps a kind of task (timelines, comments, replies) away from an
	// exit that refuses it.
	ExitRest ExitRest `koanf:"exit_rest"`
	// NewSessionsPerHour is how many page loads the crawlers that share their
	// sessions spend on new ones in an hour, all together, a sixth of them at
	// once at most (0: as many as fb.proxy.page_loads allows).
	NewSessionsPerHour int `koanf:"new_sessions_per_hour"`
	// FilesMaxPostAge is the age of the oldest post whose photos and videos a
	// timeline reading queues for download (0: every post's).
	FilesMaxPostAge time.Duration `koanf:"files_max_post_age"`
}

// ExitRest closes an exit for one kind of task after some refusals in a row
// (session.ExitRest).
type ExitRest struct {
	// After is how many refusals in a row, from any of the exit's sessions (0:
	// never).
	After int `koanf:"after"`
	// Pause is how long then; each refused try doubles it, up to MaxPause.
	Pause    time.Duration `koanf:"pause"`
	MaxPause time.Duration `koanf:"max_pause"`
}

// LessImportant limits what scheduled and backfill readings take of the pages
// that are less important: not marked important through the API, not watched by
// clients, and not in the score tier hot (store.LessImportant). On-demand jobs
// read everything.
type LessImportant struct {
	// OldPostComments is how many comments are read of a post that is older
	// than OldPostAge when it is read for the first time: the top ones, in
	// Facebook's order, and none of their reply threads. 0 = all of both.
	OldPostComments int64         `koanf:"old_post_comments"`
	OldPostAge      time.Duration `koanf:"old_post_age"`
	// MinReplies is the least number of replies a reply thread must have to
	// be read. 0 = every thread is.
	MinReplies int64 `koanf:"min_replies"`
}

// NewPosts puts the comments and replies of new posts, and of all posts of
// the hot pages (HotPages), before the rest of the scheduled work (p1), which
// Kafka hands out in the order it was queued:
// they wait in topics of their own (topics.NewPosts), served after p0 and
// before p1, and their tasks and p0's are the first to get a session.
type NewPosts struct {
	// Enabled reads the topics and queues to them. They must exist.
	Enabled bool `koanf:"enabled"`
	// MaxAge is how old a post may be and still count as new; a hot page's
	// goes there at any age. 0 queues nothing more there, while what waits is
	// still read.
	MaxAge time.Duration `koanf:"max_age"`
	// HotTimelines does the same for the timelines of the hot pages, which
	// would else wait behind every other page's. Their topic must exist.
	HotTimelines bool `koanf:"hot_timelines"`
}

type Limits struct {
	MaxAgeDays          int    `koanf:"max_age_days"`
	MaxAgeCapDays       int    `koanf:"max_age_cap_days"`
	MaxPosts            int64  `koanf:"max_posts"`
	MaxDepth            int32  `koanf:"max_depth"`
	IncludeComments     bool   `koanf:"include_comments"`
	IncludeReplies      bool   `koanf:"include_replies"`
	IncludeMedia        bool   `koanf:"include_media"`
	IncludeCommentMedia bool   `koanf:"include_comment_media"`
	VideoPolicy         string `koanf:"video_policy"`
	BackfillVideoPolicy string `koanf:"backfill_video_policy"`
}

type Scheduler struct {
	PlannerInterval   time.Duration `koanf:"planner_interval"`
	PlannerBatch      int           `koanf:"planner_batch"`
	DefaultInterval   time.Duration `koanf:"default_interval"`
	Jitter            float64       `koanf:"jitter"`
	FinalizerInterval time.Duration `koanf:"finalizer_interval"`
	FinalizeTimeout   time.Duration `koanf:"finalize_timeout"`
	ReaperAfter       time.Duration `koanf:"reaper_after"`
	ReaperMaxAge      time.Duration `koanf:"reaper_max_age"`
	// ReaperMaxAgeBackfill is ReaperMaxAge for backfill jobs (p2); 0 = the
	// same. The p2 task topics must keep their tasks as long.
	ReaperMaxAgeBackfill time.Duration `koanf:"reaper_max_age_backfill"`
	PartitionMonthsAhead int           `koanf:"partition_months_ahead"`
	IncrementalOverlap   time.Duration `koanf:"incremental_overlap"`
	// FirstRunWindow: a page's first planned run reads only this far back
	// on the scheduled lane (p1), and its history (to the page's max age)
	// runs as a backfill on p2, so fresh content is never delayed by it
	// (D-068). 0 reads the history on the first p1 run, as before.
	FirstRunWindow time.Duration `koanf:"first_run_window"`
	// OverlapRuns starts a page's next run though its last one is still
	// going, once that one has read the timeline: what is left of it is
	// comments waiting their turn, which must not keep the page's new posts
	// from being found. Off, a run skips its slot until the last has ended.
	OverlapRuns bool `koanf:"overlap_runs"`
	// Adaptive tiers: pages registered without an explicit interval move
	// between Tiers (highest MinPostsPerDay first) by their posting rate
	// over RateWindow; pages without a post for DormantAfter use
	// DormantInterval.
	Tiers           []Tier        `koanf:"tiers"`
	RateWindow      time.Duration `koanf:"rate_window"`
	DormantAfter    time.Duration `koanf:"dormant_after"`
	DormantInterval time.Duration `koanf:"dormant_interval"`
	PostRefresh     PostRefresh   `koanf:"post_refresh"`
	Budget          Budget        `koanf:"budget"`
	HotPages        HotPages      `koanf:"hot_pages"`
}

// HotPages is the schedule of the pages the platform's account requests ask
// for with TIER_HOT (D-088: the pages clients watch). Which ones they are is
// confidential: counts only in logs and metrics.
type HotPages struct {
	// Enabled takes in registry.account_request.v1 (group
	// fbs-account-requests) and checks the hot pages every Interval. Off,
	// every page keeps its usual schedule, hot or not.
	Enabled  bool          `koanf:"enabled"`
	Interval time.Duration `koanf:"interval"`
	// Max caps the hot pages: a request for one more is counted and
	// changes nothing. 0 = no cap.
	Max int `koanf:"max"`
	// A post's comments are read at every check while it is younger than
	// CommentsFresh, then at most every CommentsInterval, as are the full
	// reads that pick up replies to older comments; always only when its
	// counter grew.
	CommentsFresh    time.Duration `koanf:"comments_fresh"`
	CommentsInterval time.Duration `koanf:"comments_interval"`
	// LateCounts reads the counts of a hot page's posts (reactions,
	// comments, shares, views) once more when they are 7 days old and once
	// more at 30 days, with Enabled. The checks themselves stop at 3 days.
	LateCounts bool `koanf:"late_counts"`
}

// Tier is one adaptive scheduling tier.
type Tier struct {
	Name           string        `koanf:"name"`
	MinPostsPerDay float64       `koanf:"min_posts_per_day"`
	Interval       time.Duration `koanf:"interval"`
}

// PostRefresh re-reads the comments of posts older than the timeline
// overlap, on the page's scheduled jobs.
type PostRefresh struct {
	Enabled bool `koanf:"enabled"`
	// Windows by post age (ascending MaxAge): how often to refresh. A window
	// with Tiers only applies to pages in those tiers. Posts older than the
	// last window are no longer refreshed.
	Windows []RefreshWindow `koanf:"windows"`
	// MinInterval is the least time between two refreshes of a post whose
	// page is not hot, whatever its window says; hot pages (hot_pages) keep
	// to the windows. 0 = every page keeps to them.
	MinInterval time.Duration `koanf:"min_interval"`
	// MaxPerJob caps the post refreshes added to one page job.
	MaxPerJob int `koanf:"max_per_job"`
	// MaxBackoff caps the doubling of the interval after refreshes that
	// found nothing new (2^MaxBackoff).
	MaxBackoff int `koanf:"max_backoff"`
	// Recrawl posts with at least RecrawlMinComments comments in full when
	// they reach each age in RecrawlAt, to pick up edits and deletions.
	RecrawlAt          []time.Duration `koanf:"recrawl_at"`
	RecrawlMinComments int64           `koanf:"recrawl_min_comments"`
	// LastLook is the age at which a post gets its last refresh, and no
	// recrawl, when its page is less important (see LessImportant). 0 = the
	// windows and RecrawlAt hold for every page.
	LastLook time.Duration `koanf:"last_look"`
	// DetectDeletions marks a known top-level comment (and its replies)
	// deleted when a full read of its post (a recrawl, or a full job on a
	// post crawled before) no longer returns it. Only a complete read
	// counts: the comments it returned, with the reply counts Facebook gave
	// for them, must add up to the post's comment count from the same read,
	// within DeletionCountSlack of it (a share; 0 = exactly). Any other read
	// may be a partial answer, and its post is skipped.
	DetectDeletions    bool    `koanf:"detect_deletions"`
	DeletionCountSlack float64 `koanf:"deletion_count_slack"`
}

// RefreshWindow is one post-age band.
type RefreshWindow struct {
	MaxAge   time.Duration `koanf:"max_age"`
	Interval time.Duration `koanf:"interval"`
	Tiers    []string      `koanf:"tiers"`
}

// Budget bounds daily Facebook traffic fleet-wide. When the day's
// projected use exceeds it, backfill (p2) pauses first; if scheduled and
// on-demand work alone would still exceed it, the slower tiers' intervals
// are stretched. On-demand (p0) work is never held back.
type Budget struct {
	Enabled        bool          `koanf:"enabled"`
	RequestsPerDay int64         `koanf:"requests_per_day"` // 0 = no request budget
	BytesPerDay    int64         `koanf:"bytes_per_day"`    // 0 = no traffic budget
	Interval       time.Duration `koanf:"interval"`
	Stretch        float64       `koanf:"stretch"`         // interval factor for StretchTiers
	StretchTiers   []string      `koanf:"stretch_tiers"`   // slowest first
	ProjectionSpan time.Duration `koanf:"projection_span"` // recent use the projection extrapolates
}

type Media struct {
	Concurrency          int           `koanf:"concurrency"`
	TTL                  time.Duration `koanf:"ttl"`
	RequiredConsumers    []string      `koanf:"required_consumers"`
	MaxRetryableFailures int           `koanf:"max_retryable_failures"`
	SweepInterval        time.Duration `koanf:"sweep_interval"`
	OrphanInterval       time.Duration `koanf:"orphan_interval"`
	Presign              bool          `koanf:"presign"`
	PresignTTL           time.Duration `koanf:"presign_ttl"`
	MaxBytes             int64         `koanf:"max_bytes"`
}

type API struct {
	MaxRunningP0JobsPerClient int `koanf:"max_running_p0_jobs_per_client"`
	// MaxRunningP0Jobs caps on-demand jobs running fleet-wide (0 = no cap).
	MaxRunningP0Jobs     int `koanf:"max_running_p0_jobs"`
	DefaultRatePerMinute int `koanf:"default_rate_per_minute"`
}

type Privacy struct {
	PIIMode       string `koanf:"pii_mode"`
	AuthorHMACKey string `koanf:"author_hmac_key"`
	// DownloadAuthorAvatars queues commenters' and reply authors' profile
	// pictures for analysis (D-097), each once until it changes.
	DownloadAuthorAvatars bool `koanf:"download_author_avatars"`
	// ErasureMode is record (count requests, change nothing; the default)
	// or apply (carry them out). The platform switches every service to
	// apply in one change (D-098).
	ErasureMode string `koanf:"erasure_mode"`
	// ErasureSecondPass is the wait between a request's two passes.
	ErasureSecondPass time.Duration `koanf:"erasure_second_pass"`
	// RawErasure cleans erased accounts out of the raw files written
	// before an erasure finished (D-098 item e).
	RawErasure RawErasure `koanf:"raw_erasure"`
	Retention  Retention  `koanf:"retention"`
}

// RawErasure is the scheduler's sweep of the raw files (rawsink.Sweeper).
// It runs only in apply mode.
type RawErasure struct {
	Enabled bool `koanf:"enabled"`
	// Interval is the least time between two sweeps.
	Interval time.Duration `koanf:"interval"`
	// BytesPerSecond caps what the sweep reads and writes together.
	BytesPerSecond int `koanf:"bytes_per_second"`
}

type Retention struct {
	CommentsDays        int `koanf:"comments_days"`
	AuthorsInactiveDays int `koanf:"authors_inactive_days"`
	MetricsDays         int `koanf:"metrics_days"`
	RawPayloadDays      int `koanf:"raw_payload_days"`
	MediaRowsDays       int `koanf:"media_rows_days"`
	JobsDays            int `koanf:"jobs_days"`
}

// Load reads the config from defaults, an optional file and env vars.
func Load(path string) (*Config, error) {
	var c Config
	if _, err := pconfig.Load(configs.Default(), path, EnvPrefix, &c); err != nil {
		return nil, err
	}
	if err := c.ApplyPlatform(); err != nil {
		return nil, err
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return &c, nil
}

// MustLoadFromFlags parses --config (or FBS_CONFIG) and loads the config.
func MustLoadFromFlags(fs *flag.FlagSet, args []string) *Config {
	path := fs.String("config", os.Getenv("FBS_CONFIG"), "YAML config file(s), comma separated; later files win")
	if err := fs.Parse(args); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	c, err := Load(*path)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	return c
}

// Validate rejects configs that would misbehave at runtime.
func (c *Config) Validate() error {
	var errs []error
	if c.Crawler.YieldPages <= 0 {
		errs = append(errs, errors.New("crawler.yield_pages must be > 0"))
	}
	if c.Crawler.NewPosts.MaxAge < 0 {
		errs = append(errs, errors.New("crawler.new_posts.max_age must be >= 0 (0 = queue nothing there)"))
	}
	if d := c.Crawler.SessionWait; d < 0 || d > 2*time.Hour {
		errs = append(errs, errors.New("crawler.session_wait must be 0 to 2h"))
	}
	if r := c.Crawler.ExitRest; r.After < 0 || r.After > 0 && (r.Pause < time.Minute || r.MaxPause < r.Pause || r.MaxPause > 6*time.Hour) {
		errs = append(errs, errors.New("crawler.exit_rest: after must be >= 0, and above 0 pause at least 1m and max_pause between pause and 6h"))
	}
	if c.Crawler.NewSessionsPerHour < 0 {
		errs = append(errs, errors.New("crawler.new_sessions_per_hour must be >= 0"))
	}
	if d := c.Crawler.FilesMaxPostAge; d < 0 || d > 0 && d < 24*time.Hour {
		errs = append(errs, errors.New("crawler.files_max_post_age must be 0 or at least 24h"))
	}
	for stage, w := range c.Crawler.SessionWeights {
		if (stage != "page" && stage != "post" && stage != "thread") || w < 1 || w > 100 {
			errs = append(errs, fmt.Errorf("crawler.session_weights: %s: %d must be page, post or thread with 1 to 100", stage, w))
		}
	}
	if d := c.Crawler.FullLookEvery; d < 0 || d > 48*time.Hour {
		errs = append(errs, errors.New("crawler.full_look_every must be 0 to 48h (a look goes back three days)"))
	}
	if l := c.Crawler.LessImportant; l.OldPostComments < 0 || l.MinReplies < 0 || l.OldPostComments > 0 && l.OldPostAge < 24*time.Hour {
		errs = append(errs, errors.New("crawler.less_important: old_post_comments and min_replies must be 0 or more, and old_post_age at least 24h"))
	}
	if d := c.Scheduler.PostRefresh.LastLook; d != 0 && (d < 24*time.Hour || d > 30*24*time.Hour) {
		errs = append(errs, errors.New("scheduler.post_refresh.last_look must be 0, or 24h to 720h"))
	}
	if d := c.Scheduler.ReaperMaxAgeBackfill; d < 0 || d > 7*24*time.Hour {
		errs = append(errs, errors.New("scheduler.reaper_max_age_backfill must be 0 to 168h (a job's state is kept that long)"))
	}
	if c.Limits.MaxAgeDays > c.Limits.MaxAgeCapDays {
		errs = append(errs, errors.New("limits.max_age_days exceeds limits.max_age_cap_days"))
	}
	if c.FB.ExitRPS < 0 {
		errs = append(errs, errors.New("fb.exit_rps must be >= 0 (0 = identity_rps)"))
	}
	if c.FB.RawSample < 0 || c.FB.RawSample > 1 {
		errs = append(errs, errors.New("fb.raw_sample must be between 0 and 1"))
	}
	if m := c.Privacy.ErasureMode; m != "record" && m != "apply" {
		errs = append(errs, fmt.Errorf("privacy.erasure_mode %q must be record or apply", m))
	}
	if c.Privacy.ErasureSecondPass <= 0 {
		errs = append(errs, errors.New("privacy.erasure_second_pass must be positive"))
	}
	if r := c.Privacy.RawErasure; r.Enabled && (r.Interval <= 0 || r.BytesPerSecond <= 0) {
		errs = append(errs, errors.New("privacy.raw_erasure: interval and bytes_per_second must be positive"))
	}
	switch c.Privacy.PIIMode {
	case "full", "pseudonymized":
	default:
		errs = append(errs, fmt.Errorf("privacy.pii_mode %q must be full or pseudonymized", c.Privacy.PIIMode))
	}
	// The author key pseudonymises commenters and matches erased authors on
	// later scrapes. A known or short key lets anyone confirm a guessed
	// Facebook id from an author_key. Generate one per deployment (e.g.
	// openssl rand -hex 32) and never change it: suppression entries are
	// stored under it.
	// In full mode (the owner's D-003: author ids and names are ordinary
	// data) the key hides nothing the row doesn't already show.
	if c.Service.Env != "dev" && c.Privacy.PIIMode == "pseudonymized" {
		if k := c.Privacy.AuthorHMACKey; k == "" || k == "dev-only-change-me" || len(k) < 32 {
			errs = append(errs, errors.New("privacy.author_hmac_key must be a secret of at least 32 characters (e.g. openssl rand -hex 32)"))
		}
	}
	if c.Media.TTL <= 0 {
		errs = append(errs, errors.New("media.ttl must be > 0"))
	}
	if c.Scheduler.DefaultInterval <= 0 {
		errs = append(errs, errors.New("scheduler.default_interval must be > 0"))
	}
	if c.Scheduler.DormantAfter > 0 && c.Scheduler.DormantInterval <= 0 {
		errs = append(errs, errors.New("scheduler.dormant_interval must be > 0 when dormant_after is set"))
	}
	for i, t := range c.Scheduler.Tiers {
		if t.Name == "" || t.Interval <= 0 {
			errs = append(errs, fmt.Errorf("scheduler.tiers[%d] needs a name and an interval", i))
		}
		if i > 0 && t.MinPostsPerDay > c.Scheduler.Tiers[i-1].MinPostsPerDay {
			errs = append(errs, errors.New("scheduler.tiers must be ordered by min_posts_per_day, highest first"))
		}
	}
	if h := c.Scheduler.HotPages; h.Enabled && (h.Interval < time.Minute || h.CommentsInterval < h.Interval || h.CommentsFresh <= 0 || h.Max < 0) {
		errs = append(errs, errors.New("scheduler.hot_pages: interval must be at least 1m, comments_interval at least interval, comments_fresh > 0 and max >= 0"))
	}
	for i, w := range c.Scheduler.PostRefresh.Windows {
		if w.Interval <= 0 || (i > 0 && w.MaxAge <= c.Scheduler.PostRefresh.Windows[i-1].MaxAge) {
			errs = append(errs, errors.New("scheduler.post_refresh.windows need intervals and ascending max_age"))
			break
		}
	}
	if c.Scheduler.PostRefresh.MinInterval < 0 {
		errs = append(errs, errors.New("scheduler.post_refresh.min_interval must be >= 0"))
	}
	switch c.Kafka.SASL.Mechanism {
	case "", "plain", "scram-sha-256", "scram-sha-512":
	default:
		errs = append(errs, fmt.Errorf("kafka.sasl.mechanism %q: want plain, scram-sha-256 or scram-sha-512", c.Kafka.SASL.Mechanism))
	}
	if c.Kafka.SASL.Mechanism != "" && c.Kafka.SASL.Username == "" {
		errs = append(errs, errors.New("kafka.sasl needs a username"))
	}
	if s := c.Scheduler.PostRefresh.DeletionCountSlack; s < 0 || s >= 1 {
		errs = append(errs, errors.New("scheduler.post_refresh.deletion_count_slack must be in [0, 1)"))
	}
	if c.RegistrySync.Interval <= 0 || c.RegistrySync.Timeout <= 0 {
		errs = append(errs, errors.New("registry_sync.interval and registry_sync.timeout must be > 0"))
	}
	if m := c.Mentions; m.Enabled {
		if m.MaxChecksPerDay < 0 || m.MaxNewPerDay < 0 || m.Concurrency <= 0 {
			errs = append(errs, errors.New("mentions.max_checks_per_day and max_new_per_day must be >= 0, mentions.concurrency > 0"))
		}
		if m.RecheckAfter <= 0 || m.RetryBackoff <= 0 || m.RetryMaxBackoff < m.RetryBackoff {
			errs = append(errs, errors.New("mentions.recheck_after and retry_backoff must be > 0, retry_max_backoff at least retry_backoff"))
		}
		if _, err := time.LoadLocation(m.TimeZone); err != nil || m.TimeZone == "" {
			errs = append(errs, fmt.Errorf("mentions.time_zone %q is not a time zone name (e.g. Asia/Baghdad)", m.TimeZone))
		}
		if m.RetentionDays < 0 || m.CandidateWeight < 0 || m.MaxFailures < 0 {
			errs = append(errs, errors.New("mentions.retention_days, candidate_weight and max_failures must be >= 0"))
		}
		if m.PageLoadShare < 0 || m.PageLoadShare > 1 || (m.PageLoadShare > 0 && m.ShareWindow <= 0) {
			errs = append(errs, errors.New("mentions.page_load_share must be between 0 and 1, with share_window > 0"))
		}
	}
	if d := c.Discovery; d.KeywordListFile != "" && d.KeywordListInterval <= 0 {
		errs = append(errs, errors.New("discovery.keyword_list_interval must be > 0 with discovery.keyword_list_file"))
	}
	if d := c.Discovery; d.Enabled {
		if d.Interval <= 0 || d.Window < d.Interval {
			errs = append(errs, errors.New("discovery.interval must be > 0 and discovery.window at least as long"))
		}
		if d.MaxNewPerDay < 0 || d.Concurrency <= 0 {
			errs = append(errs, errors.New("discovery.max_new_per_day must be >= 0 and discovery.concurrency > 0"))
		}
	}
	return errors.Join(errs...)
}
