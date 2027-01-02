// Package metrics holds the Prometheus registry and the service metrics
// shared across binaries. Metric names are prefixed with fbs_.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// Registry is the process registry exposed on /metrics.
var Registry = prometheus.NewRegistry()

func init() {
	Registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
}

func counterVec(name, help string, labels ...string) *prometheus.CounterVec {
	c := prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: "fbs", Name: name, Help: help}, labels)
	Registry.MustRegister(c)
	return c
}

func histVec(name, help string, buckets []float64, labels ...string) *prometheus.HistogramVec {
	h := prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: "fbs", Name: name, Help: help, Buckets: buckets}, labels)
	Registry.MustRegister(h)
	return h
}

func counter(name, help string) prometheus.Counter {
	c := prometheus.NewCounter(prometheus.CounterOpts{Namespace: "fbs", Name: name, Help: help})
	Registry.MustRegister(c)
	return c
}

// ResetLeaderGauges clears what only the leader scheduler publishes, when a
// scheduler stops being the leader: a former leader's last values would
// otherwise stay beside the new leader's, and a plain sum() would count the
// list, the queue and the schedule twice (as after the database outage of
// 13 Nov). Series go; plain gauges read 0, as on every non-leader.
func ResetLeaderGauges() {
	for _, v := range []*prometheus.GaugeVec{ConsumerLag, MentionAccounts, MentionQueue, ScheduledKinds,
		ScheduleLag, PageTier, PageScoreTier, ScoreScheduleLag, BudgetUsed, BudgetProjected, BudgetLimit} {
		v.Reset()
	}
	for _, g := range []prometheus.Gauge{MentionChecksUsed, MentionInFlight, MentionEvents, AIMDCeiling, FleetRPS,
		BudgetBackfillPaused, BudgetStretch, FleetBlockRate, AIMDBlockRate, HotPages, HotPagesMax,
		HotPagesScheduled, HotPagesLate, ErasureUnanswered} {
		g.Set(0)
	}
}

func gauge(name, help string) prometheus.Gauge {
	g := prometheus.NewGauge(prometheus.GaugeOpts{Namespace: "fbs", Name: name, Help: help})
	Registry.MustRegister(g)
	return g
}

func gaugeVec(name, help string, labels ...string) *prometheus.GaugeVec {
	g := prometheus.NewGaugeVec(prometheus.GaugeOpts{Namespace: "fbs", Name: name, Help: help}, labels)
	Registry.MustRegister(g)
	return g
}

var (
	// Facebook requests.
	FBRequests      = counterVec("fb_requests_total", "Facebook requests by query and response class.", "query", "class", "tier")
	FBRequestSecs   = histVec("fb_request_seconds", "Facebook request latency.", prometheus.ExponentialBuckets(0.05, 2, 10), "query", "tier")
	FBResponseBytes = histVec("fb_response_bytes", "Decoded Facebook response size.", prometheus.ExponentialBuckets(1024, 2, 12), "query")
	ProxyBytes      = counterVec("proxy_bytes_total", "Wire bytes through each proxy tier.", "tier", "dir")

	// Parsing.
	ParseTotal        = counterVec("parse_total", "Parser runs by outcome.", "query", "parser_version", "outcome")
	ParseMissingField = counterVec("parse_missing_field_total", "Optional or required fields missing from responses.", "query", "field")
	ParseShadow       = counterVec("parse_shadow_total", "Responses a candidate (shadow) parser also parsed, by outcome (same, differs, drift, error).", "query", "outcome")

	// Identities.
	IdentityActive  = gaugeVec("identity_active", "Live identities in this pod.", "tier")
	IdentityRetired = counterVec("identity_retired_total", "Retired identities by reason.", "tier", "reason")
	// SessionShare and SessionsMoved are the sessions shared between the
	// crawlers (crawler.share_sessions).
	SessionShare  = gaugeVec("session_share", "Sessions this crawler has that can work now, could use, and gets as its part of all.", "tier", "what")
	SessionsMoved = counterVec("sessions_moved_total", "Sessions passed between crawlers, by direction (given, taken).", "tier", "direction")
	// IdentityRequests and IdentityAfterRest tell whether a rate limit falls
	// on the session or on its exit, and whether waiting it out helps.
	IdentityRequests  = histVec("identity_requests", "Requests an identity had made when it was retired, by reason.", []float64{1, 3, 10, 30, 100, 200, 400, 800, 1600, 3200}, "reason")
	IdentityAfterRest = counterVec("identity_after_rest_total", "Answers to an identity's first request after a rest, by the rate limits in a row before it.", "limits", "class")
	// ExitsResting and ExitRests are the exits that refused a kind of task and
	// get no more of it for now (crawler.exit_rest).
	ExitsResting = gaugeVec("exits_resting", "Exits this crawler sends none of a kind of task now, because they refused it.", "kind")
	ExitRests    = counterVec("exit_rests_total", "Rests of an exit from a kind of task: begun after refusals in a row, longer after a refused try, over with an answer.", "kind", "event")
	// ExitAnswers has one series per static exit, query and outcome: whether
	// more addresses would answer more, or be refused as often.
	ExitAnswers = counterVec("exit_answers_total", "Facebook's answers to GraphQL requests by static exit and query (ok, limited, other).", "exit", "query", "outcome")
	// ExitPageLoads is ExitAnswers for page loads: whether the exits that load
	// most are the ones that Facebook limits.
	ExitPageLoads = counterVec("exit_page_loads_total", "Page loads by static exit and outcome (ok, walled, failed: no answer, other).", "exit", "outcome")
	// PageLoadsDeferred counts page loads an exit put off: "paced" (the
	// minimum interval) or "backoff" (after a walled or failed page load), and
	// those put off for all exits, "new_sessions" (crawler.new_sessions_per_hour).
	PageLoadsDeferred = counterVec("proxy_page_loads_deferred_total", "Page loads put off by an exit's page-load gate, by reason.", "tier", "reason")
	Bootstraps        = counterVec("bootstrap_total", "Identity bootstraps.", "method", "outcome")
	// PageKinds counts page profiles read, by where ("check": a mention
	// check; "crawl": a scheduled run), the kind they read as, and the
	// signal that decided it (parse.Page).
	PageKinds = counterVec("page_kinds_total", "Page profiles read, by where, the kind they read as and the signal that decided it.", "source", "kind", "signal")
	// PageGateErrors counts calls to the shared page-load gate that failed,
	// so the process paced that page load on its own.
	PageGateErrors = counter("proxy_page_gate_errors_total", "Shared page-load gate calls that failed (the process paced on its own).")

	// The caption probe (D-056): video nodes of posts parsed, and the
	// caption-like keys found in them, by path and value type (never values).
	VideoNodes    = counter("video_nodes_total", "Video nodes of posts the parsers read (the caption probe).")
	CaptionFields = counterVec("caption_fields_total", "Caption-like keys in posts' video nodes, by path from the node and value type; never values.", "path")

	// Discovery: keyword searches by outcome (ok, error, unavailable),
	// posts they returned, and what became of each: a mention of a page
	// already scheduled (existing), one that added a page (added), one
	// over discovery.max_new_per_day (capped), or one skipped (outside the
	// window, a group, a profile with include_profiles off, text without the
	// keyword, an erased page).
	DiscoverySearches = counterVec("discovery_searches_total", "Discovery keyword searches.", "language", "outcome")
	DiscoveryResults  = counterVec("discovery_results_total", "Posts discovery searches returned, by what became of them.", "outcome")
	DiscoveryAdded    = counterVec("discovery_pages_added_total", "Pages and profiles discovery added to the schedule.", "kind")

	// Mentions (docs/runbooks/operations.md, "Mentions"): mentions the
	// persister recorded from new posts and comments, by how they mention
	// (tag, link, share, author); checks by outcome (public, private,
	// unavailable; listed: on the main list already; failed: a wall, rate
	// limit or proxy error; suppressed: erased; capped: the daily cap came
	// first); accounts added; the days each cap (checks, adds) was reached.
	MentionsFound   = counterVec("mentions_found_total", "Mentions recorded from new posts and comments, by how they mention.", "via")
	MentionChecks   = counterVec("mention_checks_total", "Account checks by outcome.", "outcome")
	MentionsAdded   = counterVec("mention_pages_added_total", "Pages and profiles the mentions flow added to the schedule.", "kind")
	MentionCapHits  = counterVec("mention_cap_hits_total", "Times a mentions daily cap (checks, adds) was reached.", "cap")
	MentionAccounts = gaugeVec("mention_accounts", "Checked-accounts list by status (leader scheduler).", "status")
	MentionQueue    = gaugeVec("mention_queue", "Accounts waiting for a check, by rank: page, mentioned, author (leader scheduler).", "rank")
	// MentionCheckFailures: why checks fail, by the step that failed (page:
	// the account's page load; timeline: its timeline request) and reason
	// (a detect class, transport, drift, names_nothing, bad_reference,
	// database).
	MentionCheckFailures = counterVec("mention_check_failures_total", "Failed account checks by step and reason.", "step", "reason")
	// ScheduledKinds: enabled pages on the schedule by how they came (seed,
	// mention, ...) and what their own page reads as (page, profile: a
	// person, unknown).
	ScheduledKinds    = gaugeVec("scheduled_kinds", "Enabled scheduled pages by source and kind (leader scheduler).", "source", "kind")
	FirstRunHistory   = counter("first_run_history_total", "New pages whose history the planner queued as a backfill on p2 (D-068).")
	MentionInFlight   = gauge("mention_checks_in_flight", "Check tasks queued and not finished, against the page-load share's window (leader scheduler).")
	MentionChecksUsed = gauge("mention_checks_used", "Checks started today, against mentions.max_checks_per_day (leader scheduler).")
	MentionEvents     = gauge("mention_events_pending", "Mention events the persister wrote and the leader has not counted yet.")

	// Tasks.
	Tasks       = counterVec("tasks_total", "Crawl tasks by stage, lane and outcome.", "stage", "lane", "outcome")
	TaskSeconds = histVec("task_seconds", "Crawl task duration.", prometheus.ExponentialBuckets(0.1, 2, 12), "stage")
	TaskYields  = counterVec("task_yields_total", "Tasks that yielded a continuation.", "stage")
	DLQ         = counterVec("dlq_total", "Tasks sent to the dead letter queue.", "stage", "reason")
	// Retries: reason is a short code (RetryReason), never the free text:
	// tier_open, exits_paced, exit_paused, paced, query_breaker, a response
	// class, transport, produce, checkpoint, database, ... or other.
	Retries = counterVec("retries_total", "Tasks sent to a retry topic, by stage, delay tier and reason.", "stage", "tier", "reason")

	// Coverage.
	CommentCompleteness = histVec("comment_completeness_ratio", "Collected / reported comments per post at job completion.", []float64{0.1, 0.25, 0.5, 0.7, 0.8, 0.9, 0.95, 0.99, 1.0, 1.01}, "lane")
	TimelineTruncated   = counterVec("timeline_truncated_total", "Timelines that hit a login wall before the end of the window.", "reason")

	// Media.
	MediaDiscoveryToStored = histVec("media_discovery_to_stored_seconds", "Time from media discovery to object stored.", prometheus.ExponentialBuckets(1, 2, 14), "kind")
	MediaOutcome           = counterVec("media_download_total", "Media downloads by outcome.", "kind", "outcome")
	// AuthorPictures counts commenters' and reply authors' profile pictures
	// (D-097) by outcome: queued (new or changed), known (already stored
	// or handed over).
	AuthorPictures = counterVec("author_pictures_total", "Commenters' profile pictures by outcome (queued, known).", "outcome")
	MediaDeleted   = counterVec("media_deleted_total", "Media objects deleted by reason.", "reason")

	// Erasure (D-098): counts only, never who.
	ErasureRecords    = counterVec("erasure_records_total", "lifecycle.erasure.v1 records by outcome (invalid, other_platform, person, recorded, queued, replay). In apply mode a Facebook account's invalid one is answered as refused.", "outcome")
	ErasureOutcomes   = counterVec("erasure_outcomes_total", "Answers sent on lifecycle.erasure_outcomes.v1, by result (done, nothing_held, invalid, replacement_taken).", "result")
	ErasureUnanswered = gauge("erasure_unanswered", "The platform's erasure requests not answered yet: waiting for a pass or the raw-file sweep, failed, or the answer not delivered.")
	ErasurePending    = gauge("erasure_pending", "Erasure requests waiting for a pass (in record mode, all of them).")
	ErasurePasses     = counterVec("erasure_passes_total", "Erasure passes by pass (first, second) and outcome (done, retry, failed).", "pass", "outcome")
	ErasureRows       = counterVec("erasure_rows_total", "Rows an erasure changed, by what was done (deleted, replaced, republished), and the collected pages it left out (kept).", "op")
	// Raw files (D-098 item e): counts only, never who or which file.
	RawErasureLines   = counterVec("raw_erasure_lines_total", "Raw responses cleaned of erased accounts, by where (capture, sweep) and what was done (rewritten, dropped).", "where", "op")
	RawErasureObjects = counterVec("raw_erasure_objects_total", "Raw files the sweep read, by outcome (scanned, rewritten, removed, failed).", "outcome")
	RawErasurePending = gauge("raw_erasure_pending", "Finished erasure requests whose raw files wait for the sweep.")

	// Persistence and jobs.
	PersistRows = counterVec("persist_rows_total", "Rows written by the persister.", "entity", "op")
	// ContractEvents counts the unified contract's events (content.*) by
	// kind and outcome: published, unchanged (content or counts as last
	// sent), invalid (refused by the contract's conformance checks, not
	// sent), failed (the produce failed; the backfill sends it later) or
	// withdrawn (the old ID of a post once filed under its page's number).
	ContractEvents = counterVec("contract_events_total", "Events for the unified contract's topics, by kind and outcome.", "kind", "outcome")
	// CandidatesIn counts the candidates read from discovery.candidate.v1 by
	// result: new (taken in), counted (one more sighting of an account in
	// the list), ignored (erased), invalid (no Facebook account in it),
	// skipped (for another platform, or fbs's own).
	CandidatesIn = counterVec("candidates_in_total", "Candidates read from discovery.candidate.v1, by result.", "result")
	// KeywordRecords counts the keyword sources' records by source (list,
	// variant, discovered) and result: applied, stale (an older version),
	// removed (a tombstone), invalid (failed the contract's checks),
	// unchanged (the list file as last read), skipped_terms (terms fbs can't
	// search: a language it doesn't search in, too long).
	KeywordRecords = counterVec("keyword_records_total", "Keyword source records read, by source and result.", "source", "result")
	CommentChanges = counterVec("comment_changes_total", "Stored comments edited, marked deleted or seen again after a deletion, by kind (edited, deleted, restored).", "kind")
	DeletionChecks = counterVec("deletion_checks_total", "Full comment reads of a post checked for deleted comments, by outcome (checked, skipped_partial: fewer comments than Facebook counts, skipped_over: more, skipped_no_count, skipped_unsure: only an earlier count, and what was written since isn't known for certain).", "outcome")
	// DeletionCheckRatio and DeletionCheckUnreturned tell a partial comment
	// list from a count that is only a little off. The ratio is what a full
	// read returned over Facebook's count from the same read, or the last one
	// stored before it (without what was written since): of "all" (the
	// comments and the replies Facebook counts under them, what the check
	// compares) and of "top" (the comments alone: 1 here and more than 1 for
	// "all" would mean the count leaves replies out). Unreturned is the share
	// of the post's stored comments the read didn't return: 0 on a skipped
	// post means its list was complete all the same.
	DeletionCheckRatio      = histVec("deletion_check_ratio", "Comments a full read returned / Facebook's count from the same read or the last one stored before it, with the replies counted under them (all) and without (top).", []float64{0.25, 0.5, 0.7, 0.8, 0.9, 0.95, 0.98, 0.99, 0.9999, 1, 1.01, 1.02, 1.05, 1.1, 1.25, 1.5, 2, 3}, "of")
	DeletionCheckUnreturned = histVec("deletion_check_unreturned_ratio", "Share of a post's stored comments that a full read of it did not return, by the check's outcome.", []float64{0, 0.01, 0.02, 0.05, 0.1, 0.25, 0.5, 0.75, 1}, "outcome")
	PersistBatch            = histVec("persist_batch_seconds", "Persister batch flush duration.", prometheus.ExponentialBuckets(0.005, 2, 12), "entity")
	Jobs                    = counterVec("jobs_total", "Jobs reaching a terminal state.", "status", "lane")
	// ScheduleSlots counts what became of a due page: its run "started",
	// started while its last one's comments still wait ("overlapped"), or was
	// left out because its last one hadn't ended ("skipped").
	ScheduleSlots = counterVec("schedule_slots_total", "Due pages by what became of them (started, overlapped, skipped).", "outcome")
	ScheduleLag   = gaugeVec("schedule_lag_seconds", "Age of the oldest due page in the schedule.", "tier")
	PageTier      = gaugeVec("scheduled_pages", "Scheduled pages per adaptive tier.", "tier")
	// PageScoreTier and ScoreScheduleLag are the same by account-score tier
	// (hot, warm, long_tail, dormant): the long tail waits longest when the
	// crawl can't keep up.
	PageScoreTier    = gaugeVec("scheduled_pages_by_score", "Scheduled pages per account-score tier.", "score_tier")
	ScoreScheduleLag = gaugeVec("schedule_lag_by_score_seconds", "Age of the oldest due page per account-score tier.", "score_tier")
	// The pages clients watch (scheduler.hot_pages): counts only, never which.
	HotPages          = gauge("hot_pages", "Hot pages, disabled ones included.")
	HotPagesMax       = gauge("hot_pages_max", "Most pages that may be hot (scheduler.hot_pages.max; 0 = no cap).")
	HotPagesScheduled = gauge("hot_pages_scheduled", "Hot pages that are being checked: enabled and not resting.")
	HotPagesLate      = gauge("hot_pages_late", "Of those, the ones whose check is over an hour overdue, counted from the last timeline read (or word that the page is gone).")
	AccountRequests   = counterVec("account_requests_total", "registry.account_request.v1 records by outcome (hot, normal, unchanged, unknown_page, full, other_action, other_platform, invalid).", "outcome")
	LateCounts        = counterVec("late_counts_total", "Counts of hot pages' posts at 7 and 30 days (scheduler.hot_pages.late_counts), by outcome: due (put on a check), read, missed (the scan ended without them; two tries for each age).", "outcome")
	GonePosts         = counterVec("gone_posts_total", "Posts that disappear (crawler.gone_posts), by event: missing (a check read the timeline to the end without them), noted (Facebook says one isn't there; asked again later), unproven (it says so to a session that read no comments lately, which counts for nothing), there (asked, and it is), gone (marked unavailable), back (marked visible again).", "event")
	PostRefreshes     = counterVec("post_refreshes_total", "Post comment refreshes dispatched, by kind (refresh, recrawl).", "kind")
	PostsAlreadyRead  = counterVec("posts_already_read_total", "Comments tasks ended without a request because the post was read after they were queued (crawler.skip_read_posts), by lane.", "lane")
	PostsUnfinished   = counterVec("posts_unfinished_total", "Comments tasks for what is new that read the post whole instead, because no whole read of it had ever ended, by lane.", "lane")
	PostsJoined       = counterVec("posts_joined_total", "Posts not queued because a task that will read their comments already waits (crawler.join_queued_posts), by what asked: check (a page's run), refresh (a due refresh), recrawl (a whole read after one of what is new).", "by")
	PostsBeingRead    = counterVec("posts_being_read_total", "Posts left to the reading of their comments that is under way (crawler.one_reading_per_post), by what asked: check, refresh, recrawl (as posts_joined_total), task (one queued before).", "by")
	TimelineLooks     = counterVec("timeline_looks_total", "Scheduled checks of a page's timeline that ended, by how far they look: full (back through the last three days), short (to the posts already known: crawler.full_look_every).", "look")
	// PostFiles tells whether the parser finds the files of the posts that have
	// one: until 2 January 2027 it missed 99 of 100, and nothing showed it.
	PostFiles            = counterVec("post_files_total", "Posts read from timelines that have a photo or video, by type and whether the answer gave a file's address (yes, no).", "type", "file")
	LeftOut              = counterVec("left_out_total", "What a scheduled reading left out on purpose, by what: files_old_posts (posts whose files weren't queued, older than crawler.files_max_post_age); posts_until_look (a post's new comments, until its page's next look back: crawler.full_look_every), threads_unchanged (reply threads, in a whole re-reading: crawler.skip_read_threads); on less important pages (crawler.less_important) posts_top_only (old posts with more than their top comments), threads_old_posts (reply threads on those posts) and threads_small (reply threads with few replies).", "what")
	GrowthRecrawls       = counter("growth_recrawls_total", "Whole readings of a post asked for because its comment count had grown by more than the new comments a reading found.")
	SessionWait          = histVec("session_wait_seconds", "How long tasks waited for a session, by stage, line (p0, new, p1, p2) and whether they got one (crawler.session_wait).", prometheus.ExponentialBuckets(1, 2, 13), "stage", "line", "got")
	BreakerState         = gaugeVec("breaker_state", "Circuit breaker state (0 closed, 1 half-open, 2 open).", "name")
	QueryShortCircuit    = counterVec("fb_query_short_circuit_total", "Requests not sent because the query's breaker is open.", "query")
	SchedulerLeader      = gauge("scheduler_leader", "1 on the scheduler pod that holds the leader lock.")
	AIMDCeiling          = gauge("aimd_ceiling_rps", "Fleet-wide Facebook request ceiling set by AIMD.")
	AIMDAdjustments      = counterVec("aimd_adjustments_total", "AIMD ceiling changes by direction.", "direction")
	FleetRPS             = gauge("fleet_rps", "Facebook GraphQL responses per second across the fleet (last AIMD window).")
	BudgetUsed           = gaugeVec("budget_used", "Facebook traffic used today (UTC), by kind (requests, bytes) and lane.", "kind", "lane")
	BudgetProjected      = gaugeVec("budget_projected", "Facebook traffic projected by the end of the day, by kind.", "kind")
	BudgetLimit          = gaugeVec("budget_limit", "Daily traffic budget by kind (0 = none).", "kind")
	BudgetBackfillPaused = gauge("budget_backfill_paused", "1 while the budget holds backfill (p2) back.")
	BudgetStretch        = gauge("budget_stretch", "Interval factor the budget applies to the slow tiers (1 = none).")
	FleetBlockRate       = gauge("fleet_block_rate", "Share of fleet GraphQL responses that were blocks (last AIMD window).")
	AIMDBlockRate        = gauge("aimd_block_rate", "The same without sessions' first answers after a rest: what AIMD goes by.")
	LaneSlots            = gaugeVec("lane_slots", "Shared crawl slots per stage and lane: used, or tasks waiting for one.", "stage", "lane", "state")
	APIRequests          = counterVec("api_requests_total", "API requests.", "route", "code")
	KafkaProduce         = counterVec("kafka_produce_total", "Produced records.", "topic", "outcome")
	KafkaCommitted       = counterVec("kafka_commits_total", "Offset commits.", "group", "outcome")
	KafkaHandlerPanics   = counterVec("kafka_handler_panics_total", "Record handlers that panicked (the record is retried; its partition waits).", "group")
	ConsumerLag          = gaugeVec("kafka_consumer_lag", "Records behind the end of each topic, per fbs consumer group (leader scheduler).", "group", "topic")

	// Registry sync (fbs-registry-sync).
	RegistrySyncRuns        = counterVec("registry_sync_runs_total", "Registry sync runs by status (ok, degraded, error).", "status")
	RegistrySyncLastSuccess = gauge("registry_sync_last_success_timestamp_seconds", "When the last registry sync run that gave every query a verdict completed.")
	RegistryChecks          = counterVec("registry_checks_total", "Registry entry checks on canary pages by entry status and verdict.", "query", "status", "verdict")
	RegistryPromotions      = counterVec("registry_promotions_total", "doc_ids promoted to active.", "query")
	RegistryQueryHealthy    = gaugeVec("registry_query_healthy", "1 when the query's active doc_id parsed on a canary page (or a replacement was promoted), 0 when it failed with none to promote.", "query")
	RegistryDiscovered      = gauge("registry_discovered_operations", "Relay operations found in the canary pages' bundles in the last run.")
)
