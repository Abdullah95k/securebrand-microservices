# Operations runbook

Every binary exposes `/metrics`, `/healthz` and `/readyz` on `:9090`.
All metric names start with `fbs_`.

- **`/healthz` (liveness)** checks nothing outside the process.
- **`/readyz` (readiness)** checks the stores (PostgreSQL, Valkey, Kafka) at most once a minute, each check with its own 3-second timeout, and answers from the last result in between, a failure included. A pod that has just recovered can stay unready for up to a minute.

## PostgreSQL through PgBouncer

Production reaches PostgreSQL only through PgBouncer in transaction mode, and the server has few connection slots for every service (the platform's `docs/platform/postgres.md`). fbs fits it:

- **No server-side prepared statements:** every pool runs in pgx's `cache_describe` mode (`internal/platform/pg`).
- **Pools:** 4 connections per process by default (`postgres.max_conns`). Every transaction is short and makes no network call to anything else.
- **No session state.** Temporary tables live inside one transaction (`ON COMMIT DROP`), and locks are transaction-scoped (`pg_advisory_xact_lock`).
- **Leases, not session locks.** The scheduler's leader and registry-sync's runs hold a row in `leases` (`internal/platform/leader`):
  - the holder renews it every 5 s, and its work stops at once if a renewal fails or finds it taken;
  - a standby tries every 15 s;
  - a holder that stops hands the lease back. One that dies leaves it to expire after 15 s.

  Two schedulers can run.
- **Little traffic while idle:**
  - idle loops back off: erasure from 2 s and mention aggregation from 5 s, each up to 30 s;
  - crawlers reread the query registry every 60 s;
  - a connection is pinged only after a minute idle.
- **A full database at start-up is waited out.** That means `53300`, `57P03`, `53000`, and PgBouncer's `query_wait_timeout`, "server login has been failing" and "no more connections allowed".
  - **Services:** wait up to 10 minutes.
  - **Deploy hooks** (`fbctl migrate up`, `fbctl pages seed`): wait up to 45 minutes, backing off up to 15 s and logging each wait.
  - **A wrong password, or any other error,** fails at once.
- **Tested:** CI runs the integration tests through PgBouncer in transaction mode with `max_prepared_statements = 0` (`test/pgbouncer/pgbouncer.ini`); `make test-pgbouncer` runs them the same way.

## Key signals

| Signal | Metric | Healthy |
|---|---|---|
| Request outcomes | `fbs_fb_requests_total{query,class,tier}` | `ok` ≥ 95% |
| Block rate | classes `rate_limited`, `login_wall`, `checkpoint`; fleet-wide `fbs_fleet_block_rate` | < 5% |
| Fleet ceiling | `fbs_aimd_ceiling_rps`, `fbs_fleet_rps`, `fbs_aimd_adjustments_total{direction}` | ceiling stable or rising; `fleet_rps` close to it when there is backlog |
| Breakers | `fbs_breaker_state{name="proxy:..."}`, `{name="query:..."}` (2 = open), `fbs_fb_query_short_circuit_total` | all 0 |
| Lanes | `fbs_lane_slots{stage,lane,state}` | `waiting` on p0 ≈ 0 |
| Schedule | `fbs_scheduled_pages{tier}`, `fbs_schedule_lag_seconds{tier}`, `fbs_post_refreshes_total{kind}` | lag < tier interval |
| Budget | `fbs_budget_used{kind,lane}`, `fbs_budget_projected{kind}`, `fbs_budget_limit{kind}`, `fbs_budget_backfill_paused`, `fbs_budget_stretch` | projected < limit |
| Parser health | `fbs_parse_total{outcome="drift"}`, `fbs:parse_missing_per_response:rate1h` (vs 7d ago), `fbs_parse_shadow_total` | drift ≈ 0; optional fields as last week |
| Registry | `fbs_registry_query_healthy{query}`, `fbs_registry_sync_last_success_timestamp_seconds`, `fbs_registry_promotions_total{query}`, `fbs_registry_checks_total{query,status,verdict}` | all 1; last success < 1h ago |
| Coverage | `fbs_comment_completeness_ratio` | median at the Phase 0 baseline |
| Truncation | `fbs_timeline_truncated_total` | flat |
| Retries / DLQ | `fbs_retries_total`, `fbs_dlq_total{reason}` | low, flat |
| Identity churn | `fbs_identity_retired_total{reason}` | mostly `max_requests`/`sticky_expiry` |
| Proxy bandwidth | `fbs_proxy_bytes_total{tier}` | within budget |
| Jobs | `fbs_jobs_total{status}` | `completed` dominates |
| Schedule lag | `fbs_schedule_lag_seconds` | < planner interval |
| Media | `fbs_media_download_total{outcome}`, `fbs_media_deleted_total{reason}` | `ttl_expired` ≈ 0 |
| Persister | `fbs_persist_batch_seconds`, `fbs_kafka_consumer_lag{group="fbs-persister"}` | lag < 1 min |
| Consumer lag | `fbs_kafka_consumer_lag{group,topic}` (leader scheduler) | p0 groups ≈ 0 |

## Alerts and dashboards

The chart ships the alerting and recording rules in `deploy/helm/fbs/files/alerts.yaml`; set `alerts.enabled` to install them as a PrometheusRule. The Grafana dashboard **fbs / Overview** is in `deploy/helm/fbs/files/dashboards/`; set `dashboards.enabled` to install it for the Grafana sidecar. Every alert links to the section of this runbook that handles it. The thresholds are starting points: tune them once Phase 0 has a baseline.

Only the leader scheduler publishes AIMD, budget, schedule-lag, consumer-lag, schedule (`fbs_scheduled_pages`, `fbs_scheduled_kinds`) and mention-list values (`fbs_mention_accounts`, `fbs_mention_queue`, ...). Every fbs binary exports the plain gauges at 0. A scheduler that loses the lease clears them (until 13 Nov a former leader kept its last values, and a plain `sum()` counted the list and the schedule twice after the lease moved). The rules still read them through `fbs:leader:*` recording rules, which join on `fbs_scheduler_leader == 1`; in ad-hoc queries that join, or `max()`, is the safe read across a lease change.

`fbs_kafka_consumer_lag{group,topic}` is published by the leader scheduler every 30s, so lag alerts need no separate Kafka exporter.

## Block storm (block rate > 10%)

The fleet reacts on its own, at three levels:

- **Page:** a page whose HTML comes back with session tokens but names nothing (restricted to logged-in viewers by age or country, or removed) is loaded twice more on later attempts (usually through other identities), then marked unavailable (`pages_unavailable`) like a deleted page. It is checked again on its next scheduled crawl.
- **Identity:** a rate-limited identity cools down; one that keeps being blocked, walled or checkpointed is retired, and so is one whose exit stops answering (3 transport failures in a row: `reason="transport"`). Soft errors (server errors, HTML instead of GraphQL) in a row: the second drops the identity's tokens, so its next use loads a page for fresh ones, and the fourth retires it (`reason="soft_errors"`).
- **Exit bucket:** a static IP endpoint's /24, a hostname endpoint's host and port (providers that sell static IPs behind one hostname give each its own port), or a gateway and country, opens its breaker at `fb.proxy.breaker.open_rate` (15%) over `window` (1m). Exits and buckets are named without their address, in logs, the `fbs_breaker_state{name="proxy:..."}` label and Valkey keys: an exit is `<tier>#<n>` (its place in the tier's list in `proxies.yaml`), a /24 bucket `<tier>/net#<k>` (the k-th range the list names), a hostname endpoint's bucket its exit, a gateway's `<tier>@<country>`. Add new IPs at the end of the list: reordering it renames exits, and a saved session whose exit now names another endpoint is not resumed (each saved session carries a one-way digest of its endpoint). It gets no new identities, its idle identities are retired, and tasks move to the next tier in `fb.proxy.routing`. When every exit of their tiers is cooling down, tasks wait 5 minutes per retry, and those waits don't count toward `crawler.max_attempts`. After `cooldown` (2m, doubling up to `max_cooldown`) one probe identity tests it. Only GraphQL outcomes and transport failures count toward the breaker.
- **Page loads per exit:** Facebook walls page loads (HTML) from an exit that views many pages while its GraphQL keeps working, so page loads have their own gate per static exit (`fb.proxy.page_loads`). An exit loads at most one page per `interval` (2m), including the page load that starts every new identity. After a walled or failed page load it loads none for `backoff` (15m, doubling up to `max_backoff`, 2h), and a page that loads resets the backoff. Its identities that already have tokens keep serving GraphQL. Every page load takes a slot, except the first one of a new identity, which was reserved when its exit was chosen. A task that needs a new identity while no exit can start one waits up to `crawler.session_wait` (30m) for one of its tier to be released, or for an exit to be ready again. It holds its crawl slot, so the backlog stays in the task topics rather than going round the retry topics, and the tasks get their identities in the order they asked (see "A task keeps its place" under [Kafka lag](#kafka-lag)). Only when none came in that time does it go to the back of its line, 30s later (5m when every exit backs off after walls). When every exit is behind its breaker it doesn't wait: it retries in 5m, perhaps on another tier. The retry topics keep 6h (the 1h topic 12h): a retry relay (the crawler's `retry` stage) down for longer loses the retries it had not forwarded, and their jobs end `partial`. These waits count toward neither `crawler.max_attempts` nor `max_total_attempts`; `crawler.max_waits` (480) bounds them. A stale profile read is deferred to a later run (`profile_deferred` in job counters), but a page whose id is still unknown, or an identity without tokens, waits for a slot. Each job counts the page loads it made (`page_loads` in job counters: profile reads and the page load that starts a new session; `page_loads_failed`, those that paused their exit), which the pilot report projects to the IPs needed. Watch `fbs_proxy_page_loads_deferred_total`. The gate is shared (`page_loads.shared`, on): every crawler pod and stage, and registry-sync, pace each exit together through Valkey, by Valkey's clock, so N crawler pods still load at most one page per interval on an exit, and a wall any of them sees pauses the exit for all. A process that can't reach Valkey paces its own page loads, trying Valkey again every 5 seconds (`fbs_proxy_page_gate_errors_total` counts the failed calls, alert `FbsPageGateUnshared`; a steady rise means Valkey is unreachable from that pod, and with N pods an exit can then see up to N times the rate). With `shared: false` each process paces alone.
- **Requests per exit:** every GraphQL request through a static exit waits for the exit's fleet-wide rate (`fb.exit_rps`; 0 = `identity_rps`), counted in Valkey under `exit:<tier>#<n>`, so an IP sends no more than one identity would however many identities and crawler pods share it. Like the other fleet limits, it fails open while Valkey is unreachable (each identity still paces itself).
- **Restarts:** a running crawler checkpoints its sessions (idle or in use: their tokens and cookies on their static exits) and each exit's page-load pause and interval to Redis every 2 minutes, under a 5-minute lease (`{<topic prefix>fbs:sessions}:*`, never the proxy URL or its credentials). When it stops it saves them once more and ends its lease. The other crawlers take them, each session once: 16 as a crawler starts, then one for each task that waits for a session (looked at every 5 seconds), up to its part of all (see "Sessions between crawlers"). Each keeps its rate limits in a row and its rest (since 30 Dec; before, every restart began both anew, and brought a wave of refusals): one that still rests stays in Redis until its rest ends, and then goes to a crawler that needs one, so `fbs_identity_active` is lower for up to an hour after a restart, and `FbsIdentityPoolLow` can fire without more sessions being lost. A session saved by an older version, which doesn't say how many limits it had, is closed at its second limit in a row instead of the eighth, until it is answered once. What nobody needs stays in Redis for later, and a crawler whose stages use no sessions (retry, and search without a source) takes none (`crawler.resume_by_need`; `false` = the first crawler to look takes all it may hold, as before 26 Dec, when the retry and search pods held 480 good sessions idle). Those sessions serve GraphQL without a page load, and exits paused before the restart stay paused, rather than every exit loading a page at once, the burst Facebook walls. A crawler that dies without saving leaves its last checkpoint, at most 2 minutes old, free once its lease ends. Sessions older than 12h, on a gateway, retired, or on an exit no longer configured are not resumed. The log says `resumed a stopped crawler's sessions` with the count, whether they were saved on stop (`saved_on_stop`) and their age; `fbs_bootstrap_total{method="resumed"}` counts them.
- **What limits a session:** three figures tell whether a rate limit falls on the session or on its exit, and whether more exits would help. `fbs_identity_after_rest_total{limits,class}`: the first answer after a rest, by the limits in a row before it; mostly `rate_limited` at every count means that resting doesn't help. `fbs_identity_requests{reason}`: the requests an identity had made when it was retired; few requests at `blocked` mean that the limit was on the exit already. `fbs_exit_answers_total{exit,query,outcome}`: each exit's answers and refusals; exits with fewer sessions that are refused less often mean that more exits would answer more.
- **Fleet:** AIMD, on the leader scheduler, reads the block rate of the whole fleet every 10s. Above `fb.aimd.high_block_rate` (6%) the ceiling becomes 70% of the rate actually sent. Below `low_block_rate` (2%), while the fleet uses most of the ceiling, the ceiling grows by 2% (at least 1 rps) per window. Recovery from the floor is deliberately slow. A session's first answer after a rest is left out of this block rate (`fbs_aimd_block_rate`; page loads count as before): it says whether the session's limit is over, not whether the fleet is too fast. `fbs_fleet_block_rate` still counts every answer, so it is the higher of the two. Those answers do count toward `min_samples` and the rate sent, so the brake doesn't stand still when many sessions rest; to grow, a window needs `min_samples` answers without them.

- **Sessions between crawlers** (`crawler.share_sessions`): the crawlers that read pages, posts and replies share all sessions that can work, by `crawler.session_weights` (pages 1, posts 8, replies 3). Every 5 seconds each tells the others through Valkey how many it has that can work and how many its tasks could use in the last minute; all work out the same parts from that, each at least one, and what one doesn't need goes to the others. One with more than its part passes sessions on as its tasks finish with them, one with less takes them, also at a restart. A session that rests after a rate limit, or whose last request failed, stays where it is. No page load is spent.
  - The weights decide what is read: sessions on the same exit share its pace (`fb.exit_rps`), so more for one crawler is less for the others. With equal parts (28 Dec) timeline requests tripled and comments halved. `fbs.task.page.p1` or `fbs_schedule_lag_seconds` grows: raise `page`. Comments or replies fall behind: raise `post` or `thread`. A change needs a restart of the crawlers.
  - Figures: `fbs_session_share{tier,what}` (`have`, `need`, `part`, for each pod) and `fbs_sessions_moved_total{tier,direction}` (`given`, `taken`; counted neither in `fbs_identity_retired_total` nor in `fbs_bootstrap_total`). `fbs_identity_active` also counts the resting ones. With several pods for a stage, each pod gets that stage's weight. Checks and searches don't take part.
  - `false`: a crawler keeps what it got (28 Dec: after a restart posts held 146 sessions and replies 4, for hours).
- **Exits that refuse one kind of task** (`crawler.exit_rest`, off unless `after` is above 0): on 2 January half of the exits refused 91% of their timelines for hours and 2% of their replies. With `after: 5`, five refusals in a row from any sessions of an exit end its timelines (or comments, or replies) for `pause` (5m); then one session tries, and each refused try doubles the pause, up to `max_pause` (30m). Any answer opens the exit. Meanwhile no session is lent, and no page loaded for a new one, there for that kind; a task of another kind in the same crawler passes those that wait for it. Nothing is sent for it: it only leaves requests out, and the exits that answer get them, never above `fb.exit_rps`.
  - Figures: `fbs_exits_resting{kind}` and `fbs_exit_rests_total{kind,event}` (`begun`, `longer`, `over`). Few `over` beside many `longer` means that Facebook keeps refusing. `fbs_exit_page_loads_total{exit,outcome}` beside `fbs_exit_answers_total{exit,query,outcome}` tells whether the exits that load most pages are the ones it limits.
  - The fleet's brake leaves the one try out (`fbs_aimd_block_rate`), as it does a session's first answer after a rest.
  - Each crawler keeps its own in memory: after a restart it finds them out again, at five requests an exit. When all exits rest, tasks wait as for any session (`crawler.session_wait`).
- **New sessions in an hour** (`crawler.new_sessions_per_hour`, 0 = no limit but the exits' gates): after a restart the saved sessions that still rest aren't back yet, and the tasks would load pages for new ones: 951 in the first hour of 2 January, three times the usual. The limit is one for all crawlers of pages, posts and replies (Valkey), a sixth of it may go at once, and a task beyond it waits for a session at work. Put off: `fbs_proxy_page_loads_deferred_total{reason="new_sessions"}`. Checks of mentioned accounts and registry-sync have limits of their own.
- **How much can be read at all** follows the exits that have a session that works, not the number of sessions: each answers at most `fb.exit_rps`. Count them with `count(sum by (exit) (increase(fbs_exit_answers_total[30m])) > 5)`, and those at their pace with `>= 1600 * <exit_rps>`. An exit without a session gets one only from a page load of its own. On 28 Dec 23 exits ran at their pace in the morning and 8 in the afternoon, and answers halved.

What to check:

1. `fbs_fleet_block_rate`, `fbs_aimd_block_rate` and `fbs_aimd_ceiling_rps`. The ceiling should be falling while the second is high. Only the first high: sessions that rest are refused again, and slowing down doesn't help them.
2. `fbs_breaker_state{name=~"proxy:.*"}` and `fbs_fb_requests_total` by tier. If one provider or tier is affected, change `fb.proxy.routing` to prefer another.
3. `fbs_identity_retired_total` by reason.
4. If login walls appear at the same depth everywhere, it is coverage, not blocking: jobs report `timelines_truncated` / `posts_truncated`.
5. `fbs_identity_active` falling toward 1 while `fbs_proxy_page_loads_deferred_total{reason="backoff"}` climbs (alerts `FbsIdentityPoolLow` and `FbsIdentityPoolCritical`; see "Identity pool low"): exits back off after walled page loads faster than they replace retired identities, and the crawler works on what is left. If `max_requests` leads `fbs_identity_retired_total`, raise `fb.identity_max_requests_min/max` (fewer page loads); if `login_wall` or `blocked` lead, add exits or lower the load. Don't shorten `fb.proxy.page_loads` to get identities back: more page loads bring more walls.

To pin the ceiling by hand, for example during an incident, set the key the crawlers read (they pick it up within 5s):

```bash
redis-cli SET "${KAFKA_TOPIC_PREFIX}aimd:global_rps" 20
```

AIMD keeps adjusting from that value. To stop it, set `fb.aimd.enabled: false`. Crawlers then use the fixed `fb.global_rps`.

Adding pods never adds load: every pod paces against the same fleet ceiling.

* **One stage taking the exits' pace** (a timeline catch-up after a fix leaves comments and replies waiting): every stage shares each exit's `fb.exit_rps`. Give the busy stage fewer tasks in flight, for that component alone:
  ```yaml
  components:
    crawler-page:
      env: [{name: FBS_CRAWLER__SLOTS, value: "60"}]   # default 240
  ```
  Remove it once `fbs_schedule_lag_seconds` is back to normal.
  With `crawler.share_sessions`, lower the stage's part in `crawler.session_weights` instead: fewer slots only limit a stage that would use more than its part.
* **`fbs_identity_retired_total{reason="blocked"}`** counts identities that got eight rate limits in a row (`session.MaxRateLimits`). In between, an identity cools down for longer each time (1, 2, 4, 8, 15, 30, then 60 minutes), because each fresh identity costs a page load. A limit mostly stays with the session: on 29 December a limited one was answered after 18% (a minute) to 26% (15 minutes) of its rests (`fbs_identity_after_rest_total`), while its exit went on answering 95% (`fbs_exit_answers_total`). Until then six in a row retired it, 78 an hour while page loads brought 40 to 70, and the first answer after a long run of limits retired it as `unhealthy`. If `limits="6"` and `"7"` show almost no `ok`, the two long rests gain nothing. An exit that gives no answer at all is the exit's fault: have it swapped. Read it against `fbs_fb_requests_total{class="rate_limited"}`. Until 11 November two in a row retired an identity, which retired 153 an hour during the timeline catch-up.

## Identity pool low

`FbsIdentityPoolLow` (under half the pool's peak of the last 6 hours, for 15 minutes) and `FbsIdentityPoolCritical` (a fifth of it or less, with crawl tasks waiting, for 10 minutes): identities retire faster than they are replaced. A new identity starts with a page load, and an exit loads one page per `fb.proxy.page_loads.interval` and none during a backoff after a wall, so when many exits back off at once the crawlers are left with few identities and the work slows to what they can do.

What to check:

1. `fbs_identity_retired_total` by reason:
   - `max_requests` leading: identities live too short; raise `fb.identity_max_requests_min/max` (fewer page loads per request).
   - `login_wall` or `blocked` leading: the exits are walled; see "Block storm". Lower the load (the AIMD ceiling, `fb.identity_rps`) or add exits.
   - `transport`: the proxy provider is failing; check its status and the exits' breakers (`fbs_breaker_state{name=~"proxy:.*"}`).
2. `fbs_proxy_page_loads_deferred_total{reason="backoff"}` rising: exits pausing after walled page loads.
3. Don't shorten `fb.proxy.page_loads` to get identities back: more page loads bring more walls.

The pool recovers by itself as backoffs end; the alerts clear once it is back above half (or a fifth) of its peak.

## No new comments

`FbsNoNewComments`: the crawlers ran tasks for 30 minutes, and not one comment (new, or a new version of one) was stored. Across a full page list some comments arrive every few minutes, so this means the data stopped, not the pages:

1. `fbs:parse_drift_ratio:rate15m{query=~"comments.*"}` and `FbsSchemaDrift`: the parser no longer reads the responses (see "Schema drift").
2. `fbs_fb_requests_total{query=~"comments.*"}` by class: `registry_stale` (the doc_id rotated: see "Registry stale"), blocks (see "Block storm").
3. The persister: `FbsPersisterLag`, its logs, and `fbs_persist_rows_total{entity="comment"}` by `op` (`rejected` rising means records it can't write).
4. `fbs_identity_active` (see "Identity pool low"): with almost no identities, only page profiles may be read.

## No new posts

`FbsNoNewPosts`: page tasks ran for 30 minutes and not one post list (`timeline`) request succeeded. `fbs_schedule_lag_seconds` stays at 0 meanwhile: the pages are dispatched, their tasks wait (13 Nov, 14:11 to about 16:30Z). Read why they wait:

1. `sum by (stage, tier, reason) (increase(fbs_retries_total[30m]))`:
   - `tier_open`: no identity, every exit cooling down: resting after a walled page load, or behind its breaker (`fbs_breaker_state{name=~"proxy:.*"}`): see "Block storm";
   - `query_breaker`: the timeline query's breaker is open and nothing is sent (`fbs_fb_query_short_circuit_total`): see "Registry stale" and "Schema drift";
   - `rate_limited`, `login_wall`, `checkpoint`: Facebook refuses; see "Block storm";
   - `exits_paced`: no identity came free in `crawler.session_wait` (30m), so almost none is at work: `fbs_identity_active`, then "Block storm". When the wait was only 30s, this was most of the retries on any day with a backlog;
   - `exit_paused`, `paced`: waiting for page loads (identity starts and profile reads), after walled page loads;
   - `store`, `produce`, `checkpoint`: fbs's own Postgres, Valkey or Kafka.
2. `fbs_fb_requests_total{query="timeline"}` by class: few requests at all means fbs isn't sending (breakers), many refused means Facebook is limiting.

A restart (a rollout) clears each pod's breakers, so the first minutes after one send more requests, and a stall that ends right after a rollout may have been breakers held open by refusals.

## Registry stale (doc_id rotated)

Symptom: `class="registry_stale"` rising, tasks retrying with delay 5m.

The `query:timeline|<doc_id>` breaker (`fb.query_breaker`) may open. While it is open, requests for that query are not sent (`fbs_fb_query_short_circuit_total`), the fallback doc_id is tried if there is one, and tasks wait in the 5m retry topic.

Usually `fbs-registry-sync` heals this on its own within `registry_sync.interval` (30m). Each run:

1. **Loads** the canary pages (`registry_sync.canary_pages`) and scans them and their JS bundles for Relay operation ids, the same scan as `fbs-spike docids`. Bundles are content-addressed and fetched once each. A canary page load goes through the same per-exit gate as the crawlers' (page loads per exit, above), but first in line.
   - Before each canary it claims the next page load that comes free on any exit, through the shared gate in Valkey. While that claim stands, the crawlers take none (`fbs_proxy_page_loads_deferred_total{reason="claimed"}`), so the next exit to come free goes to registry-sync. Its page load uses the claim up.
   - A claim lasts at most 1m unless renewed, and the run drops it when its canaries are loaded. So the crawlers give up a few page loads a run, out of about 30 an hour per exit.
   - When no exit comes free, the run tries again every 5s for up to `registry_sync.canary_wait` (4m). Only then does a canary count as not loaded (`proxy: every exit of the tier is pacing its page loads`, or `… is cooling down` when all rest after walled page loads).
   - Without Valkey the claim does nothing, and canaries compete with the crawlers as any page load does.
   - The run is done with the canary identities at its end (`fbs_identity_retired_total{reason="run_done"}`), so the next run starts fresh ones on whichever exit is free. The good ones go to the crawlers through Valkey, as a stopped crawler's do (see "Restarts"): each cost a page load and has most of its requests left. The report counts them under `handed_over`. `crawler.resume_by_need: false` turns this off.
2. **Records** each doc_id it finds for a query's friendly name, if the query does not know it yet, as a `candidate` with the same variables and parser. Every run then gives each candidate it recorded the active entry's current request inputs, which an import or a manual change may have replaced since, plus the variables Facebook's bundles declare for the new query and the active one lacks. If its inputs changed, its failures are cleared and it is listed under `refreshed` in the run report. A candidate checked with old inputs would fail on them (1675012, `missing_required_variable_value`), not on its doc_id. A candidate set by hand keeps its own inputs.
   - The report lists each added variable under `inputs`, with its value and where that came from: `page` (the canary page's own first requests carry it), `default` (the query's code declares it) or `guess` (`false`, for one of Facebook's own `__relay_internal__pv__…` switches that no page request showed). Only switches and those variables' values are ever taken from a page, never an id.
   - A retired candidate that was only ever checked without such a variable is checked again at once.
3. **Checks** the active entry and the candidates with a real request on a canary page: the timeline first, then comments on a busy post it returned (or on a stored post when the timeline fails), then a reply thread. When that post has no reply thread, it reads up to three more of the timeline's posts, then up to four stored ones, those with stored replies first. Verdicts:
   - `ok`: the response parsed and had data;
   - `stale`: Facebook rejects the doc_id;
   - `drift`: Facebook accepts it, but the parser misses required fields;
   - `inconclusive`: blocked, no data, or a transport error; it says nothing about the entry.
4. **Promotes** a candidate that is `ok` and declared by the current bundles. The old active entry becomes a `fallback`, which the client tries on a stale doc_id. When the active entry fails and no current candidate passes, a passing older candidate or fallback is promoted. Only `registry_sync.keep_fallbacks` (2) fallbacks are kept. A candidate or fallback that fails `retire_after` (3) checks in a row is retired. For a candidate the bundles have replaced (they declare the active entry, which is `ok`), an `inconclusive` check counts as failed too: no bundle shows its variables any more, so it could never pass.

Crawlers reload the registry within `fb.registry_refresh` (60s), and parked tasks come back from the 5m retry topic. The query breaker is keyed by doc_id, so the new one starts closed.

When it does not heal:

- `fbs_registry_query_healthy{query} == 0`: the active doc_id is stale or drifted and nothing passed.
  - If the run report lists the query's friendly name under `not_found`, Facebook renamed the operation. Capture a HAR (phase0 runbook), then set the new entry with `PUT /v1/admin/queries/{name}`.
  - If it lists the query under `inputs_unknown`, the new doc_id didn't pass and no bundle showed which variables it takes: it may only lack one. The check's error names 1675012 when it does. Capture a HAR for the variables, then set the entry the same way.
  - If the checks say `drift`, it is a parser change: see Schema drift below.
- `fbs_registry_sync_last_success_timestamp_seconds` is old: no recent run gave every query a verdict. Typically no canary page loads (blocked tier, or a page gone), every probe is blocked, or the canary pages have no posts with comments or reply threads. See `GET /v1/admin/registry-sync/runs` (`unchecked`) and the service logs. Replace dead or quiet canary pages.
- To check without promoting, set `registry_sync.promote: false`. The runs then list what they would promote under `proposed`.
- `fbs-registry-sync --once` runs once and prints the report. It exits 3 when the run is degraded.

The manual path is still there:

1. `fbs-spike docids --page <public page>` (see phase0 runbook).
2. `PUT /v1/admin/queries/{name}` with the new doc_id (and variables if they
   changed). Crawlers reload within 30s; parked tasks come back from the 5m
   retry topic. Tasks that exhausted retries are in the DLQ:
   `fbctl dlq replay --reason max_attempts`. That reason is
   `crawler.max_attempts` retries in a row without the stream moving forward.
   `max_total_attempts` is the cap on all retries of one task.

`GET /v1/admin/queries` shows each entry's `last_check`, `last_checked_at` and `last_ok_at`. The sync's own requests are counted under `query="registry_sync:<name>"` in `fbs_fb_requests_total`, apart from crawl traffic.

## Browser fallback

`fb.browser.enabled` turns on the headless-Chromium fallback (internal/fb/browser). It needs the image built with `docker build --target browser`; set `image.browserTag` in the chart so the crawlers and registry-sync use it.

- **Bootstraps:** when a page's HTML carries no tokens (it needs JavaScript first), the identity is bootstrapped in a fresh Chromium.
  - The browser presents the identity: its own exit (proxy credentials are answered on the challenge; SOCKS exits with credentials are not supported by Chromium), its user agent and matching client hints, and its cookies.
  - Images, media and fonts are refused, and Chromium's own background traffic is off, to save proxy bandwidth. The render's wire bytes count in `fbs_proxy_bytes_total`.
  - The rendered page is classified like an HTTP load: a login or checkpoint wall, or a block, is recorded on the identity, not taken for a bootstrap.
  - On success, the cookies and tokens are copied into the identity and the plain HTTP client continues as usual.
- **Limits:** at most `max_share` (2%) of HTML loads and `max_concurrent` (2) browsers per pod. A capped bootstrap fails at once (`fbs_bootstrap_total{method="browser",outcome="capped"|"busy"}`) and the task retries. It never holds a crawl slot waiting for a browser.
- **Doc_id discovery:** when the bundles declare no doc_id for a registry query, fbs-registry-sync renders a canary page and reads the doc_id from the GraphQL requests the page makes itself. These show under `rendered` in the run report.
- **Sandbox and processes:** pods drop every capability, which leaves Chromium's sandbox unusable, so the chart sets `fb.browser.no_sandbox: true`. Each render runs in its own process group and is killed as a whole. Pods using the browser image share their process namespace, so the pause process reaps what is left. With `docker run`, the image's `tini` does that.

Signals:

- `fbs_bootstrap_total{method="browser"}` by outcome;
- `FbsBrowserFallbackSaturated`: more pages need JavaScript than the cap allows. Raise `max_share` and `max_concurrent`, and give the crawler pods the CPU and memory for that many browsers. A render of a fakefb page took about a second in development; size real pages under load first;
- `FbsBrowserFallbackFailing`: Chromium fails to render, or the rendered pages carry no tokens either.

## Schema drift

Symptom: `fbs_parse_total{outcome="drift"}` (alert `FbsSchemaDrift`), or a field going missing more often than a week ago (`FbsOptionalFieldDrift`). When half the responses of a query fail to parse (`fb.query_breaker`), its breaker opens and the query stops being sent until a probe parses again. This saves the requests that would be wasted until the fix ships.

**Required fields** (a post or comment cannot be built):

1. The drifted responses are in the raw bucket under `raw-failures/<query>/` (`fb.capture_raw: failures`). They are captured with the request's variables (page, feedback id), so they can be parsed again with their context.
2. See what fails, and turn some of them into scrubbed fixtures:
   `fbctl replay --query timeline --since 24h --fixtures-dir testdata/fb --name drift`
3. Fix the candidate paths in `internal/fb/parse`, `make golden`, and check the fix against the production responses before shipping: `fbctl replay --query timeline --since 24h`. It exits 3 while some still drift.
4. Ship, then replay the DLQ: `fbctl dlq replay --reason max_attempts`.

**Raw responses kept.** Every failure (`fb.capture_raw: failures`) and a sample of the good responses (`fb.raw_sample`, 1%), each line with its query, doc_id, parser and parser version: under `raw-failures/` and `raw-sample/`, or on the platform `fbs/keep/failures/` and `fbs/keep/sample/` (kept for good); `capture_raw: all` puts the rest under `raw/` (`fbs/30d/all/`, the platform's 30-day rule). `fbctl replay --prefix fbs/keep/sample --query <q>` runs today's parsers over the sample: a field the sample has and the parser misses shows there first.

**Optional fields** (text, reactions, media and the like) never fail a parse, so their loss is silent. `fbs:parse_missing_per_response:rate1h` is how often each field is missing per response. `FbsOptionalFieldDrift` fires when that is more than twice last week's rate plus 5 points, or above 25% with no history. The "Optional fields missing per response" panel shows both curves. To look at the responses, set `fb.capture_raw: all` for a while and run `fbctl replay --prefix raw --query <q>`.

**Proving a new parser version on live traffic:** register it as a candidate in `internal/crawl/shadow` (`shadow.Candidates.Timeline` or `.Comments`, from its file's `init`). A share of responses (`fb.shadow_rate`, 5%) is then parsed by both versions; only the active result is emitted.
- `fbs_parse_shadow_total{query,outcome}` counts `same`, `differs` and `drift`.
- Responses the two parse differently are captured under `raw-failures/shadow-<query>/`, apart from real drift. Replay them with `fbctl replay --query shadow-<query>`. A candidate that panics only counts as `error`.
- `FbsShadowParserDiffers` (info) fires above 1%.
- Promote the candidate once it stays `same`.

## Kafka lag

* Crawler lag: KEDA scales stage deployments. If they are at max replicas and lag still grows, the fleet ceiling (not pods) is the bottleneck.
  - Compare `fbs_fleet_rps` with `fbs_aimd_ceiling_rps`.
  - AIMD raises the ceiling only while blocks stay low, up to `fb.aimd.max_rps`. Raise that cap only if the block rate allows.
* Lanes share each crawler's `crawler.slots` per stage in priority order: on-demand (p0), scheduled (p1), backfill (p2).
  - Backfill is capped by `crawler.lanes.p2` (40%). Every lane keeps `crawler.lane_min` slots when it has work.
  - **New posts first** (`crawler.new_posts`): the comments and replies of posts under `max_age` (24h) that a scheduled run queues wait in `fbs.task.post.new` and `fbs.task.thread.new`, between p0 and p1. Without it a new post waits behind p1's whole backlog, since a topic is read in the order it was filled. A [hot page's](#hot-pages) wait there too, whatever the post's age, with its refreshes; its backfills stay on p2. While sessions are short, these tasks and p0's get three of every four that come free (`fbs_lane_slots{lane="new"}`, `fbs_kafka_consumer_lag{topic="fbs.task.post.new"}`; `fbs_tasks_total` counts them as p1). With `hot_timelines` a hot page's timeline too waits first, in `fbs.task.page.new` (create that topic before switching it on). Create both topics before switching `new_posts` on. To switch it off, set `max_age: 0` first, and `enabled: false` once both are empty; what waits there otherwise stays until its retention ends.
  - **A page's runs overlap** (`scheduler.overlap_runs`): a run ends only when its last comment is read, and without this the page's next one skips its slot until then. A backlog of a day so keeps pages from being looked at for a day. With it, the next run starts once the last one has read the timeline. `fbs_schedule_slots_total{outcome}` counts the slots `started`, `overlapped` and `skipped`; many `skipped` while the backlog is long is the sign to switch it on, together with `crawler.new_posts`. The posts that still wait aren't queued again (next points).
  - **A post waits once** (`crawler.join_queued_posts`): while a scheduled task that will read a post's comments waits, the page's next runs and the post's refreshes don't queue the post again. They leave the count they saw with that task, which then reads everything asked for until it starts, and their own job ends without the post. `fbs_posts_joined_total{by}` counts them (`check`, `refresh`, `recrawl`). A post is still queued again when the waiting task would read only what is new and the whole post is due, when it waits in p1 and the page has become hot since, and when that task's job was closed or cancelled. On-demand and backfill tasks neither leave nor take counts. The notes are in Valkey (`jobs:waiting:<post id>`, 7 days); without them every run queues the post, as before.
  - **One reading per post at a time** (`crawler.one_reading_per_post`): a post with many comments takes many turns in the line to read. Until its reading ends, nobody else reads it: the page's next runs and the post's refreshes don't queue it, and a task queued before ends at its turn. Without this every run began the post again at the first comment, so on busy pages the readings took each other's turns, tasks came back every 30 seconds because the post was in use (`fbs_tasks_total{stage="post",outcome="lease_busy"}`), and runs stayed open for days.
    - *Figures:* `fbs_posts_being_read_total{by}` counts the posts left to a reading under way (`check`, `refresh`, `recrawl`; `task` for one queued before). `fbs_tasks_total{outcome="being_read"}` counts the tasks that ended without a session.
    - *New comments* that come in meanwhile are read by the page's first run after the reading has ended.
    - *Who still reads:* on-demand work always; a task that brings more (the whole post, or replies) or waits in a faster line, which then takes the post over. Of two alike, the one that is further goes on.
    - *A reading that breaks off* holds nothing up: once its job was closed, cancelled or gave up, the next run reads the post. If its task was lost from the queue, that is when the reaper closes the job, or after 24 hours for the `new` and on-demand lines.
    - *The job of a task that ended this way* says nothing about how the post was read; the reading that goes on does. The post is `skipped` in it.
    - *Way back:* `one_reading_per_post: false`. The notes are in Valkey (`jobs:reading:<post id>`); without them every task reads, as before.
  - **A task keeps its place** (`crawler.session_wait`, 30m): a task that needs a session while all are in use waits for one where it is, and they are given in the order they were asked for: on-demand work, then new posts and hot pages (three of four while others wait too), then the rest. A waiting task doesn't hold its post or page: an on-demand request for the same one goes ahead of it. `fbs_session_wait_seconds{stage,line,got}` shows how long: `histogram_quantile(0.9, sum by (le, line) (rate(fbs_session_wait_seconds_bucket{stage="post"}[30m])))`. With a backlog, most of the slots hold a waiting task; that is normal, and more slots or pods only make the wait longer. `got="no"` counts those that gave up, went on to another try because every exit was behind its breaker, or were waiting as the crawler stopped (these keep their place too: `fbs_tasks_total{outcome="left"}`).
  - **A post already read** (`crawler.skip_read_posts`): the first of a post's tasks reads it; the others end without a request (`fbs_posts_already_read_total`), so a p1 backlog can fall much faster than requests are made. Since a post waits once, these are the exceptions above, and what was queued before that was built.
  - `fbs_lane_slots{state="waiting",lane="p0"}` above 0 for long means on-demand work is queuing behind tasks that are still finishing. Tasks yield after `crawler.yield_after`, so it clears within a minute; if it persists, add pods.
* Persister lag delays job completion (the finalizer waits up to
  `scheduler.finalize_timeout`). Scale the persister; check Postgres I/O.
* The persister never stalls on one bad record: NUL characters (which
  Postgres can't store) are removed from every text, and a record Postgres
  still refuses for its data (SQLSTATE class 22) is skipped by itself, logged
  with its topic, partition, offset and SQLSTATE (never its content) and
  counted in `fbs_persist_rows_total{op="rejected"}`. A rising count means a
  shape Postgres won't take: look at the logged offsets.
* Comments of posts older than `privacy.retention.comments_days` are not
  written (`op="past_retention"`): retention would drop them within the hour.

## The unified contract's topics (`content.*`)

The persister publishes what it stores on the platform's topics (REQ-018, contract v1.2.0; `docs/master/fbs-contract-adoption.md`): `content.account.v1`, `content.account_snapshot.v1`, `content.post.v1`, `content.comment.v1` and `content.metrics.v1`, beside `fb.*`.

* **Turning it on:** `config.contract.enabled: true` in `values-production.yaml`, once the platform confirms the five topics exist and fbs's Kafka user may write them. fbs creates none. The persister logs "publishing the unified contract's topics" at start.
* **What it sends:** a change only. `contract_state` keeps the hashes last sent per item. Counts also go out once a day while fbs still reads the item.
* **Watch** `fbs_contract_events_total` by `kind` and `outcome`:
  - `published` and `unchanged`: normal. Most re-reads are `unchanged`.
  - `invalid`: an event the contract's checks refused, not sent. The log has the kind, the ID and the rule broken, never the content. A steady count means a mapping bug: send the log lines to the fbs session.
  - `failed`: Kafka refused the send (a missing topic, ACLs, the brokers). The persister keeps storing and its lag is unaffected. Fix the cause, then run the backfill to send what was missed.
* **Turning it off** stops publishing; nothing else changes. `contract_state` stays, so turning it back on sends only what changed meanwhile, and the backfill sends the rest.

### Jobs' coverage records (`collection.coverage.v1`)

One record for each page job that ends, keyed by the job ID: whose page (`subject_id`), the job's kind, how it ended, what it missed and why, and how far back it looked. The portal shows from it when Facebook last collected; the news card check tells "not on the page" from "we did not look".

* **Turning it on:** `config.contract.coverage: true`, with `contract.enabled`. The scheduler sends the records; the crawlers note how far each job looked, so both need the setting (one values file sets both). Jobs that were already past their timeline when it was turned on have no window.
* **Status:** the job's own, with three differences. A read stopped by one of the job's caps (`max_comments_per_post`, `max_posts`) or a reply thread cut short is `PARTIAL`, and a page without a timeline is `FAILED`. The job itself still says `completed`.
* **`window_from`, `window_to`:** the oldest and newest post time on the page's timeline that the job looked through. Older posts the job only refreshed don't count. While the timeline goes on, `window_from` is the newest of the last three posts read, since one or two may be out of order: it can leave out a post that was read, never claim one that wasn't. No window: the job read no post there.
* **Reasons:** `wall`, `limit`, `removed`, `rate_limited`, `parse_error`, `stalled` (the reaper closed a job that had stopped moving); and one the contract doesn't list: `failed` (reads given up after every retry).
* **An erased account's page** (D-098) gets no record.
* **Watch** `fbs_contract_events_total{kind="coverage"}`: `published` or `failed`. A record that can't be delivered is logged with its job and not sent again; it never holds a job open. The page's next job sends its own.

### Posts' coverage (`ItemCoverage` on `content.post.v1`)

With the same setting, each page job that ends also sends, for each post whose comments it read, one partial `content.post.v1` event that carries only `coverage`. The portal shows from it to when an answer from the page would have been seen.

* **`synced_at`** is when the last reading of the post's comments **began**: it holds every comment Facebook showed until then. The event's `observed_at` and `version` are that time too.
* **`comments_state` and `reason`:**

  | State | Reason | When |
  |---|---|---|
  | `COMPLETE` | | read whole; or a quick read (newest first, stopping at the comments already stored) after which Facebook's count leaves nothing unread |
  | `PARTIAL` | `limit` | the job's `max_comments_per_post`; or a quick read that may have missed something, usually a reply to an older comment, until the post is next read whole |
  | `TRUNCATED` | `wall` | the login wall, on the comments or on a reply thread |
  | `TRUNCATED` | `error` | reads given up after every retry, a cancelled job, or a reply thread still missing from an earlier read |
  | `NOT_READ` | `wall`, `error` | the post's comments were never read, and this try failed at the start. No `synced_at` |

* **Quick reads of older posts:** a daily refresh of a post the timeline scan no longer reaches can only go by the count in the comments' own answer. If Facebook sends none, or the post was last read whole before this version, it says `PARTIAL`. Whether that count includes replies on the real site is not checked yet; if it doesn't, a new reply on such a post is missed without the state telling, until the post's next whole read (at 7 and 30 days, busy posts only).
* **Numbers:** `comments_collected` is top-level comments, `replies_collected` the replies, `comments_reported` Facebook's count of both, which also counts some it doesn't show. So `completeness` below 1 on a `COMPLETE` post is normal.
* **In the database** (`posts.comments_collected`, `replies_collected`, `completeness`, `comments_state`, `comments_synced_at`) these figures are written as soon as a post's own comments are read and stored, and once more when the job ends. While the job runs, `complete` means that all Facebook counts is stored; otherwise the state is `partial` until the end, since replies may still wait. The records above are sent at the job's end only.
* **Nothing is sent** for a post the job didn't read again because its comment count hadn't changed (its last reading stands), one that was gone when read, or an erased account's page. A failed try never replaces an earlier reading. A post without comments is looked at with every check of its page, and goes out when that changes and at most once a day otherwise.
* **Watch** `fbs_contract_events_total{kind="post_coverage"}`: `published`, `unchanged`, `invalid` or `failed`. It never holds a job open; an event that can't be delivered is made up for by the post's next reading.

### The backfill (`fbctl contract backfill`)

Sends what is already stored: pages, posts, comments and their count history (`docs/master/fbs-contract-adoption.md`, "The backfill"). Only once analysis skips items it has already analysed.

1. **Check first:** a dry run reads, maps and checks everything and sends and records nothing. Run it as its own entry, then read its JSON report at the end of the Job's log: each stage's `invalid` should be 0.
   ```yaml
   contractBackfill:
     runs:
       - name: production-check
         args: ["--dry-run"]
   ```
2. **Run it:** add a run to the values and sync:
   ```yaml
   contractBackfill:
     runs:
       - name: production
         args: ["--rate", "500"]
   ```
   The Job `fbs-contract-backfill-production` logs its counts every minute (no page names) and prints a JSON report at the end.
3. **The pilot's copy:** a Secret holding the DSN of the restored copy (key `dsn`), then a second run:
   ```yaml
       - name: pilot
         args: ["--pilot", "--rate", "500"]
         sourceSecret: {name: fbs-pilot-db, key: dsn}
   ```
   It reads that database and writes nothing to it; its events are marked `ACQUISITION_IMPORT`. Check it first the same way: an entry `pilot-check` with `args: ["--pilot", "--dry-run"]` and the same `sourceSecret`. The DSN only ever comes from the Secret, never a command line.
4. **Stopped or failed:** the run resumes where it stopped: the Job retries on its own, and a re-created Job continues. A finished run exits at once. A Job's pod template can't change, so a new image used to fail every later sync while a finished run stayed listed (13 Nov). Argo CD now deletes and re-creates a listed Job when the image changes (`Force=true,Replace=true`): the new pod resumes the run, or exits at once when it is done. With plain Helm, remove a finished run before upgrading. Either way, remove a run once its report is read. `--restart` starts a run over (consumers ignore what they already have, by event ID).
5. **Pace:** `--rate` events a second, 500 by default. Lower it if the platform's writer or analysis falls behind.
6. **Pause and resume:** `suspend: true` on the run's entry stops its pod; `suspend: false` resumes it where it stopped. Use it to keep a consumer's queue under its limit (analysis pauses all new comments when its comment queue reaches 1.5 million), then resume once it has drained. `--rate` can't change on a Job once it is created: to change it, pause the run, then add an entry with a new `name`, `run` set to the old entry's name, and the new rate (it resumes from the same position), and remove the old entry.

## Video captions and page pictures

* **Captions (D-056):** a post up to 7 days old whose video links to caption files has them read once, in the timeline read that finds it: one request each to Facebook's file servers, not GraphQL. They're stored on the post (`posts.captions`, `captions_state`) and sent with it on `content.post.v1` (`captions`).
  * `fbs_fb_requests_total{query="video_captions"}` by class: `ok`, `none` (no file, empty, or refused; not tried again), `transport` or `error` (tried again on the next read).
  * `fbs_caption_fields_total` and `fbs_video_nodes_total` show where caption links appear in the video data fbs reads.
* **Page pictures (D-061):** each daily profile read of a monitored page (kind `page`) queues its profile picture and cover for analysis, as media kinds `profile_pic` and `cover` with owner `page`. A picture's media ID follows its file, so an unchanged picture is never downloaded again. People's profiles are never downloaded.
* **Commenters' pictures (D-097):** each page of comments or replies queues the profile pictures of its authors, from the link the comment data already carries (no extra Facebook request), as media kind `profile_pic` with owner `account` (`account_id` `fb:account:<id>` on `fb.media.ready.v1`). As with page pictures, the media ID follows the file, so a picture already downloaded is skipped and a changed one is downloaded again; a failed or expired one is tried again. Authors who are erased, and redacted or deleted comments, are left out.
  * `fbs_author_pictures_total{outcome}`: `queued` or `known` (already downloaded). Downloads show in `fbs_media_download_total{kind="profile_pic"}`.
  * Switch: `privacy.download_author_avatars` (on by default). Without it, only page pictures are downloaded.
  * The size is the one the comment data carries (the comments query asks for `scale: 1`, about 32 px).

## Posts without their photo or video

`fbs_post_files_total{type,file}` counts the posts of type `photo`, `album`, `video` and `reel` that timelines give, by whether the answer gave a file's address (`yes`, `no`; a video's thumbnail alone is `no`). `FbsPostFilesMissing` fires when more than 30% of a type come without one for an hour.

* **Why it can happen unnoticed:** optional fields never fail a parse. From November until 2 January 99 of 100 single photos, videos and reels had no address, because Facebook names them by their id alone first and gives the addresses in a later copy; the parser now reads every copy (`parse.Node.Copies`), also of counts, comments and page details.
* **When it fires:** take a sample of timeline answers (`fb.raw_sample`, or `fb.capture_raw: all` for a while) and look where `uri`, `browser_native_sd_url` or `progressive_url` stand under `attachments`. `internal/fb/parse/media.go` lists the places it reads.
* **Old posts:** a timeline reading queues the files of every post it passes, each file once. With `crawler.files_max_post_age` (0 = off; at least 24h) those of older posts aren't queued, also in readings on demand; their addresses are stored all the same. Counted in `fbs_left_out_total{what="files_old_posts"}`. Pictures in comments follow the job's `include_comment_media`, whatever the post's age.

## Media backlog / TTL expiries

* `fbs_media_deleted_total{reason="ttl_expired"}` rising: the analysis service
  is not acking in time. Fix the consumer or raise `media.ttl`.
* `fbs_media_download_total{outcome="expired"}` rising: downloads lag behind
  discovery; scale `media-downloader`. Such media is `source_expired`, and is
  downloaded when a later scrape brings a fresh URL.
* A downloaded object is `stored` until its `fb.media.ready.v1` event is
  acknowledged by Kafka, then `ready`; a record redelivered in between sends
  the event without downloading again. Rows never handed over (variants the
  video policy leaves out, jobs without media, failed or expired downloads)
  are purged after `privacy.retention.media_rows_days`. Rows of media handed
  over (`deleted`, `expired`) stay then, as the record that it was, so a later
  scrape doesn't download and announce it again; they lose the URL, the alt
  text, the comment, the author key, the hash and the object key. An erasure
  deletes its subject's profile pictures and banners outright, and keeps
  the media of its content (D-098).

## Erasure requests

Erasure follows D-098 (the owner, 20 Dec 2026): an account's personal data
goes, and its posts, comments, replies, media and metrics stay, with the
text as written, under a replacement ID (`fb:account:erased:<random>`).
Requests come from the platform on `lifecycle.erasure.v1` (with
`contract.erasures`; the client portal is the only sender, the request
carries the replacement used by every service) or from
`POST /v1/erasure-requests` (admin; fbs picks the replacement). Another
platform's account or a person known only by face is counted and left.

`privacy.erasure_mode` starts at `record`: requests are counted
(`fbs_erasure_records_total{outcome}`, `fbs_erasure_pending`) and nothing
is changed or stored about them (the topic is read by group
`fbs-erasure-record`). The platform switches every service to `apply` in
one change; group `fbs-erasure` then reads the topic from the start, so no
request is missed. A record seen again is not carried out twice: it is
answered again (below), and one that failed is tried again. A request sent
again (the same `request_id` in a newer record, with more of the person's IDs
or to have it done once more) is carried out and answered again, also when it
arrives while a pass runs. An older record never undoes a newer one. A second
request for the same account waits for the first and is carried out too; its
replacement is the one that stays.

In `apply`, the scheduler leader runs each request twice,
`privacy.erasure_second_pass` (10m) apart, to catch what was in flight. A
pass:

- records the account's keyed hashes (those of its ids, handles and
  pictures) in `suppression`, mapped to the replacement and its stand-in
  number (a negative id, where a column needs a number). From the commit,
  the crawlers (within `crawler.suppression_refresh`) and the persister
  (on every write) store and send its content under the replacement, never
  its profile or pictures, and its page is no longer crawled. People and pages
  alike are replaced as authors, co-authors, tags and owners of shared posts,
  and the link of a share of their post is dropped;
- deletes its profile and its history (`pages`, `page_snapshots`,
  `comment_authors`), its rows in the mentions and discovery flows
  (candidates, links, counts), its schedule with its registrations, its
  crawl cursor and refresh state;
- deletes its profile pictures and banners (object, row and a
  `fb.media.deleted.v1` event);
- replaces its id in kept content: its own posts (moved to its stand-in
  number; the permalink, story id and raw extras go, the text stays), their
  metrics, comments, media and index rows, its comments, posts it wrote on
  other pages, co-authorships, and mentions by id (their names and links
  go). Posts and mentions elsewhere are found by a scan, run outside the
  erasure lock so writers never wait on it;
- deletes a post filed under the account's own number (an account read as a
  post: 2 of 122,432 posts in November 2026), with its counts and index row:
  its ID and link would still name the account. Comments on it stay, moved to
  the stand-in number as their post, without the link and the graph and
  feedback ids that hold the old number; its media stays, naming no post
  (`account_post*` in the request's `stats`);
- clears the link of other pages' shares of its posts (`shared_post_url`; the
  platform, 22 Dec): it holds the handle or the number. The share, its text and
  the shared post's ID stay (`share_links` in `stats`). fbs doesn't store who
  owns a shared post, so a share is found by the shared post, when fbs holds
  it, or by the link. A link that names nobody (`/reel/<id>`) to a post fbs
  doesn't hold can't be told, and stays until the share is read again;
- with `contract.enabled`, sends every changed post and comment again on
  `content.*` with a higher version, and a tombstone for the account on
  `content.account.v1` and `content.account_snapshot.v1`. It also sends one
  for `fb:post:<the account's number>` on `content.post.v1`,
  `content.metrics.v1` and `content.comment.v1`, for every erased account:
  a number is never both an account's and a post's, and a consumer may hold
  a row fbs no longer does. Comments moved off such a post go out again,
  with their counts, under `fb:post:erased:<...>`, which is no post. A send
  that fails retries the pass; the contract backfill also sends what differs.

After the second pass the request is `done`, keeps only the replacement and
the keyed hash (the ids, links and handles it named are dropped), and the
IDs it found that its record did not name, for the answer. An
`fb.erasure.v1` event (by keyed hash) goes out. Logs and metrics carry
counts and the request ID, never whom it erases. Pages and comments
erased before D-098 stay as they were (deleted, or redacted).

**Every ID of a person (D-127, contracts v1.18.0).** Facebook gives a
commenter a new ID (a code, `pfbid...`) almost every day. Each pass first
looks for the person's further IDs, among the authors of comments and of
posts:

- by address name (`facebook.com/<name>`): the hash the record gives
  (`subject_handle_sha256`), and the names in the links stored with the IDs
  already known. Capitals and dots don't count;
- by the same profile picture file together with the same display name.
  Never by one of them alone, and never by the picture Facebook shows for
  people without their own: that one is known by its folder, and besides, a
  file that commenters of three names or more have is nobody's own.

What it finds can lead to more, so it goes on until nothing is new. A page
fbs collects (one in `pages` or in `page_schedule`) is never taken for a
person: not by its ID, its name or its picture, not by a name it had when it
was checked, and not when the record names it in `subject_aliases`. Only a
record whose subject is the page itself, by its ID or its name, erases it.
The pages left out are counted per pass (`collected_pages_kept` in
`erasure_requests.stats`, `fbs_erasure_rows_total{op="kept"}`), never named.
The subject, the record's further IDs (`subject_aliases`) and all
that was found are erased together under the one replacement. The first pass
sends what it changed again; the second does the same for comments stored
between the first look-up and the cleaning.

Later comments of the person are cleaned at the source. `suppression` holds
two more kinds: `handle` (the hash of an address name; out of use while a
page fbs collects has that name) and `picture` (a keyed hash of the picture's
file name with the display name). The crawlers, the persister and the raw
files' cleaning apply both. No picture's name is sent or logged; the ones a
request looks for are kept with it until it is done.

A later reading never puts an author back: a comment or a post stored under a
replacement stays under it, whatever ID, name or picture its author is shown
with the next day. The crawler and the persister both see to it.

What this can't find: a person under a new ID with another address name (or
none) and another picture or display name. The platform's next record can name
that ID. Mentions in a text go by ID only, since the contract compares names
with authors: a mention read again under a new ID stays until that ID is
named. The same goes for a raw response that shows the person with nothing
known.

**The answer (`lifecycle.erasure_outcomes.v1`, the platform, 22 Dec).** In
`apply`, with `contract.erasures`, the scheduler leader answers each of the
platform's requests for a Facebook account, so the portal can tell the
person. Key `<request_id>:fbs`, where `request_id` is the platform's own.

| Result | When |
|---|---|
| `DONE` | after the second pass, once everything sent again is delivered, and after a raw-file sweep that started later. fbs held something |
| `NOTHING_HELD` | the same, and neither the passes nor the sweeps since the request came found anything |
| `REFUSED`, `INVALID` | at once: the record fails the contract's checks, or the subject is no Facebook ID or username |
| `REFUSED`, `REPLACEMENT_TAKEN` | at the first pass: its replacement already stands for another account. Nothing is changed |

- Sweeps run at most once a day, so `DONE` comes up to a day after the
  second pass, plus the sweep's own time. One sweep cleans the raw files of
  every erased account: when it changed any file, a request it covers is
  answered `DONE`, never `NOTHING_HELD`. A file that isn't one fbs wrote,
  or is damaged, is left and counted (`failed`) and holds no answer back.
- **No answer means "not yet".** A request given up after 12 attempts gets
  none: no reason of the contract's fits it. Fix the cause and have the
  platform send the record again: it starts over.
- A refused request keeps its reference and nothing of its subject. It has
  to be corrected and sent again.
- An answer that can't be delivered is tried again, within a minute. The
  request counts as answered (`outcome_sent_at`) only once Kafka took it.
- The answer lists the IDs fbs found and the record did not name
  (`subject_aliases`, at most 5,000). The platform sends the request again
  with them, and the next answer leaves them out. Of a person with more, the
  next record finds the rest (the scheduler logs a warning, with the
  request's ID in fbs only).
- Otherwise neither the answer nor a log names the subject or its replacement. A
  request whose own reference does (or has none) is carried out and not
  answered; the scheduler logs an error without saying which.
- With `s3.raw_bucket` set and `privacy.raw_erasure` off, no request is
  ever answered as done: the scheduler warns at its start.
- The platform creates the topic; `fbs-kafka` needs write rights on it
  before `apply`.
- **Watch** `fbs_erasure_outcomes_total{result}` and
  `fbs_erasure_unanswered` (requests not answered yet, for any reason). One
  that stays up for more than two days needs a look: `erasure_requests`
  has each request's `status`, `error`, `raw_done_at` and
  `outcome_sent_at`.

Not rewritten: Kafka topics, which age out by retention (7 days).

**Accounts read as posts.** The timeline parser never takes an account's
number (the page's, an author's, or the one in the story id) as a post id. It
looks further, in the story id, deeper in the story, then the story's
feedback id, and files the post under what it finds; if there is nothing
else, the story is left out. Both are counted in
`fbs_parse_missing_field_total{query="timeline"}`, `field` being
`story.post_id_from_feedback` or `story.post_id_is_account` (no ids). The
persister refuses such posts and their comments from older crawlers
(`fbs_persist_rows_total{op="account_as_post"}`), and the contract backfill
skips those already stored. They stay in the database until their page is
read again and the post is found under its real id, or the account is erased.

A post read again that way carries `refiled_from_page`. The persister moves
what was stored under the page's number to the real id: the row, its
comments, and, once no other post is left under that number, its counts,
media and mentions. With `contract.enabled` the comments go out again under
the real id, then a tombstone for `fb:post:<the page's number>` on
`content.post.v1` and `content.metrics.v1`, and on `content.comment.v1` when
fbs held the row and so sent its comments again
(`fbs_contract_events_total{outcome="withdrawn"}`). It is sent on every read of
such a post, which makes up for one that failed.

**Raw files (D-098 item e, the owner, 21 Dec).** Raw responses
(`fb.capture_raw`, under `fbs/keep/` and `fbs/30d/` in the raw bucket) are
cleaned two ways:

- crawlers clean each response before keeping it, with their suppression
  set (so from `crawler.suppression_refresh` after a pass);
- after a request's second pass, the scheduler leader sweeps the raw files
  written before it (`privacy.raw_erasure`, on in production; only in
  `apply`). One sweep covers every request waiting, at most once a day
  (`interval`, 24h), reading and writing at most `bytes_per_second`
  (5 MB/s together). It rewrites in place each file that names an erased
  account, removes a file left with nothing, and marks the requests that
  finished before it started (`erasure_requests.raw_done_at`).
  `raw_erasure_sweeps` holds each sweep's counts and cursor: a sweep cut
  short (a new leader, a restart) goes on from its cursor within the hour.

What cleaning does to a response:

- the erased account's object (an `id` with a `__typename` or a `name`)
  keeps its type, its replacement ID and the lists it holds (a page's
  posts, which are content); its name, username, link and pictures go;
- its id anywhere else (a string, a number, JSON written inside a string)
  and a link to it (its profile, or one of its posts or photos) become its
  replacement ID; text stays as written;
- a page load (HTML) that names it anywhere is dropped, since it has no
  structure to rewrite, and so is a response naming a page erased before
  D-098 (whose content was deleted).

Accounts are found by keyed hash: every id, username and facebook.com link
is hashed and looked up in `suppression`; no plain id is kept. A person's
object under an id that isn't there is known by its address name, or by its
picture and display name, and that id then goes from the whole response.
Ids written
inside other ids (a post id that starts with its page's id, base64 graph
ids) are left, as they are in the database. A file that is not zstd JSONL
is left and counted (`failed`); a line that doesn't parse is kept as it is.

Signals, counts only: `fbs_raw_erasure_pending` (finished requests
waiting for a sweep), `fbs_raw_erasure_objects_total{outcome}` (scanned,
rewritten, removed, failed) and `fbs_raw_erasure_lines_total{where,op}`
(capture or sweep; rewritten or dropped). Logs name a file only when it
can't be read; never whom.

Not fbs's: the raw bucket on the new server (Garage) keeps no old versions,
so a rewrite leaves no older copy there. The platform's nightly copy to
Backblaze B2 adds new and changed files, so B2 can keep the older copy of a
rewritten file; the platform handles that on the B2 side, with the owner's
approval at the erasure switch (the master, 21 Dec). The pilot's copy in
the backups bucket (`fbs/shared-server/2026-11-07/`, its database dump and
`raw/`) is not swept either.

A request that fails on a passing error (database, object store, Kafka)
stays `pending` and is retried after 1m, 2m, 4m, ... up to 4h between
attempts; after 12 attempts (about 16 hours) it is `failed`, with the last
error in `error`. A request no retry can complete (no author key or page id, a
replacement that is taken) fails at once. Every step is idempotent, so a retry starts over safely.

## Stuck jobs

The reaper marks jobs `partial` after `scheduler.reaper_after` (30m) without
activity, or `failed` when their accounting state is gone. While crawl tasks
wait in the job's lane (consumer lag on its page, post or thread topics, as
in a burst of backfills), a quiet job is taken to be queued and is left
until `scheduler.reaper_max_age` (24h); the crawl task topics keep their
tasks as long (24h in `configs/topics.yaml`), so raise both together. Backfill
jobs can have a longer cap of their own, `scheduler.reaper_max_age_backfill`
(at most 168h; 0 = the same), together with the retention of the p2 task
topics. The tasks a closed job still has
waiting (on the retry topics) stop when they come back, as a cancelled job's
do. Inspect the DLQ and `GET /v1/jobs/{id}` counters.

## Schedule and tiers

**A new page's first run (D-068, D-076):** a page's first scheduled run reads only the last `scheduler.first_run_window` (168h) on the scheduled lane (p1), and its history runs as a full backfill on p2, behind every page's fresh posts and comments. A page registered through the API (`fbs-pages`) or seeded comes with that backfill; one added by mentions or discovery gets it from the planner, with the same limits (`limits` with `backfill_video_policy`, the page's options and max age; `fbs_first_run_history_total`), so discovered and listed pages are treated alike (D-076). A backfill still running never holds a page's scheduled runs back. Nothing is dropped, and a budget pause of p2 holds the history, not the fresh run. `first_run_window: 0` reads the history on the first p1 run, as before 14 Nov.

**Registering pages in bulk:** `fbctl pages import --api URL --key KEY FILE`, with a file of page URLs, vanity names or ids (one per line, or CSV with a `page` column).
- It registers 5 pages a second by default (`--rps`) and retries rate limits and server errors.
- Each new page gets its backfill in the low-priority lane.
- Running it again is safe: pages already registered keep their schedule and options and are not backfilled again. A page that has never had a job (its backfill failed to start) is backfilled then.
- It prints `{"created", "existing", "failed"}`; the failed pages and their errors are listed even when it is interrupted.

Pages registered without `schedule.interval_hours` are scheduled adaptively. Every tier crawls for new posts **every 3 hours**: a run that finds nothing new costs a request or two. The tier still decides which posts' comments are refreshed (`scheduler.post_refresh` windows can be limited to some tiers) and which pages a daily budget slows down first.

- **When the tier is set:** after every job, the page's posting rate over `scheduler.rate_window` (14 days) picks its tier. If the stored history is shorter, the rate uses that span, with a 1-day floor.

| Tier | Posts per day | Interval |
|---|---|---|
| T0 | ≥ 10 | 3h |
| T1 | ≥ 1 | 3h |
| T2 | weekly or more | 3h |
| T3 | less than weekly | 3h |
| T4 | no post for 90 days | 3h |

- **Longer intervals for quiet pages,** if cost ever matters more than freshness: raise the T1–T4 `interval`s (and `dormant_interval`) in the config. A page's next run moves after its next job.

- **What a tier change does:** a faster tier pulls the next run forward; a slower one takes effect after the run already planned.
- **Failing pages** still back off exponentially, up to 30 days: each failed visit doubles the wait for the next. A visit fails when its job doesn't complete; on a dormant page (T4) also when it was blocked (a wall, a rate limit, a checkpoint) and brought nothing back: no post, comment or reply. Otherwise a dormant page Facebook walls on every visit would cost a wall every 3 hours forever, each one dropping an identity and pausing an exit's page loads. Pages that post keep their interval through blocks, so a block storm doesn't push back every busy page. One visit that brings anything back resets it. `GET /v1/pages/{page}` shows `consecutive_failures`.
- **Turning it off:** a page registered or patched with `interval_hours` keeps that interval (`adaptive: false`). `PATCH /v1/pages/{page}` with `{"adaptive": true}` hands it back to the tiers.
- **Inspect:** `GET /v1/pages/{page}` shows `tier`, `posts_per_day`, `last_post_at` and `adaptive`.

**Account score (the owner, 20 Dec):** after every job each page also gets a score from 0 to 1, the mean of three parts, and a score tier. The planner takes due pages best first, with lateness counted in intervals: a page late by a whole interval goes before any page on time, so a low score waits at most about one interval behind the best. Nothing is dropped.

| Part | 0 | 1 |
|---|---|---|
| Reach | no followers | 10 million followers (log scale) |
| Iraq relevance | nothing Iraqi on the page | relevance 10; a page on the main list counts as 1; never read counts as 0.5 |
| Activity | no posts | 10 posts a day or more (log scale) |

| Score tier | When |
|---|---|
| hot | score ≥ 0.6 |
| warm | score ≥ 0.35 |
| long_tail | lower |
| dormant | no post for 90 days, whatever the score |

- **Signals:** `fbs_scheduled_pages_by_score{score_tier}` and `fbs_schedule_lag_by_score_seconds{score_tier}` (how late the most overdue page of each tier is).
- **Budget:** `scheduler.budget.stretch_tiers` takes score tiers as well as posting-rate tiers; the default stretches `dormant` and `long_tail` first.

**Iraq relevance (the owner, 20 Dec):** every page read, post and comment is checked for signs of Iraq. Each sign adds to a score up to 10; 3 or more is relevant.

| Rule | Sign | Adds |
|---|---|---|
| `phone-964` | an Iraqi phone number (+964, 00964, or a mobile 07[5-9]x xxx xxxx) | 3 |
| `region-IQ` | Iraq named (the seed's `iraq` group), in a name, intro, address or text | 3 |
| `tld-iq` | a link to an `.iq` site | 2 |
| `place-<group>` | a governorate, city or the Kurdistan Region from the Iraq seed (`configs/discovery/iraq.yaml`, enabled spellings) | 2, then 1 more per extra place, up to 4 |
| `lang-ckb` | Sorani text | 1.5 |
| `dialect-iq` | Iraqi Arabic words | 1.5 |

- **Where it goes:** a page's relevance is stored (`pages.relevance_score`, `relevance_rules`) and published on `content.account.v1` and in every discovery candidate's `relevance`, with the matched seed keywords' ids. A candidate found in a post or comment carries that item's relevance.
- **Low relevance is kept, crawled last:** nothing is skipped for it. It lowers the account score above, and in the mentions queue an account's highest relevance seen adds half its value to its priority.
- **Commenters on Iraqi posts:** a comment's mention events (its author, and whom it names) take its post's relevance when that is higher (`post_index.relevance`), so the people who comment on Iraqi posts are checked first, whatever the comment says. An edit to the post changes it for the comments read after.

## Reading less often

More pages on the same addresses at the same pace means fewer requests for each page (the owner, 2 Jan; the platform's D-220). Each part has its own switch, off in the image; switched off again, everything is as before at once, and nothing stored is touched.

**One look back every 12 hours** (`crawler.full_look_every: 12h`). Every check used to read the page's timeline back through the last three days. With this, only the first check after 12 hours does; the others end after two posts in a row that are already known.

| | At the latest |
|---|---|
| A new post and its first comments | at the next check, as before |
| New comments of a known post; a deleted post | 12 hours later |
| Likes, shares and comment counts | 12 hours later; the newest two or three posts at every check, since they come with the answer |

- [Hot pages'](#hot-pages) checks, on-demand jobs and backfills always go back.
- A post that no whole reading has ended for yet is still queued by every check, unless it waits already.
- A check counts as due from 10.5 hours on (an eighth early), since checks don't come on the minute. A look back that broke off at a wall isn't one: the next check goes back again.
- A post whose count grew by more than the new comments found is read whole, for the replies to old comments. With looks hours apart, comments also arrive while a post waits in its line, before its count shows them; they are told from replies by their time, so they ask for no whole reading. `fbs_growth_recrawls_total` counts the whole readings asked for: it should fall, not rise.
- When a page was last looked back at is in Valkey (`pl:<page id>`, 7 days); without it, the next check goes back.
- *Figures:* `fbs_timeline_looks_total{look="full"|"short"}`: with checks every 3 hours about one in four is full. `fbs_left_out_total{what="posts_until_look"}` counts the posts with new comments that a check left for the next look back (the same post again at every check until then).
- *Way back:* `full_look_every: 0`.

**Unchanged reply threads** (`crawler.skip_read_threads: true`). A whole re-reading of a post (its comment count grew by more than the new comments found, a recrawl at 7 or 30 days, a lost thread) asked for every reply thread again. With this it leaves out those in which Facebook counts no more replies than when they were last read. All pages, hot ones too; on-demand jobs still read every thread.

- *What is no longer noticed:* a reply edited later, its new likes, and a reply deleted while another was added. The check for deleted comments isn't affected: it goes by the comments and their reply counts.
- What was read of a thread is in Valkey (`tc:<comment id>`, 45 days); without it the thread is read.
- *Figures:* `fbs_left_out_total{what="threads_unchanged"}`.
- *Way back:* `skip_read_threads: false`. To read a post's threads again in any case, use an on-demand job.

**Less important pages** (the owner, 2 Jan; the platform's D-221). Three more parts leave something out, but never of an important page. A page is important

- while it is **marked**: `"important": true` in `PATCH /v1/pages/{page}`, or in `POST /v1/pages`, also for a page registered before. `PATCH` with `false` takes the mark off; it changes nothing else of the page;
- while clients watch it ([hot pages](#hot-pages));
- while its account-score tier is hot;
- until it is scored for the first time, and when it isn't on the schedule.

On-demand jobs read everything of every page. Nothing stored is deleted.

| Setting (off at 0) | On less important pages | What is lost |
|---|---|---|
| `crawler.less_important.old_post_comments: 50` | a post older than 7 days (`old_post_age`) when it is first read: its top 50 comments in Facebook's order, no reply threads | the rest of its comments |
| `crawler.less_important.min_replies: 4` | a reply thread is read from 4 replies on | replies in shorter threads; their number is still known |
| `scheduler.post_refresh.last_look: 168h` | a post is refreshed for the last time at day 7, and never recrawled | comments, edits, and deleted comments or posts after day 7 |

- The crawlers decide when a task begins, not when it is queued, so tasks that already wait follow the setting too. They ask the database about a page at most every 10 minutes. When it doesn't answer, everything is read.
- A post read before, in whole, stays so: the top 50 are only for a first reading.
- A post with something left out has coverage `PARTIAL` with reason `limit` (`contract.coverage`), and its job counts it under the reason `limit`, which makes the job `PARTIAL` there. In the database it is `complete`; compare `completeness`.
- **When a page becomes important** (or both crawler settings go back to 0), the next scheduled reading of such a post takes it whole. Posts up to 30 days old come back to the refreshes at the page's next job, as far as the windows reach for its tier. An older one comes only with an on-demand job in mode `full`, or a new backfill.
- *Figures:* `fbs_left_out_total{what}`: `posts_top_only`, `threads_old_posts`, `threads_small`; `fbs_post_refreshes_total{kind="last"}`. Logs name no page here: which ones clients watch is confidential.
- *Way back:* each setting to `0`.

## Hot pages

The pages clients watch (D-088) are checked every 45 minutes instead of every 3 hours. The platform names them on `registry.account_request.v1`; fbs reads it with group `fbs-account-requests`. **Switch:** `scheduler.hot_pages.enabled`, off until the platform turns it on. Off again, every page is back on its usual schedule at once, and the marks are kept for the next time.

This is not the account-score tier called hot: that one only orders pages.

- **What a request does:** `ACTION_UPDATE` with `TIER_HOT` makes a page on the schedule hot and brings its next check forward to 45 minutes at most. Any other tier returns it to its usual schedule. The page is found by its id, or by its username where no id is known. Other actions, other platforms and pages not on the schedule are counted and passed over. A repeat changes nothing.
- **What stays the same underneath:** the page's tier, interval and score follow its posting rate as always, so it returns to where it belongs. While it is hot, neither they nor the budget's stretch moves it.
- **Failed visits** double the wait, but never past the page's usual interval: a page that is gone costs 8 visits a day, not 32. As for every page, a check is skipped while the page's last job still runs.
- **Comments,** only when Facebook's count grew:

| Post age | Read |
|---|---|
| up to 48h | at every check, new comments only |
| over 48h | at most every 3h |
| any age | refreshes and recrawls as for every page, but daily in the first 7 days (next section) |

- **Replies to older comments** need the post read whole. On a hot page that is at most every 3 hours per post, about as often as on any other page. Until then the replies stay counted as unread, so none is forgotten.
- **Cap:** `scheduler.hot_pages.max` (300; 0 = no cap). At the cap the next page keeps its usual schedule. Its daily request makes it hot once there is room.
- **Confidential:** which pages are hot is never logged, and the API has no field for it. But the API shows every page's next check and its jobs, so whoever holds a key with a read scope can tell which pages are checked every 45 minutes: give keys only to our own services. Look at the counts:
  - `fbs_hot_pages` and `fbs_hot_pages_max`; alert `FbsHotPagesNearCap` at 90%;
  - `fbs_hot_pages_scheduled` (enabled and not resting) and `fbs_hot_pages_late`, below;
  - `fbs_account_requests_total{outcome}`: `hot`, `normal`, `unchanged`, `unknown_page`, `full`, `other_action`, `other_platform`, `invalid`.
- **Read first:** with `crawler.new_posts` on, the comments and replies of a hot page's checks and refreshes wait in `fbs.task.post.new` and `fbs.task.thread.new`, before every other page's, whatever the post's age. With `crawler.new_posts.hot_timelines` so does its timeline, in `fbs.task.page.new`; without it, it waits with the others in `fbs.task.page.p1`, and the page's next check is skipped until it is read. The daily scan for older posts' counts always waits in `fbs.task.page.p1`. The more pages are hot, the less is left for the rest: watch the wait in the `.new` topics (`fbs_kafka_consumer_lag`) and `fbs_session_wait_seconds{line="new"}`.
- **Late:** a hot page is late when its last answer is over 1 hour 45 minutes old (the 45 minutes and an hour). Reading its timeline is an answer from that moment on, though the job still waits for comments; so is a job that ends having learned that the page is gone. A check that was blocked throughout is none. A page that is gone is visited at its usual interval and is late only an hour past that. `FbsHotPagesLate` warns when over 10% of the hot pages, and more than one, stay late for 30 minutes (with a single hot page: that one). It is quiet while collection is paused. Look at exits that are cooling down (`fbs_fb_requests_total` by class), the block rate and the backlog of `fbs.task.page.new` (`fbs.task.page.p1` without `hot_timelines`). After a pause, or after the switch was off, every hot page is late until its next check, so the alert can fire once if that takes over half an hour.
- **Extra requests** (an estimate, not measured): 24 more checks a day, each one timeline request per 10 posts of the last 3 days, plus one per post under 48 hours old whose count grew.

| Posts a day | Extra a day, half the posts growing | At most |
|---|---|---|
| 2 | 70 | 120 |
| 5 | 170 | 290 |
| 10 | 340 | 580 |
| 20 | 650 | 1,130 |

### Counts at 7 and 30 days

The checks stop reading a post's counts (reactions, comments, shares, views) when it is 3 days old. With `scheduler.hot_pages.late_counts` on, they are read once more when the post is 7 days old and once more at 30 days, and go out as `content.metrics.v1` like every reading. **Switch:** `scheduler.hot_pages.late_counts`, off by default; it needs `scheduler.hot_pages.enabled`.

- **How:** Facebook gives shares, views and reactions in the page's timeline only, not where the comments are read. So once a day at most, a hot page's check also goes down the timeline to the oldest post due, with the same requests, exits and pacing as every check. Of what it passes it takes only the posts due: no other post, no comments, no files.
- **When exactly:** in the first daily scan after the post reaches the age, so up to a day later. A post not found (deleted, or below where Facebook shows a login wall) is looked for again the next day, then given up: two tries for each age.
- **A post read anyway** at that age (an on-demand job, a backfill) is not read again.
- **Extra requests** (an estimate, not measured): one per 10 posts of the last month, once a day.

| Posts a day | Extra a day |
|---|---|
| 2 | 7 |
| 5 | 16 |
| 10 | 32 |
| 20 | 64 |

- **It rides on the check's job,** so that check ends later, by about 20 seconds for 60 requests at `fb.page_rps` (3 a second), longer when requests are blocked. If it still runs when the next check is due, that one is skipped. A scan given up after every retry makes the job `partial`.
- **Watch** `fbs_late_counts_total{outcome}`: `due` (put on a check), `read`, `missed` (the scan ended without them). `missed` staying near `due` with `fbs_timeline_truncated_total` rising means Facebook doesn't show logged-out visitors that far back: turn it off.
- **Confidential,** like the hot pages: neither the job, its counters nor its coverage record tells, and no log names the page.

## Comment refresh of older posts

The timeline scan re-reads posts younger than `scheduler.incremental_overlap` (24h). Older posts are registered in `post_refresh` after each job and ride on the page's next scheduled job as extra post tasks, at most `post_refresh.max_per_job` (50) per job.

**What a refresh reads:** comments newest-first, stopping at the first one already stored, so an unchanged post costs one request.

**How often:**

| Post age | Interval | On hot pages |
|---|---|---|
| up to 7 days | 72h | 24h |
| 7–14 days | 72h | 72h |
| 14–30 days | 7d, T0/T1 pages only | the same |

- **Pages no client watches** wait at least `post_refresh.min_interval` (72h) between two refreshes of a post; [hot pages](#hot-pages) keep to `post_refresh.windows`. A page that becomes hot has its young posts read again within 24 hours. One that no longer is, and refreshes planned before the setting, wait until the 72 hours since the last refresh are over. Way back: `min_interval: 0s`; what was put off by then stays put off, up to 72 hours.

- **Backoff:** each refresh that read the post and found nothing new doubles the window's interval (24h, 72h, 7d), up to 2^`max_backoff`. One that still waits in the backlog, or was lost there, leaves the interval as it is.
- **Recrawls:** posts with at least `recrawl_min_comments` (20) comments get a full recrawl at 7 and 30 days, to pick up edits and deletions (next section).
- **Missed replies:** an incremental read takes a post's newest comments and stops at older ones, so it can't see replies added to an old comment. When the post's count grew more than the new comments it found, it spawns a recrawl (`recrawls_spawned`). A post one of whose reply threads was cut short by walls or dead-lettered is read whole on its next pass.
- **Half-read posts:** when the rest of a post's first read is lost in a queue (its tasks outlived the topic's retention), some of its comments are stored and the older ones are missing. Refreshes that take only what is new would never bring those, so a post no whole read of which ever ended is read whole at its next scheduled or backfill read, also when its count hasn't changed. `fbs_posts_unfinished_total{lane}` counts the refreshes this turned into whole reads (`posts_unfinished` on the job). A whole read counts as ended at the last comment, at a login wall, or at a scheduled job's own cap, but not at the cap of an on-demand job.
- **Less important pages** with `post_refresh.last_look`: one last refresh at day 7 and no recrawls ([Reading less often](#reading-less-often)).
- **Signal:** `fbs_post_refreshes_total{kind="refresh"|"recrawl"|"last"}`.
- **Cleanup:** rows of posts past every window, and of pages no longer scheduled, are deleted hourly.

## Comment edits and deletions

**Edits:** every scrape publishes each comment again. When a newer observation has other text, the persister counts an edit (`edit_count`, `edited_at`). An observation older than the stored one, such as a replayed batch, changes nothing.

**Deletions** are found by full reads of known posts: recrawls, and `full` jobs on posts crawled before.
1. The read records the top-level comments it sees, with the reply count Facebook gives for each.
2. When it reaches the last page, the job finalizer compares them with the post's stored visible comments from before the read began.
3. Each unseen comment, with its replies, is marked `deleted` (`deleted_at`) in the store, published on `fb.comment.v1` with `status: COMMENT_STATUS_DELETED`, and counted in the job's `comments_deleted`.

"Deleted" means no longer publicly visible: deleted by its author, removed or hidden by the page, or filtered by Facebook. The content is kept. Replies are only marked through their top-level comment.

**Only complete reads count.** Facebook sometimes serves a logged-out visitor fewer comments than it counts. A read that ends early (login wall, `max_comments_per_post`) never marks anything. A read that reached the last page counts as complete when it accounts for the post's comment count from that same read: the top-level comments it returned, plus the reply count Facebook gave for each, must add up to the count, within `scheduler.post_refresh.deletion_count_slack` (a share; 0 = exactly). Any other read may be a partial answer, and its post is skipped (`skipped_partial`, `skipped_over`, `skipped_no_count`, `skipped_unsure`). A skipped post is checked again at its next full read. Busy posts that change while being read can miss the exact count; that also skips, and only delays detection.

**Without a count from the read** (Facebook gives signed-out visitors none in the comment lists, December 2026) the last count stored before it stands in, at most 7 days old: the timeline's. The comments and replies written since are taken off what the read returned first. A new one that fbs doesn't know of would hide one that the read left out, so the post is skipped (`skipped_unsure`) when a returned comment isn't stored, a reply thread was cut short, or a comment was written in the 10 minutes before the count. A comment deleted after the last count makes the read look partial: it is found at the first full read after the next count.

**A comment seen again** after being marked deleted is `visible` again, with the replies that were deleted with it (same `deleted_at`). That happens, for example, when a page hides a comment and shows it again later.

**Signals:**
- `fbs_comment_changes_total{kind="edited"|"deleted"|"restored"}`;
- `fbs_deletion_checks_total{outcome}`: `checked`; `skipped_partial`, the read returned fewer comments than Facebook counts; `skipped_over`, more; `skipped_no_count`, Facebook gave no count and none is stored from the last 7 days; `skipped_unsure`, a stored count, but what was written since isn't known for certain;
- `fbs_deletion_check_ratio{of}`: how far off each read was, returned (without what was written since a stored count) / counted, with the replies (`all`, what the check compares) and without them (`top`);
- `fbs_deletion_check_unreturned_ratio{outcome}`: the share of the post's stored comments that the read didn't return;
- the "Comment edits and deletions" and "Deletion checks" panels.

**`FbsDeletionChecksSkipped`:** more than a quarter of the checks were skipped over 6h. Either Facebook serves partial comment lists, or its counts don't match what it shows. The figures of the skipped posts tell which:
1. **Most have an unreturned share near 0** (`fbs_deletion_check_unreturned_ratio{outcome=~"skipped_.*"}`): every comment stored before came back, so the lists are complete and the counts are off. Look at `fbs_deletion_check_ratio`:
   - `top` near 1 and `all` above it: the count leaves replies out, and the check compares the wrong numbers. Fix the check, not the slack.
   - `all` a little under or over 1: raise `deletion_count_slack` to cover it (for example 0.02). A partial answer within the slack can then mark live comments deleted until they are seen again.
2. **A high unreturned share:** the lists are partial. Expect `FbsCommentCompletenessLow` too. Check `fbs_fb_requests_total` for login walls on `comments`, and compare the orderings with the Phase 0 harness (`fbs-spike run`). Leave the slack alone.
3. `detect_deletions: false` turns detection off.

**Cost:** the seen lists live in Redis, 12 bytes per top-level comment, until the job finalizes. A post whose comments were all deleted (Facebook counts none) is not read, so it is not checked.

## Posts that disappear

A stored post that can no longer be read is marked `unavailable` (D-168, `crawler.gone_posts`), with the time it was first missing. Everything collected about it stays: text, last counts, comments and media. Logged out, a deleted post, a hidden one and one limited to some visitors look alike, so fbs says "unavailable" and never "deleted".

**What counts:** Facebook's explicit "there is no such post" (a `null` in its place, in an answer without errors) to the request that reads its comments. A login wall, a rate limit, an error or an empty answer never counts. Two signs from two readings are needed:

1. **The timeline:** a check read its stretch of the page's timeline to the end (3 days; on hot pages the daily late-counts scan, about 30 days), and a stored post of that time isn't in it. The check then asks Facebook for each such post. If it says there is none, the post is marked at once.
2. **The comments:** a reading of the post's comments got that answer. The post is noted, and the page's next check asks again, 30 minutes later at the least.

The answer counts only from a session that Facebook gave comments within the last 15 minutes. One that wasn't asks for the newest stored post first.

**Mass deletions:** once a post is found gone, the stored posts before and after it are asked for too, on each side until three in a row are still there, however old they are. A return is followed the same way.

**How old a post may be:** up to 3 days, every check that looks back sees it (3 hours, or [`crawler.full_look_every`](#reading-less-often); hot pages 45 minutes). Up to 30 days (on [less important pages](#reading-less-often) with `last_look`, up to day 7), the re-readings of its comments do ([Comment refresh of older posts](#comment-refresh-of-older-posts)), and on hot pages the daily late-counts scan. An older post is noticed only as a neighbour of another. A post without stored comments is marked only when its page's timeline doesn't have it either.

**When it is back** (in the timeline, or its comments are readable again), it is `visible` again.

**On the topics:** `content.post.v1` gets one partial event with only the status: `AVAILABILITY_UNAVAILABLE`, reason `node_null`, `since`. A post that is back goes out whole, since analysis ignores a partial event that says "visible". In the database: `posts.status` and `unavailable_at`; `post_index.missing_since`, `missing_asked_at` and `gone_at` hold what is known between readings.

**Cost:** one request for each missing post and about six for its neighbours, at the usual pace, first in line for sessions. No page loads of its own.

**Signals:** `fbs_gone_posts_total{event}`:

| Event | Meaning |
|---|---|
| `missing` | a stored post isn't in the timeline stretch; it is asked for |
| `noted` | a comments reading was told it isn't there, for the first time |
| `gone` | confirmed and marked |
| `back` | visible again |
| `there` | asked for, and there: the timeline had left it out |
| `unproven` | the answer didn't count: the session is given no comments, or the post never had any stored |

- **`unproven` rises and `gone` doesn't:** Facebook answers `null` for posts that are there, or gives sessions no comments. Look at `fbs_fb_requests_total{query="comments"}` and the registry.
- **`gone` jumps on many pages at once:** don't believe it before looking at a few of the posts. A restored post comes back by itself at its next reading.
- **Way back:** `crawler.gone_posts: false`. Nothing is asked, noted or marked any more; what is marked stays until its page's timeline shows it again.

## One creation time per post

Facebook doesn't give a post the same `creation_time` in every read: two reads can be seconds or days apart. The keys of `posts` and `comments` begin with that time, so a post has one, the time it was first stored with, in `post_index`. The persister looks it up by `post_id` before it writes posts and comments, and registers a new post there first (whoever is first sets the time, post or comment). The refresh list, the deletion checks, the coverage, the captions and the erasure lookup take the time from there too, and so does the post's event on `content.post.v1`.

Before that (up to image `bc42f22`), a read with another time made a second row. `fbctl posts one-time` counts what is left of it, and prints counts only, never which posts. It only reads, one partition at a time:

```bash
kubectl -n fbs exec deploy/fbs-persister -- /usr/local/bin/fbctl posts one-time
```

- `post_rows`, `comment_rows`: rows too many, which the repair deletes;
- `posts_alone`, `comments_alone`, `refreshes`: under the wrong time but the only one, which the repair moves;
- `account_posts`: rows filed under their page's own number: different posts, left alone;
- `not_in_index`: posts that `post_index` doesn't know, left alone.

With `--apply` it repairs them, each post in its own transaction, and counts again (`left`):

```bash
kubectl -n fbs exec deploy/fbs-persister -- /usr/local/bin/fbctl posts one-time --apply
```

- Run it once no persister of an older image is left: an older one makes new second rows.
- Of an item's rows, the one read last stays, with the earliest `first_seen_at` and the newest `last_seen_at`; a row whose author was erased stays before any other. Captions, coverage, edits and deletions the other rows knew are kept.
- It can be stopped and run again, and the collectors can go on meanwhile.
- It publishes nothing. If the last event of such a post had the other time, its next read sends the post once more, with the time in `post_index`.
- Run it before erasure is switched to `apply`: a comment kept only under the wrong time is not found by the lookup that keeps an erased author out.

## Daily budget

`scheduler.budget.requests_per_day` and `bytes_per_day` bound Facebook traffic fleet-wide per UTC day. 0 means unlimited, the default; set them from the Phase 0 cost projection.

**Every minute the leader:**
1. Adds today's use (`fbs_budget_used`) to the last hour's rate extrapolated to midnight (`fbs_budget_projected`).
2. If that exceeds the budget, backfill (p2) pauses (`fbs_budget_backfill_paused` = 1). Crawlers close the p2 lane within 15s; queued backfill waits in Kafka.
3. If on-demand plus scheduled traffic alone would exceed it, the intervals of pages in the `stretch_tiers` (T4, T3, T2, and the score tiers dormant and long_tail) are multiplied by `stretch` (2) for the runs planned next (`fbs_budget_stretch`).
4. On-demand (p0) traffic is never held back.

Backfill resumes, and the stretch lifts, only when the projection is 5% under the budget. Each new day starts from zero.

## On-demand admission

`POST /v1/jobs` answers `429` with `Retry-After` when:
- the client already runs `api.max_running_p0_jobs_per_client` (50) on-demand jobs; or
- the fleet runs `api.max_running_p0_jobs`. That cap is 0 (off) by default; set it to what the crawler fleet can serve within the p0 SLO.

## Discovery

Keyword discovery finds pages and profiles posting about the keywords it is given, and adds the ones not yet scheduled. It is off by default (`discovery.enabled`).

- **Keywords:** `GET/POST /v1/discovery/keywords`, `PATCH/DELETE /v1/discovery/keywords/{id}` (writes need `pages:write`). Languages: `en`, `ar`, `ckb` (Sorani, Arabic script), `kmr` (Kurmanji, Latin script). A spelling that folds to a keyword already listed in the same language is the same keyword: case, accents (ê, î, û, ç, ş), Arabic letter forms (أ إ آ → ا, ة → ه, ى/ي → ی, ك → ک), harakat, tatweel, and Sorani typed with ه and a ZWNJ instead of ە. `fbctl discovery keywords seed` (in production, the hook `hooks.seedKeywords` after each deploy) loads the Iraq list (`configs/discovery/iraq.yaml`): the country, the Kurdistan Region, the 19 governorates and their main cities and towns. Spellings that are also everyday words or names (حديثة, القائم, Hit, Soran, Rania…) are loaded disabled; enable them one by one if they prove useful. Loading the seed again adds only what is new and never re-enables a keyword someone turned off. `fbctl discovery keywords import --file F` loads your own list (the same YAML, or CSV `term,language,group,enabled`).
- **Variants (the owner, 20 Dec):** `configs/discovery/variants.yaml` is the plain list of more spellings of the seed's places until analysis provides keyword expansions: Arabic typed in Latin letters (3iraq), and the spellings other languages use (Bagdad, Mossoul, Nassiriya). It loads with the seed, under `en` for every Latin-script spelling that isn't Kurmanji; each spelling has its own `contracts.KeywordID`. A multi-word keyword written as one word, as hashtags write it (#UmmQasr, #مدينةالصدر), needs no listing: searches and the Iraq filter match it under the keyword's own ID (from 5 letters joined). Hashtags and underscores already fold to the keyword (#ام_قصر is ام قصر).
- **Keyword sources (the platform, 20 Dec):** besides the API and the seed (`source: manual`), keywords come from three places, each keyword showing its `source`:
  - `list`, the shared keyword list: the Secret `keyword-list` (key `keywords.tsv`: term, language and an optional group per line, read with `contracts.ParseKeywordLine`), mounted in the scheduler (Helm `keywordList`). The leader reads it every `discovery.keyword_list_interval` (5m) and, when it changed, adds new terms and turns off the ones no longer listed. Arabizi (`ar-Latn`) is stored with the Latin spellings (`en`); languages fbs doesn't search in are skipped. A missing or empty file changes nothing. The list is never kept in a repository, and only counts are logged.
  - `variant`, analysis's variants of each listed keyword (`analysis.keyword_variants.v1`, `contract.keyword_variants`, group `fbs-keyword-variants`, read from the start): the latest version per keyword is the whole set, ambiguous variants are kept off, a tombstone turns the set off. Variants of the Iraq list's places also feed the Iraq filter (the persister reloads it every 5 minutes). `configs/discovery/variants.yaml` stays until analysis's variants cover those places.
  - `discovered`, keywords analysis finds next to tracked brands (`analysis.discovered_keywords.v1`, `contract.discovered_keywords`, group `fbs-discovered-keywords`): the same handling; a term past its expiry is kept off. Off until the platform confirms the topic.

  Both analysis topics need `contract.enabled`, read access for fbs's user and the two consumer groups. A keyword that leaves its source is turned off (`removed_at`), never deleted, and comes back on if it returns. One a person turns off (`PATCH ... {"enabled": false}`) is `held`: it stays off whatever its source says until a person turns it on. A spelling another source listed first keeps that source. `fbs_keyword_records_total{source,result}` counts what each source applied (`applied`, `stale`, `removed`, `invalid`, `unchanged`, `skipped_terms`).
- **Searches:** every `discovery.interval` (1h) the scheduler leader queues one search per enabled keyword on `fbs.task.search.p1`, for posts of the last `discovery.window` (6h). A keyword whose last search hasn't finished is skipped (re-queued after three intervals if the search was lost), so a backlog never stacks searches. The crawler's `search` stage (`--stages ...,search`; Helm `crawler-search`) runs `discovery.concurrency` (2) at once. With the seed's ~310 enabled keywords that is about 310 searches an hour: set the keyword list and `interval` with the request budget in mind.
- **Mentions:** each post found is a mention (`GET /v1/discovery/mentions?since=&keyword=&new_only=`). A poster already scheduled (by reference or page id) is matched; one that isn't is added to the schedule with `source: discovery` and due at once, so the planner's next run crawls it (scheduled, incremental, the default limits; no backfill). Groups, posts outside the window, posts whose text lacks the keyword, erased pages and, with `include_profiles: false`, people's profiles are skipped. Past `discovery.max_new_per_day` (200 by default, per UTC day; 0 means no limit, as in production) mentions are recorded without adding the poster (`page_ref` unset). A profile is a person: who posted a profile's mention is shown only with `pii:read`. Mentions are kept `discovery.mentions_days` (30).
- **Discovered pages** have no registering client, so only `admin` keys list them in `GET /v1/pages` (`source`, `discovered_at`, `discovered_by_keyword_id`). Disable or purge them like any page. Deleting a keyword deletes its mentions; the pages it added stay.
- **Feasibility test (D-065):** `searchProbe` in the chart runs `fbs-spike search-probe` once (`run: true`, 1 to 5 `keywords`). For each keyword it loads Facebook's search pages (`/search/pages/` and `/search/top/`) on one identity of one exit, one page load per `interval` (2m), and stops at the first wall, rate limit or checkpoint: nothing is worked around. Its log is a JSON report: `verdict` (`walled`: no search logged out; `results`: pages came back unwalled; `no_results`; `error`: fbs or the proxy failed) and each load's class, status, bytes and count of page ids. Keywords are never printed (keyword 1, 2, ...). Set `run: false` afterwards. Locally: `fbs-spike search-probe --config F --tier isp --keywords a,b,c`.
- **Status:** the Facebook search client is not built: whether logged-out Facebook search serves recent posts is not confirmed. Until it is, every search ends at once without a request, the crawler logs it once, and `fbs_discovery_searches_total{outcome="unavailable"}` counts them. Watch `fbs_discovery_searches_total`, `fbs_discovery_results_total` (existing, added, capped, skipped) and `fbs_discovery_pages_added_total`.

## Mentions

The mentions flow finds every account (page or profile) our posts and comments mention, checks whether those not on our main list are public, and adds the public ones. It is off by default (`mentions.enabled`). Why it is built this way: [ADR 0004](../adr/0004-mentions.md).

**How it works, end to end:**

1. **Recording.** When the persister stores a post or comment for the first time, it records the accounts it mentions (`mention_events`) in the same transaction. Later scrapes of the same item record nothing again, so a mention is counted once per post or comment. What counts as a mention:
   - pages and people tagged in the text (Facebook's entity ranges);
   - facebook.com links in the text and in a post's attachments, to a page or profile (or one of its posts or photos; groups, events, hashtags and share links name no account);
   - the owner of a post a post shares;
   - with `mentions.include_comment_authors` (on by default), each comment's author. That is most of the volume: in the pilot about 126,000 new authors in 6 hours, mostly private people.

   Mentions of a page by itself, of erased people and pages, in redacted comments, and in items written more than `retention_days` ago are left out. In `pii_mode: pseudonymized` person tags and comment authors carry no id, so only pages, links and shared posts count.
2. **Counting.** Every 10 seconds the scheduler leader moves the events into the checked-accounts list (`checked_accounts`): mentions, distinct pages of ours (`mention_pages`), first and last mention. A new account already on the main list (`page_schedule`, by reference, id or a stored page's vanity) is `listed` and only counted.
3. **Queueing.** Every minute the leader queues checks (`fbs.task.check.p1`): rechecks asked for through the API first, then by rank (`mention_rank`, the master's note of 13 November under D-054), then by priority within each rank:
   - ranks: **page** (an account Facebook typed Page, or that a check found a page), then **mentioned** (tagged, linked or the owner of a shared post in a post or comment of ours, or a candidate), then **author** (only seen as a comment's author). So pages are never stuck behind the commenters, who are most of the queue;
   - priority: `ln(1+mentions) + 2·ln(1+pages) + weeks since 1970 of the latest mention` (+ `candidate_weight` for candidates from other tools, + half the highest Iraq relevance of the items it was seen in). So within a rank an account mentioned often, by many of our pages and recently goes first; each week of age weighs as much as e (2.7) times the mentions.
   - **Daily check cap** (`max_checks_per_day`, 300 by default; **0 means no limit**, as in production): a hard cap on page loads, per day in `time_zone` (Iraq time). The crawler takes one from `mention_check_days` right before each page load (counted with or without a cap); a check whose exit could not load a page gives it back. With a cap, the leader also spreads the day's checks over the day (by any hour, the share of the cap the day has run plus an hour's worth), so they never come in one burst.
   - **Page-load share** (`page_load_share`, 20%; 30% in production on 13 November from 14:11Z until walls on page loads rose that evening; in `share_window`s of 10 minutes): checks use at most that share of the page-load capacity of the check tier's exits, so collection always keeps the rest. Each static exit loads one page per `fb.proxy.page_loads.interval` (2m), so ten exits give 50 page loads a window and checks may start 10 of them at 20% (15 at 30%: at most 2,160 a day). The crawlers count the window's checks together in Valkey; a check past the share takes no identity and its account waits for a later window. The leader keeps no more than one window's checks in flight (`fbs_mention_checks_in_flight`). A check that gets no page load within 15 minutes of being queued gives its account back to the queue and ends (`outcome="no_page_load"`): before 13 Nov it waited up to 4 hours and, dead-lettered, held its place for 6, so no other check was queued. With a gateway or direct tier (no paced exits) there is no share to hold. Checks move to their own IPs by routing `check` to a tier of their own.
   - While the traffic budget pauses backfill (`scheduler.budget`), no checks are queued.
   - A check task not finished after 6 hours is taken for lost and queued again.
4. **Checking** (the crawler's `check` stage, `--stages ...,check`; Helm `crawler-check`; the pilot's crawler runs it). Logged out, through the identity pool and the exit's page-load gate (`fb.proxy.page_loads`), like any page load, and counted in the traffic budget and AIMD:
   - one page load of the account, then (when it names an account) one timeline request. The check takes an identity whose exit can load a page now (or starts one on such an exit); when none can, it waits up to 30s, then retries later without spending a check;
   - **public:** logged-out visitors see its posts, or it is a page → added to the main list (`source: mention`, `discovered_via`: why), crawled from the next planner run like a discovered page (scheduled, incremental: its first run reads the last `scheduler.first_run_window`, 7 days, and its history runs as a backfill on p2, D-068);
   - **private:** it exists but shows no posts logged out (`no_public_posts`, `timeline_hidden`), or its page names nothing twice in a row (`restricted`: restricted to logged-in viewers, or removed);
   - **unavailable:** not found (`not_found`);
   - **failed:** a login wall, a rate limit, a checkpoint, a proxy error, an answer the parsers no longer read, or a first "names nothing" (it may be this exit's country): this says nothing about the account. It stays unchecked and is retried after `retry_backoff` (1h), doubling to `retry_max_backoff` (7 days). After `max_failures` (10) failures in a row it is parked, still unchecked (no result recorded), until a mention after `recheck_after` or a recheck asked for brings it back: an account that walls every time costs no page load every week forever. Walls are never worked around: the gate pauses the exit as for any walled page load.
   - A private or unavailable account keeps its result for `recheck_after` (about 6 months): a mention within that time only counts; the first mention after it brings a new check.
   - **Daily add cap** (`max_new_per_day`, 50 by default; **0 means no limit**, as in production): a public account past it stays `public` without `added_at` and is added on a later day (highest priority first), without another check.
   - **Page or person** (`kind`): read from the account's own page, as for every page profile (`pages.kind`, `GET /v1/pages/{page}`). `page` when it shows anything only a page has: a category (a "Page · …" intro line too), a Page object (`delegate_page`), its own `fb://page/` app link (an old-style page), or a business page flag. Keys that may name another page (a `pageID` anywhere, another page's app link) don't count: they appear on people's profiles too, and a "page" with no visible posts is judged public. `profile` (a person) when its header says it has no Page object. `unknown` when it tells neither: a new-style page is a profile typed User with an `fb://profile/` link, like a person, so the type and link alone never say "person". Before a check, only a mention typed Page says `page`. Each later read of an added account's profile updates its kind; a read that can't tell keeps the last answer. `fbs_page_kinds_total{source,kind,signal}` shows which signal decided: if real pages come out `unknown`, the signals no longer match Facebook's pages and the parser needs a look. A person or unknown account needs `pii:read` for its reference and id.

**Intake from other tools (D-065).** The Instagram, TikTok and YouTube collectors send the Facebook links they read in bios and link lists: `POST /v1/discovery/candidates` (`http://<release>-api.<namespace>.svc.cluster.local`, port 80) with `{"ref", "source", "evidence_url", "keyword"}`, a key with only `discovery:write`, each link once (a repeat counts one more mention and raises its priority), at most 200 new links a day each. A numeric id goes as `id:<n>`.

**Candidates on the contract (`contract.candidates`, with `contract.enabled`).** The same intake also reads `discovery.candidate.v1`: the scheduler's consumer group `fbs-candidates` takes every candidate with `target_platform: fb` and outcome pending into the list, with the collector (`found_by`) as its source and how it found the account (`checked_accounts.found_source`). Candidates for other platforms, fbs's own, and decisions are skipped. The leader sends fbs's decision on every account in the list back on the same topic, keyed `fb:<handle or id>`, whenever it changes (`checked_accounts.decided_at`, set by a trigger, against `outcome_sent_at`):

| Status | Outcome | Scope |
| --- | --- | --- |
| listed, added by the flow | `ADDED` | full |
| listed before the flow saw it | `ALREADY_LISTED` | full |
| public, waiting for the add cap (tests) | `PENDING` | |
| private | `SECOND_LIST` | profile only |
| unavailable | `UNAVAILABLE` | |

An account fbs found itself says how: co-author, tag, share, link in content or commenter (the strongest of its vias), else mention. The persister sends the other way: every Instagram, TikTok or YouTube account a page's links or a post's or comment's links name, once per item (`contract_state`). **Watch** `fbs_candidates_in_total` by `result` (new, counted, ignored, invalid, skipped) and `fbs_contract_events_total{kind="candidate"}`. A missing topic shows as `outcome="failed"`: the outcomes wait in `checked_accounts` and go out once it exists.

Keys never pass through chat or a log. The platform generates each key inside the cluster (`fbs_<8 lowercase letters or digits>_<32 to 128 URL-safe characters>`) into a Secret in fbs's namespace (`fbs-apikey-igs`, `fbs-apikey-tks`, `fbs-apikey-yts`, key `key`) and the collector's own; the chart's `apiKeys` entries run `fbctl apikey import --name ... --scopes discovery:write --key-file ...` in a Job, which stores only the key's hash and prints only its prefix and the result (`created`, `updated`, `unchanged`, or `revoked`: a revoked key stays revoked). Revoke one with `fbctl apikey revoke --prefix <8 chars>` and remove its entry.

Elsewhere (compose, a tool of our own) a key can still be created with `apikey create`, which prints it once (replace `TOOL` with the tool's name):

```bash
docker compose -f deploy/compose/docker-compose.yml run --rm --entrypoint /usr/local/bin/fbctl api apikey create --name TOOL --scopes discovery:write
```

A candidate is one more mention of its account and goes through the same checks, caps and lists. Its keyword and evidence are kept until a check finds the account not public (and on its schedule entry when it is added). An erased person or page is answered `ignored`.

**API** (`api/openapi/fbs.v1.yaml`):
- `GET /v1/discovery/accounts?status=&source=&kind=&checked_after=&checked_before=&added=&order=`: the list. Accounts that may be people show their reference only with `pii:read`.
- `GET /v1/discovery/accounts/{ref}`: one account's counts and the pages of ours that mention it most.
- `POST /v1/discovery/accounts/{ref}/recheck`: check it next (still under the page-load share, and the daily cap when there is one).
- `GET /v1/discovery/accounts?added=true` or `GET /v1/pages?source=mention` (admin): what was added, and why (`discovered_via`).

**Identities (the owner, 20 Dec, replacing the writer-hidden rule).** The list keeps references (`id:<n>`, `v:<name>`), kinds, states, dates, counts and what first brought each account in (the post or comment, a candidate's keyword and evidence), whatever its check finds. Every profile a check reads and doesn't add to the schedule goes out as an account record (`fb.page.v1` with `scope`, then `content.account.v1` and `content.account_snapshot.v1`): a private one as `COLLECTION_SCOPE_PROFILE_ONLY` (`is_private`), a public one the add cap held back as `COLLECTION_SCOPE_NOT_MONITORED`; name, handle, intro, links, contact and counts as the profile shows them. An added one gets its record from its first crawl. Posts carry their author's link and type and their co-authors (every actor after the first), who are mentions (`via` coauthor) and so checked too. The API still shows people's references only with `pii:read`.
- **Erasure:** an erasure (D-098, "Erasure requests" above) removes the account's rows here (by id, and by every vanity name the list or the request's `profile_url` knew them by) and puts those vanity names in the suppression list (keyed, as author keys are) so links to them are never checked again; mentions of it in kept content carry its replacement ID. Erased accounts are never recorded, checked or added again.
- **Retention:** `retention_days` (180) deletes accounts nobody mentioned or checked for that long, hourly, whether the flow is on or off.

**Signals:**
- `fbs_mentions_found_total{via}`: mentions recorded (tag, link, share, author, coauthor);
- `fbs_mention_checks_total{outcome}`: public, private, unavailable, listed, failed, suppressed, capped (the daily cap), share (the page-load share's window was used up: the task did nothing, sent nothing, and its account went back to the queue; not a check), no_page_load (no exit could load a page within 15 minutes of the check being queued: the account went back to the queue);
- `fbs_mention_checks_in_flight` (leader): check tasks queued and not finished. At the share's window (15 at 30%, 10 at 20%) no more are queued; a check gives its place back after 15 minutes without a page load;
- `fbs_mention_check_failures_total{step,reason}`: why checks fail. `step` is `page` (the account's page load) or `timeline` (its timeline request); `reason` a page-load or response class (`login_wall`, `rate_limited`, `checkpoint`, `soft_error`, `content_unavailable`, ...), `transport` (proxy or network), `drift` (the parsers no longer read the answer), `names_nothing` (a first "names nothing"), `bad_reference` or `database`;
- `fbs_mention_pages_added_total{kind}`;
- `fbs_mention_cap_hits_total{cap}`: days the `checks` or `adds` cap was reached;
- leader gauges: `fbs_mention_accounts{status}` and `fbs_mention_queue{rank}` (page, mentioned, author; every 15 minutes: they count the whole list), `fbs_mention_checks_used`, `fbs_mention_events_pending`, and `fbs_scheduled_kinds{source,kind}`: the enabled scheduled pages by how they came (`seed`, `mention`, ...) and what their own page reads as (`page`, `profile`: a person, `unknown`). `fbs_scheduled_kinds{source="mention",kind="profile"}` is how many people's public profiles the flow added.

**What to check:**
- `failed` dominating `fbs_mention_checks_total`: read `fbs_mention_check_failures_total` by step and reason. Walls and rate limits (`login_wall`, `rate_limited`, `checkpoint`): exits are walled (see "Block storm"; `fbs_proxy_page_loads_deferred_total`); checks back off by themselves; lower `page_load_share` (or set a `max_checks_per_day`) if crawling suffers. `names_nothing` is expected once per restricted or removed account (the second check settles it). `drift`: the parsers need a look. `transport`: the proxies.
- `fbs_mention_queue` growing every day: the share (or a cap) is below the rate of new accounts. That is expected with comment authors on (`rank="author"`); pages and accounts mentioned in posts are checked first. `rank="page"` or `rank="mentioned"` growing means the share is below even those. More exits raise the share's capacity; a tier of their own takes checks off the collection exits.
- `fbs_mention_events_pending` growing: the leader is not draining (scheduler down or Postgres slow).
- Turning it on in the pilot: `make pilot-up PILOT_RPS=0.5 PILOT_MENTIONS=on` (the pilot runbook).
