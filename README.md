# securebrand-microservices

## fbs: Facebook public page scraper

`fbs` scrapes public Facebook pages and collects:

- every post in a configurable window;
- every comment and reply (nested to `max_depth`), with edits counted and deletions detected on full re-reads ([runbook](docs/runbooks/operations.md#comment-edits-and-deletions));
- all media, with as much metadata as Facebook exposes.

It runs self-hosted, on Kubernetes or Docker Compose, and is built for hundreds of thousands of pages per day:

- Go workers call Facebook's web GraphQL over plain HTTP, using a browser-consistent TLS fingerprint.
- Kafka carries the work queues and the event contract.
- Postgres holds the queryable data.
- Valkey coordinates rate limits, leases and job accounting.
- Media is downloaded only temporarily, then deleted after the analysis service acknowledges it.

**Scope:** logged-out access only. There are no accounts, fake or otherwise. "All comments" means everything Facebook serves to logged-out clients with the unfiltered ordering. Coverage is measured and reported on every post and job (`completeness`, `comments_state`).

### Status

| Verified in this repository | Not verified yet |
|---|---|
| Full pipeline (API → crawler → Kafka → persister → Postgres, finaliser, media download/ack/delete, TTL sweep, incremental re-scrape, erasure that survives re-scrapes, retries on blocked identities) end to end against **fakefb**, a synthetic Facebook, with real Postgres 18, Redpanda and Valkey (`make e2e`), and as a Docker Compose stack | Behaviour against **real Facebook**. `configs/queries.seed.yaml` contains **placeholder doc_ids**, and response shapes are modelled on publicly observed structures. Run [Phase 0](docs/runbooks/phase0-spike.md) (`make phase0`) with your proxies first. |
| Parsers against golden fixtures, including handcrafted variant shapes | Real fixtures (capture them with `fbs-spike capture`) |
| Helm chart: lint, renders validated against the Kubernetes and CRD schemas (`make chart-check`), and every hook and Deployment run in Docker exactly as rendered, through real backfills against fakefb (`make chart-smoke`) | A real cluster deployment (Services, probes, KEDA, PodDisruptionBudgets) |

### Architecture

```
clients ─▶ fbs-api ─▶ jobs (Postgres) + root PageTask ─▶ fbs.task.page.{p0,p1,p2}
fbs-scheduler (leader): scheduled re-scrapes, job finaliser, reaper, partitions, retention, GDPR erasure
fbs-crawler --stages page ─PostTask─▶ post ─ThreadTask─▶ thread      (one topic per stage and lane)
   │  identities: proxy exit + fingerprint + cookies + tokens; per-identity, per-page and global rate limits
   └─▶ fb.page.v1 / fb.post.v1 / fb.post_metrics.v1 / fb.comment.v1 / fb.media.v1 ─▶ fbs-persister ─▶ Postgres
                                                                                   └─▶ analysis service
   └─▶ fbs.task.media ─▶ fbs-media-downloader ─▶ S3 ─▶ fb.media.ready.v1 ─▶ analysis service
                         fb.media.processed.v1 ─▶ fbs-media-janitor ─▶ delete ─▶ fb.media.deleted.v1
```

| Binary | Role |
|---|---|
| `fbs-api` | REST API (`/v1`, [OpenAPI](api/openapi/fbs.v1.yaml)), API keys with scopes, job dispatch |
| `fbs-scheduler` | Leader-elected (a lease row in PostgreSQL, renewed every 5 s). Runs the planner, the job finaliser (completeness, `fb.job.v1`), the reaper, partitions, retention and erasure. |
| `fbs-crawler --stages page,post,thread,retry,search,check` | Fetch, parse and emit; `search` runs discovery's keyword searches, `check` the mention checks. Run one Deployment per stage. |
| `fbs-persister` | Writes `fb.*` topics into partitioned Postgres (COPY + no-op upserts) |
| `fbs-media-downloader` / `fbs-media-janitor` | Temporary media lifecycle ([contract](docs/contracts/media-handoff.md)) |
| `fbs-registry-sync` | Follows Facebook's doc_id rotations. It scans canary pages' bundles, checks new ids with real requests and promotes working ones ([runbook](docs/runbooks/operations.md#registry-stale-doc_id-rotated)). |
| `fbctl` | Migrations, topics, Schema Registry, API keys, query registry, DLQ replay, raw-response replay against the current parsers, fixture scrub, dev media acks |
| `fbs-spike` | Phase 0 harness against real Facebook: `phase0` runs everything; also `preflight`, `docids`, `har`, `capture`, `check-fixtures`, `run`, `report` (no infrastructure needed) |
| `fakefb`, `devs3` | Synthetic Facebook and in-memory S3, for development and tests |

Design decisions: [ADR 0001](docs/adr/0001-logged-out-graphql-scraping.md) (scraping approach), [0002](docs/adr/0002-kafka-postgres-valkey.md) (Kafka, Postgres, Valkey), [0003](docs/adr/0003-temporary-media.md) (temporary media), [0004](docs/adr/0004-mentions.md) (mentioned accounts).

Technical reference: [docs/fbs-reference](docs/fbs-reference/README.md) documents every component in depth, with a plan for an Instagram scraper on the same design.

### Quick start (Docker Compose, against fakefb)

```bash
make docker            # or: make docker-prebuilt (builds binaries on the host)
```

```bash
make compose-up
```

```bash
docker compose -f deploy/compose/docker-compose.yml run --rm --entrypoint /usr/local/bin/fbctl api \
  apikey create --name dev --scopes admin
```

```bash
export KEY=fbs_...    # api_key from the previous command
```

On-demand job (lane p0), then poll it:

```bash
curl -s -X POST localhost:8080/v1/jobs -H "Authorization: Bearer $KEY" \
  -d '{"page":"https://www.facebook.com/brand0","max_age_days":365,"video_policy":"sd"}'
```

```bash
curl -s localhost:8080/v1/jobs/<job_id> -H "Authorization: Bearer $KEY"
```

Register a page for scheduled re-scrapes, which also starts its backfill (lane p2):

```bash
curl -s -X POST localhost:8080/v1/pages -H "Authorization: Bearer $KEY" \
  -d '{"page":"brand1","schedule":{"interval_hours":6},"max_age_days":90}'
```

Read data. Author names are only returned with the `pii:read` scope:

```bash
curl -s "localhost:8080/v1/pages/brand0/posts?limit=10" -H "Authorization: Bearer $KEY"
```

```bash
curl -s "localhost:8080/v1/posts/<post_id>/comments?depth=0" -H "Authorization: Bearer $KEY"
```

Simulate the analysis service acknowledging media:

```bash
docker compose -f deploy/compose/docker-compose.yml run --rm --entrypoint /usr/local/bin/fbctl api media ack --consumer analysis
```

A completed job looks like this. `completeness` compares what Facebook reported with what was stored:

```json
{"status":"completed","counters":{"posts":30,"comments":1001,"replies":5439,"requests":915,"media_queued":673},
 "completeness":{"posts":30,"posts_complete":30,"median_ratio":1,"comments_reported":6194,"comments_collected":6194}}
```

### What is collected

- **Page:** name, vanity, categories, kind (page, person or unknown), intro, followers, likes, verified, profile and cover images, public contact fields. Follower history goes into `page_snapshots`.
- **Post:**
  - text with entity ranges, hashtags, links (unwrapped from `l.facebook.com`) and the shared-post reference;
  - type (status, photo, album, video, reel, link, share, event, live), pinned flag and paid-partnership flag;
  - reactions per type (with a `reactions_complete` flag when only the top types are exposed), comment, share and view counts;
  - media ids and an engagement time series (`post_metrics`, written only when values change).
- **Comment / reply:** author (id, name, URL, avatar, verified; pseudonymous `author_key`), text and ranges, attachments (photo, GIF, sticker, video), created time, edited flag, OP flag, reactions and reply count, plus the parent/root/depth tree.
- **Media:** every variant (original, sd, hd, thumbnail, link preview), with dimensions, duration, alt text and the signed URL's expiry. Which variants are downloaded depends on `video_policy`.

### Configuration

Configuration is layered: `configs/default.yaml` (embedded), then the files in `--config` / `FBS_CONFIG` (comma separated, later files win), then environment variables `FBS_<SECTION>__<KEY>` (lists comma separated). Examples:

```bash
FBS_POSTGRES__DSN=postgres://... FBS_KAFKA__BROKERS=k1:9092,k2:9092 FBS_FB__GLOBAL_RPS=200
```

Settings that matter most:

| Setting | Default | Notes |
|---|---|---|
| `fb.proxy.tiers` / `fb.proxy.routing` | direct only | Static ISP lists and rotating residential gateways (sticky sessions). Keep credentials in a secret file. |
| `fb.identity_rps`, `fb.page_rps`, `fb.global_rps` | 0.33 / 3 / 50 | Pacing per identity, per page fleet-wide and globally (Redis GCRA). Adding pods never raises load. |
| `fb.aimd` | on, 5–500 rps | Moves the global ceiling with the fleet's block rate: ×0.7 above 6% blocks, +2% per 10s below 2% |
| `fb.browser` | off | Headless-Chromium fallback for pages whose HTML carries no tokens (≤ 2% of loads, 2 browsers per pod), and doc_id discovery from a rendered page's own requests. Needs the `--target browser` image. |
| `fb.proxy.breaker`, `fb.query_breaker` | 15% / 50% | Circuit breakers per exit bucket (static IP's /24, or host:port for a hostname endpoint; gateway+country) and per (query, doc_id) |
| `fb.proxy.page_loads` | 2m / 15m-2h, shared | Page loads per static exit: at most one per interval, and a doubling pause after a walled one, shared by every crawler pod and registry-sync through Valkey. Page-load walls don't open the exit's breaker. |
| `limits.max_age_days` | 365 | Backfill window per job/page, capped by `limits.max_age_cap_days` |
| `scheduler.tiers` | every tier 3h | Re-scrape interval by posting rate (pages registered without `interval_hours`): every page every 3 hours; the tier picks comment refreshes and what a budget slows first |
| `scheduler.post_refresh` | 72h / 72h / 7d by post age (hot pages 24h / 72h / 7d) | Comment refresh of posts older than the timeline overlap, riding on the page's scheduled job; recrawls at 7 and 30 days |
| `scheduler.budget` | unlimited | Daily request/byte budget: pauses backfill, then stretches slow tiers; never holds on-demand work |
| `registry_sync.canary_pages`, `registry_sync.interval` | none / 30m | Public pages fbs-registry-sync checks doc_ids on; set at least three in production. `promote: false` makes it a dry run. |
| `discovery` | off; 1h / 6h / 200 a day (0 = no limit) | Keyword discovery: every `interval` each enabled keyword (`/v1/discovery/keywords`; `fbctl discovery keywords seed` loads the Iraq list in English, Arabic, Sorani and Kurmanji) is searched for posts of the last `window`; posters not yet scheduled are added (`source: discovery`), up to `max_new_per_day`. Needs the crawler's `search` stage. The Facebook search client is not built yet: searches end `unavailable`. |
| `mentions` | off; 300 checks / 50 adds a day (Iraq time; 0 = no limit); at most 20% of the page loads; recheck after ~6 months | Accounts our posts and comments mention (tags, facebook.com links, shared posts, comment authors) and candidates other tools send (`POST /v1/discovery/candidates`, scope `discovery:write`): those not scheduled are checked logged out (one page load each, through the page-load gate) and the public ones added (`source: mention`). Needs the crawler's `check` stage. See the [runbook](docs/runbooks/operations.md#mentions). |
| `api.max_running_p0_jobs` | 0 (off) | Fleet-wide cap on running on-demand jobs (429 + Retry-After) |
| `limits.video_policy` | `sd` (`thumbnail` for backfills) | `none`, `thumbnail`, `sd` or `hd` |
| `crawler.slots`, `crawler.lanes`, `crawler.lane_min` | 240 / p2 ≤ 96 / 12 | In-flight tasks per pod and stage, shared by the lanes in priority order (on-demand > scheduled > backfill); backfill capped at 40%, each lane keeps a minimum |
| `media.ttl`, `media.required_consumers` | 72h / `[analysis]` | Temporary media lifecycle |
| `privacy.pii_mode` | `full` | `pseudonymized` drops author identity and keeps `author_key` |
| `privacy.author_hmac_key` | dev key | Must be set in prod in `pseudonymized` mode (validated); `full` mode needs none |
| `fb.exit_rps` | 0 (= `identity_rps`) | Requests a second each static exit (one IP) sends, fleet-wide through Valkey, however many identities and pods share it: an IP sends no more than one identity would. Page loads have their own gate (`fb.proxy.page_loads`). |
| `pages.seed`, `pages.seed_backfill` | none / on | Pages registered from configuration by `fbctl pages seed` (Helm `hooks.seedPages`, after each install and upgrade). A page already scheduled is left as it is; each new one is backfilled, as an API registration is. |
| `platform.credentials_dir` | empty (off) | The SecureBrand platform's `platform-credentials` Secret, mounted one file per key: the Postgres, Kafka, Valkey and S3 connections come from it and win over the config; a missing connection key stops the service. Helm: `platformCredentials`. |
| `kafka.topic_prefix` | empty | Namespaces topics **and** consumer groups |
| `kafka.auto_create_topics` | on | A produce to a missing topic creates it. Off where a platform creates every topic. |
| `s3.media_prefix`, `s3.raw_prefix` | `media/`, empty | Where media and raw responses go in their buckets. With `raw_prefix: fbs`, failures go to `fbs/keep/failures/` and the rest to `fbs/30d/all/`. The media orphan scan stays inside `media_prefix`. |
| `s3.bucket_lifecycle` | on | fbs installs the media bucket's TTL rule (and the raw rule when `raw_payload_days` > 0). Off on shared buckets, where a lifecycle configuration would replace every other service's rules. |
| `kafka.schema_registry.url` | empty | Registry for the fb.v1 schemas (`fbctl schemas apply`, Helm `hooks.schemas`); see the [record schemas contract](docs/contracts/kafka-schemas.md) |
| `kafka.tls`, `kafka.sasl`, `redis.tls` | off | TLS (CA, client certificate, server name) to the brokers and Valkey; SASL `plain`, `scram-sha-256` or `scram-sha-512`. Put the password in `FBS_KAFKA__SASL__PASSWORD`. |

### Phase 0, before scraping real Facebook at volume

One command measures logged-out Facebook through your proxies. It produces a go/no-go verdict per proxy tier, with a cost projection, and a bundle to send back so the doc_ids and parsers can be fixed.

```bash
make phase0-dryrun     # rehearse against a local fakefb first (about a minute)
```

```bash
cp phase0/proxies.example.yaml phase0/proxies.yaml && chmod 600 phase0/proxies.yaml
```

```bash
cp phase0/pages.example.csv phase0/pages.csv
```

```bash
make phase0 PHASE0_TIERS=isp,residential
```

It runs these steps in order: preflight (proxy exits, a test page load), doc_id discovery, fixture capture with a parser check, a smoke run with a time and cost estimate, the measurement run (resumable), the report and the bundle.

See [docs/runbooks/phase0-spike.md](docs/runbooks/phase0-spike.md), including how to read the report.

### Running in Kubernetes

The Helm chart is at `deploy/helm/fbs`.

**Contents:**
- one Deployment per component;
- KEDA ScaledObjects on consumer-group lag;
- PodDisruptionBudgets;
- pre-install/upgrade Jobs for `fbctl migrate up` and `fbctl kafka apply`;
- an optional PodMonitor and NetworkPolicy;
- optional alerting and recording rules as a PrometheusRule (`alerts.enabled`), and a Grafana dashboard ConfigMap for the Grafana sidecar (`dashboards.enabled`). The sources are `deploy/helm/fbs/files/alerts.yaml` and `deploy/helm/fbs/files/dashboards/`; they also load into a plain Prometheus or Grafana.

**Secrets:**
- environment variables come from `secretEnv.existingSecret` (DSNs, S3 keys, HMAC key);
- proxy tiers come from `secretFiles.existingSecret`, a `proxies.yaml` layered over the ConfigMap. Only the pods that reach Facebook through the proxies mount it (`secretFiles.components`: the crawlers and registry-sync), so the others and the hooks start without it.

**Images and releases:** pushing a tag `vX.Y.Z` publishes `ghcr.io/abdullah95k/fbs:X.Y.Z`, `X.Y.Z-browser` and the chart (`oci://ghcr.io/abdullah95k/charts/fbs`); the chart's image tag defaults to its app version.

Before the first production install, work through [docs/runbooks/go-live.md](docs/runbooks/go-live.md). Operational guidance is in [docs/runbooks/operations.md](docs/runbooks/operations.md). Load tests and measured pipeline throughput are in [docs/runbooks/load-testing.md](docs/runbooks/load-testing.md). Proxy cost, how to measure it and the settings that move it are in [docs/runbooks/cost-tuning.md](docs/runbooks/cost-tuning.md).

**Rough sizing** for about 300k pages/day incremental plus 2k new pages/day backfilled to 365 days. These are estimates until Phase 0 measures real numbers.

| Item | Estimate |
|---|---|
| Requests | ≈16M/day (≈190 req/s average, ~500 peak) |
| Crawler pods | 10–24 |
| Proxy bandwidth | ≈570 GB/day |
| Media (direct egress) | ≈1.7 TB/day |
| Postgres row writes | ~100M/day |

### Privacy and legal

Commenter data is personal data.

**What the system provides:**
- an HMAC `author_key` per author;
- a `pseudonymized` mode;
- author identity only for keys with the `pii:read` scope;
- retention by partition drop;
- erasure by author or page (`POST /v1/erasure-requests`), which redacts or deletes data, deletes media, publishes `fb.erasure.v1` and adds the subject to a suppression set so re-scrapes never reintroduce it (and removes them from the checked-accounts list of the mentions flow, which never checks them again);
- no payloads in logs, and scrubbed fixtures.

**Get legal sign-off before production:** Facebook ToS review, a legitimate-interest assessment and a DPIA.

### Development

| Command | What it does |
|---|---|
| `make test` | Unit tests, including the full client layer against fakefb and parser goldens |
| `make infra-up && make test-integration` | Persister, e2e, spike, registry-sync and Schema Registry tests against real Postgres, Redpanda and Valkey |
| `make e2e` | The whole pipeline in-process |
| `make loadtest` | Opt-in load tests: many concurrent backfills through the whole pipeline, and the persister alone ([results](docs/runbooks/load-testing.md)) |
| `make soak` | Opt-in soak test: scheduled crawls of a changing world (new comments, edits, deletions) with component restarts, ending with an exact comparison ([how](docs/runbooks/load-testing.md#soak-and-chaos-tests)) |
| `make golden` | Regenerate parser `expected.json` after an intended change |
| `make fixtures` | Regenerate the synthetic fakefb fixtures |
| `make generate` | Regenerate protobuf Go code (`buf generate`) |
| `go run ./cmd/fakefb --pages 5 --posts 30 --rate-limit-every 10 --login-wall-after 200` | Synthetic Facebook with injected faults (`--docids rotated` to exercise doc_id discovery) |
| `make phase0-dryrun` | The Phase 0 kit end to end against fakefb |

### Repository layout

```
api/openapi            REST contract          api/proto        protobuf contracts (public fb.v1, internal task.v1)
cmd/*                  binaries               configs          defaults, registry seed, fingerprints, topics
internal/fb            transport, proxies, identities, GraphQL, classifier, registry, parsers
internal/crawl         task envelope, stages, worker, checkpoints, job accounting, emitter, raw sink
internal/{api,dispatch,persist,scheduler,media,gdpr,spike,fakefb,store,platform}
migrations             goose SQL              testdata/fb      parser fixtures (+ expected.json)
deploy/{docker,compose,helm/fbs}             docs/{adr,contracts,runbooks}
phase0                 Phase 0 kit: proxy and page templates, dry run
```
