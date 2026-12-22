# fbs status

**Updated:** 21 December 2026, Iraq time. The master session reads this first.

## Now

- **REQ-007 fix 2 (keep everything):** done, [#54](https://github.com/Abdullah95k/securebrand-microservices/pull/54).
- **REQ-007 fix 4 (production wiring):** done, [#55](https://github.com/Abdullah95k/securebrand-microservices/pull/55):
  - the chart reads `platform-credentials` (as files) and `proxies`;
  - no topic creation;
  - raw files under `fbs/keep/` and `fbs/30d/`, media under `fbs/`;
  - `values-production.yaml`;
  - `make chart-smoke` runs it against fakefb.
- **Production pages** (canary pages, the 150-page list, the seed hook) and the shared-server copy runbook: done, [#56](https://github.com/Abdullah95k/securebrand-microservices/pull/56).
- **REQ-017** (no daily caps; checks held to 20% of page loads): done, [#57](https://github.com/Abdullah95k/securebrand-microservices/pull/57). The checker runs in production from the start (the owner, 7 November).
- **REQ-007 fixes 3, 5 and 6** (per-IP cost in the pilot report; identity-pool and freshness alerts; gitleaks, govulncheck, Trivy and Dependabot in CI): done, [#58](https://github.com/Abdullah95k/securebrand-microservices/pull/58). govulncheck's first run found two vulnerabilities, fixed there (brotli 1.2.7, Go 1.27.3).
- **REQ-007 fixes 7, 8 and 9** (every website and social link; raw failures plus a 1% sample with parser versions; exits named `<tier>#<n>`): done, [#61](https://github.com/Abdullah95k/securebrand-microservices/pull/61).
- **REQ-007 fixes 10 and 13** (NetworkPolicy egress, on in production; a per-IP request cap in Valkey): done, [#68](https://github.com/Abdullah95k/securebrand-microservices/pull/68). Every REQ-007 code fix is merged; fix 1 (the copy) and the 48-hour run wait for the cluster and the owner.
- **fbs starts without `PROXIES_FBS`** (the master's start order, 7 November): [#69](https://github.com/Abdullah95k/securebrand-microservices/pull/69).
  - Only the crawlers and registry-sync mount the Secret `proxies`. The other pods and the hooks start without it, so the master can see fbs up before the pilot stops.
  - The crawlers and registry-sync wait for the Secret, and start on their own once it exists.
  - `make chart-smoke` replays that order.
- **REQ-001** (the 48-hour run, every deletion, who uses the API, the shared server): answered in [`docs/master/fbs-req001-answers.md`](master/fbs-req001-answers.md). The pilot report follows the 48-hour run.
  - **Media files:** deleted after analysis acknowledges them or after 72 hours, as now (the owner, 7 November).
- **REQ-023 and REQ-024** (production's PostgreSQL: PgBouncer in transaction mode, 50 connections): merged ([#75](https://github.com/Abdullah95k/securebrand-microservices/pull/75)).
  - **Transaction pooling:** leases instead of session advisory locks (two schedulers can run again); pgx `cache_describe` on every pool; 4 connections per process; a full database waited out at start-up (deploy hooks up to 45 minutes).
  - **Fewer idle queries:** readiness checked at most once a minute, idle loops back off, crawlers reread the registry every 60 s.
  - **Tested:** CI runs the integration tests through PgBouncer in transaction mode with `max_prepared_statements = 0`.
- **REQ-018** (contract v1.2.0), phase 1 brought forward to now (the owner, 11 Nov): plan in [`docs/master/fbs-contract-adoption.md`](master/fbs-contract-adoption.md).
  - **Live publishing:** merged ([#83](https://github.com/Abdullah95k/securebrand-microservices/pull/83)). The persister publishes accounts, account snapshots, posts, comments and counts on the five `content.*` topics, only when they change, behind `contract.enabled`.
  - **Identities:** rate limits alone retire an identity after six in a row, not two; it cools down in between (approved 11 Nov). Merged ([#85](https://github.com/Abdullah95k/securebrand-microservices/pull/85)).
  - **Page pictures (D-061, the owner, 13 Nov):** monitored pages' profile pictures and covers go to analysis, when first seen and when they change. Merged ([#86](https://github.com/Abdullah95k/securebrand-microservices/pull/86)).
  - **Video captions (D-056, the owner, 11 Nov):** the caption files videos up to 7 days old link to are read once and sent with the post. Merged ([#86](https://github.com/Abdullah95k/securebrand-microservices/pull/86)).
  - **Backfill:** merged ([#84](https://github.com/Abdullah95k/securebrand-microservices/pull/84)). `fbctl contract backfill` and its Job (`contractBackfill.runs`): production, then the pilot's copy. Runs only once analysis skips items it has already analysed.
  - Phase 2 targets 20 Nov.
- **Discovery (D-054; the master's note of 13 Nov 12:00Z):** the mention checker checks pages first, then accounts mentioned in posts and comments, then comment authors (`fbs_mention_queue{rank}`), with 30% of page loads in production (was 20%). Why checks fail: `fbs_mention_check_failures_total{step,reason}`; people's profiles on the schedule: `fbs_scheduled_kinds`. Merged ([#87](https://github.com/Abdullah95k/securebrand-microservices/pull/87)), live since 14:11Z. First read: 19 pages, about 31,700 mentioned accounts and about 558,000 comment authors wait. A former leader scheduler now clears its leader-only gauges, and the backfill Job no longer blocks Argo syncs after a new image: merged ([#89](https://github.com/Abdullah95k/securebrand-microservices/pull/89)).
- **Facebook stall, 13 Nov 14:11 to about 16:30Z** (no post list read; reply threads slow until about 21:00Z; checks stopped): `page_load_share` back to 0.2 (walls on page loads rose from 16% to about 40%); a check gives its account back after 15 minutes without a page load (it held its place for hours); `fbs_retries_total` gains a `reason`; `fbs_mention_checks_in_flight`; alert `FbsNoNewPosts`. Merged ([#90](https://github.com/Abdullah95k/securebrand-microservices/pull/90)).
- **Discovery (D-065, the owner, 13 Nov: "activate Facebook discovery"):** links from the Instagram, TikTok and YouTube collectors through `POST /v1/discovery/candidates`, with keys made inside the cluster and imported by hash (`fbctl apikey import`, the chart's `apiKeys`); the keyword-search feasibility test as a one-off Job (`searchProbe`). Merged ([#91](https://github.com/Abdullah95k/securebrand-microservices/pull/91)).
- **D-068 (the owner, 14 Nov):** a new page's history runs on the backfill lane (p2), so fresh content is never delayed by it; its first scheduled run reads the last 7 days (`scheduler.first_run_window`). Merged ([#92](https://github.com/Abdullah95k/securebrand-microservices/pull/92)), live since 01:30Z.
- **D-076 (the owner, 14 Nov): discovered pages are treated like listed ones.** The history backfill of a page added by mentions or discovery uses the same limits as an API-registered page's; a listed page's running backfill no longer holds back its scheduled runs, whose first one reads only fresh posts. Merged ([#93](https://github.com/Abdullah95k/securebrand-microservices/pull/93)). Keyword search stays off (not built) until a feasibility test is decided.
- **Real identities (the owner, 20 Dec, replacing D-060 and CD-103's writer-hidden rule):** fbs already published authors and commenters in full (D-003: no codes on any topic). Now posts also carry their author's link and type and their co-authors (who are checked as mentions), and every profile the mention checker reads and doesn't schedule goes out as an account record (`content.account.v1` with scope `NOT_MONITORED`, or `PROFILE_ONLY` when private). Private accounts keep what brought them in. Erasure also covers co-authors and the profiles a check read. Merged ([#98](https://github.com/Abdullah95k/securebrand-microservices/pull/98)).
- **Cross-platform candidates (discovery.candidate.v1, the owner, 20 Dec: all discovery on):** behind `contract.candidates` (with `contract.enabled`).
  - **Out:** the persister sends every Instagram, TikTok and YouTube account a page's links, or a post's or comment's links, name (`SOURCE_PROFILE_LINK`, `SOURCE_LINK_IN_CONTENT`), each account once per item.
  - **In:** the scheduler reads the candidates other collectors aim at Facebook (group `fbs-candidates`) into the mentions flow, as `POST /v1/discovery/candidates` does.
  - **Outcomes:** fbs's decision on every account it checks goes out as the candidate's outcome (added, already listed, second list, unavailable), for the accounts other collectors proposed and the ones fbs found itself (tags, mentions, co-authors, shares, commenters), with the name and picture fbs read.
  - Needs the platform to create `discovery.candidate.v1`. Merged ([#99](https://github.com/Abdullah95k/securebrand-microservices/pull/99)).
- **Iraq relevance and the account score (the owner, 20 Dec):** every page, post and comment read is checked for Iraqi numbers, addresses, `.iq` sites, place names, Sorani and Iraqi dialect; the score goes into `Candidate.relevance` and the account record. Each page gets a score (reach, relevance, activity) and a tier (hot, warm, long_tail, dormant); the planner takes the best first, a late page before any on time, and the budget stretches dormant and long_tail first. Low relevance is kept, crawled last. Merged ([#100](https://github.com/Abdullah95k/securebrand-microservices/pull/100)).
- **Keyword variants and commenters on tracked topics (the owner, 20 Dec):** a plain variants list (`configs/discovery/variants.yaml`: Arabizi and other languages' spellings, loaded with the seed); one-word hashtag forms of multi-word keywords matched by searches and the Iraq filter; who comments on an Iraqi post is checked first. Network candidates (tags, mentions, co-authors, shares, commenters) already come from the mentions flow, with accounts several tracked pages name ranked higher. No related-pages surface: the logged-out pages fbs reads don't show one, and fbs makes no new kind of request for it. Facebook search stays off until the search probe shows logged-out search returns results. Merged ([#101](https://github.com/Abdullah95k/securebrand-microservices/pull/101)).
- **Every kind of discovery on in production (the owner, 20 Dec; no caps, D-008):** `values-production.yaml` turns on keyword discovery (`discovery.enabled`, `crawler-search`, and a new hook `hooks.seedKeywords` that loads the Iraq keywords and their variants after each deploy), keeps the mention checker on, and sets `contract.candidates`, so cross-platform candidates flow as soon as the platform turns `contract.enabled` on with `discovery.candidate.v1`. Searches end without a request until the search probe shows logged-out search returns results. The search probe stays a manual Job. Collection stays paused until the new server is live. Merged ([#102](https://github.com/Abdullah95k/securebrand-microservices/pull/102)).
- **Keyword sources (the platform, 20 Dec):** the scheduler syncs the shared keyword list (the Secret `keyword-list`) into the keyword table every 5 minutes, and takes in analysis's variants (`analysis.keyword_variants.v1`) and, once the platform confirms the topic, its discovered keywords (`analysis.discovered_keywords.v1`). Keywords that leave a source are turned off, never deleted; one a person turns off stays off. Variants of the Iraq list's places feed the Iraq filter. Contracts v1.7.0. Merged ([#103](https://github.com/Abdullah95k/securebrand-microservices/pull/103)).
- **Commenters' profile pictures (D-097, the owner, 20 Dec):** each commenter's and reply author's picture goes to analysis once, and again only when it changes, as media kind `profile_pic` owned by their account (`owner_type` `account`; `account_id` `fb:account:<id>` on `fb.media.ready.v1`, as for page pictures). It comes from the link already in the comment data, so no extra Facebook request; the media downloader fetches it from the CDN like all media. Never for an erased author. Switch `privacy.download_author_avatars` (on); metric `fbs_author_pictures_total{outcome}`. In a PR.
- **Raw files cleaned of erased accounts (D-098 item e, the owner, 21 Dec):** crawlers clean each raw response before keeping it, and after an erasure's second pass the scheduler leader rewrites in place the raw files written before it that name the erased account (at most 5 MB/s, one sweep a day at most, only in `apply`; `privacy.raw_erasure`, on in production). The account's object keeps its type, its replacement ID and its posts; its id elsewhere and links to it become the replacement ID; text stays as written; a page load naming it is dropped. Found by keyed hash; logs and metrics carry counts only. The raw bucket (Garage) keeps no old versions; the nightly copy to B2 is the platform's (the master, 21 Dec). Runbook: "Erasure requests" in [`operations.md`](runbooks/operations.md).
- **No account read as a post (the platform, 22 Dec):** 2 of 122,432 posts in November's data had their own account's number as their ID, which an erasure would have kept. The timeline parser took the first number it found where a story's post id belongs; it now refuses the page's, an author's and the story id's account number, files the post under its real id (story id, then feedback id) and leaves the story out when there is none (counted, no ids). An erasure deletes a stored row of this kind with its counts, moves the comments on it off the old number and sends them again, and sends a tombstone for `fb:post:<the account's number>` with the account's. The persister and the contract backfill skip such rows too. When a post stored that way is read again and found under its real id, what fbs holds moves to that id and the old one is withdrawn (tombstone). Which way November's rows went wrong is not known yet: the platform checks once the data is on the new server. Runbook: "Accounts read as posts" in [`operations.md`](runbooks/operations.md).
- **Shares of an erased account's posts (the platform, 22 Dec):** the link of a share holds the shared post owner's handle or number. An erasure now clears `shared_post_url` on every share of the account's posts and sends those shares again; the share, its text and `shared_post_id` stay. The crawlers and the persister do the same when a share is read again, and now replace erased pages, not only people, as tags, co-authors and owners of shared posts: before, the next read of such a post brought a page's ID and name back. Only in `apply`, like the rest of D-098.
- **Clients' pages checked every 45 minutes (D-088, the platform, 22 Dec):** fbs reads `registry.account_request.v1`. `ACTION_UPDATE` with `TIER_HOT` puts a page already on the schedule on a 45-minute check that neither its posting rate nor the budget moves; any other tier returns it. Posts under 48 hours old give their new comments at every check, older ones at most every 3 hours. At most 300 pages (`scheduler.hot_pages.max`), with an alert at 90%. Which pages is never logged, and the API has no field for it (its next-check times and jobs do let a key's holder work it out). Switch `scheduler.hot_pages.enabled`, off until the platform turns it on. Runbook: [Hot pages](runbooks/operations.md#hot-pages).
- **The account on every ready event (the platform's faces scope rule, 21 Dec):** `account_id` on `fb.media.ready.v1` is set for all media, not only pictures: a profile picture's or cover's own account, and for the media of a post or comment the post's page account. An erased account's kept media (D-098) carries its replacement ID, never its stand-in number (page_id is then 0). The janitor's re-announcements carry the same owner and account as the first. fbs doesn't publish `content.media.ready.v1` yet (phase 2 of the contract adoption). Merged ([#107](https://github.com/Abdullah95k/securebrand-microservices/pull/107)).

## Production pin

| Field | Value |
|---|---|
| Commit | `233472bed8ae2751f8e17dbdd1f5539f9ca0d969` ([#108](https://github.com/Abdullah95k/securebrand-microservices/pull/108): raw files cleaned of erased accounts), pinned in the platform's PR #282 on 21 Dec. It runs once the new server is up. |
| Image | `fbs`: `deploy/docker/Dockerfile`, context `.`, target `""` (the last stage, no browser) |
| Chart | `deploy/helm/fbs` |
| Values | `values-production.yaml` |
| Parameters | `image.repository: "{registry}/fbs"`, `image.tag: "{commit}"` |

## Production pages

`values-production.yaml` holds the three canary pages (the pilot's) and the owner's 150-page list, which the hook `hooks.seedPages` registers after every deploy.

## Owner's decisions (7 November)

- **E:** production uses the pilot's IPs for now; more are added and replaced later. **The pilot stops before production starts**, so the same IPs never carry both.
- **F:** the same 150-page list; discovery adds more later.
- **G:** the mention checker runs in production with no cap (REQ-017: 0 means no limit, and checks take at most about 20% of page loads). It runs from the start (the owner, 7 November), so the 48-hour run measures collection and checks together; checks take at most 20% of the exits' page loads.
- **H:** fixes 5–13 now, while the cluster isn't ready.
- **I:** the master orchestrates: fbs stays aligned with it.

## Before the new server goes live

Nothing in fbs's code blocks go-live: phase 1 of the contract flows to ClickHouse as it is. Left, as of 21 Dec:

- **Media for analysis (the platform, 21 Dec): settled.** Analysis reads fbs through its Facebook adapter (input `fb`, production's default): `fb.post.v1`, `fb.comment.v1`, `fb.media.ready.v1` and `fb.erasure.v1`. Faces scope for Facebook comes from `page_id`, `post_id` and `comment_id`. `content.media.ready.v1` is the other platforms' input only.
- **Contract phase 2, not built; not a go-live item** (the platform, 21 Dec; it adds to what ClickHouse gets): `content.media.v1` and the `content.media.ready/processed/deleted.v1` hand-off; `collection.coverage.v1`, and `PARTIAL` for a comment read stopped by the per-post cap (it says `COMPLETE` today); `provenance.raw_ref`. Done from phase 2: `discovery.candidate.v1` ([#99](https://github.com/Abdullah95k/securebrand-microservices/pull/99)), the 1% raw sample ([#61](https://github.com/Abdullah95k/securebrand-microservices/pull/61)) and rounded counts.
- **The platform's switches** (in `values-production.yaml`):
  - `contract.enabled` is off: nothing goes out on the `content.*` topics, and candidates, erasures and keyword variants wait for it;
  - `privacy.erasure_mode` is `record`: `apply` carries erasures out and starts the raw-file sweep; the platform switches it with the owner's approval;
  - `contract.discovered_keywords` waits for the platform to confirm the topic;
  - `scheduler.hot_pages.enabled` is off: clients' pages keep the 3-hour schedule until the platform turns it on, before the first client signs in;
  - the search probe is a manual Job: until it shows logged-out search returns results, every keyword search ends without a request.
- **The start order** below, recorded on 7 November. The master's Valkey and Kafka checks are done for the new server (21 Dec).

## Waiting on

- **The start order** (agreed with the master, 7 November):
  1. The master deploys fbs at its pin and confirms the cluster is up. fbs runs without `PROXIES_FBS`: only the crawlers and registry-sync wait for it.
  2. The owner runs the copy (`docs/runbooks/shared-server-copy.md`). Its last step stops the pilot. **Done 7 November.**
  3. The owner adds `PROXIES_FBS`, and the master re-runs the setup that turns it into the Secret `proxies`. The crawlers and registry-sync then start.
  4. The page seed: the post-sync hook registers the 150 pages once registry-sync has found the real query ids (it waits up to 25 minutes). If the first sync's hook didn't succeed (it timed out, or the sync ended while the crawlers waited), one more sync of fbs runs it.
  5. The 48-hour run: the master sends `fbctl report load --since 48h` at 24 and 48 hours.
- **`PROXIES_FBS` (the owner):** added to the platform repository's GitHub secrets only after the pilot has stopped. YAML in fbs's format (`phase0/proxies.example.yaml`): `fb.proxy.tiers` with one tier `isp`, `kind: static_list`, the pilot's country and its endpoints in the same order (exits are named `isp#1`, `isp#2`… by position).
- **Valkey (the master): done, 21 Dec.** Database 1 is fbs's and no other service uses it (tks and analysis use 0, igs 2). One shared Valkey: TLS on port 6379 with the platform's CA, one password from `platform-credentials`, no per-user ACLs; `SELECT 1` works with it. fbs reads all of it from `platform-credentials` (`VALKEY_HOST`, `_PORT`, `_PASSWORD`, `_TLS`, `_CA_CERT`), with `redis.db: 1` in `values-production.yaml`.
- **Kafka permissions (the master): done, 21 Dec.** `fbs-kafka` can describe every `fb.*`, `fbs.*`, `content.*`, `discovery.*` and `registry.*` topic and the analysis topics it reads, and read and describe every consumer group, so it can list offsets and the `fbs-*` groups' lag on the new cluster.
- **The backups copy** (REQ-007 fix 1): **done.** Done 7 November: `s3://securebrand-prod-backups/fbs/shared-server/2026-11-07/`, 2,044 objects, 1.4 GiB. `fbs.dump` 1,396,880,351 bytes, SHA-256 checked by reading it back; `counts.txt` at 17:22:12Z (400 pages, 35,242 posts, 2,567,285 comments, 13,055 jobs); `raw/` 2,040 files (2,040 on the server); `phase0-out.tar.gz` 73.9 MiB. The pilot was stopped with `make pilot-down`; its volumes are kept and nothing was deleted. The temporary key was deleted.

## Tracking

`docs/master/fbs-fixes.md`: one row per fix, with its PR, status and evidence.
