# Changelog

All notable changes to this project are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Fixed
- **A cold prefix is read once, and to the end** (Popsink/data-plane#7702): the
  first read of a large prefix's segment footers stopped with the request at the
  30 s timeout, and concurrent readers each read the same footers. It now runs
  detached, one pass per prefix, shared by every reader waiting for it. The
  first request on a very large prefix can still answer 504; once the pass has
  finished, the next ones are served from the cache, provided it holds the
  prefix (`KOTATSU_FOOTER_CACHE_MIB`). Footer reads are bounded to 512 at once
  per source.

## [0.16.0] - 2026-12-21

A bounded segment-footer cache (Popsink/data-plane#6603), and an image with no
known CVE (Popsink/data-plane#6906): a static musl binary on distroless, with
upgraded dependencies and vulnerability scanning in CI.

### Changed
- **The segment-footer cache is bounded** (Popsink/data-plane#6603, #148) — it
  was an unbounded map that grew with every segment ever read. It is now an LRU
  bounded in estimated bytes, **64 MiB** by default (a quarter of the chart's
  256 Mi limit), set with `KOTATSU_FOOTER_CACHE_MIB`. Size it to the prefixes
  being browsed: a prefix larger than the cache is read cold on every request.
  `/api/source/status` reports `footer_cache: { entries, bytes,
  capacity_bytes, evictions }`.
- **The image is a static musl binary on `gcr.io/distroless/static-debian13`**
  (Popsink/data-plane#6906, #149) — no libc, shell or package manager, and no
  known CVE (the `debian:bookworm-slim` runtime carried 11 high). It still runs
  as uid `1001`. musl is somewhat slower under concurrent CPU-bound load.
- **Dependencies upgraded** (#149) — `object_store` 0.14, `reqwest` 0.13,
  `pyo3` 0.30 in the Python bindings, and the frontend on **Nuxt 4**.
- **Kodansu** (#162) — docs and comments name the broker Kodansu instead of
  "the fork".

### Added
- **Vulnerability scanning in CI** (#149) — `cargo audit` and OSV-Scanner on
  every lockfile and on the runtime image, on every PR, on `main` and weekly,
  plus Dependabot. Advisories that cannot be fixed here are listed with their
  reason in `osv-scanner.toml` and `.cargo/audit.toml`.
- **A 40 000-segment scale benchmark** (#148) — `cargo test --release
  scale_bench -- --ignored --nocapture`.

## [0.15.1] - 2026-11-19

The first read of a large prefix (Popsink/data-plane#6096): segment footers
are read 64 at a time on a cold pass instead of 8.

### Fixed
- **The first read of a large prefix no longer takes ~27 s**
  (Popsink/data-plane#6096) — a cold prefix reads its segment footers 64 at a
  time instead of 8. It is one bounded 64 KiB GET per segment and a busy
  connector's prefix holds thousands, so the first `topic()` on the largest
  tenant's biggest prefix waited out hundreds of round trips in a row.

## [0.15.0] - 2026-11-19

Prefix listings on large connectors (Popsink/data-plane#6096). A topic read
took up to 28 s whenever the 10 s listing cache had expired, because the whole
prefix was paged through again. Listings are now refreshed incrementally, a
full listing runs in the background every 5 min, and a full listing of a large
prefix is split into ranges listed side by side.

### Fixed
- **A large connector prefix no longer takes ~30 s to read**
  (Popsink/data-plane#6096) — `topic()` took up to 28 s on the largest tenant,
  each time the 10 s listing cache had expired:
  - past the TTL, a prefix's listing is brought up to date **incrementally**,
    one LIST page from the highest known sequence (Kodansu only creates
    segments above it, and never reuses a sequence), instead of the whole
    prefix again;
  - a **full** listing — needed only to drop deleted segments — runs every
    5 min in the background, while requests are served incrementally;
  - a full listing of a prefix larger than one LIST page is cut into 16
    sequence ranges listed side by side, instead of paging through it one
    page after the other.

## [0.14.2] - 2026-11-19

Memory on large topics: a message page no longer inflates a whole segment
region, and cached footers are shared instead of copied per read. A pod was
OOMKilled at 256Mi by one `earliest` page on a large topic.

### Fixed
- **A message page on a large topic no longer runs the pod out of memory**
  (OOMKilled at 256Mi on 19/11) — a segment region is decoded only over the
  requested window: sub-batches below it are skipped without being inflated,
  and decoding stops at the end of the window or once the page is full. It
  used to inflate and decode every record of the region (tens of thousands on
  a busy topic) to return 20, which also made `earliest` pages slow.
- **Segment footers are shared with their cache instead of copied out of it**
  on every read — a large prefix's thousands of footers were deep-copied per
  request, and per concurrent request.

## [0.14.1] - 2026-11-17

A connector prefix whose LIST outlasts the API timeout (Popsink/data-plane#6123).

### Fixed
- **A prefix whose LIST takes longer than the 30 s API timeout no longer
  returns 504 on every request** (Popsink/data-plane#6123) — the segment
  listing runs in a detached task that owns the prefix's cache slot. A request
  that times out no longer cancels it: it completes and fills the listing cache
  for the next request, instead of being restarted from zero each time.

### Changed
- **Description** (Popsink/data-plane#6181) — Kotatsu is described as the
  Kodansu S3/GCS API and browser used by the data-plane, in the README and the
  crate metadata.

## [0.14.0] - 2026-11-12

Detail reads on large connector prefixes (Popsink/data-plane#6096). Topic
detail, watermarks, message pages and group detail re-listed the connector's
whole prefix on every request, which took 8–30 s (and 504s) on the largest
tenant. The listing is now reused for 10 s and shared by concurrent requests;
`high` may lag the broker by up to that long.

### Fixed
- **Topic detail, watermarks and group detail no longer re-list a large
  connector prefix on every request** (Popsink/data-plane#6096) — a prefix's
  segment listing is reused for 10 s and taken once for concurrent requests
  (single-flight), so the topics of one connector, the Stream tab's page
  changes and target-lag polls share one LIST instead of each paying for
  thousands of segments. `high` may lag the broker by up to those 10 s. A
  segment compacted away under a reused listing triggers a fresh listing, on
  the footer read and on the record read alike.

## [0.13.0] - 2026-11-10

Consumer-group detail on large groups (Popsink/data-plane#6095). A group
committing to many partitions of a large connector timed out (504), because
each partition re-listed its topic's whole prefix in sequence. The detail now
reads one listing per topic, topics in parallel, and takes a `?topic=` filter
so the data-plane's target lag reads only the topic it needs.

### Fixed
- **Consumer-group detail no longer times out on large groups** (Popsink/data-plane#6095) —
  the high watermarks behind a group's offsets are folded from one listing of
  each topic's prefix, topics `FANOUT` at a time, instead of one listing per
  committed partition in sequence; a group spanning many partitions of a large
  connector ran past the 30 s API timeout (504).

### Added
- **`?topic=` on `GET /api/clusters/{cluster}/groups/{group}`** (Popsink/data-plane#6095) —
  only that topic's committed offsets and lag are read and returned, for
  callers such as the data-plane's target lag that want one topic out of a
  group committing to many. Without it, the response is unchanged.

## [0.12.1] - 2026-10-26

Kotatsu meets the Pod Security `restricted` level out of the box (#136, PR #137).
The chart already ran it non-root, with every capability dropped and a read-only
root filesystem, but set no seccomp profile, so clusters enforcing or warning on
`restricted` flagged the pod; and the image itself ran as root wherever the
chart's `runAsUser` did not apply. No behaviour change.

### Fixed
- **The chart runs Kotatsu under the `RuntimeDefault` seccomp profile** (#136) —
  `podSecurityContext.seccompProfile.type: RuntimeDefault`, the one field missing
  for the `restricted` level. Override it in `values.yaml` if a cluster needs a
  different profile.
- **The image runs as a non-root user by default** (#136) — the runtime stage had
  no `USER`. It now runs as `kotatsu`, uid/gid `1001` like the chart, set by uid
  so Kubernetes' `runAsNonRoot` can check it. Anything that ran the image directly
  (`docker run`, Compose) no longer runs it as root; Kotatsu writes nothing to
  disk, so it starts unchanged.

## [0.12.0] - 2026-10-13

Consumer groups on a current broker (#133) and a Topics page that paints on a
large cluster (#130). Kodansu moved group membership out of `{group}.json` into
per-group `generation.json` + `assignment/` objects, and committed offsets into
one `offsets.json` per group; 0.11.0 read neither, so on any install pinned to
kodansu `1.0.0-alpha.20` the groups page was empty or frozen at the upgrade, and
the data-plane's per-subscription lag disappeared the moment Kotatsu was turned
on. This release reads whichever layout the cluster declares. Separately, a
topic listing past ~50 topics no longer hangs: it costs one object-store listing
per page instead of about two hundred, and no `/api` request outlives 30 s.

### Added
- **Consumer groups in the decomposed layout** (#133) — the layout is picked
  from `clusters/{c}/schema/groups.json`: `version: 2` reads
  `{group}/generation.json` (members, leader, protocol, generation) and
  `{group}/assignment/{generation_id:010}.json` (the leader's assignment, decoded
  as before), and derives the state exactly as the broker's
  `GenerationDoc::state` does — `Empty`, `Assigning`, `CompletingRebalance`,
  `Stable`. A cluster without the object keeps the legacy `{group}.json`
  layout, unchanged. A group formed since the upgrade, or one that only ever
  committed offsets (manual `assign()`), is listed, described and found among a
  topic's consuming groups; a group with no `generation.json` but something left
  under its name is `Empty`, not 404. A `{group}.json` left from before the
  upgrade counts for the group's existence only — the members it names were
  gone at the cut-over. The decomposed answer is cached for the process (the
  broker never goes back); the legacy one is re-probed after 60 s, so a broker
  upgraded under a running Kotatsu is picked up without a restart. An assignment
  object is immutable and is read once per generation. API responses keep their
  shape, so the data-plane's `KotatsuServiceClient.group` reads lag again.
- **`stats=false` on `/topics` and `/topic-tree`** (#130) — leaves
  `messages` / `storage_bytes` out, so a row costs one metadata GET. The default
  is still `true`; the Topics page and the `⌘K` palette now ask for names first
  and the figures second. A row cached with stats answers both kinds of request,
  one cached without them never passes for one with them.

### Changed
- **Committed offsets come from `offsets.json` first** (#133) — then, per
  partition, from the per-partition object only when `offsets.json` lacks it;
  the partitions a group committed are the union of both, as in the broker's
  `offset_fetch`. Kodansu neither migrated nor deleted the per-partition
  objects, so reading them alone reported a pre-upgrade group's last
  pre-upgrade commit, with a lag that grew without bound. Applies to the group
  detail, the lag listing and a topic's consuming groups, which now reads its
  groups 8 at a time.
- **A topic listing lists each segment prefix once per page** (#130) — rows
  shared a prefix and each listed it `P + 1` times, sequentially: 200 LISTs for
  a 50-row, 3-partition page, now 1, with rows computed 8 at a time. Measured
  locally behind 40 ms of store latency: rows on screen in 0.56 s instead of
  18.9 s, figures in 2.2 s. Topic detail uses the same fold.
- **Every `/api` request answers `504` after 30 s** (#130) — there was no
  timeout anywhere on the router, so a slow cluster showed up as a request that
  never returned. This includes the event browser: a filtered message scan is
  bounded in records, not in time, and one that runs past 30 s is now cut.

### Fixed
- **The Topics page paints before its figures arrive** (#130) — it blocked on
  the slowest row's stats, blank until then; a new page or search term now
  aborts the previous request instead of letting it run unseen, on the Groups
  and Schemas pages too.
- **CI pulls MinIO from `cgr.dev/chainguard/minio`** — `quay.io/minio/*` began
  answering `unauthorized`, failing every job that starts the stack since
  2026-09-29, a week after #130 had moved off `minio/*` on Docker Hub for the
  same reason.

## [0.11.0] - 2026-09-07

The frontend UX epic (#101 — PRs #114–#128) and segment footer v4 (#118). 0.10.0
made the reader agree with the storage contract; this release makes the result
usable by whoever is holding the pager. A topic is findable by name from
anywhere, a partition pages instead of ending after one screenful, a query is a
URL you can paste into a ticket, a payload opens as a tree you can fold and
search, the consumer-groups list shows the one number that page exists for, two
schema versions diff on one screen, the event browser tails the live edge when
asked, and all of it can be driven from a keyboard, read on a phone and looked
at in a bright room. On the storage side, footer v4 keys a sub-stream by topic
id rather than by name — the change that lets a deleted topic's slices be
reclaimed and stops a topic recreated under an old name inheriting its
predecessor's watermarks and bytes.

### Added
- **Segment footer v4: sub-streams resolve by topic id, not by name** (#118) —
  the footer version set widens to `{1, 2, 3, 4}`, a v4 entry carries a 16-byte
  `topic_id` after `topic`, and a topic is matched against the footer by the
  identity its routing pin gives it: by `substream_id` when it has one, by name
  when it does not. The two are separate key spaces and never fall back to one
  another. Upstream this fixes a real defect (Popsink/kodansu#442): a segment is
  immutable and reclaimed only once every sub-stream in it is past retention, so
  a deleted topic's slices cannot be removed, and a topic recreated under the same
  name found its predecessor's — reporting watermarks of `(10, 13)` where Kafka
  answers `(0, 3)` and showing a dead incarnation's events as the live topic's.
  `storage_bytes` is attributed by the same identity, so a retired incarnation's
  bytes are not charged to the live topic either. Nothing writes v4 until a broker
  is configured with `segment_format=4` (the default is 3), so buckets in the
  field are unaffected — but a reader that rejects v4 stops reading the **whole
  bucket** after that flip, not one topic in it, which is why this ships ahead of
  it. v1/v2/v3 segments decode exactly as before: the 16 bytes are not on the wire
  below v4 and are not read. Version 5 is still rejected.

- **A search covers every partition of a topic, in one query** (#117) —
  `partition=all` is the default for
  `GET /api/clusters/{c}/topics/{t}/messages`: the read fans out over the
  topic's partitions concurrently, merges them, and each record carries the
  partition it came from; a partition number still narrows to one, with the
  same behaviour and response shape as before. "Find the event for order 4711"
  on a 12-partition topic used to be twelve manual searches with nothing to say
  which ones had been covered — every comparable viewer searches the whole
  topic by default and treats per-partition as the *narrowing* option. The scan
  budget is shared across the fan-out rather than multiplied by it, so a wide
  topic does not quietly cost 12× a narrow one.
- **Pages that continue a read, and a query that lives in its URL** (#120) — a
  response hands back per-partition resume points, and passing them back as
  `cursor` (`0:412,3:998`) continues the read instead of restarting it; with a
  cursor set, `offset` names only the direction of travel. Every control —
  partition, seek, formats, filters, regex, scan budget — is in the address
  bar, so an investigation can be bookmarked, pasted into a ticket and
  recovered with the back button, as the topic list already could with `?p=`.
  Two defects that were survivable without paging and are not with it are fixed
  here: a filtered read from `earliest` truncated to the *newest* matches and
  dropped the oldest — exactly the ones asked for, so page two could hold
  records older than page one — and `limit` was divided across partitions as
  well as `max_scan`, so asking for 50 records on a 12-partition topic returned
  4.
- **An opt-in live tail: `Follow`** (#128) — off by default, offered only on a
  `From: latest` query, since that is the only seek whose window ends at the
  log's head. It polls forward from a cursor synthesised at the live edge —
  `resume` where a forward read has more, `high` everywhere else, never
  dropping a partition — which works with `partition=all` and needed no backend
  change: the API already documented that with a cursor set, `offset` names
  only the direction. It reports its spend while spending it (`following · 12
  polls · 340 records · next in 3s`) and disarms itself five ways: five minutes
  of wall clock, the tab going to the background (and returning does *not*
  resume), three polls with nothing new, any failed read, and leaving the page.
  Each stop says why, in a polite live region. Nothing polls without a click,
  which the smoke asserts.
- **A payload opens as a foldable, searchable tree, and headers are a table**
  (#121) — a decoded key or value renders as a JSON tree instead of one
  `<pre>`: objects and arrays fold, collapsed past depth 2, a closed node
  states what is behind the fold (`{…} 12 keys`), values are coloured by JSON
  type, and above 256 KB the field stays collapsed behind an **Expand anyway**
  so a 2 MB record does not lock the tab. A `find in payload` box matches by
  key or scalar, opens every node on the way to a match and highlights it — the
  server-side filters find the *record*, this finds the *field* — and every
  node offers **Copy path** (JSONPath) and **Copy subtree**. Headers become one
  row per header, so a value containing a newline is no longer
  indistinguishable from two headers, and a binary value says `hex` instead of
  rendering as mojibake. `auto` now recognises a JSON object or array, so a
  plain JSON topic — the commonest shape there is — arrives with structure to
  open rather than as one `utf8` string; a bare `42` or `"text"` still does
  not count. A **raw JSON** toggle brings back the flat rendering, remembered
  per topic beside the format selectors.
- **Timestamps that name their zone, a record's size, and a column picker**
  (#126) — the API reports each record's serialized size (its key, value and
  header bytes as they sit in the batch — computed where the raw `Bytes` are
  still in hand, since a decoded payload's length says nothing about the wire),
  and the table gains a `size` column plus `size p50 480 B / p99 2.1 KiB` over
  the window loaded, labelled as being about the pages fetched and not the
  topic. A timestamp reads `2026-08-25 16:03:11.221 +02:00` with the age on
  hover, switchable between `local` / `utc` / `epoch` and built from the date's
  own components rather than `toLocaleString`, so the column does not change
  shape between machines. The columns
  (`offset · partition · timestamp · size · key · value`) are ticked
  individually and remembered per topic, in a fixed order so two people
  recognise each other's screenshot; `partition` switches itself on for an
  all-partition search, because across partitions an offset does not identify a
  record. One click turns the loaded window around with no request — a
  rendering flip, not an `order=` parameter, because `Direction` also decides
  where a page resumes and which end of the merge survives truncation, so
  "ascending" over a `latest` read would be a different window rather than the
  same records upside down.
- **Flat topic search, and a `⌘K` quick-jump palette** (#122) — the topic tree
  matched only the level you were standing on, so `orders` was unfindable
  without first guessing its organization and environment; a flat search now
  matches the full dotted name across the cluster, which `list_topics` and
  `Page::matches` already did — only the surface was missing. The palette jumps
  across kinds, reaching any topic, consumer group or schema subject from any
  page in one keystroke, instead of three clicks and two page loads through the
  sidebar.
- **Lag in the consumer-groups list, worst first** (#124) — `?lag=true` adds a
  `lag` object per row: `total` (Σ over every committed partition), `topics`,
  and `max_partition`, because a group can sit at a low total with one
  partition stuck. It orders worst-first over **every match**, not over the
  page, so the most-behind group in the cluster reaches page one; ties break by
  name, and a group that has committed nothing ranks below one that is caught
  up (`—` and `0` are different answers). Lag means reading the high watermark
  behind every committed offset, which is why it is opt-in: without the flag
  the endpoint returns exactly its previous payload at its previous cost. The
  expensive part rides #84's catalog cache, so a burst — or a search still
  being typed — pays for those reads once. `?sort=name` keeps alphabetical
  order and computes lag for the returned page only.
- **A diff between two versions of a schema subject** (#125) — a Compare mode
  on the subject page, defaulting to `latest-1 → latest`, renders a unified
  line diff with a summary line (`v1 → v2 · changed · compatibility BACKWARD`)
  and per-field annotations for the four changes that decide Avro
  compatibility: added, removed, type changed, default changed — with gaining a
  default of `null` reported separately from changing one, since only the first
  makes a field optional. The diff is over canonicalised JSON (keys sorted), so
  two versions that declare the same fields in a different key order diff as
  `identical`; arrays keep their order deliberately, because a record's
  `fields` array is the wire layout and sorting it would hide a real change.
  The `↗ schema` link on a decoded record now carries that record's schema id
  and pre-arms the comparison against the version in force — an Avro decode
  error is very often "the writer used a version this reader does not accept",
  and the link used to drop you at the latest version, the one that is not the
  problem.
- **A UI that takes the keyboard, folds onto a phone, and has a light palette**
  (#127) — the interactive rows take focus and `Enter` (the tree's group rows
  get a real link, the message row's caret a real `<button>` with
  `aria-expanded`), `scope="col"` and horizontal overflow are added once in
  `DataTable` so every list page gets both, the empty and filtered-result lines
  become live regions, and there is one `:focus-visible` ring for the whole app
  on the only token clearing 3.0 against both grounds in both palettes. Under
  700 px the sidebar collapses behind a burger — a disclosure, not a dialog —
  and the document never scrolls sideways, asserted at 600 px. The light set is
  declared twice on purpose: behind `prefers-color-scheme` for a reader who has
  expressed no preference, and behind `data-theme` for one who has, chosen from
  three radios (`system` / `light` / `dark`) rather than a native popup that a
  phone renders as a tiny list over the nav. Every contrast pair is computed,
  not estimated, and nothing about the dark theme's appearance changes.
- **Shared list components, a working Retry, and the frontend's first tests**
  (#114) — the three list screens (topics, groups, schemas) shared one
  component between them (`Spinner`) and each carried its own copy of the same
  search box, 300 ms debounce, offset/limit window and pager — which had
  already diverged. They now sit on a `usePagedList()` composable plus
  `<DataToolbar>`, `<DataTable>`, `<ErrorState>` and `<EmptyState>`, supplying
  only a URL builder and their rows. A failed fetch rendered a bare red line
  whose only remedy was a page reload; it now shows the backend's own message
  with a **Retry** that refetches, on all five pages and the event browser.
  Vitest and `@vue/test-utils` are wired into `ci.yml`'s `check` job with 61
  tests over the paging boundaries, the debounce and reset behaviour, the
  message query builder, key/value rendering for every field kind including the
  decode-error case, and the four components.
- **A k6 read-path load harness** (#100) — `loadtest/`, a scaffold plus load
  profiles for the read endpoints, so the cost of a change to the read path can
  be measured rather than argued about.

### Changed
- **Every topic's routing pin is read, including a topic that is its own prefix**
  (#118) — `routed_prefix_of`'s shortcut for a name with fewer than three dotted
  components is gone. Both routings agreed on the *prefix*, but whether a topic is
  id-keyed is not derivable from its name, and answering "name-keyed" without
  looking would serve an id-keyed topic's reads against a key its records were
  never written under — which renders as an empty topic, not as an error. The
  broker removed the same shortcut for the same reason. The cost is one GET per
  topic per process, memoized permanently alongside the prefix.
- **`GET /api/source` answers from configuration; the S3 probe moved to
  `/api/source/status`** (#115) — six pages each ran their own
  `useFetch('/api/source')`, Nuxt refetches on client-side navigation, and the
  handler ran a live `HEAD` on `clusters/{cluster}/meta.json`. So an
  Overview → Topics → Groups → Schemas walk cost four object-store round-trips
  to render a `connected` dot that only Overview displays — and because the
  fetch was a top-level `await`, every page blocked on store latency, measured
  at 2.8 s with the store stopped. `/api/source` now returns
  `bucket` / `cluster` / `endpoint` / `region` and performs no I/O; the probe is
  a separate `GET /api/source/status` returning `{ configured, connected,
  error? }`, fetched lazily by Overview alone and re-run only from an explicit
  **Re-check** button, which is the contract every other read in Kotatsu
  follows. The card now has three states rather than two: "the store said no"
  and "we could not ask" are different facts (#66). Breaking for API consumers:
  `/api/source` no longer carries `connected` or `status`.
- **The README documents the repo that exists** (#123) — it described Kotatsu
  roughly as it stood at 0.2, twelve releases back: no mention anywhere of the
  Python bindings, the e2e suite or the k6 harness, a project layout listing
  four of seven top-level directories, a setup paragraph still saying the
  `KOTATSU_S3_*` variables were not consumed yet (issue #2 closed ten releases
  ago), a dev env-var table missing `KOTATSU_KORA_URL`, and no feature list or
  API reference at all.

## [0.10.0] - 2026-08-08

The Tansu `v0.7.0-beta.39` storage-contract drift sweep (#92–#97). Kotatsu's last
alignment with the segment contract was 0.9.0 (footer v3); several changes had
landed upstream since, each of which made the reader answer a live question wrongly
and silently. Every fix below was verified against a broker at that version, and
the two the test stack could not see before are now smoke cases.

### Fixed
- **A compacted topic no longer renders empty** (#92) — the segment prefix is
  resolved through the pinned `clusters/{cluster}/topic-routing/{topic}.json`
  (Popsink/tansu#236) instead of being derived from the topic name. A topic whose
  `cleanup.policy` contains `compact` is routed under its **full name**, not its
  connector prefix, so the derivation looked in the wrong place, found no segments,
  and showed the topic as empty — no messages, no watermark, `storage_bytes` 0, and
  no error. That hit any compacted topic with three or more dotted components:
  Connect config topics, Debezium schema-history topics. The pin is immutable, so
  it is read at most once per topic per process; a topic created before pinning
  existed falls back to the broker's own derivation (`prefix_of` plus the compacted
  verdict). Kotatsu never writes the pin.
- **The low watermark is rederived from the segments** (#94) — `watermark.json` no
  longer carries `low` (Popsink/tansu#180), so the field was always absent, the
  code fell through to a listing of a layout that no longer exists, and the log
  start silently became 0. A partition whose start had moved — retention,
  compaction, `DeleteRecords` — therefore reported the full `high` as its message
  count (#71, and the count half of #64). `low` is now the base of the oldest live
  segment slice, and an empty log starts where it ends (`low == high`,
  Popsink/tansu#299) rather than at 0. A historic `low` in an old object still
  parses and is ignored.
- **Deleted records are no longer shown** (#95) — `watermark.json`'s `truncate`
  (Popsink/tansu#176) is honoured. `DeleteRecords` is logical, not physical:
  segments are never rewritten, so the records below the floor are still in the
  shared segment object and only that field says they are gone. The floor raises
  `low`, and it is enforced on the read path too — a timestamp seek bypassed `low`
  entirely and would have served them.
- **A certified-dead offset gap is no longer counted as messages** (#95) —
  `watermark.json`'s `served: {end, at_high}` (Popsink/tansu#290) says what the
  last segment expiry left servable. Offsets in `[end, high)` were destroyed and
  nothing can ever appear there, so they are excluded from the count and named in
  the UI instead of appearing as messages that never load. The pair is honoured
  only while `at_high == high`; a floor moved since by a writer that did not
  re-certify invalidates it.
- **On-disk size is reported for segment-backed topics** (#93) — it is attributed
  from the footers' per-sub-stream byte spans. It came from listing `.batch`
  objects under `partitions/`, which returns nothing on a current cluster, so every
  topic reported 0. A topic is charged its own share of a shared segment, never a
  co-tenant's.

### Removed
- **The legacy `records/` read path and every hybrid branch** (#93) — the broker
  writes only prefix-coalesced segments (Popsink/tansu#199 / #226 / #252) and
  Popsink/tansu#179 removed the hybrid layout entirely; it no longer writes, reads
  or even probes `records/{offset}.batch`. Keeping the seam was not merely dead
  code: where abandoned `records/` objects survive in a bucket, Kotatsu presented
  them as the live start of the log — records no Kafka consumer can read — and
  `first_base_offset` cost a wasted LIST per partition on every watermark read.
  Breaking for library consumers: `Keys::{records_prefix, batch, batch_floor,
  base_offset_from_batch, partition_from_records_path, partitions_prefix}`,
  `StorageSource::list_base_offsets` and the `frame_*` model helpers are gone.

### Changed
- **The test stack runs the Popsink fork, pinned** (#97) — `docker-compose.yml`
  started `ghcr.io/tansu-io/tansu:latest`, the upstream image, whose bucket layout
  is not the one production reads: no prefix-coalesced-only segments, no footer v3,
  no routing pin, no truncation floor. Every issue in this sweep describes a real
  production mismatch and **not one was detectable by that stack** — the smoke
  passed because it exercised a layout Kotatsu still implemented and the broker no
  longer writes. It now runs `ghcr.io/popsink/tansu` at a pinned version, with a
  scheduled `tansu-pin` workflow that fails when the image and decoder pins
  disagree and reports when both lag the fork's latest tag. The seed and smoke
  gained the two shapes that were invisible: a compacted topic, and a topic with a
  truncation floor.
- **Decode with the Popsink `tansu-sans-io`, not crates.io 0.6** (#96) — the
  record-batch decoder is now a git dependency on `Popsink/tansu` pinned to
  `v0.7.0-beta.39`, the version the deployed broker writes with. It was resolving
  upstream `tansu-io` 0.6.0 from crates.io — a different codebase from the writer,
  missing every decode-side fix made in the fork since: the record format decided
  at the magic byte rather than by CRC accident (Popsink/tansu#323), no record
  `Vec` sized from the wire's `record_count` (Popsink/tansu#306 — the reachable
  one, since Kotatsu decodes whatever objects are in the bucket), and the
  per-struct tag buffer counted (Popsink/tansu#324). Pinned to a tag rather than
  floating on `main`: a decoder that changes under us is worse than one that lags
  visibly, and the version to track is the broker's — the same one the test stack
  runs, so `TANSU_VERSION` in `docker-compose.yml` and this tag move together.
- **Footer v3 is what production writes** (#96) — this supersedes the 0.9.0 note
  below, which said "nothing in Tansu emits v3 yet". Since Popsink/tansu#188
  (`0.7.0-beta.25`) v3 is emitted unconditionally on every write path, including
  both compactions; v1 and v2 are read-only history. The decoding itself was
  already right — the producer-coordinate stride is 22 bytes at v1/v2 and 23 at
  v3, checked against `encode_footer` at `v0.7.0-beta.39` — only the comments
  implied the v3 branch was untested speculation rather than the only branch that
  runs on current data.

## [0.9.0] - 2026-07-27

### Added
- **Accept segment footer v3** — the segment decoder now accepts format version 3
  in addition to v1/v2, reading the producer-coordinate table with a
  version-dependent stride: **23 bytes at v3, 22 below it**, because v3 adds a
  one-byte `flags` field per coordinate. Nothing in Tansu emits v3 yet; this ships
  first so that when the broker's writer flips (Popsink/tansu#174), this reader
  does not mis-parse every segment it opens. Without the stride change a v3
  segment's coordinate table would be read one byte short per entry, desynchronising
  the cursor and corrupting the footer index that follows it.

## [0.8.0] - 2026-07-24

### Added
- **Browse topics by prefix** — the flat, alphabetical topic list is replaced by
  a drill-down that follows the Tansu coalescing prefix, **org → env → connector
  → topic**, with search scoped to each level. New endpoint
  `GET /api/clusters/{cluster}/topic-tree?prefix=&search=&limit=&offset=`: below
  the connector level it groups the cached name index by the next dotted
  component (a pure in-memory grouping, no per-node storage reads, so it stays
  cheap at ~15k topics); at the connector level it lists the topics under the
  prefix with per-page summaries, like the existing list. A topic with fewer than
  three components surfaces as a directly-linkable leaf. The chosen path lives in
  the URL (`?p=`) for back-button and deep-link support, with a breadcrumb and an
  on-disk size column at the leaf.

### Changed
- Added a `.dockerignore` so `backend/target` (~9 GB) no longer enters the Docker
  build context.

## [0.7.0] - 2026-07-23

### Added
- **Cached topic/group catalog** — listing and searching topics and consumer
  groups are now served from a short-TTL in-process cache instead of re-scanning
  the object store on every request. The name index is cached (so search filters
  an in-memory list per keystroke rather than re-listing the prefix), and the
  per-row summaries (topic partition/message/size counts; group state/members)
  are filled lazily as pages are served and reused within the TTL. Warmed on a
  miss with no background poller; per-cluster and per-process, like the existing
  high-watermark and segment-footer caches. Detail views remain exact and
  uncached (#84).

## [0.6.0] - 2026-07-23

### Added
- **Tansu prefix-coalesced virtual-topic segments** — Kotatsu now reads Tansu's
  virtual-topic segments (Tansu `#56`, shipped in tansu `0.7.0-beta.13`)
  alongside the legacy per-topic layout in the same bucket. Many topics'
  records are multiplexed into shared, immutable per-prefix segment objects
  (`prefixes/{prefix}/segments/{seq:020}.seg`) with a self-describing footer
  index, read via ranged GET. The footer decoder accepts format versions `1`
  and `2` (the v2 per-flush nonce and per-batch producer coordinates are
  parsed-and-skipped) and rejects unknown versions; an object with no `TSEG`
  trailer is treated as a legacy v0 batch concatenation. Watermark, earliest,
  time-seek and message reads derive from the footer; overlapping segments left
  by a compaction or writer failover resolve by highest `writer_epoch`; hybrid
  topics stitch legacy `records/` `[0, C)` and segments `[C, ∞)` across the
  seam; and a segment deleted by compaction mid-read is retried. `watermark.json`
  is now optional, matching the leaseless writer that never persists it on the
  produce path (#82).

## [0.5.0] - 2026-07-17

### Added
- **Tansu coalesced record-batch objects** — with Tansu's server-side produce
  coalescing (Tansu `#50`), a `records/{base}.batch` object can hold several
  Kafka record batches concatenated (a `deflated::Frame`), still named by the
  first batch's base offset. Each object is now decoded as a sequence of
  batches: absolute offsets run from the object-name base, advancing by
  `lastOffsetDelta + 1` per sub-batch; control sub-batches are skipped
  individually; the high watermark sums the tail object's span over all its
  sub-batches; and time-seek compares against each object's newest timestamp
  across all sub-batches. A single-batch object is a one-element frame and
  decodes exactly as before (#80).

## [0.4.0] - 2026-07-06

### Added
- **Per-topic storage size** — the topic API now exposes `storage_bytes`, the
  physical on-disk size in S3 (compressed bytes of the record segments):
  top-level and per-partition on `GET /api/clusters/{cluster}/topics/{topic}`,
  and a per-topic total on the topics list. Computed from S3 object metadata in
  a single recursive listing of the topic's `partitions/` prefix (no content
  scan). Fills the data-plane datamodel Usage tab's "Storage size" tile (#76).

### Fixed
- **Storage errors no longer leak the S3 object layout** — storage-layer
  not-found responses returned the raw object key (e.g.
  `clusters/tansu/topics/x/partitions/0000000000/watermark.json`), exposing the
  bucket path layout and partition encoding. A missing topic and an
  out-of-range partition now return distinct, sanitized messages; the raw key
  stays in the server logs only, mirroring the schema-registry error hygiene
  (#63).
- **Invisible failure states on the topic page** — a failed consumer-groups
  load rendered as "none", indistinguishable from a topic with zero groups, and
  now shows "couldn't load consumer groups" (#66); a rejected "Copy JSON" was
  silently swallowed, leaving the button on its default label, and now shows a
  transient "Copy failed" (#65).

## [0.3.3] - 2026-06-25

### Fixed
- **Watermarks on Tansu beta.6 storage** — `watermark.json` is only a lazily
  persisted hint (null/stale), so it must not be treated as authoritative. Low
  is now derived from the earliest surviving batch instead of defaulting to 0
  (#71); high is always derived from the record objects, with the stored value
  used only as a floor, so it no longer caps below the real tail (#72).
- **Topic-listing performance** — the high watermark is found via a bounded
  `list_with_offset` tail scan from that floor plus a per-process monotonic
  in-memory cache, instead of listing every batch in the partition (#73).

## [0.3.2] - 2026-06-24

### Fixed
- **Tansu beta.6 metadata layout** — topics are now read from per-topic
  `topic-metadata/{name}.json` objects (the authority since Tansu beta.6),
  falling back to the legacy monolithic `meta.json` for unmigrated clusters.
  The cluster summary tolerates a `meta.json` with no topics (or none at all).
- **Lazy watermarks** — Tansu beta.6 persists `watermark.json` `high` only on a
  cold read, so a produced-but-unconsumed partition reported zero messages and
  an empty event browser. The high is now derived from the last record batch
  (`base + lastOffsetDelta + 1`) when the stored value is unusable.

## [0.3.1] - 2026-06-18

### Added
- **GCS storage backend** — Google Cloud Storage is now a supported storage
  provider alongside S3. Set `KOTATSU_STORAGE_PROVIDER=gcs` (default: `s3`) to
  read from a GCS bucket. Credentials are resolved from `GOOGLE_SERVICE_ACCOUNT`
  (JSON key content), `GOOGLE_SERVICE_ACCOUNT_PATH`, or
  `GOOGLE_APPLICATION_CREDENTIALS`; on GKE, Workload Identity is picked up
  automatically with no credentials needed.

### Changed
- **Helm chart** — the `s3:` values section is renamed to `storage:` and gains
  a `provider` field (`"s3"` or `"gcs"`, default `"s3"`). Existing S3
  deployments must rename the key in their `values.yaml` / `--set` flags.
- CI multi-arch images are now built with native runners instead of QEMU,
  removing the emulation overhead from release builds.

## [0.3.0] - 2026-06-15

### Added
- **Python bindings** (`bindings/python`): the reader's full read API is now
  consumable as an async Python extension (PyO3 + `pyo3-async-runtimes`,
  abi3 wheel via maturin). An async `Source` exposes clusters, topics,
  consumer groups (with lag), schemas and messages (formats + filters +
  bounded scan), returning plain Python objects and raising `KotatsuError`.
  Enables reading Tansu's S3 storage directly from Python services (e.g.
  data-plane) without a Kafka broker.
- CI builds and import-tests the wheel on CPython 3.12.

### Changed
- The message decode/filter/bounded-scan core moved into a reusable `query`
  module shared by the HTTP API and the Python bindings, so both behave
  identically. No HTTP API behavior change.

## [0.2.1] - 2026-06-12

### Fixed
- Schema-registry HTTP client now has bounded timeouts (connect 2s / request
  5s): an unreachable Kora fails fast instead of hanging ~25–30s on message
  search.
- A navigation loader (`NuxtLoadingIndicator`) is shown when moving between
  pages (the `await useFetch` route suspense previously gave no feedback).
- User-facing errors no longer leak the registry's internal REST route or
  in-cluster URL — `subject '<name>' not found` / `schema registry is
  unreachable` (details kept to server logs).

## [0.2.0] - 2026-06-03

### Added
- **Search & pagination** on the topics, consumer-groups and schemas lists
  (`?search=&limit=&offset=`), with loading spinners across the UI.
- **Serializer choice** in the event browser — `auto` / `avro` / `json` / `raw`
  per key and value, remembered per topic.
- **Message filters** — filter by key/value substring (or regex) and header,
  with a bounded forward scan (`max_scan`) honoring the on-demand model.
- **Export & copy** — download the current messages as JSON / NDJSON and copy a
  single message.
- **Cross-navigation links** — topic ↔ schema subjects, group offsets → topics,
  decoded message → its schema, and a lazy "consumer groups consuming this
  topic" section.
- **Topic configuration** on the topic detail (replication factor + config
  overrides).
- **Schema browser**: view any version and the subject's compatibility level.
- **Consumer group detail**: total lag and per-member partition assignments
  (best-effort decode of the Kafka assignment blob).

## [0.1.1] - 2026-06-02

### Fixed
- Event browser: Confluent-framed Avro values containing `decimal`, `bytes` or
  `fixed` fields (e.g. CDC/Debezium events) are now decoded to JSON instead of
  being shown as raw hex. Decode and schema-registry errors are surfaced in the
  field result and in the UI.

### Added
- Helm chart (`chart/kotatsu`) for Kubernetes deployment.

## [0.1.0] - 2026-06-02

First release. A read-only, on-demand browser over [Tansu](https://github.com/tansu-io/tansu)'s
native S3 storage — **no Kafka broker, no Kafka client, no background polling**.
Built with Rust (Axum) + Nuxt 3.

### Added

- **S3 storage access layer** — reads Tansu's native S3 layout directly via
  `object_store`; on-demand only, no background tasks. `GET /api/source`
  reports connectivity.
- **Storage reader** — decodes `.batch` objects (raw Kafka record batches) with
  `tansu-sans-io`; predecessor-based offset seek, `latest`/`earliest`/specific
  offset and batch-header time seek; control batches skipped.
- **Source overview** — `GET /api/clusters`, `GET /api/clusters/{cluster}`;
  cluster metadata (topics / producers / transactions) from `meta.json`.
- **Topics** — list and per-topic detail with per-partition low/high watermarks
  and approximate message counts.
- **Event browser** — fetch and display messages from a topic partition;
  key/value as UTF-8 or hex, headers, expandable rows.
- **Consumer groups** — list with derived state, committed offsets and lag
  (`high − committed`), read from `groups/consumers/`.
- **Avro deserialization** — decodes Confluent-framed Avro keys/values against
  the [Kora](https://github.com/Popsink/kora) schema registry, with a no-TTL
  schema cache; plus a schema browser (`GET /api/schemas`, `/api/schemas/{subject}`).
- **S3 authentication** — static keys or the ambient AWS credential chain
  (environment, EKS IRSA web identity, EKS Pod Identity / ECS, EC2/ECS instance
  role); temporary credentials refresh automatically.
- **Popsink branding** — logo, Geist font and brand palette across the UI.
- **Packaging & CI** — multi-stage Docker image (single image, backend serves
  the bundled frontend); `ci` workflow (fmt, clippy, unit + integration tests);
  `release` workflow publishing multi-arch images to `ghcr.io/popsink/kotatsu`.

[0.5.0]: https://github.com/Popsink/kotatsu/releases/tag/v0.5.0
[0.4.0]: https://github.com/Popsink/kotatsu/releases/tag/v0.4.0
[0.3.1]: https://github.com/Popsink/kotatsu/releases/tag/v0.3.1
[0.2.1]: https://github.com/Popsink/kotatsu/releases/tag/v0.2.1
[0.2.0]: https://github.com/Popsink/kotatsu/releases/tag/v0.2.0
[0.1.1]: https://github.com/Popsink/kotatsu/releases/tag/v0.1.1
[0.1.0]: https://github.com/Popsink/kotatsu/releases/tag/v0.1.0
