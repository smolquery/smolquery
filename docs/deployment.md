# Deployment

This document covers these topics:

- How a release is published.
- What the release artifacts contain.
- How to tune the hot tier when sealing falls behind.
- How to upgrade a deployment that holds data.

For the full environment-variable reference, see
[configuration.md](configuration.md).

## How a release is published

Every merge to `main` publishes an image. A **version bump** also creates a
versioned release. A version bump is a `main` commit that raises the
`version:` line in `mix.exs` to a stable `X.Y.Z` value.

The pipeline runs in this order:

1. A pull request runs the continuous integration (CI) workflow and the
   Cluster workflow. The Cluster suite runs against real kind hosts. Both
   workflows gate the merge. Branch protection keeps the pull request
   current with `main`. Thus CI already saw the merged tree.
2. The Release workflow runs on the merge push to `main`. It publishes a
   multi-architecture `ghcr.io/smolquery/smolquery` image tagged with the
   commit (`sha-<commit>`).
   It then dispatches a [bench-matrix](benchmarks.md#continuous-benchmarks)
   run for that commit.
3. When the commit bumps the version, the run aliases that image as
   `vX.Y.Z`. The run also creates the GitHub release.

A release run that fails after the merge does not need a new version bump.
Dispatch the Release workflow with the bump commit as `sha` — the **full**
40-character SHA; `actions/checkout` reads a short one as a branch name and
the run fails at checkout. The run reuses the image it already published.
The run then finishes the tag and the release.

The push-triggered run detects a bump by diffing `mix.exs` at the pushed
head against its parent, so the bump commit must *be* the head of the push.
A stack merged with `gh stack merge --rebase` lands its commits in order:
put the version bump in the stack's **top** PR, or the run sees no
version-line change and the release must be dispatched by hand at the
bump commit — which then tags that commit, not the head (0.19.0 was
released this way, one commit below `main`'s head).

Pin deployments to the image digest, not to a tag. The digest is the
durable reference.

## Release artifacts

Each release attaches two files:

- `release-image.txt` — the immutable digest reference for the image.
- `release-manifest.yaml` — the `deploy/base` manifest with every smolquery
  image pinned to that digest.

The manifest is **not** a standalone production deployment. Provide these
items before you deploy it:

- the `smolquery-env` Secret,
- the Postgres catalog and discovery database,
- the sealed-store dependencies.

## Where queries run

Query jobs run on the nodes that hold the `query` role. In `deploy/base`,
that is the **API pod**: `smolquery-api` runs `api,ingest,query,web`, so
every query job's private DuckDB engine starts in the same pod as the HTTP
endpoint that received the request. Buffer and storage pods run no query
engines.

The link between the API edge and the query service is node-local.
`Smolquery.QueryService.Client` starts the job on the node it is called on.
A node with `api` but without `query` refuses queries with
`query_service_unavailable`.

### Adding query capacity

A distributed query (PL-49, on by default) shards its scan across every
node in the cluster that holds the `query` role. To add scan capacity
without adding HTTP replicas, deploy pods with `SMOLQUERY_ROLES=query`:

- They join the query service's `:pg` group on boot and take shard work
  from the API pods' jobs, with no configuration change elsewhere.
- They need the same secrets the API pod has for reading data: the
  catalog URL, the object-store credentials, and `SMOLQUERY_BUFFER_REPLICAS`
  (a query node's planner fails a read when an expected buffer node does
  not answer, T-94).
- They expose no HTTP listener. The API pods keep the `query` role, so they
  still coordinate every job and serve shards of their own.

`deploy/base` ships no such StatefulSet yet. A `query`-only pod is a scan
worker, not a coordinator: nothing routes a request from an API pod to it
as the job's owner. Taking the `query` role off the API pods would need
that forwarding step first.

Size the worker engines with `SMOLQUERY_DISTRIBUTED_WORKER_MEMORY_LIMIT`
and `SMOLQUERY_DISTRIBUTED_WORKER_THREADS`. A scattered query's declared
budget on one node is the worker count `×` the worker limit, on top of the
job engine's own limit, `SMOLQUERY_JOB_MEMORY_LIMIT` (`1GB`).

### Bursting to Lambda

Burst (PL-77) lets a distributed query fan its sealed scan out to runners
leased for the seconds it takes: copies of this release booted on demand
by `Smolquery.Burst.LambdaBackend`, one AWS Lambda invocation each. The
runners read sealed files from the object store with the function's own
role; hot-tier data stays on the cluster's nodes, which read it as they
always have, so a burst answer is as fresh as any other. Each release
publishes the runner image beside the node image:

- `ghcr.io/smolquery/smolquery-lambda:sha-<commit>` and, on a version
  bump, `ghcr.io/smolquery/smolquery-lambda:vX.Y.Z`: the arm64 release
  image plus the custom-runtime bootstrap (`Dockerfile.lambda`).

Lambda pulls only from ECR in its own account, so copy the tag across
once per release and point the function at it:

```sh
crane copy ghcr.io/smolquery/smolquery-lambda:vX.Y.Z \
  <account>.dkr.ecr.<region>.amazonaws.com/smolquery-burst-runner:vX.Y.Z
aws lambda update-function-code --function-name smolquery-burst-runner \
  --image-uri <account>.dkr.ecr.<region>.amazonaws.com/smolquery-burst-runner:vX.Y.Z
```

**The function.** Container image, `arm64`, 10 GB of memory (which buys
about 6 vCPUs), ephemeral storage sized for DuckDB spill at the engine's
memory limit, a 15-minute timeout. Attach it to the cluster's VPC in the
nodes' subnets, with a security group the node security group admits on
`4369` (epmd) and `9100` (the pinned distribution port). Its role needs
`s3:GetObject` and `s3:ListBucket` on the sealed bucket and `s3:PutObject`
under the spill prefix (`SMOLQUERY_BURST_SPILL_PREFIX`, `burst-partials`).
Set the event-invoke config to `MaximumRetryAttempts: 0` and
`MaximumEventAgeInSeconds` to about the boot timeout (120): Lambda retries
a failed asynchronous invocation twice by default, and keeps a queued one
for six hours, and a runner booted from either would reconnect to a parent
that gave up on it. Reserved concurrency is
the deployment-wide ceiling on runners; `SMOLQUERY_BURST_MAX` caps one
node and `SMOLQUERY_BURST_MAX_PER_JOB` one query. A runner sizes its DuckDB
engine from the function, not from the coordinator's worker limits: three
quarters of the function's memory (the rest for the BEAM, DuckDB's
untracked read buffers and the partial) and the VM's schedulers, or
`SMOLQUERY_BURST_RUNNER_MEMORY_LIMIT` and `SMOLQUERY_BURST_RUNNER_THREADS`
set as the function's environment variables (T-695). Beyond those two the
function needs no
environment of its own: a runner learns everything from the assignment
the parent sends in the invoke payload.

**The API pods.** `deploy/base/api.yaml` already pins the distribution
listener to `9100` (`SMOLQUERY_DIST_PORT`, applied by `rel/env.sh.eex` to
the running node only, so `bin/smolquery rpc` in the same pod still gets
an ephemeral port), declares the container port, and sets `POD_IP`; the
node security group must admit `4369` and `9100` from the function's. A pod's node name is a
headless-service DNS name the function cannot resolve, so the parent sends
the runner an Erlang `inetrc` mapping that name to the pod's IP; the
runner dials the IP on epmd and the pinned port. Give the pods'
ServiceAccount `lambda:InvokeFunction` on the function (EKS Pod Identity
or IRSA) and `s3:DeleteObject` under the spill prefix, and set:

```yaml
- name: SMOLQUERY_BURST_BACKEND
  value: lambda
- name: SMOLQUERY_BURST_LAMBDA_FUNCTION
  value: smolquery-burst-runner
- name: SMOLQUERY_BURST_LAMBDA_REGION
  value: eu-central-1
- name: SMOLQUERY_BURST_MAX
  value: "64"
```

**The bucket.** Add a lifecycle rule expiring objects under the spill
prefix after one day. The coordinator deletes a job's spilled partials
after the merge, and after a failed gather; the rule is the backstop for
a coordinator that died between the two.

**Clocks.** `SMOLQUERY_BURST_WAIT_MS` (10 s) bounds a lease, which pays a
runner's cold start when the pool grows; `SMOLQUERY_BURST_IDLE_SHUTDOWN_MS`
(15 s) is how long a warm runner waits for the next shard, and the cost
lever; `SMOLQUERY_BURST_MAX_LIFETIME_MS` (14 minutes) is when a runner
stops itself, under Lambda's cap. The spike (T-673) measured a cold lease
at 1.3 to 2.9 s and a warm one at a few milliseconds, and 100 runners
scanning 64 GB in 1.75 s warm.

**What is not yet there.** Distribution between a pod and its runners is
plain TCP inside the VPC; `inet_tls_dist` with a runner certificate is
T-684. The policy's defaults come from the bench on 9 GB and 92 GB tables
(T-683, the cost model on PL-77): `SMOLQUERY_BURST_MIN_SCAN_BYTES` 8 GiB,
`SMOLQUERY_BURST_TARGET_BYTES` 256 MiB, `SMOLQUERY_BURST_MAX_PER_JOB` 64.
On 92 GB, 10 runners lost to the cluster on every shape and 25 won on every
scan shape; 50 to 100 was flat; high-cardinality groups are bound by the
coordinator's merge (T-685) whatever the count.

## Tuning the hot tier

**TL;DR.** A query reads every hot file of a table it cannot prune, over HTTP, one or two requests each. Keep each table's unsealed micro-segments few, and give queries a `WHERE` they can prune with.

### What a hot file costs a query

- Each group commit writes one Parquet micro-segment per table partition. At the default cadence that is up to one a second (`SMOLQUERY_FLUSH_INTERVAL_MS`), sooner when `SMOLQUERY_FLUSH_MAX_BYTES` fills first.
- A table seals its unsealed tail at 64 micro-segments, 64 MiB, or 60 s after the oldest one (`SMOLQUERY_SEAL_MAX_FILES`, `SMOLQUERY_SEAL_MAX_BYTES`, `SMOLQUERY_SEAL_MAX_AGE_MS`). A table whose sealing keeps up holds a few dozen.
- A query reads hot files from the hot server (`SMOLQUERY_HOT_SERVER_PORT`) over HTTP, on a single node too: one manifest read, then about one `HEAD` and one `GET` per file. 400 hot files are about 800 requests per query, times the queries running at once.
- The planner prunes hot files by their column stats against the `WHERE` clause. `ORDER BY col LIMIT n` reads only the newest files that can reach the top n (T-400). A filter on the time column is the cheapest way to keep a query off old hot files.

### How to tell sealing is behind

Hundreds of unsealed micro-segments on one table means sealing is behind ingest.

- `smolquery_buffer_unsealed_entries` against `smolquery_buffer_unsealed_entries_limit`: the micro-segments a buffer node holds across every table, and the depth at which it refuses commits.
- `smolquery_seal_attempts_total{result}` and `smolquery_seal_segments_total{result}`: failing seals, or seals that take far fewer segments than arrive.
- `smolquery_seal_stuck_attempts_total`: a nonzero rate means a claim may never seal.
- `smolquery_hot_server_requests_total` growing faster than the queries do.

### Levers

**Seal faster.**

- `SMOLQUERY_MAX_LIVE_CLAIMS` (`1`): above 1, one table seals several claims at once instead of one after the other.
- `SMOLQUERY_MAX_CONCURRENT_SEALS` (`2`): seals in flight per storage node. The slots share the merge engine's memory limit.
- A lower `SMOLQUERY_CLAIM_VALVE_FACTOR` (`16`): smaller claims, each faster to seal. It helps wide tables most.
- More storage nodes.

**Write fewer files.**

- Send larger batches.
- Raise `SMOLQUERY_FLUSH_INTERVAL_MS`. Acks wait longer.
- Raise `SMOLQUERY_FLUSH_MAX_BYTES`. Each table holds more bytes before it commits.
- Keep a table's partition count (`SMOLQUERY_WRITE_PARTITIONS`, or the table's own) at what its ingest needs. Each partition commits on its own, so each writes its own micro-segments.

**Read fewer.**

- Filter on the time column, so the planner skips the hot files the filter rules out.

**Bound the damage.**

- `SMOLQUERY_BACKLOG_MAX_ENTRIES` refuses commits with a `429` once a node holds too many unsealed micro-segments, before it holds more than it can adopt after a restart.

There is no supported "seal this table now" action yet. T-743 adds one.

### On macOS

macOS has about 16,000 ephemeral ports and holds a closed connection in `TIME_WAIT` for 30 s, so one destination takes about 550 new connections a second. A single node with hundreds of hot files and several concurrent queries can run out, and hot reads then fail with `Could not connect to server`. That is the likely cause of [#557](https://github.com/smolquery/smolquery/issues/557), though it is not proven. Linux has a wider port range. On a dev box, seal more often (the levers above) rather than raise OS limits.

## When a peer dies without closing its sockets

A pod that is killed hard closes none of its sockets. Its replacement has the
same name and a new IP. Linux keeps a socket to the old IP until it gives up
retransmitting: `tcp_retries2` = 15, about 15.4 minutes. On 2026-10-02 four
hard-killed pods were replaced in 13 s, and the cluster answered 5xx for 16
minutes.

Each connection between nodes now has its own bound:

| connection | what bounds it | setting |
|---|---|---|
| gen_rpc, buffer writes and replication (`:control`, `{:bulk, _}`) and scatter partials (`{:scatter, _}`) | Every client to a node is killed when distribution reports it down (T-613). A call that times out probes its channel and kills the client if the probe is unanswered (T-613). | none for the drop; the probe waits 10 s |
| gen_rpc sockets this node accepts | gen_rpc's own kernel keepalive: idle 5 s, interval 5 s, 2 probes | `config :gen_rpc, socket_keepalive_*` |
| gen_rpc sockets this node dials | gen_rpc 3.6.1 turns `SO_KEEPALIVE` on but does not let an application set the timers or `TCP_USER_TIMEOUT`. The pod's keepalive sysctls do: an idle socket to a dead peer closes after 15 s (T-614). That covers a channel that was quiet when the peer died. A channel that sends to the dead peer first is on the retransmission path, which keepalive does not touch; the first row covers it. | the pod sysctls `net.ipv4.tcp_keepalive_time` 5, `_intvl` 5, `_probes` 2 in `deploy/base` |
| `HotClient` HTTP: the storage sealer and the query planner reading a buffer node's manifest | `TCP_USER_TIMEOUT` closes a socket to a dead peer after 15 s, and the pool drops it (T-614). Keepalive probes an idle socket every 5 s after 5 s idle, so an idle socket is checked against the same 15 s; on Linux the user timeout, not the probe count, decides when keepalive gives up. | `SMOLQUERY_PEER_TCP_USER_TIMEOUT_MS`, `SMOLQUERY_PEER_TCP_KEEPALIVE_IDLE_S`, `config :smolquery, Smolquery.PeerSocket` |
| Erlang distribution | The net tick: a silent node is down after `net_ticktime`, 60 s by default. On 2026-10-02 it reconnected in seconds. | `-kernel net_ticktime` |
| DuckDB `httpfs` reading hot segments from a buffer node | DuckDB's own `http_timeout`. Not bounded by smolquery. | none |

The keepalive timers and `TCP_USER_TIMEOUT` are Linux socket options. On
another OS only keepalive is switched on, with that OS's timers.

Neither bound cuts a slow peer short. A slow peer's kernel still
acknowledges data and keepalive probes; the bounds act only on a peer that
answers nothing at the TCP level.

## Upgrade notes

One note per release, newest first.

### Unreleased: a row without a required value is refused, and some tables seal without DuckDB

**TL;DR.** Three things change for every deployment, whether or not it takes metrics. Read the first one if a client may leave out a `"nullable": false` column.

- **A row without a value for a required column is refused.** It comes back in `insertErrors` as `column id must not be null`, and the other rows of the body are stored. Before, it was acknowledged with a 200. A table with a number, a time or a text in such a column then sealed nothing more, and one with a `MAP` or an `ARRAY` stored the row with the `NULL` in it. A client that sent such rows without reading `insertErrors` loses them now, so make the column nullable or send a value.
- **A table that has stopped sealing on such a row stays stopped.** The upgrade does not free it. The log of a storage node names it, with `this claim may never seal`. Drop the column, and its values with it, or run `ALTER TABLE ... ALTER COLUMN ... DROP NOT NULL` in the lake with DuckDB.
- **Small numeric tables seal and compact in Rust.** This is a table with at most 8 columns, all required and all `INT64`, `TIMESTAMP` or `FLOAT64`, and a clustering key without a float ([packed columns, without DuckDB](architecture.md#packed-columns-without-duckdb)). `SMOLQUERY_MERGE_COPY_TIMEOUT_MS` is then the time for the whole merge, and the DuckDB memory limits of the seal and the compaction do not apply. There is no setting to turn it off. If one of these merges fails again and again, adding a nullable column to the table sends it to DuckDB from then on.
- **Building from source** needs [rustup](https://rustup.rs), and `rustup toolchain install` before the first compile. The image needs nothing new.
- **Watch:** `insertErrors` in your clients, and `smolquery_buffer_unsealed_entries`.

### Unreleased: remote write can store the labels of a series once a day

**TL;DR.** `SMOLQUERY_VICTORIAMETRICS_COLUMNAR=true` makes the VictoriaMetrics edge write to two new tables, `metrics.samples_points` and `metrics.samples_series`, instead of `metrics.samples`. It is off by default, and until you set it remote write works as before. Before you set it, read [labels once a series](victoriametrics.md#labels-once-a-series).

- **Order:** this release on every node first, the setting after that, in a rollout of its own. An earlier release does not read the new tables and answers 200 without their samples.
- **Rollback:** the setting off on every node first, an earlier release after that. That restart also writes the last second of samples from the commit log into the hot tier. An earlier release that is started right away does not know the log and shows nothing of it, without an error, until this release is back. What was written while the setting was on stays in the new tables, and an earlier release does not show it.
- **Retention:** the new tables have none until you set it, on both: `ts` of `samples_points` and `until` of `samples_series`.
- **Memory:** up to an eighth of the container's limit, 512 MiB at most, for the ids of label sets. About 40 MB for a million series, and as much again for a sender of samples older than two days. `SMOLQUERY_VICTORIAMETRICS_SERIES_CACHE_BYTES` and `SMOLQUERY_VICTORIAMETRICS_DESCRIBED_SERIES_ENTRIES` set both.
- **Refused blocks:** a block whose samples or label rows no buffer could ever take is a 400 with this setting, not a 429 that vmagent repeats forever.
- **Watch:** `smolquery_victoriametrics_label_check_age_seconds` and `smolquery_victoriametrics_label_rows_total`.

### 0.33.0: seal and compact a table now, and see when it has settled (PL-84, T-784 to T-786)

**TL;DR.** New API routes run background work now instead of on its timer: `POST /v1/datasets/:ds/tables/:t/flush` seals what the buffer holds for one table, `POST /v1/flush` for every table, and `POST /v1/datasets/:ds/tables/:t/compact` runs one compaction pass of a table on every storage node. `GET /v1/datasets/:ds/tables/:t/background` answers whether background work is left, without a data scan. Nothing to change on upgrade.

- **Use:** before a backup, a measurement, or a schema change, or in a test that wants sealed files. An acked row was already durable and readable; this only seals it sooner.
- **Auth:** the API key, as the other table routes.
- **Limits:** a force lifts no limit. Seals still go through `max_concurrent_seals` and the seal backoff, each claim is bounded by the claim valves, and `max_live_claims` still bounds the outstanding claims. A partitioned table is flushed on every write partition. A timeout (default 60 s) answers 504 and the seals finish in the background.
- **Compaction memory:** a forced pass keeps the sweep's caps, spill gate, cooldown and quarantine, so it cannot start a merge a sweep would not (T-603, T-622). It runs in the node's scheduler, never beside a sweep. One forced pass of a table waits per node at a time; another call answers 409.
- **Settle signal:** `settled` waits for a real compaction pass after the last change, so it turns true up to one `SMOLQUERY_COMPACT_INTERVAL_MS` after the writes stop. Right after a storage node restarts, it says `unknown` until its first sweep.
- **Watch:** `smolquery_force_flushes_total{scope,result}`, `smolquery_force_flush_microseconds_total{scope}`, `smolquery_force_compactions_total{result}` and `smolquery_force_compaction_microseconds_total`.

### 0.32.0: remote write goes to the buffer as NDJSON (T-774)

**TL;DR.** The VictoriaMetrics edge writes a remote write block as NDJSON text, one series at a time, and no longer builds a map for each sample. The stored values and the answers are the same. Nothing to change on upgrade, but read the points about limits.

- **What it gives.** The edge's step from a TSBS block to rows went from 43 to 14 µs of CPU for each sample. This is only that step: the buffer now checks the block once more before it writes it, which costs about 12 µs for each sample on the buffer node. No load rate is measured yet.
- **Buffer byte limits hold more samples.** The buffer counts a block by its NDJSON bytes, not by the size of its terms: 3.1 MB and not 4.8 MB for a TSBS block. So `flush_max_bytes` and `backlog_max_bytes` hold about 1.5 times as many samples as before.
- **In-flight bytes.** The edge's in-flight counter counts the inflated protobuf, not the NDJSON. Leave the limit headroom (see `docs/victoriametrics.md`).
- **Label order.** New rows store the labels map sorted by name. A series with more than 32 labels that an earlier version wrote has its labels in another order. `/api/v1/series` and a PromQL `without (...)` aggregate now read a series the same in either order, so a query over the time of the upgrade counts each series once. A series with 32 labels or fewer is stored as before.

### 0.31.0: Phoenix LiveView 1.2.16 (T-778)

**TL;DR.** Phoenix LiveView moves from 1.2.15 to 1.2.16, its fixed release for CVE-2026-144442 in `Phoenix.Component.dynamic_tag/1`. Nothing to change on upgrade.

### 0.31.0: DuckDB can check the extension files once per node (T-775)

**TL;DR.** A new setting, `SMOLQUERY_EXTENSION_CHECK=once`, makes a query's engine start with about 5% of the CPU. It is off by default, and nothing changes on upgrade.

- **What it does.** DuckDB checks the signature of an extension's file by hashing all of it, for every engine. With `once`, it does so for the first engine after the node starts, and later engines load the same, unchanged files without a second check. The check is on again before an engine runs any SQL.
- **What it gives.** On 8 arm64 cores with 7 extensions, one engine start went from 1,186 to 57 ms of CPU and from 218 to 32 ms. A single query on an idle node gains less, because a warm engine is ready for it.
- **What it needs.** The node's user must not own the extension files or be able to change them, as in the image. A node that runs as root, or that installs its extensions itself, behaves as with `every_load`. A file that changed in the last two seconds gets the full check, because file times are in whole seconds.
- **When something goes wrong.** If a step of the fast way fails, or the loader process stops while an engine starts, that engine takes the full check. While the check is off, DuckDB cannot load or install an extension by itself.
- **How to see it.** `smolquery_engine_extension_loads_total{check}` counts `full` and `once` loads. After the start of a node, almost all job engines should count as `once`.
- **The way back.** Unset the variable or set `every_load`, and restart the node.

### 0.31.0: the engine is DuckDB 2.0.1 (T-776)

**TL;DR.** The engine moves from DuckDB 2.0.0 to 2.0.1, a bug fix release. Data and catalogs stay as they are, and you can roll back. Nothing to change on upgrade.

- **Data and catalog.** A 2.0.1 node reads, writes and compacts what a 2.0.0 node wrote, and a 2.0.0 node does the same with what 2.0.1 wrote. The catalog stays at DuckLake format 1.0. Checked with upgrades and rollbacks of a node, on SQLite and on Postgres metadata.
- **Rolling out.** Nodes of both versions can run at the same time. A query that one version splits over nodes of the other gives the same answer. Burst runners take their DuckDB from their own image, so update the function with the nodes.
- **Extensions.** An extension fits only its own DuckDB version. The images install the 2.0.1 files. A node with its own `SMOLQUERY_EXTENSION_DIRECTORY` needs the 2.0.1 files there before it starts, or network access to download them.
- **Fewer threads to load an extension (T-415).** DuckDB 2.0.1 checks an extension file on the threads that it already has. DuckDB 2.0.0 started more threads for each load.
- **`age` in a materialized column.** A new materialized column cannot use `age`, because with one argument it reads the clock. Columns that exist keep working. Use `date_diff` or a subtraction instead.
- **A `TIMESTAMPTZ_NS` bound keeps the files it needs.** A filter such as `ts < CAST('… .123456789' AS TIMESTAMPTZ_NS)` could skip the file whose first row is in that microsecond, and the answer then missed that row. Such a bound is now cut to the microsecond in the safe direction, as a `TIMESTAMP_NS` bound already was.
- **`TIMESTAMPTZ_NS` in a materialized column.** A new materialized column cannot cast to `TIMESTAMPTZ_NS`, the same as to the other types with a time zone. DuckDB 2.0.0 has fewer functions for this type, so such a column can fail on a 2.0.0 node during a rollout or after a rollback.

### 0.30.0: `hasToken` is 3 to 11 times faster (T-771)

**TL;DR.** A word search with `hasToken` no longer splits every text into words. One count over 16M log rows on 8 cores went from 9.5 s to between 0.85 and 3.0 s. The answers are the same. Nothing to change on upgrade.

- **During a rollout.** Old and new nodes give the same answers, so a query that runs on both is correct.
- **The cost.** A statement that names `hasToken` pays about 1 ms more to define it. A word that holds a separator, such as `user_id`, never matches, and is about 5% slower to search for when most rows contain it.

### 0.29.4: OTP 29.1.3 and dependency advisories (T-770)

**TL;DR.** smolquery now runs on OTP 29.1.3 and Elixir 1.20.5, with db_connection, Phoenix, Plug and Phoenix LiveView on their fixed releases. These fix advisories published 2026-11-17 to 2026-11-24. Nothing to change on upgrade.

- **What reaches us on every node.** Crafted terms that overrun the heap or exhaust the stack in `binary_to_term` and abort the VM (CVE-2026-116293, CVE-2026-120961, CVE-2026-117642); gen_rpc decodes terms from its peers. TLS client session-ticket poisoning and SNI resumption crossing (CVE-2026-94200, CVE-2026-105236), on our connections to S3 and the catalog. An AArch64 JIT bug (CVE-2026-115747) on the arm64 images.
- **What reaches `:web` nodes.** A LiveView join without `"url"` skips the `live_session` `on_mount` hooks (CVE-2026-126334), and `SmolqueryWeb.Auth` guards the LiveView socket with one of those hooks. A client-selected V1 serializer crashes socket broadcast dispatch (CVE-2026-129344). Multipart framing was not charged to the `:length` limit (CVE-2026-120287); the UI endpoint parses multipart, the API does not.
- **What does not reach us.** db_connection's forged-stream code execution (CVE-2026-133555) needs attacker-built structs in the process. We use no Phoenix Presence, `httpc`, ESI, SNMP or xmerl.

### Unreleased: one query node never scatters (T-769)

**TL;DR.** A node that is the only query node now answers on one engine, instead of splitting a query into 4 local workers. Most queries get faster, and `SMOLQUERY_DISTRIBUTED_LOCAL_WORKERS` is gone.

- **Why.** Those 4 workers and the job engine shared one machine, so they had no extra CPU to use. Each one took the whole thread count and the whole `SMOLQUERY_JOB_MEMORY_LIMIT`. In the bench-matrix ClickBench runs, Q1 took 382 to 516 ms on one engine and 1,262 to 2,134 ms over four.
- **`SMOLQUERY_DISTRIBUTED_LOCAL_WORKERS`.** The node now ignores it. Remove it from your configuration.
- **A job's `"distributed": true`.** It no longer forces a scatter on one query node. The job answers on one engine, with `"scatter": null`.
- **Scan threads.** A scan now gets one engine's threads. If you cap `SMOLQUERY_READ_ENGINE_THREADS` below the core count, a scan gets fewer threads than before: 16 cores capped at 4 ran 16 threads over four workers, and now runs 4. This setting is also the ceiling on a scan's `httpfs` requests, so a cold S3 scan can slow down with cores idle. Raise the cap or unset it.
- **Scan memory.** A scan now gets one `SMOLQUERY_JOB_MEMORY_LIMIT`, where each of the four workers used to take a whole one. A heavy aggregate can spill more, or fail with an out-of-memory error, and this path has no further fallback. Review the limit before you upgrade.
- **Burst.** A leased runner is a second machine, so one node with runners still scatters. The `local` backend's runners share the node's machine, so they no longer count.
- **Failed runners on one node.** A runner shard that fails no longer retries on the node itself, because every failed runner's retry would land on that one machine. A failed scan shard falls back to one engine at once, and a failed merge shard leaves its inputs to the final merge. One lost runner in a large scan therefore means a full rescan on one engine.
- **`burstRefused` on one node.** A job that a refusal leaves on one engine answers `"scatter": null`, so it carries no reason. `smolquery_query_burst_refused_total` counts it when the job asked for more than the node could give, with a new `same_machine` reason for a count asked of the `local` backend. An `auto` job under the threshold counts nothing there.
- **More than one query node.** Two small changes. A job dealt a single shard now answers on one engine, with `"scatter": null`, instead of a one-shard scatter. A job with too few files for the burst it asked for now counts as `too_few_files` in `smolquery_query_burst_refused_total`.

### Unreleased: a table change during a node's boot no longer answers 500 (T-767)

**TL;DR.** A node answers `/healthz` before its ingest service has finished starting. A `CREATE TABLE` in that window answered 500, after the catalog had already created the table. It now succeeds, and an insert in the same window answers 503 `UNAVAILABLE` instead of 500. Nothing to change on upgrade.

- **What it fixed.** The ingest service publishes its settings before its schema cache exists, so a request could find the service but not its cache. The benchmark hit this on three runs in a row, 0.4 s after the API started.
- **The same gap after a crash.** When the ingest service's catalog engine restarts, its cache restarts with it. Requests in that gap get the same answers.
- **Why not start the API last.** That was tried and dropped: a node running both the API and a buffer would keep port 4000 closed while the buffer adopts its unsealed backlog. With a long backlog, the liveness probe could restart the pod again and again.

### Unreleased: an opt-in cap on sealed Parquet page size (T-757)

**TL;DR.** `SMOLQUERY_SEAL_DATA_PAGE_BYTES` caps the Parquet data pages every seal and compaction writes. On DuckDB 2.0, 1 MiB pages make a read of a long text or JSON column need a small fraction of the memory it did. It is off by default, because small pages make an out-of-memory compaction likelier to hang. Nothing to change on upgrade.

- **Why.** DuckDB 2.0 reads each Parquet page with a buffer per thread, so a 100 MB page of long JSON costs every thread that much (T-727, duckdb/duckdb#28082). At 32 threads with `SMOLQUERY_SEAL_DATA_PAGE_BYTES=1048576`, a JSON column that needed 12 GB read in 256 MB, and a realistic log table in 1M-row groups read in 512 MB instead of 3 GB.
- **What it keeps.** Row groups keep `SMOLQUERY_SEAL_ROW_GROUP_SIZE` rows, so a sealed-tier scan makes as many `httpfs` requests as before (T-280). Reads ran 15 to 25% faster. Realistic logs came out 1% smaller; synthetic JSON that compresses about 200x came out 13% larger.
- **Why it is off.** A seal or compaction write needs about 10% more memory. And in DuckDB 2.0.0 a `COPY` that runs out of memory can deadlock instead of failing (T-765). At 2 threads, 4 of 60 such writes hung with DuckDB's own pages, 9 of 60 with 8 MiB pages and 33 of 60 with 1 MiB pages. The hung write never returns.
- **When to set it.** On a node whose reads of long text run out of memory and whose seals and compactions both run well below their memory limits (`SMOLQUERY_STORAGE_MEMORY_LIMIT`, `SMOLQUERY_STORAGE_COMPACT_MEMORY_LIMIT`). A hung `COPY` times out but never finishes, so its engine connection stays blocked until the node restarts. A seal has no OOM adaptation and retries the same write, so the hot tier backs up. `1048576` is the value measured.
- **New data only.** Compaction never revisits a healthy-sized segment, so files already written keep their pages.

### Unreleased: a shard describes its files on every thread again (T-759)

**TL;DR.** A query shard reads its sealed files' column ids in one `parquet_schema`, with `preserve_insertion_order` off for that read only. 120 files took 1.6 s through the old fan-out and now take 0.8 s at 8 threads, 0.22 s at 32. Nothing to change on upgrade.

- **What happened.** On DuckDB 2.0, `parquet_schema` over a file list reads one file at a time while `preserve_insertion_order` is on (duckdb/duckdb#24273). 0.29.0 worked around it by cutting the list across up to 6 helper connections (T-719), so a describe never had more requests in flight than that.
- **The change.** The shard turns the setting off, reads, and turns it back on before its engine locks down and runs the query, whether the read succeeded or not. The setting belongs to the whole database, so it is never left off for the job's own SQL. Compaction already ran with it off.
- **What you may see.** Shards hold one dirty I/O scheduler while they describe instead of up to 6, and open no helper connections.

### 0.29.3: Bandit 1.14.1 fixes HTTP/1 advisories

**TL;DR.** smolquery now runs on Bandit 1.14.1. It fixes HTTP/1 advisories published 2026-10-26 against 1.13.0, and they reach every listener. Nothing to change on upgrade.

- **What reaches us.** Quadratic parsing of `Content-Length` and port values (CVE-2026-113436), a chunked body sent as many tiny chunks holding many times its size (CVE-2026-111101), and chunk-extension and trailer request smuggling (CVE-2026-114216). They apply to the API, ClickHouse, VictoriaMetrics, hot server and metrics listeners. 1.14.1 also stops a very long `Accept-Encoding` q-value from causing a 500. The HTTP/2 fixes, including GHSA-pxjf-g536-7r93 against 1.14.0, do not apply: every listener runs with HTTP/2 off.
- **What you may see.** HTTP/1 parsing is stricter. A request line must have exactly three words and the version must be `HTTP/1.1` or `HTTP/1.0`. An absolute-form target with an empty path before a query, like `http://host:80?a=b`, now gets a `400`. Standard clients (curl, HyperDX, vmagent, ClickHouse drivers) send neither.

### 0.29.2: DuckDB releases finish before the node exits (T-741)

**TL;DR.** smolquery now builds on `smolquery/adbc` 0.12.2-smolquery.5. In 0.29.1 a DuckDB release still queued when the node shut down was cut short. It now finishes first. Nothing to change on upgrade.

- **What happened.** 0.29.1 moved DuckDB releases onto adbc's own threads (T-725). When the VM halted, `exit()` did not wait for them. A file database stopped just before shutdown did not finish closing, and left its `.wal` behind. A release could also still be running while `exit()` tore down DuckDB's static objects. The 0.29.1 arm64 image build aborted that way once, with heap corruption at exit.
- **The fix.** The adbc NIF waits for queued releases, up to 30 s, as the VM halts. Each release chain, statement, connection, database, now runs in one job, so the wait sees all of it.
- **What you may see.** A node with a release stuck behind a long query can take up to 30 s longer to exit.

### 0.29.1: ClickHouse macros bind again on an engine with Postgres attached (T-738)

**TL;DR.** On DuckDB 2.0, HyperDX charts failed with `Binder Error: Macro toStartOfInterval() does not support the supplied arguments`. Every DuckDB database now opens with `disabled_optimizers = 'remote_pushdown'`, and they work again. Nothing to change on upgrade.

- **What happened.** DuckDB 2.0 runs a new `remote_pushdown` optimizer whenever a Postgres database is attached. A job engine always has one: its DuckLake keeps its metadata there. The optimizer breaks any macro called with a column and an expression, like `toStartOfInterval(Timestamp, INTERVAL 1 MINUTE)`, `has(arr, [1, 2])` or the built-in `generate_subscripts`. Upstream: duckdb/duckdb-postgres#630.
- **The cost.** A federated Postgres connection no longer gets 2.0's remote pushdown. DuckDB 1.5 had no remote pushdown either.
- **Later.** The option comes out once a DuckDB release carries duckdb/duckdb#27793.

### 0.29.1: DuckDB handles are released off the BEAM's schedulers (T-725)

**TL;DR.** smolquery now builds on `smolquery/adbc` 0.12.2-smolquery.4. On DuckDB 2.0 a release could freeze a whole node for 30 s or more; it no longer can. Nothing to change on upgrade.

- **What happened.** adbc released a DuckDB statement, connection or database on whichever BEAM scheduler dropped the last reference to it. DuckDB 2.0 takes a connection's lock to release a statement it prepared, and a query holds that lock while it binds, for example while it opens a file over `httpfs`. The release then blocked a normal scheduler until the bind ended, and every process and timer on that scheduler waited with it. DuckDB 1.5 did not take the lock there.
- **What you may have seen.** Requests that time out with nothing slow in them, timers and telemetry handlers firing late, all at once on one node. The test suite froze for 50 to 120 s about two runs in three.
- **The fix.** Each release now runs on a thread of the adbc NIF's own. A release stuck behind a long query still waits, but no scheduler waits with it.

### 0.29.0: security, plug_crypto 2.2.1 (CVE-2026-105963, T-711)

**TL;DR.** The first release with `plug_crypto` 2.2.1, the fix for EEF-CVE-2026-105963. Nothing to change on upgrade.

### 0.29.0: an optional byte cap on sealed row groups, for long text on DuckDB 2.0 (T-727)

**TL;DR.** DuckDB 2.0 reads a long, compressible text or JSON column of large Parquet pages with 1.4 to 1.8 times 1.5.3's memory per thread. A deployment that sees such reads run out of memory can cap the bytes of a sealed row group with `SMOLQUERY_SEAL_ROW_GROUP_BYTES`. Off by default.

- **Who needs it.** On a JSON column of ~870-byte values, 32 threads needed about 11 GB, against 1.5.3's 6 to 8, to read row groups of about 100k rows (`SMOLQUERY_SEAL_ROW_GROUP_SIZE=100000`). 400k- and 1M-row groups (the default) read within 8 GB, and a 32 MB cap read in 2 GB. Check `SMOLQUERY_SEAL_ROW_GROUP_SIZE` first: unsetting a low value may be enough.
- **The cost.** The cap applies to every table's seals and compactions, and to compaction's merge scratch files, so on a wide table it also cuts the 1M-row groups that keep `httpfs` request counts low (T-280). The minimum is `1048576`; a value meant in megabytes fails at boot.
- **New data only.** Compaction never revisits a healthy-sized segment, so files already written keep their pages.
- **Query partials** are now always written in row groups of about 32 MB, with nothing to set.

### 0.29.0: 32 dirty I/O schedulers, and a cache of what sealed files say about their columns (T-719, T-723)

**TL;DR.** A node now starts 32 dirty I/O schedulers instead of the BEAM's 10, and a query node keeps what each sealed file says about its columns, so a repeated query describes nothing twice.

- **Threads.** Every DuckDB call waits on a dirty I/O scheduler, and a shard or a compaction now describes its files on up to 8 connections at once. 22 more threads, which sleep when idle. Set `SMOLQUERY_DIRTY_IO_SCHEDULERS` (1 to 1024) to change it; any other value fails boot.
- **Memory.** The description cache keeps at most 10,000 files' column names and field ids per node (`config :smolquery, Smolquery.QueryService.DescriptionCache, max_entries:`). Budget for it on a tightly sized query pod.

### 0.29.0: an `INTERVAL` result answers as text, keeping its shape (T-728, T-737)

**TL;DR.** A result with an `INTERVAL` column failed on every edge: Polars cannot load DuckDB's Arrow interval. It now answers DuckDB's text, `3 days` or `01:00:00`, on every edge.

- **Shapes.** An interval inside a list, struct or map answers as the same shape with text in it: `[INTERVAL 1 HOUR]` answers `["01:00:00"]`, and a struct keeps its other fields' types.
- **Cost.** A result with an interval runs twice, and once more to `DESCRIBE` it when the interval is nested. Every other result is unchanged.
- **One error.** A statement that cannot be wrapped as a subquery (`EXECUTE`, `PRAGMA`, or one ending in `; -- comment`) answers an error naming `INTERVAL` and the cast to write.

### 0.29.0: the node runs as `smolquery` (uid 10001), not root (T-722)

**TL;DR.** The image runs the release as user and group `smolquery`, 10001. A locked query engine may write any path it is allowed to read, the node's CA bundle among them, and as this user it cannot write a root-owned file.

- **Kubernetes.** Give the pod `fsGroup: 10001` (with `fsGroupChangePolicy: OnRootMismatch`) and the `smolquery` container `runAsNonRoot: true`, `runAsUser: 10001`, `runAsGroup: 10001`, or a volume first written as root stays root's and the node cannot write `/data`. `deploy/components/non-root` sets all of it; `deploy/base` and the kind overlays include it. **Roll the manifests out before or with the image**, never the image alone.
- **kind.** Its local volumes are host directories, which take no `fsGroup`, so the kind overlays add an init container that gives an existing `/data` to 10001.
- **Docker.** A volume first written by an older image is root's. Give it to the user once, before starting the new image: `docker run --rm --user 0 -v smolquery-data:/data --entrypoint chown ghcr.io/smolquery/smolquery:<version> -R 10001:10001 /data`. A new volume is the user's already.
- **What stays read-only.** Everything under `/app` but `/app/tmp` (`RELEASE_TMP`, and the crash dump, `ERL_CRASH_DUMP`) and `/app/.tmp` (DuckDB's default spill root), the DuckDB extensions included: the image installs every extension it loads at build time, `sqlite` among them.
- **A warning to watch for.** A node that can write the CA bundle it found (run as root, or `SSL_CERT_FILE` naming a file of its own) logs `the CA bundle … is writable by this node` once.

### 0.29.0: the engine is DuckDB 2.0.0, on the DuckLake 1.0 catalog (T-395)

**TL;DR.** The engine moves from DuckDB 1.5.3 to 2.0.0. The catalog stays at DuckLake format 1.0: every attach pins `DUCKLAKE_VERSION '1.0'`, so a 2.0 node neither creates nor migrates a catalog to 2.0's own format (1.1-dev1). Upgrading the catalog format is a later, separate step.

- **The catalog.** A 2.0 node reads and writes a 1.0 catalog without migrating it, and 1.5.3 reads back everything a 2.0 node wrote (checked with the 2.0 preview on SQLite and Postgres metadata, T-395). Leave `SMOLQUERY_CATALOG_AUTOMATIC_MIGRATION` unset; with the pin it would migrate to 1.0, that is, do nothing.
- **Rolling out.** Upgrade every node of a cluster together. A 1.5.3 node renders a user's lambda as `x -> …` when it sends decomposed SQL to a peer, and a 2.0 node refuses that arrow.
- **Rolling back.** Roll the image back. The catalog never left format 1.0, so nothing in it needs undoing.
- **The file cache.** `cache_httpfs` is published for 2.0.0 (2026-10-22) and the image still pre-installs it, so `SMOLQUERY_QUERY_FILE_CACHE_DIR` works as before.
- **Cancelling a query no longer risks the node.** On 2.0.0, killing a process while it read a result aborted the whole VM, because adbc released the stream under the read. smolquery now builds adbc from `smolquery/adbc` (0.12.2-smolquery.2, T-708): the stream stays alive until the read returns, and stopping a job engine cancels its query through the driver, so a cancel or a timeout stops the query at once instead of letting it run out.
- **Results read off the normal schedulers.** 2.0 runs a query while its result is read, and Explorer read it on a normal BEAM scheduler, so a slow query pinned one (T-709). Frames now read through Arrow IPC on dirty schedulers (T-710). The cost is a copy of the result: about 38% slower on a five-million-row result, measured on 1.5.
- **What a client sees.** Lambdas are written `lambda x: …`; DuckDB 2.0 refuses `x -> …`, and the ClickHouse edge translates ClickHouse's arrow for you. A number past ~3.4e38 written as a literal parses again. An unnamed struct (a ClickHouse `tuple(…)`, `arrayZip`) answers its fields as `element1`, `element2`, … where 1.5.3 answered every field under the empty name.
- **Latency.** Planning a short query costs about 0.4–1.5 ms more, and every statement DuckDB runs about 0.23 ms more (`bench/results/parser.md`).
- **The lockdown is complete again.** DuckLake's 2.0 build sets nothing on its metadata connection through `SET`, so a locked engine exempts no option.

### 0.28.0: bytes scanned count the columns a query reads, over the files it keeps, beside what the engine fetched (T-704, T-705, T-706)

**TL;DR.** A job's `statistics.bytesScanned`, and the query page's "scanned N MiB", now count the bytes of the columns the query references, not the whole files: `SELECT count(*)` over the 92 GB bench table reports 0, `SELECT UserID` one column's worth, `SELECT *` the old number. The old number is still there as `fileBytes`. Anything that read `bytesScanned` as a file total should read `fileBytes` now. And the planner now prunes sealed files by the catalog's per-file bounds, so a bounded query over a sorted table counts only the files it keeps, and a burst query scatters only those. Nothing to configure.

- **Sealed files are pruned before the scatter (T-705).** A WHERE bound on an integer, double, timestamp or date column skips every sealed file whose catalog minimum and maximum put all its rows outside the bound, the same pruning DuckLake does for itself on the single-engine path. `filesScanned`, `rowsScanned`, `bytesScanned` and `fileBytes` count the kept files; `filesTotal` still counts every live file. A burst query deals only the kept files to its shards, so a time-windowed query over the bench table no longer leases runners for files it will not read; a query whose kept files fall under `SMOLQUERY_DISTRIBUTED_MIN_FILES` no longer scatters at all and runs on the coordinator, with `too_few_files` as the reason in its trace, where it used to scatter files it would not read. String and decimal bounds are left to the engine, since the catalog's text bounds are not proven exact for them, and a double column prunes only when the catalog says it holds no NaN.
- **What the engine fetched is measured too (T-706).** Every shard turns DuckDB's own `HTTP` request log on for its scan and sums the responses: `read_bytes` and `requests` on each shard span next to the plan-derived `scan_bytes`, `scatter.readBytes` next to `scanBytes` on the job, and `statistics.bytesRead` next to `bytesScanned`. The single-engine path measures its job engine the same way. The two accountings are always both reported, so a trace shows where the plan and the engine disagree, row groups skipped inside a file most of all. `SMOLQUERY_QUERY_BYTES_ACCOUNTING` (`plan`) picks which one `bytesAccounted` and the query page's headline use; `SMOLQUERY_QUERY_READ_BYTES=false` turns the measurement off. The probe found no cost: a scan with the log on ran at the speed of one without, and reading the log back is milliseconds; the sandbox check is the same shape with the setting off and on, comparing `scan_us` on the shard spans.

- **Why.** Parquet is columnar and DuckDB reads only the referenced column chunks, so the file total overstated a narrow query by up to a hundredfold on a wide table, and a BigQuery alternative has to account for what a query reads, which is what BigQuery bills as bytes processed.
- **Where the number comes from.** DuckLake keeps `column_size_bytes` per file and column (`ducklake_file_column_stats`); the planner names the referenced columns from the statement's AST and reads, for every live file at the pinned snapshot, the sum of their chunk sizes, one row per file through the `(table_id, data_file_id)` index (T-696). One more catalog read per plan, the size of the segment list the scatter already reads; a bare `count(*)` and a `SELECT *` read nothing extra.
- **The hot tier stays whole.** A micro-segment is small and its buffer pod serves it whole, so there `bytesScanned` equals `fileBytes`.
- **Not yet.** Per-shard scan bytes on the trace, and an engine-measured I/O number beside the plan-derived one, are separate tasks; the burst runner count still sizes by file bytes.

### 0.27.0: a merge shard is bound by files, and retried (T-702, T-703)

**TL;DR.** A bucket merge shard is now bound by `SMOLQUERY_BURST_MERGE_MAX_FILES` (`256`) as well as by bytes, so a level over many runners runs as sixteen shards in parallel instead of three pod shards reading hundreds of files each. A merge shard that fails is retried on a peer, and a level that still loses a shard hands the coordinator only that shard's inputs. Nothing to change; the sandbox keeps its defaults.

- **Why.** On the 0.26.0 bench (T-701) the bucket level grew with the runner count while the scan shrank: 3 to 4 s at 25 and 50 runners, 6 s at 100, 9 to 11 s at 250, so highcard and search stopped improving past 100 runners. A traced query at 250 runners showed three pod shards taking every bucket, the slowest reading 800 files for 152 MB in 7.6 s: about 8 ms a file, bytes beside the point.
- **`SMOLQUERY_BURST_MERGE_MAX_FILES` (`256`)** bounds a shard's input files the way `SMOLQUERY_BURST_MERGE_TARGET_BYTES` bounds its bytes: buckets pack under it, one over it alone, and a pod taking its `SMOLQUERY_BURST_MERGE_PEER_WEIGHT` share passes over a group that would take its shard past it; the groups no pod took go to runners. Past about 250 runners every bucket is its own shard. A whole spilled partial counts as one file, so the by-count tree is unchanged at the default fan-in and peer weight (16 times 4 is under 256).
- **The bucket count stays `SMOLQUERY_BURST_MERGE_PARTITIONS`** at every runner count: a bucket is a file per runner however many buckets there are, so fewer buckets would only narrow the level, and a runner already splits a small partial into fewer of them.
- **A merge shard that fails is retried once on a peer (T-703)**, another peer than the one it failed on, under the same `SMOLQUERY_BURST_RETRY_FLOOR_MS`. On the 0.26.0 bench one regex job took 108 s after a single merge shard's spill upload failed: the level fell back to the coordinator, which read the 5,500 bucket files itself. Now a level waits for every shard, keeps the ones that answered, and a shard that failed twice leaves only its own inputs to the final; the `tree_merge` span says `partial` and counts `failed_shards`. The coordinator no longer kills the other merge shards when one fails, which is what left an object behind the sweep; a retry does write the same key as the attempt before it, so a worker that lost its connection mid-upload can still land a late object for the one-day lifecycle rule.

### 0.26.0: the merge moves to the peers and to key buckets (T-700, T-701)

**TL;DR.** Spilled runner partials now merge where it is cheap and in one level: merge shards are sized by bytes (128 MiB), the query pods take the first share of every level, and a runner spills its partial split into sixteen buckets by group-key hash so one level finishes every group. The sandbox's `SMOLQUERY_BURST_MERGE_FAN_IN=1` workaround must go, or no merge level runs. Query pods now write to the sealed bucket under the spill prefix, so their role needs `s3:PutObject` there.

- **Why.** The 0.25.4 rerun of the 92 GB bench (T-683) showed a merge shard on a 10 GB Lambda re-aggregating at about 65 MB/s, a fifth of the coordinator's rate. Sixteen 85 MB partials made a 15 to 21 s shard at 25 runners and the three spilling shapes lost 2 to 18 s per job; only 100 runners broke even.
- **`SMOLQUERY_BURST_MERGE_TARGET_BYTES` (`134217728`, 128 MiB)** sizes a merge shard the way `SMOLQUERY_BURST_TARGET_BYTES` sizes a scan shard, about 2 s of work; `SMOLQUERY_BURST_MERGE_FAN_IN` (`16`) is now only a cap on a shard's inputs.
- **`SMOLQUERY_BURST_MERGE_MIN_BYTES` (`536870912`, 512 MiB)** keeps the tree off under that much spilled, and a second level runs only when the first at least halved the bytes.
- **Merge shards run on the peers first (T-701).** `SMOLQUERY_BURST_MERGE_PEER_WEIGHT` (`4`) is how many merge groups a query pod takes as one shard before runners get the rest; a pod merges at four times a Lambda's rate for free, and spills its merged partial through its own store above the inline size. `0` restores runner-only merges.
- **Spills split by group-key hash (T-701).** With `SMOLQUERY_BURST_MERGE_PARTITIONS` (`16`) a runner writes a spilled partial as up to that many bucket files, and a merge shard takes whole buckets across every partial, so one level finishes every group and the final reads only the shrunk outputs; no second level, no shrink question. `1` keeps spills whole and the by-count tree. The job's spill prefix holds more, smaller objects; the sweep covers them.
- **The `tree_merge` span** carries `spilled_bytes`, `left_bytes`, `peer_shards` and `partitioned`, so a trace shows what a level saved the final and where it ran; a bucket merge shard says how many `partitions` it took.

### 0.25.4: shard engines locked down, a smaller `auto` target, the tree merge (T-690, T-683, T-685, T-698)

**TL;DR.** Every shard engine on a peer or a burst runner now runs with DuckDB external access off, like the job engine; `auto` sizes a runner at 256 MiB of sealed scan instead of 1 GiB; spilled runner partials merge on runners in levels before the coordinator's final; a SQLite catalog runs in WAL mode and every catalog write retries a lock.

- **Lockdown binds on shards (T-690).** The partial worker kept external access on for its `COPY ... TO`, which DuckDB does not need, and with access on the allowed directories and paths bound nothing. A shard engine could read any file or URL its process reached. It now closes access and writes its partial into a fresh per-shard directory under the spill root (`SMOLQUERY_SPILL_DIR`, else the system tmp), the only local directory it adds. A query that read a file outside the lists from a shard, which the planner's table-function allowlist already refused, now fails on the engine too.
- **`SMOLQUERY_BURST_TARGET_BYTES` defaults to `268435456` (T-683).** The 92 GB bench showed a runner reads S3 at about a quarter of a pod's rate, 10 runners lost to the cluster on every shape and 25 won on every scan shape, so a table at the 8 GiB threshold now asks for 32 runners, not 8. A deployment that set the variable keeps its value. With the default pool of 64, an `auto` job over 16 GiB fills the node's pool; raise `SMOLQUERY_BURST_MAX` or lower `SMOLQUERY_BURST_MAX_PER_JOB` where such jobs run concurrently.
- **Tree merge (T-685).** While more than `SMOLQUERY_BURST_MERGE_FAN_IN` (`16`) runner partials sit in the store, runners merge them in groups of that many, level by level, and the coordinator merges what is left; `1` disables it. The trace gains a `tree_merge` span and `merge_level` on merge shards. Nothing to configure; the runner role already has the bucket rights the spill needs.
- **SQLite catalog in WAL mode (T-698).** A catalog on SQLite opens in WAL mode and every catalog write retries a locked database instead of failing the commit. A backup of the catalog file now copies its `-wal` and `-shm` files with it.

### 0.25.1: a burst runner sizes its engine from its own host (T-695)

**TL;DR.** A runner's DuckDB engine took the coordinator's worker limits (`SMOLQUERY_DISTRIBUTED_WORKER_MEMORY_LIMIT`, `_THREADS`), sized for the coordinator's host. On a 10 GB function under a 20 GB limit DuckDB never spilled before Lambda killed the runner, and the shard failed over to a peer, slower and dearer than no burst. A runner now takes three quarters of its host's memory (`AWS_LAMBDA_FUNCTION_MEMORY_SIZE` on Lambda, else the smaller of the cgroup limit and `MemTotal`) and the VM's online schedulers, or `SMOLQUERY_BURST_RUNNER_MEMORY_LIMIT` and `SMOLQUERY_BURST_RUNNER_THREADS` from the function's environment. A local runner (`SMOLQUERY_BURST_BACKEND=local`) shares the coordinator's host and keeps its limits. Nothing to do unless you want the overrides.

### 0.25.0: burst, a query's scan on ephemeral runners (PL-77, T-674 to T-679, T-682, T-691)

**TL;DR.** A distributed query can fan its sealed scan out to runners leased for the seconds it takes, through a FLAME pool with an AWS Lambda backend. `burst: false | "auto" | n` on the job, the API and the editor; `"auto"` is the default and bursts only when the sealed scan is at least 8 GiB, judged against the table's whole sealed size until T-628 prunes it by the query's filters, so nothing changes for a deployment until it sets `SMOLQUERY_BURST_BACKEND`. Hot-tier data is read by the cluster's own nodes as before, so a burst answer is as fresh as any other. Setup is under [Bursting to Lambda](#bursting-to-lambda); every knob is in [configuration.md](configuration.md#burst).

- **What a deployment sees without burst:** `deploy/base/api.yaml` pins the distribution listener to port `9100`, exposes it, and sets `POD_IP`. Peers keep finding each other through epmd; the pin only matters to a runner outside the pod network. The release boots as a bare runner when a FLAME backend set `FLAME_PARENT`, and `SMOLQUERY_ROLES=none` is accepted.
- **The job record:** `scatter` gains `peers`, `burst`, `burstWaitMs`, `burstRefused` and `backend`; a distributed query's trace gains `gather`, `merge` and one `shard` span per worker, on the editor's waterfall and in the OTel traces.
- **Partials:** a runner partial over 4 MiB is written to the sealed store under `burst-partials/` and deleted after the merge; give the runner's role `PutObject` there, on top of the `GetObject` and `ListBucket` it needs on the bucket to scan at all, the node's role `DeleteObject`, and add a one-day lifecycle rule as the backstop.
- **Not yet:** TLS distribution to a runner (T-684); a coordinator reachable from outside the cluster's VPC, which a Lambda in the VPC does not need (T-689); the Supabase Compute backend (T-687); measured policy defaults from the 100-to-1,000 runner bench (T-683), since set by the 92 GB bench, see "Bursting to Lambda" above; the tree merge for high-cardinality shapes (T-685) and byte-weighted targets (T-686).

### 0.24.0: HyperDX reads metrics through the ClickHouse edge (T-501)

**TL;DR.** HyperDX's metrics screens answer over three tables shaped like the OpenTelemetry exporter's `otel_metrics_gauge`, `otel_metrics_sum` and `otel_metrics_histogram`: the metric catalog, a metric's attributes, and every chart its builder makes for a gauge, a sum or a histogram, multi-series, ratios and formulas included. The tables, the stock `Metrics` source and what was checked are in [clickstack.md](clickstack.md#6-metrics).

- **What changed underneath:** the dialect rewrite and the macro set grew for what those statements use — window functions, `multiIf`, array lambdas, tuple access, `* EXCEPT`, element-wise array subtraction. Every logs and traces statement answers as before.
- **Result types:** a `UNION ALL`, a `* EXCLUDE`/`* REPLACE` star and `GROUP BY ALL` no longer make every result column `Nullable`; a 38-digit, scale-0 decimal result, which is what the engine's `sum` over an `Int64` is, answers as `Int128` instead of `Decimal(38, 0)`. Both are what HyperDX's chart code needs to find a time bucket and a number.
- **Not yet:** exponential histograms, span events and links, sessions.

### 0.24.0: an `ARRAY<T>` column type (T-489)

**TL;DR.** A table column can be a list of one scalar type: `ARRAY<INT64>`, `ARRAY<FLOAT64>`, `ARRAY<STRING>`, `ARRAY<BOOL>`, `ARRAY<TIMESTAMP>`, `ARRAY<TIMESTAMP_NS>` or `ARRAY<DATE>`. It is stored as a Parquet `LIST`, written from NDJSON, read with DuckDB's list functions, and answers as `Array(Nullable(T))` on the ClickHouse edge, which also takes `Array(T)` in a RowBinary insert. Limits are under [api.md](api.md#arrayt): no stats pruning, no clustering, NDJSON only.

- **Catalog:** no migration. A new column type only; existing tables are untouched.
- **DDL:** `ALTER TABLE ds.t ADD COLUMN c ARRAY<INT64>` and `c BIGINT[]` both parse.

### Traces leave the node over OTLP when an endpoint is named (T-662)

**TL;DR.** Set `OTEL_EXPORTER_OTLP_ENDPOINT` and every node exports OpenTelemetry traces there: one span per request on the API, the ClickHouse edge and the VictoriaMetrics edge, and one per query job with its phases as children. Unset, nothing changes and nothing is made.

- **What a trace holds:** the request's method, matched route, path and status; the job's SQL (first 2,048 characters), id, state, row count, snapshot and file cache decision; each phase (`parse`, `prune`, `engine_start`, `execute`, ...) at its own time. A W3C `traceparent` on the request continues the caller's trace.
- **Configuration:** the standard `OTEL_*` variables, listed in [configuration.md](configuration.md#diagnostics). Nothing is smolquery-specific.
- **Into HyperDX:** ship the spans into an `otel_traces` table with your collector or Vector; the table and source are in [clickstack.md](clickstack.md). smolquery does not yet take OTLP in itself.
- **Not traced yet:** buffer flushes, seals and scatter shards. A scattered query is one span on the coordinator.

### HTTP/2 is off on every listener while bandit's advisory stands

**TL;DR.** Bandit 1.12.5 has a HIGH advisory, EEF-CVE-2026-105659: on HTTP/2, a client that trickles `WINDOW_UPDATE` frames can pin a stream process forever. Bandit fixed it on its main branch on 2026-10-12 and has not released. Until it does, every listener here refuses HTTP/2, and both audits `mix ci` runs ignore that one advisory id: `hex.audit` through `hex: [ignore_advisories: [...]]` in `mix.exs`, `deps.audit` through `--ignore-advisory-ids`.

- **What changes for a client:** nothing on HTTP/1.1, which is what every documented client uses. Bandit served HTTP/2 on cleartext to a client that sent the `PRI` preface; now it does not. No edge terminates TLS, so there was no ALPN HTTP/2 either.
- **Where:** the API and web endpoints (`http_2_options: [enabled: false]` in their `http:` config), the ClickHouse edge, the VictoriaMetrics edge, the buffer nodes' hot server and the metrics listener.
- **To undo:** when bandit releases the fix, bump it, drop `--ignore-advisory-ids` from the `ci` alias and `ignore_advisories` from the `hex` key in `mix.exs`, and remove the six `http_2_options` lines if HTTP/2 is wanted back.
- **Closed in 0.24.0:** bandit 1.13.0 (2026-10-15) fixes that advisory and a second one it carried, EEF-CVE-2026-105660 (MEDIUM: an HTTP/1 absolute-form request target could set `conn.host` and `conn.port` to anything). The bump is in, and both audits run with nothing ignored. HTTP/2 stays off: no documented client uses it, and the six lines are still the switch if it is wanted back.

### A connection test reads a lake with the node's own credential (T-659)

**TL;DR.** `POST /v1/connections/:name/test` and the connections page's Test button now read a DuckLake connection the way a query job does: with the node's `SMOLQUERY_S3_*` secret loaded first. A read cluster set up as the T-650 note says no longer gets `422 connection <name> could not be opened` from the test while its queries work.

- **Before:** the probe engine held only the connection's own `s3_*` secret. A connection at a local data path has none, so the one-row read of its first table failed on the `s3://` file.
- **Now:** the probe loads the sealed tier's secret and extensions from the same place a job engine does, then the connection's own statements. A connection with its own `s3_*` fields still uses them: DuckDB picks the secret whose scope is the longest prefix of the file.
- **Postgres connections:** unchanged. They read no files.

### 0.23.0: a release names the local DuckLake data roots, for a separate read cluster (T-650)

**TL;DR.** `SMOLQUERY_FEDERATION_LOCAL_ROOTS` lets a second smolquery deployment attach a running deployment's lake as a `kind: ducklake` connection. A read cluster set up this way sees sealed data only, so it trails the writer by the writer's seal interval. Nothing changes for a deployment that sets no roots.

- **Why it was refused before:** a deployment's DuckLake stores its data path as `<data dir>/ducklake`, a local path, even when every sealed file is on S3. DuckLake refuses an attach at any other data path, and a release had no way to allow a local one, so `POST /v1/connections` answered 400 `invalid parameter: data_path`.
- **The setting:** a comma-separated list of absolute directories a `kind: ducklake` connection's local `data_path` may lie under. `/` is refused. The connection's own `s3_*` fields are refused beside a local data path, since the secret they make is scoped to that path and would never match an `s3://` file; the reader reads the files with its own `SMOLQUERY_S3_*` secret.
- **A separate read cluster:** run `api,query,web` with `SMOLQUERY_S3_*` for the writer's bucket and `SMOLQUERY_FEDERATION_LOCAL_ROOTS=/data/ducklake`, then register `{"kind": "ducklake", "host": "<writer postgres>", "database": "smolquery", "sslmode": "disable", "data_path": "/data/ducklake"}`. The reader's job engines read the writer's sealed files from S3 directly.
- **The lag:** the reader sees the writer's data as of the writer's latest seal commit. The writer's hot tier, rows acknowledged but not yet sealed, lives on its buffer nodes and is read only by the writer's own query service, so a query on the reader never sees it. On a quiet table that is about the seal interval, a minute or so; it grows whenever the writer's sealing backs up. Compaction does not shorten it, since compaction rewrites files that are already sealed. A query that needs the newest rows runs on the writer. Covering the hot tier from a reader is T-658.

### 0.23.0: the repository and image move to the `smolquery` organization

The repository is now `github.com/smolquery/smolquery`; the old URL redirects. Releases after 0.22.0 publish `ghcr.io/smolquery/smolquery`. 0.22.0 and earlier stay at `ghcr.io/chasers/smolquery`, so pinned deployments keep pulling. Point new deployments, and any image automation, at the new name.

### 0.23.0: ready for DuckDB 2.0, still on 1.5.3 (T-652 to T-656)

**TL;DR.** The engine is still DuckDB 1.5.3. These changes make the code work on 2.0 as well, so the 2.0 bump can change the pin and little else. Two things are new for a client.

- **A number past ~3.4e38 written as a literal.** DuckDB 2.0's parser can't write one into the parse JSON smolquery reads, so on 2.0 such a statement fails with "DuckDB's parse of this statement is not valid JSON …". Before, it failed with a JSON decoder error. Writing `CAST('1e308' AS DOUBLE)` works on both. On 1.5.3 nothing changes.
- **A percent `LIMIT` under scatter.** `LIMIT 10%` is now refused as `:percent_limit` on both versions. Before, 1.5.3 called it an unsupported modifier.

Internal, and nothing to configure:

- SQL that smolquery writes uses `lambda x: …`. 2.0 refuses `x -> …`.
- A locked-down query engine lets DuckLake run its own metadata `SET`s (`allowed_configs`), and `EXPLAIN ANALYZE` switches profiling on first. On 2.0, both are needed for lake reads and for analyzed plans.
- The readers of DuckDB's parse tree take the 1.5.3 shapes and the 2.0 ones, checked on 2.0.0-alpha38195 and alpha46516.

### 0.23.0: the boot step names the catalog's format before it attaches, and a stale flag is ignored (T-651)

**TL;DR.** Follow-ups to the 0.22.0 note below. Nothing changes on a catalog at DuckLake 1.0 with the flag set as that note says.

- **Boot error:** for Postgres metadata the step prepares, with the flag off, a catalog at another format now fails the boot with "its DuckLake catalog format is …" before attaching. Before, the attach went first, and DuckLake's refusal, logged as `attach_failed`, did not name the format.
- **Stale flag:** `automatic_migration` under `config :smolquery, Smolquery.Catalog.DuckLake` is now ignored, with one warning at boot. In 0.22.0 it still made every catalog engine attach with `AUTOMATIC_MIGRATION TRUE`. Set it under `Smolquery.Catalog.Migrator`, or use `SMOLQUERY_CATALOG_AUTOMATIC_MIGRATION`.
- **Swap lock on DuckDB 2.0:** the swap found Postgres metadata by DuckLake's metadata database in `duckdb_databases()`, which DuckDB 2.0 no longer lists. It now reads the lake's own path. On 1.5.3 nothing changes; on 2.0 the swap would have skipped the version-row lock.

### 0.22.0: only the boot step migrates the catalog format, and the swap checks it (T-638, T-639)

**TL;DR.** `SMOLQUERY_CATALOG_AUTOMATIC_MIGRATION` now acts only in the boot step, under its lock. A compaction swap refuses a catalog at a format it was not written for. Nothing changes on a catalog at DuckLake 1.0, the format DuckDB 1.5.3 writes.

- **Before:** with the flag on, every engine attached with `AUTOMATIC_MIGRATION TRUE`: the catalog engine and every query job, on every node. A format migration ran in whichever engine attached first, outside the boot step's lock.
- **Now:** only `Smolquery.Catalog.Migrator` attaches with it, once, holding the lock, and only when the catalog's format is not the one this release is written for. See [Catalog format upgrades](#catalog-format-upgrades).
- **Boot check:** every boot reads the catalog's format along with the pending migrations. A catalog at another format takes the lock and attaches. If the format is still another after that, the boot fails with "its DuckLake catalog format is …".
- **Swap guard:** the compaction swap writes DuckLake's rows itself, so its metadata transaction now checks the format first. On Postgres it holds the version row `FOR SHARE`, so a migration in flight makes it wait. On a mismatch the swap writes nothing and answers `{:error, {:catalog_format, found, "1.0"}}`.
- **Reader check:** the Postgrex reader's boot check also reads the format, and logs an error on a mismatch.
- **Config:** the flag is now read as `config :smolquery, Smolquery.Catalog.Migrator, automatic_migration: …`. The environment variable is unchanged. If you set it in a config file under `Smolquery.Catalog.DuckLake`, move it.

### 0.22.0: a MetricsQL query's reads run concurrently (T-633)

A query with several selectors, `a / b` or `a or b or c`, read them one after another, so a Grafana panel took the sum of its reads.

- **Now:** the edge finds every read a query needs, then runs them at once, up to `SMOLQUERY_VICTORIAMETRICS_MAX_CONCURRENT_FETCHES` (default `4`). A query takes about as long as its slowest read.
- **Answers:** unchanged. A read that depends on data, such as an `@` taken from a series, still runs when the evaluation reaches it.
- **Job slots:** each read is a query service job, and the service refuses jobs past `max_concurrent_jobs` (`8`). A read refused that way runs again once the query's other reads finish. Dashboards that refresh many panels at once see higher peaks of jobs in flight.
- **Sample budget:** a selector written twice over the same range is now read once, and counted once against `SMOLQUERY_VICTORIAMETRICS_MAX_SAMPLES_PER_QUERY`.
- **Memory:** a query holds its reads' result frames until it answers, about 16 bytes a sample, at most about 160 MB at the default budget.

### 0.22.0: `rate` and its family cost the same at any window (T-632)

A pushed `rate`, `increase`, `delta`, `irate` and the rest of the rollups read off a window's edges gave every sample a list of its window's samples. A long window paid twice: more samples, and a longer list per sample. `sum(rate(m[1h]))` over 7 d took 30 s and 10 GiB.

- **Now:** each point finds its window's first sample by an ASOF join. The cost is samples plus series × points, whatever the window. On 2.8 M samples, `rate(m[1h])` went from 22.3 s to 1.9 s.
- **More is pushed:** these rollups are now pushed at any window. Before, a window over 32 steps (`rate(m[1d])` at a 15 s step) ran in Elixir.
- **Unchanged:** the answers, and the rollups that read a whole window (`stddev_over_time`, `changes`, ...), which keep the 32-step limit.

### 0.22.0: `SMOLQUERY_JOB_MEMORY_LIMIT` sizes query job engines (T-631)

Each query job engine's DuckDB `memory_limit` was set only in compiled config, at `1GB`. `SMOLQUERY_JOB_MEMORY_LIMIT` now sets it from the environment.

- **Unset:** nothing changes. Job engines keep `1GB`.
- **Budget:** a node can run up to `max_concurrent_jobs` jobs at once, each with this limit, plus its scatter workers.
- **Scatter workers:** they take this value too, unless `SMOLQUERY_DISTRIBUTED_WORKER_MEMORY_LIMIT` is set.
- **Bad values:** the boot refuses a value that is not a number and an optional unit, such as an empty one.

### 0.22.0: each scatter shard decides the file cache against its own node (T-630)

With T-629, the coordinator decided for every shard of a scattered query, using only its own node's cache. The shards read on other nodes, so their blocks land in those nodes' caches. The coordinator never saw them, so a warmed table still counted as cold, and every auto run bypassed the cache again.

- **Now:** the coordinator sends the job's mode (auto, on, off). Each shard checks its own files against its own node's cache, and bypasses only when its own cold bytes pass `SMOLQUERY_QUERY_FILE_CACHE_BYPASS_BYTES`. Shards that share a node count together.
- **What the job reports:** a scattered job's `fileCache` is `used` when any shard read through its cache, otherwise `bypassed` or `off`.
- **Metrics:** `smolquery_query_file_cache_shards_total{decision}` counts each shard's decision. `smolquery_query_file_cache_jobs_total` counts a scattered job by its shards' combined decision.
- **During the roll:** a shard on an older node follows the coordinator's verdict, as before. A shard on a new node that gets a request from an older coordinator does the same.

### 0.22.0: a cold large scan skips the file cache, and each job can choose (T-629)

With the T-626 cache on, the first read of a large table waited on writing every cache block to the node's local disk. On the sandbox, `onebrc_v6` (1.26 GB, 7 sealed files) took 41 s cold through the cache and 15.5 s with no cache; its warm rerun took 1.7-4.5 s. Larger blocks and more fan-out made the cold read slower, not faster.

- **When the cache is bypassed:** a job whose live sealed files the cache has never read add up to more than `SMOLQUERY_QUERY_FILE_CACHE_BYPASS_BYTES` (512 MiB) reads the object store directly, at the no-cache speed. Every other job reads through the cache. A file counts as read once any block of it is cached, because the cache holds only the columns a query read; a file retired by compaction does not count for its replacement. The index the janitor rebuilds every 30 s says which files are cached, so a just-warmed table may bypass once more.
- **How a large table gets warmed:** run it once with `"fileCache": true` (the API) or File cache **on** (the query page). That run pays the cold cost and fills the cache; later runs read through it.
- **Per job:** `"fileCache": true | false` on `POST /v1/queries` and `POST /v1/jobs`, and the File cache select (auto, on, off) on the query page. The job reports `fileCache`: `used`, `bypassed` or `off`, and the page shows it as a badge. Scatter shards decide for themselves (T-630, above).
- **Metrics:** `smolquery_query_file_cache_jobs_total{decision}`.

### 0.22.0: quiet tables are compacted every minute (T-627)

A table that seals on age, not size, leaves one sealed file per seal. On the sandbox `logs.cluster` (about 110 rows a minute, three write partitions) sealed two or three files a minute of 1-30 rows each. Compaction swept every 5 minutes, so a dozen of them sat in the current hour, and every query over recent data opened each one over S3: a 60-minute histogram ending now cost about 5x one ending 15 minutes ago, on the same row count.

- **What changed:** between sweeps, every `SMOLQUERY_COMPACT_FRESH_INTERVAL_MS` (60 s), each storage node runs the hour level again for the quiet tables its last sweep found. A quiet table has a file in the current or previous hour under `SMOLQUERY_COMPACT_FRESH_BELOW_BYTES` (4 MiB). A busy table, whose seals fill by size, is not listed on the tick.
- **Cost:** one catalog listing per quiet table per minute, and up to one merge and swap each. The tick merges only files under `SMOLQUERY_COMPACT_FRESH_BELOW_BYTES`, so it rewrites at most 4 MiB a table a minute; a file past that waits for the 5-minute sweep, as before.
- **Watch:** each swap can conflict with a seal of the same table (T-573). `smolquery_compaction_conflicts_total` counts them; `smolquery_compactions_total{result}` and `smolquery_compaction_lane_microseconds_total{lane="fresh"}` show the tick's work.
- **Off:** set `SMOLQUERY_COMPACT_FRESH_INTERVAL_MS=0`.

### 0.22.0: an optional shared read cache for query engines (T-626)

Each query job runs on its own DuckDB engine, which stops when the job ends, and DuckDB's caches stop with it. So every job read again from S3 the files and Parquet footers the previous job had just read. A dashboard's second query was as cold as its first. On the sandbox, a HyperDX page spent 1,981 ms in DuckDB with a fresh engine per query and 548 ms with the caches kept.

- **What it is:** `SMOLQUERY_QUERY_FILE_CACHE_DIR` turns on a node-local on-disk cache. Every job and shard engine loads the `cache_httpfs` DuckDB extension and caches sealed-tier byte ranges in that directory. The engines stay private; only the cached bytes are shared. The hot tier is never cached.
- **Off by default.** Turn it on per deployment. The kind overlay turns it on.
- **The bound:** `Smolquery.QueryService.FileCache` keeps the directory under `SMOLQUERY_QUERY_FILE_CACHE_MAX_BYTES` (2 GiB), deleting the oldest blocks every 30 s. The extension itself bounds the cache only by free disk space, which on an `emptyDir` is the node's disk. Give the cache its own volume, for example an `emptyDir` with a `sizeLimit` above the cap, so a sweep's 30 s lag cannot fill `/data`.
- **The extension** is a DuckDB community extension. The image installs it at build time, so no pod downloads it. The image pins the DuckDB version, not the extension's build: a rebuild takes whatever the community repository built for that version. A deployment that builds its own image must install it too, or switch the cache off.
- **Cold reads:** the extension splits a read into 512 KiB block requests, at most 8 at once per read, so the first read of a file can make about 3x the S3 requests it did before. Measure a dashboard's first and second query before and after turning it on.
- **Memory:** cache hits are served through the kernel's page cache. When you watch a query pod's memory, read `smolquery_memory_cgroup_bytes{kind="file"}` (reclaimable) apart from `kind="anon"`.
- **Metrics:** `smolquery_query_file_cache_bytes`, `smolquery_query_file_cache_evicted_bytes_total`, `smolquery_query_file_cache_evicted_files_total`.

### 0.22.0: query latency buckets reach 60 s (T-625)

The query series of the HTTP edges' latency counters now use their own `le` bounds: `smolquery_api_request_microseconds_bucket{route="query"}` and the ClickHouse and VictoriaMetrics `..._request_microseconds_bucket{kind="query"}`. The bounds are 50, 100, 250, 500 and 750 ms, 1, 1.5, 2, 3, 5, 7.5, 10, 15, 20, 30 and 60 s.

- **Why:** the old bounds had only 2.5 s and 10 s above 1 s, so `histogram_quantile(0.99, ...)` read any query tail past 2.5 s as about 9.7 s, and nothing past 10 s at all. A VictoriaMetrics query stops at `max_query_duration_ms` (30 s), and an API query runs to its `timeoutMs`, 60 s by default. A ClickHouse query past 60 s counts only in `+Inf`, so a quantile reads it as 60 s.
- **Series:** each query series gains 8 `le` values (16 bounds instead of 8). Every other route and kind keeps 5 ms to 10 s.
- **Dashboards:** `histogram_quantile` over `sum by (le)` keeps working for one route or kind. Filter or group by `route` or `kind` first: a `sum by (le)` across them now mixes the two bound sets for good, and its quantile is rough. While old and new pods both report, and for one rate window after the last old pod is gone, a `sum by (le)` mixes the two bound sets, and a quantile over it is rough.

### 0.22.0: sockets to a replaced pod close in seconds (T-613, T-614)

- **gen_rpc:** a node's clients to a peer are killed when distribution reports the peer down, and a channel that times out is probed and redialed if it is dead (T-613). Nothing to configure.
- **Buffer manifest reads (`HotClient`)** close a socket to a dead peer after 15 s: a 15 s `TCP_USER_TIMEOUT`, with keepalive probing an idle socket every 5 s after 5 s idle. Before, a pooled connection to a replaced buffer pod stayed in the pool and failed one seal per connection, each after the full 30 s receive timeout, about once a minute. Tune with `SMOLQUERY_PEER_TCP_USER_TIMEOUT_MS` and `SMOLQUERY_PEER_TCP_KEEPALIVE_IDLE_S`.
- **Pod sysctls:** every smolquery StatefulSet in `deploy/` now sets `net.ipv4.tcp_keepalive_time` 5, `net.ipv4.tcp_keepalive_intvl` 5 and `net.ipv4.tcp_keepalive_probes` 2 in its pod `securityContext`. They are Kubernetes safe sysctls from **kubelet 1.29**; an older kubelet rejects the pod with `SysctlForbidden`, so check the node version before you roll this out, or drop the block. Pod Security admission rejects them too in a namespace whose `pod-security.kubernetes.io/enforce-version` is pinned to `v1.28` or older, and a policy engine (Gatekeeper, Kyverno) with its own sysctl allowlist may need them added. A pod with `hostNetwork: true` cannot set `net.*` sysctls at all. They set the keepalive timers for every socket in the pod that has `SO_KEEPALIVE`, which is how gen_rpc's own client sockets get a bound. The other sockets that pick them up are Finch's pooled HTTP connections (object storage) and the libpq connections DuckDB's `postgres` and `ducklake` extensions open to the catalog. A peer that answers nothing at the TCP level for 15 s now closes those idle connections too, and they reconnect when next used. A slow peer still acknowledges probes, so it is not affected. Erlang distribution and Postgrex connections set no keepalive and keep their own behaviour. Outside Kubernetes, set the same values with `sysctl` on the host or in the container's network namespace.
- See [When a peer dies without closing its sockets](#when-a-peer-dies-without-closing-its-sockets) for every connection's bound.

### 0.21.0: federated DuckLake connections (T-610)

You can register another DuckLake as a connection and query it: `"kind": "ducklake"` on `POST /v1/connections`, or the kind selector on the connections page. It takes the lake's Postgres metadata database, its data path and optional S3 credentials, sealed like a password. The lake attaches read-only at its data path, and a query reads it as `name.schema.table`, alone or joined with smolquery tables. See [api.md](api.md). A lake is its sealed files: another smolquery deployment attached this way is read as of its latest seal, never its hot tier, so it trails that deployment by its seal interval (T-650, T-658).

- **The catalog migration `20261001100000`** adds `kind`, `options` and `storage_secret` to `smolquery_connections` (`ADD COLUMN IF NOT EXISTS`). The boot step below applies it. A lake the step doesn't prepare (SQLite, or the cases listed below) gets the same columns from its bootstrap.
- **Mixed versions:** create and edit DuckLake connections only after every pod runs 0.21.0. A pre-0.21 pod reads a DuckLake connection as a Postgres one, so a query it plans against one fails, and an edit made through it resets the kind. Postgres connections work on both versions throughout.
- **Local data paths** are refused unless they sit under a root in `config :smolquery, Smolquery.Federation, local_roots: [...]`, which is empty by default; a release sets it with `SMOLQUERY_FEDERATION_LOCAL_ROOTS` (T-650). `s3://` paths always work.
- **Trust:** DuckLake reads an attached lake's files itself, and the query engine's lockdown doesn't restrict those reads. A lake's catalog decides which files a query reads, and an entry can be an absolute path anywhere the node can open. Register only lakes whose catalog you trust as you trust this deployment. Registering one takes the credential key, as it does for Postgres.

### 0.21.0: catalog reads over Postgrex, and a boot step that migrates the catalog database (T-608, T-609)

**TL;DR.** With Postgres metadata, this release reads the catalog over Postgrex instead of DuckDB's postgres extension (T-608). It also adds a boot step that brings the metadata database up to date before any service starts (T-609). Roll it out like any release. The first pod to boot builds three indexes, and the others wait for it. Check the prerequisites below first. SQLite lakes see no change.

**What happens on the first boot.** Every node runs `Smolquery.Catalog.Migrator` before the cluster and the services start:

1. It takes a fleet-wide advisory lock. Other booting nodes poll every 500 ms until it's free.
2. It attaches the lake, so DuckLake creates or upgrades its own tables as it always has. `SMOLQUERY_CATALOG_AUTOMATIC_MIGRATION` still applies.
3. It runs the catalog migrations and records them in `smolquery_schema_migrations`:
   - `20260930110000`: smolquery's own tables: the table-option side tables, `smolquery_retention` and `smolquery_ring_config`. On an existing database these already exist, so nothing changes and the version is only recorded.
   - `20260930120000`: three indexes on DuckLake's tables, built `CONCURRENTLY`: `smolquery_data_file_table`, `smolquery_file_column_stats_table` and `smolquery_column_table`. Seals and compactions keep committing while they build. The build takes time in proportion to `ducklake_file_column_stats` (hundreds of thousands of rows on the sandbox: seconds).

Later boots read `smolquery_schema_migrations`, find nothing pending, and neither lock nor attach. When clustering is on, the step also applies `20260930110000` to the database `Smolquery.Cluster` connects to, for `smolquery_ring_config`. That's the lake's own database whenever both come from `CATALOG_DATABASE_URL`, so it finds the migration already recorded. A node waiting for the lock logs "waiting for another node to prepare the catalog metadata database" every ten seconds.

**Prerequisites. Check them before rolling:**

- **Session-level connections.** The advisory lock is a session lock. A PgBouncer (or similar) in transaction or statement pooling mode between the pods and Postgres breaks it. Point `CATALOG_DATABASE_URL` at Postgres directly, or at a pool in session mode.
- **Privileges.** The catalog role must be able to create tables in `public` and create indexes on DuckLake's tables. The role DuckLake has been using owns them, so this holds unless ownership was changed by hand.
- **The connection must be one Postgrex can make as libpq does.** That means a TCP `host`, a `dbname` and a `user`, with `sslmode` `disable` or `require` if set. `CATALOG_DATABASE_URL` always produces this. A hand-written `SMOLQUERY_CATALOG` without a host, with a socket path, or with another `sslmode` isn't prepared by the boot step and gets no Postgrex reader. It works as before this release: DuckDB reads, the per-connection `CREATE TABLE IF NOT EXISTS` bootstrap, and no indexes. The same holds for a service given its own `catalog:` override.
- **The ring store checks its table, and no longer creates it.** Its `setup/1` looks the table up through its connection's `search_path`, as its queries do. A cluster role whose `search_path` leaves out `public` gets `{:error, {:missing_table, "smolquery_ring_config"}}` and retries.
- **Startup probes.** A pod isn't ready until its boot step finishes. On the first rollout, give the startup probe room for the index build plus the other pods' turns on the lock.

**A boot step that fails fails the boot.** The pod exits and restarts, and its log says "the catalog metadata database could not be prepared" with the reason. A pod that can't create its tables would otherwise fail later, on its first catalog read or ring change, and less clearly.

**Mixed versions during the roll are safe.** Old pods keep running their `CREATE TABLE IF NOT EXISTS` bootstrap, which finds the tables in place. They never look at `smolquery_schema_migrations` or the new indexes.

**The Postgrex reader** answers `current_snapshot`, `schema_version`, `table_schema`, `registered_through`, `segment_stats` and `segment_files`:

- Each role that opens a lake keeps a pool of `SMOLQUERY_CATALOG_READER_POOL_SIZE` connections (4). Count them against Postgres's `max_connections`: roles per pod × pool size × pods.
- At boot it reads the latest snapshot once. A failure there logs "catalog reader ... cannot read the catalog" at error level.
- A read that fails is an error, as a DuckDB read failure always was. There is no silent fallback.
- `SMOLQUERY_CATALOG_READER=false` sends every read back through DuckDB without a redeploy of anything else.
- `smolquery_catalog_statements_total{kind="postgrex"}` counts its reads.

**Verify after the roll:**

```sql
SELECT version FROM smolquery_schema_migrations ORDER BY 1;
-- 20260930110000, 20260930120000, 20261001100000

SELECT c.relname, i.indisvalid FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
 WHERE c.relname LIKE 'smolquery\_%\_table';
-- three rows, all true
```

- One pod logs `catalog migrations applied: [...]`. No pod logs "could not be prepared" or "cannot read the catalog".
- Query planning's `resolve` and `snapshot` spans drop to milliseconds.
- Performance Insights no longer shows `ctid`-range `COPY`s of `ducklake_file_column_stats` or `ducklake_snapshot` from the query tier.

**Rolling back** to a release before this one needs nothing. Old releases ignore `smolquery_schema_migrations` and the three indexes, and the indexes only make DuckLake's own reads cheaper. To remove them anyway: `DROP INDEX CONCURRENTLY` each, then `DROP TABLE smolquery_schema_migrations`. The next boot of this release rebuilds both.

### The web UI no longer falls back to long polling (T-468)

The LiveView socket used to switch a tab to HTTP long polling whenever a WebSocket took more than 2.5 seconds to open, which is routine after a laptop wakes from sleep and Wi-Fi comes back. phoenix.js closes the still-connecting socket (the console shows "WebSocket is closed before the connection is established"), swaps the transport, and never tries the WebSocket again until a full page load. Long polling cannot survive a sleep: its server-side session dies after 15 seconds without a poll, so every later wake-up got a `410 Gone` and the "Something went wrong!" flash, with nothing in the server log because an idle shutdown is a normal exit. With three web pods and no session affinity, each poll also depended on a PubSub hop to the owning pod.

The fallback is off: a tab stays on the WebSocket and phoenix.js keeps retrying it after a slow open. What an operator sees change: a proxy or network that blocks WebSockets outright now shows the reconnect flash instead of quietly degrading to long polling, so the load balancer in front of the web pods must pass WebSocket upgrades. The `/live/longpoll` route still exists on the server for a client that asks for it explicitly. A wake-up still shows the flash for the seconds the WebSocket takes to reconnect; that is a real reconnect, and its wording is a separate task.

### The cluster page shows each node's version and commit (T-465)

Every push to `main` ships an image tagged by commit, and most do not bump the version, so the cluster page's node table now has a Build column: the node's own version and the git commit it was built from, read from each node over RPC. The image bakes the commit in as `SMOLQUERY_GIT_SHA` from the `GIT_SHA` build argument, which `release.yml` and `scripts/kind-up.sh` pass; a node built without it shows its version alone, and one running a release older than this shows a dash until it is rolled.

### Compaction screens candidates by the catalog's file sizes, and a catalog call that exits is an error (T-463, T-464)

The compactor used to read every owned segment's Parquet footer on every sweep to find the undersized ones. With the engines no longer caching file reads (T-461) that was two store requests per file per sweep on tables with nothing to compact. It now lists a table through `Catalog.segment_files/3` and skips any file DuckLake already sizes at or above `compact_below_bytes`; footers are read only for the candidates, which is still where a corrupt file first fails. A sweep over a table with nothing undersized issues no per-file store reads.

Separately, every DuckLake catalog call that times out or finds its connection gone now answers `{:error, %Smolquery.Engine.CallExited{}}` instead of exiting its caller, so a busy catalog connection fails one retention, GC or compaction sweep instead of crashing the sweeper and, for GC, its grace-period bookkeeping. Nothing to configure.

### Long-lived engines keep no file cache (T-461)

DuckDB's external file cache, on by default since 1.3, keeps a per-path entry
for every file an instance has ever read, and memory pressure evicts only an
entry's buffers, never the entry. Every encode ends by reading the unique
staged file it just wrote; every merge reads each hot file once; every swap
reads a new file's footer once; every segment is eventually compacted or
retired. On a long-lived engine the cache therefore only grows: its buffers
filled the write engines to their memory limit (the `duckdb_memory()` "fill"
on a buffer pod) and its entries grew outside every accounting — 2.5 GiB in
fourteen hours of flat backlog on the sandbox's buffer pods, after T-452 had
already returned jemalloc's pages. Every `Smolquery.Engine` — the buffer
write pool, the storage merge, compaction and catalog engines, and the query
planner's catalog engine — now starts with `enable_external_file_cache =
false`; a query's job engine dies with its query and keeps DuckDB's default.
Nothing to configure. On an upgraded pod, RSS tracks its tracked state; on
one still running the old release, `SELECT count(*) FROM
duckdb_external_file_cache()` on any write engine counts the dead entries.

### A retire is O(claim), and replies before its maintenance (T-459)

A partition holding 140,000 unsealed entries could not drain: the storage node's
seal succeeded, and the `:retire` call that stamps the entries timed out, 161
times in two hours, so the same claim was re-sealed forever. Inside that call,
retiring one member of a claim looked its siblings up by scanning every entry
of the table with its stats — about a gigabyte copied out of ETS per retire at
that depth — then re-derived every live claim with another scan, and then ran
the maintenance the retire made due (the grace reaper's drop with its own
replication round, a log compaction that rewrites the whole manifest, the next
claim) before replying, all against a 5 s budget the endpoint never widened.
The siblings now come from the live-claim cache and leave it by name, the
maintenance runs on a message behind the calls already waiting, the retire's
replication round runs before it takes the log so the group commit never waits
on it, and the call waits `control_timeout_ms` (15 s), the budget the sealer's
transport already waited, answering a named error rather than an exit past it.
Buffer-side only; no protocol change.

### A buffer node refuses commits once its unsealed backlog is too deep to survive (T-457)

A buffer node accepted commits at whatever rate a client sent them, however
far behind its sealing was. One stalled seal path grew a node's hot manifest to
331,000 unsealed entries, and the boot peak of adopting a backlog scales with
it at roughly 15 KB per entry: buffer-2 needed 7,666 MiB to adopt on boot, could
not inside 4 Gi, and crash-looped instead of running the heal that would have
drained it. The limit was raised to 6 Gi and then 8 Gi in one day and the
backlog outgrew each. Every node now keeps its unsealed entries and bytes as
O(1) counters and refuses a commit with a retryable 429 (`retry-after: 5`,
naming the table and the depth) once the count reaches
`SMOLQUERY_BACKLOG_MAX_ENTRIES` — derived from the container's cgroup memory
limit so a node can always adopt what it holds, `200000` without one — or the
bytes reach `SMOLQUERY_BACKLOG_MAX_BYTES` when set. The valve is on ingest
only: sealing keeps draining a node that refuses, and replicated shipments are
never refused, though a shipped copy counts toward the follower's depth (it is
memory at its next boot), so a node can pass its ceiling by what its owners
ship it; size the ceiling to the replication factor if the copies are the
larger share. `smolquery_buffer_unsealed_entries`, `_bytes` and
`_entries_limit` are on `GET /metrics`; alert on the ratio well before one.
The ceiling is on the `buffer shape:` boot line. Clients that retry on 429
need no change; ones that treat 429 as fatal now lose a batch a full node
would previously have taken and later died holding.

### Compaction takes its own catalog connection, and backs off when it fails (T-458)

A storage node's catalog engine now carries two connections: one for seal
commits, retention and GC, and one the compactor alone commits through. The
compaction swap holds a connection for as long as DuckLake takes to read the
merged file's footer, and on the sandbox that was minutes per attempt, on
repeat: `SELECT 1` on the shared connection waited 34.77 s while every seal's
catalog call timed out at 30 s, so a compacting node could not seal and the
buffer backlog it existed to drain grew instead. Separately, a table whose
compaction fails now waits `SMOLQUERY_COMPACT_BACKOFF_BASE_MS` (default ten
minutes, two sweeps) before the sweep looks at it again, doubling per
consecutive failure up to `SMOLQUERY_COMPACT_BACKOFF_MAX_MS` (four hours);
`smolquery_compaction_backoffs_total` counts the deferrals and the log
escalates to an error at five in a row. A swap that loses its catalog commit to
a concurrent seal (`:commit_conflict`) is not such a failure: it waits one
compaction interval (`compact_interval_ms`, five minutes) and never counts toward the backoff (T-595);
`smolquery_compaction_conflicts_total` counts those, and the log warns from the
third in a row. Both are storage-side; no protocol
changes. One more DuckDB connection per storage pod.

To see where compaction time goes (T-603):

- `smolquery_compaction_lane_microseconds_total{lane}` over wall time is each
  lane's share of a storage pod, listing, footer sizing and planning
  included. The hour lane runs first every sweep; the span lane gets at most
  `SMOLQUERY_COMPACT_SPAN_BUDGET_MS` to start merges.
  `smolquery_compaction_microseconds_total{result,level}` is the part spent
  in planned merges.
- `smolquery_compaction_listed_files` and `smolquery_compaction_listed_files_max`
  are the live files across all tables and in the largest table at the last
  sweep. Metrics carry no table label, so which table is largest is in the
  catalog (`segment_stats`); a max that only grows is a table falling behind.
- `smolquery_compaction_lane_tables{lane="span",state}` counts the tables the
  span lane left `waiting` (budget spent) or `cooling` (backing off span
  failures) at the last sweep.
- `smolquery_compaction_spill_free_bytes` is the free space on the spill
  filesystem at the start of each sweep.
- A `compaction span level of ... learned N bytes a row` warning says a span
  merge failed and the table's groups are sized from its measured cost from
  now on.

The merges that failed were OOMs under a configured
`SMOLQUERY_STORAGE_COMPACT_MEMORY_LIMIT` of 512 MiB in a 6 Gi container whose
derived quarter is 1536 MiB. That override predates T-452, when storage pods
held 3.7–4.2 GiB; they now hold about 1 GiB, so unset it and let the quarter
derive. The boot log prints the derived value beside a configured one.

### The hot read is lazy for files with column ids (T-453)

The planner's view reads each group of same-id micro-segments with a plain
`read_parquet([...])`, no `union_by_name`: DuckDB binds the schema from the
first file and opens the rest as the scan reaches them, so a `LIMIT` over a deep
hot tier stops after a handful of files for every statement shape, and a full
scan no longer pays every footer up front (`bench/results/planner.md`: a
`WHERE … LIMIT 10` over 8,000 hot files 3.8 s → 0.4 s, a `count(*)` 51 s → 7 s).
Files written before column ids (PL-62) still read by name, eagerly; T-455
removes that path, after which a pre-id hot file fails the query with a clear
error rather than being read.

### DuckDB returns the encode's pages: allocator_background_threads on by default (T-452)

Every DuckDB instance now opens with `allocator_background_threads = true`, and
`Smolquery.Allocator` re-asserts it every second: the flag is one per OS
process, and libduckdb forces it off whenever any instance closes — a query
pod closes a job engine per query — so a `SET` at boot alone would be undone
within seconds.
Measured in `bench/results/buffer.md`: after six bursts of four concurrent 94 MB
encodes a buffer process settled 1.1–1.5 GiB above its start without it and
~50–90 MiB above with it, at the same wall time — the pages jemalloc kept were
the buffer pods' steady anon climb (T-451). The burst's own peak is unchanged,
so `encode_transient_bytes` on the shape line still sizes the container. One
background thread for the process. `SMOLQUERY_ALLOCATOR_BACKGROUND_THREADS=false`
turns it back off.

### Memory on /metrics, and the encode budget on the shape line (T-451)

The buffer pods' OOM kills were not root-caused in place: nothing at rest
predicted them, and the number that kills a pod — what the cgroup charges the
container — was readable only by hand inside it. Every node now publishes
`smolquery_memory_cgroup_bytes{kind}`, `smolquery_memory_cgroup_peak_bytes`
(the highest charge of the last 60 s, so a 15 s scrape still sees a spike),
`smolquery_memory_cgroup_limit_bytes`, the kernel's cumulative
`smolquery_memory_cgroup_events_total{kind="max|oom_kill"}`, the resident set
and the BEAM's split on `GET /metrics` (`Smolquery.MemoryMetrics`, sampling
every 250 ms). Point the scraper at the metrics listener of every buffer pod;
alert on `rate(smolquery_memory_cgroup_events_total{kind="max"}[5m]) > 0`.

Separately, `bench/results/buffer.md` sized one candidate: one commit's
DuckDB encode peaks near three times its NDJSON body, outside DuckDB's and the
BEAM's own accounting, and `encode_concurrency` of them run at once — 94 MB
commits four at a time are ~1.1 GiB per burst, retained by the allocator
afterwards. The buffer shape line now prints `encode_transient_bytes` and warns
when it exceeds a quarter of the container's limit; lower `flush_max_bytes` or
`encode_concurrency`, or raise the limit, until it does not.

### Claim retries back off, and a diverged follower claim heals (T-450)

A follower holding every id of an owner's claim under a claim the owner never
froze used to refuse that claim identically on every attempt, and the owner
re-attempted on every flush — three to six times a second on the sandbox, for
over ten minutes, with no path out. The owner now releases the follower's
claim and applies its own, the same way a diverged *release* has healed since
T-297; a follower claim holding ids the owner already sealed still fails
loudly, naming them. Independently, a failed claim now waits before the next
attempt — 250 ms, doubling per consecutive failure up to `seal_retry_ms`
(default 30 s) — so a refusal nobody anticipated costs one warning per
interval, not one per flush. Both are owner-side; no protocol changes.

### The query planner tells the buffer its snapshot (T-328)

Each whole-manifest read now carries `?snapshot=S`, and the buffer reduces the
entries whose seal `S` already holds to `id`, `sealed_at` and `claim_keys`. The
order of a rollout does not matter. A buffer node from before this release
ignores the parameter and answers every entry whole, which costs bytes and
nothing else, and a query node from before it never asks. The saving needs both
buffer and query nodes on this release.

A new warning, `hot manifest stamp and catalog disagree`, means an entry outlived
`SMOLQUERY_SNAPSHOT_KEEP_MS` or the catalog was restored from a backup. The query
still answers, at the old cost, so look at why the reaper has not removed the entry.

### The query planner reads the hot manifest without stats when it cannot prune (T-449)

A plan with no WHERE conjunct and no Top-N bound on a table now fetches that
table's manifest as `GET …/manifest?stats=false`, and an unordered, unfiltered
`LIMIT n` reads only the newest micro-segments that hold n rows. Both are
query-side; the one protocol change is the query parameter. A buffer node from
before this release ignores it and answers with the stats, so a mixed-version
rollout costs bytes and nothing else — upgrade buffer nodes to get the saving.
The table page's preview of a table with a deep seal backlog went from
seconds per thousand hot files and a gigabyte of BEAM memory per query to
milliseconds; it was what OOMKilled the sandbox's query pods.

### Column changes, column ids, and materialized columns (0.19.0)

Tables can now add and drop columns (`POST`/`DELETE .../columns`, or `ALTER
TABLE` on either edge) and carry `MATERIALIZED` columns ([api.md](api.md#ddl),
[api.md](api.md#materialized-columns)). Three things change for an operator.

- **Every file is read by column id** (PL-62). A file this release writes
  stamps its column ids; a file written before it carries none and is read by
  name — in the sealed tier as of the snapshot it was registered at, which is
  exact, and in the hot tier plainly, until it seals. The one rule that
  leaves: after deploying, **wait one seal cycle before re-adding a name you
  dropped earlier**, so no unstamped micro-segment still carries the old
  column. Compaction rewrites the sealed tier with ids over time; nothing has
  to be run by hand.
- **Buffer nodes attach the metadata database** (T-439). The buffer confirms
  a batch's column ids against the catalog before writing them — one
  `schema_version` read per micro-segment — so a buffer-only node now needs the
  same reach to `SMOLQUERY_CATALOG` / `CATALOG_DATABASE_URL` that a storage
  node has. It resolves the same configuration every other role does; a node
  whose configuration names no metadata database runs without the check and
  logs nothing, so a bare test peer still boots. One more DuckDB instance per
  buffer node, with the catalog attached, carrying `catalog_connections`
  (default 4) connections so a node's tables do not queue their flushes
  behind one another's check.
- **Every ingest node hears a column change at once.** A change broadcasts
  cluster-wide over `Smolquery.PubSub` and drops the table from every ingest
  schema cache; `schema_cache_ttl_ms` is only the backstop for a node the
  broadcast does not reach. The buffer's id check is what makes even that
  case safe: a stale write is refused and retried, never stored under the
  wrong column.

There is no privilege split between reading and changing a table: the API
key, or the wire password, that can `SELECT` can `ALTER TABLE`. Rolling
order does not matter for this release; a new query node's `ALTER` is
readable by an old node the moment the catalog commits it, and an old node
that never heard of ids reads every file by name, as it always did.

### The Polars flush writer is gone (PL-57)

`SMOLQUERY_FLUSH_WRITER` is no longer a setting. DuckDB writes every flush,
which was already the default. A deployment that still sets it to `duckdb`
boots with a warning: unset it. A deployment that still sets it to `polars`
fails the boot with a message that names this note, because its writer would
change under it. Nothing else changes for a deployment that never set it.

A deployment that had pinned `polars` has a rollout order. A new ingest node
always forwards NDJSON bytes; an old buffer node on `polars` refuses them, and
the new node answers `503 UNAVAILABLE` for that table until the buffer node is
upgraded. Roll the buffer nodes first, then the ingest nodes, and the window
closes. No data is lost in the window: the request is refused, not dropped.

### Per-table partition counts (T-304)

The release that ships T-304 lets a table raise its own write-partition
count with `PATCH {"partitions": N}`. A query node on an older release
ignores catalog counts. It expands only `SMOLQUERY_WRITE_PARTITIONS`
partitions, so it answers short while upgraded ingest nodes fill more.

**Do not raise a table's count until every node runs this release.**

### Claim release and the retire fence (T-294)

**Roll storage nodes before buffer nodes** during the one rollout that
ships T-294. The release fences retirement on the claim's keys. A sealer
from the previous release retires without keys, and a keyless retire skips
the fence. An old storage node's in-flight seal attempt can therefore still
stamp a since-released claim's entries sealed — the exact pre-fix exposure.
The window ends when the last old sealer drains. With storage rolled first,
a claim released by a new buffer never has an old sealer's attempt
outstanding.

### Release tombstones (T-386) and owed replica drops (T-390)

The rollout that ships T-386/T-390 adds four manifest-log record types
(`tombstone`, `reconciled`, `drop_owed`, `drop_settled`) and a `:reconciled`
replica mutation. New code reads old logs; old code refuses a new log's
records, so **do not downgrade a buffer node past this release once it has
released an oversized claim or compensated a failed replicated flush**. An
old replica refusing the `:reconciled` mutation costs a retry interval per
attempt until the rollout completes. A release or a compensation logged by
the previous version leaves no tombstone and no owed drop; those keep the
pre-fix exposure and close as they drain.

### Web role credentials (0.7.1)

From 0.7.1, the `smolquery-env` Secret must hold three values for any pod
whose roles include `web`:

- `SMOLQUERY_WEB_USERNAME`
- `SMOLQUERY_WEB_PASSWORD`
- `SMOLQUERY_SECRET_KEY_BASE`

A web pod without them **refuses to boot**. That boot failure stops the
pod's other roles too. Push the secrets before you roll the image.

## Reading the catalog's cost (T-549)

Every query opens with reads of the lake's metadata — the current snapshot, the table's schema, its files and their stats — and each of those is a DuckLake transaction against the metadata database, through DuckDB's postgres extension when the database is Postgres. On the sandbox one such read measured 230 to 440 ms (T-548), and the statement was not why: the table is small and the instance idle. The cost is round trips, and two sets of counters say where they go.

**In the app**, on `/metrics`:

- `smolquery_catalog_ops_total{op,result}`, `smolquery_catalog_op_microseconds_total{op,result}` and `smolquery_catalog_op_microseconds_bucket{op,result,le}` — one per `Smolquery.Catalog` call. `op` is the callback, so `current_snapshot`, `table_schema`, `registered_through`, `segment_files` and `segment_stats` are what a query pays before it plans, and a distributed query reads `segment_files` once more per shard, so that op does not divide by queries; `register_segments` and `replace_segments` are what a seal and a compaction pay.
- `smolquery_catalog_statements_total{kind,result}`, `smolquery_catalog_statement_microseconds_total{kind,result}` and `smolquery_catalog_statement_microseconds_bucket{kind,result,le}` — one per statement or transaction the DuckLake catalog sent its engine. Statements over ops is how many statements one op costs; the statement latency is the closest in-app proxy for one DuckDB transaction against the metadata database.
  `kind` is `query` or `transaction`, plus the compaction swap's parts: `stage` (DuckLake registering the merged file into the hidden twin table), and `move` and `commit` (the one metadata transaction that moves it onto the table and retires the inputs, counted inside its `transaction`). A `move` that failed on `ducklake_snapshot_pkey` lost the snapshot key to a concurrent commit and was rebased (T-600).
- `smolquery_catalog_commit_attempts_total{attempt,result}` — one per attempt at a DuckLake commit, `attempt` 1 to 5. `result="conflict"` is a retried conflict (every one is also an info log line); a conflict at `attempt="5"` is one the commit gave up on, answering `:commit_conflict`.

**On Postgres**, which is the only place DuckDB's own round trips are visible: enable `pg_stat_statements` on the catalog instance (`shared_preload_libraries` in the parameter group, then `CREATE EXTENSION pg_stat_statements` once) and read calls and mean time by normalised statement. The transaction begins, the postgres extension's `pg_catalog` discovery and DuckLake's own metadata reads each show up as their own rows:

```sql
SELECT calls, round(mean_exec_time::numeric, 2) AS mean_ms, left(query, 100) AS statement
  FROM pg_stat_statements
 ORDER BY calls DESC
 LIMIT 40;
```

Calls per second there over `smolquery_catalog_statements_total` per second here is the round trips one app statement costs. RDS Performance Insights shows the same by SQL without a parameter-group change. For a one-off on an engine, `SET pg_debug_show_queries = true` prints every statement the extension sends.

**The control** (T-552): the ring configuration store is the one place Elixir reaches the same database directly, over Postgrex, and its `RingEpoch` and `ExpectedNodes` pollers read it about once a second per buffer node. `smolquery_config_store_ops_total{op,result}`, `smolquery_config_store_op_microseconds_total{op,result}` and `smolquery_config_store_op_microseconds_bucket{op,result,le}` count those, one per `setup`, `fetch`, `ensure` or `advance`. Postgrex emits no per-query telemetry, so that span is the only clock on the statement; DBConnection's one event, a failed pool checkout, is `smolquery_catalog_database_checkout_errors_total{reason}`, and it counts every Postgrex pool on the node, the node-discovery connections of `libcluster_postgres` included, which are otherwise unmeasured (a `NOTIFY` per heartbeat and a `LISTEN`). A read that measured 0.3 ms this way measured 11.6 ms as `Catalog.schema_version/1` through DuckDB, on the same pod against the same instance. The ratio is one expression, continuously:

```promql
(sum(rate(smolquery_catalog_statement_microseconds_total{kind="query",result="ok"}[5m]))
   / sum(rate(smolquery_catalog_statements_total{kind="query",result="ok"}[5m])))
/
(sum(rate(smolquery_config_store_op_microseconds_total{op="fetch",result="ok"}[5m]))
   / sum(rate(smolquery_config_store_ops_total{op="fetch",result="ok"}[5m])))
```

It moves when the extension, the DuckDB version or the instance changes. Two limits: the store runs on buffer nodes while the catalog ops that matter run on query and storage nodes, so it is a sound latency baseline for the same database and VPC but not a same-pod control; and the expression already keeps to reads that answered: `advance` writes, `ensure` is two round trips, and a call that timed out is not a measurement of the database.

## Sizing write partitions

**Size the partition count for seal drain, not for ingest spread.** Sealing
is the slow stage: each partition seals one claim at a time, so one
partition's seal throughput caps that partition's sustainable ingest.

A raise helps sealing twice:

- It multiplies concurrent seals. One table can seal on
  `min(P, N) × max_concurrent_seals` slots.
- It divides each partition's ingest, so each seal claim is smaller.

Ingest does not need the extra split. The extra split does not hurt it.

Two ways to raise the count:

1. Raise one backed-up table online: `PATCH {"partitions": N}` (T-304).
2. Raise the fleet default: set `SMOLQUERY_WRITE_PARTITIONS` and roll the
   fleet.

Costs rise with the count. Each partition adds a `TableBuffer`, a manifest,
a claim, and one hot-manifest fetch per manifest URL on every plan that
touches the table. Smaller per-partition flushes also dilute group commit.
The cap is **64**.

Compaction does not use partitions. It shards on `{table, bucket}`
(`SMOLQUERY_COMPACT_BUCKET_MS`), so its throughput scales with bucket width,
storage pod count, and the compaction engine's resources. The other seal
levers are `max_concurrent_seals`, the storage memory limits, and pod count.

## Catalog format upgrades

Two versions must agree for a node to run:

- The **catalog format** lives in the shared metadata database. DuckLake
  stamps it into the metadata tables.
- The **extension version** ships in the image, inside the pinned DuckDB
  driver.

A node can attach a catalog only when its extension supports the catalog's
format. Most DuckDB pin bumps keep the format. A pin bump that raises the
format is a hard barrier (the 0.4 → 1.0 raise arrived with DuckDB 1.5.3).
A rolling upgrade cannot run nodes on both sides of that barrier.

### What each mismatch does

- **New extension, old catalog**: the node refuses the attach. The node
  crash-loops at boot. Nothing changes. This is the default behavior. It is
  an interlock: the rollout halts visibly before an irreversible change.
  Old pods keep serving. Rollback is a redeploy of the old image.
- **Old extension, migrated catalog**: every catalog operation fails. The
  only recovery is a restore of the metadata database from a snapshot.

### The migration flag

`SMOLQUERY_CATALOG_AUTOMATIC_MIGRATION=true` turns the refusal into a
migration. Only the boot step migrates (`Smolquery.Catalog.Migrator`,
T-639). The first node with the new image takes the step's advisory lock
and attaches once with `AUTOMATIC_MIGRATION TRUE`. That rewrites the shared
catalog to its format, in place, in one metadata transaction. Nodes booting
at the same time wait on the lock, then find the catalog migrated. The
catalog engines and query jobs never attach with the flag. The migration is
**one-way**.

From that instant, old pods lose the catalog:

- An old pod that boots or attaches a new engine is refused at the attach.
- An old pod's compaction swap refuses the new format and writes nothing
  (`{:error, {:catalog_format, found, "1.0"}}`). The swap writes DuckLake's
  rows itself, so it checks the format inside its own transaction and waits
  on a migration that is in flight (T-638).
- Engines attached before the migration keep running DuckLake's own
  statements (seals, queries, retention) as the old extension writes them.
  Neither DuckLake nor smolquery checks the format on those. Replace old
  pods promptly.

For metadata it prepares, the step checks the format before it attaches
and again after. With the flag off, a node whose code is written for
another format fails its boot with "its DuckLake catalog format is …"
without attaching. With the flag on, it fails the same way when the
migration did not reach the code's format. A catalog newer than the
extension is refused at the attach, and the boot fails with DuckLake's own
message (`attach_failed`).

The flag defaults to `false` because the failure modes are not symmetric.
With the flag off, an accidental format-bumping upgrade costs a redeploy.
With the flag on, the same accident cuts every old pod off from the
catalog. The old pods can never use the catalog again. The only rollback
is a database restore.

### Upgrade procedure

Use this procedure for a format-bumping upgrade on a deployment with data:

1. **Snapshot the metadata database.** The snapshot plus the old image is
   the full rollback plan.
2. Set `SMOLQUERY_CATALOG_AUTOMATIC_MIGRATION=true` in the environment the
   pods read. Confirm the value reaches the pods.
3. Roll the new image. The first pod to attach migrates the catalog. Expect
   errors from old pods until the rollout completes.
4. Verify a write, a query, and a seal.
5. Unset the flag. A dev or sandbox cluster can keep the flag on as a
   deliberate trade: self-healing rollouts instead of the interlock. Keep
   the interlock when a catalog restore is costly.

### Known boundaries

- **Postgres metadata only, for the lock.** The step prepares Postgres
  metadata that Postgrex can connect to (see the 0.21.0 note). For SQLite
  metadata, or a Postgres string it cannot prepare, the step attaches once
  with the flag and takes no lock. SQLite metadata is one node's file. For
  such a Postgres string, nodes booting together each attach to migrate,
  so set the flag on one node at a time, or write the string so the step
  can prepare it. Such a lake gets no format check from the step either:
  with the flag off, its first engine fails at the attach with DuckLake's
  own message. A service's own `catalog:` override is never migrated.
- **The target is the extension's newest format.** DuckLake 1.5's
  `AUTOMATIC_MIGRATION` migrates to its newest format, 1.0, which is the
  format this release is written for. DuckDB 2.0's newest is `1.1-dev1`. The
  release that moves to 2.0 must pin the target with the attach's
  `DUCKLAKE_VERSION` option, or the step would migrate past the code's
  format and then refuse to boot on the result.
