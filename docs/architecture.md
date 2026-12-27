# Architecture

This document explains how smolquery works in detail. The
[README](../README.md) gives the one-screen version.

smolquery is one Elixir app. It holds four services plus three edges. Role config
enables each per node. The storage of record is immutable Parquet plus a
DuckLake catalog. DuckDB is a disposable read engine over that storage.

## System overview

```mermaid
flowchart TB
    Clients["Clients — HTTP<br/>inserts · loads · queries · jobs"]

    subgraph Fleet["One release · a node starts only the roles it is given"]
        API["api + ingest<br/>Bearer auth, schema lookup,<br/>one request → one forward batch"]
        B["buffer — the only stateful service<br/>group commit → Parquet micro-segments<br/>manifest log · HotServer over httpfs"]
        S["storage<br/>seal · compact · retention · GC"]
        Q["query<br/>one DuckDB engine per job,<br/>planned over catalog ∪ hot tier"]
    end

    PG[("Postgres<br/>DuckLake catalog<br/>node discovery")]
    OS[("Object store<br/>sealed segments")]

    Clients --> API
    API -- "insert: forward batch, gen_rpc :bulk" --> B
    API -- "query: submit a job" --> Q
    B -- "seal signal, gen_rpc :control" --> S
    B -. "micro-segment bytes, HTTP" .-> S
    B -. "hot manifests + bytes, HTTP" .-> Q
    S --> OS
    S --> PG
    Q --> PG
    Q --> OS
```

Three rules shape everything below:

- **The write path is one `COPY`.** The ingest edge forwards NDJSON
  (newline-delimited JSON) bytes to the buffer owner. At flush time, DuckDB's
  `COPY ... read_json` parses the bytes and writes immutable Parquet. A rows
  batch is re-encoded to NDJSON and takes the same statement:
  there is one writer (PL-57). Small
  data comes in: a ~1 s group commit is what "durable and queryable" means.
  Large data goes out: a few big files land on object storage.
- **DuckDB is a disposable, stateless read engine.** The storage of record is
  Parquet plus a DuckLake catalog (SQLite in dev, Postgres in a cluster). You
  can discard and restart any engine.
- **Only the buffer service is stateful.** It holds seconds to minutes of
  unsealed data. Every other service scales elastically.

## The read engine

`Smolquery.Engine` is a supervised `Smolquery.DuckDB` → `Adbc.Connection`
subtree. `Smolquery.DuckDB` wraps `Adbc.Database` and pins the packaged driver
version. Extensions and session settings apply before the connection is
reachable. Each instance spills to its own directory under
`SMOLQUERY_SPILL_DIR`. Two concurrent spills therefore never share temp files:

```elixir
{:ok, _pid} = Smolquery.Engine.start_link(name: MyEngine)

Smolquery.Engine.query!(MyEngine, "SELECT $1::int + 1 AS n", [41])
#=> %Smolquery.Engine.Result{columns: ["n"], rows: [[42]], num_rows: 1}
```

The engine reads Parquet segments from the local disk. It also reads them over
the Hypertext Transfer Protocol (HTTP), with `httpfs`. One plan can union both
sources. A real query takes this shape across the sealed and hot tiers:

```sql
SELECT * FROM read_parquet('/segments/sealed.parquet')
UNION ALL
SELECT * FROM read_parquet('http://buffer-node:4000/hot.parquet')
```

The engine has two result contracts. The possible size of the answer selects
the contract.

`query/3` returns a `Smolquery.Engine.Result`: ordered column names plus row
lists of plain Elixir terms. Callers never see Arrow or ADBC (Arrow Database
Connectivity) types. The conversion costs about a kilobyte and 2 µs per row.
That cost is free for the queries the system asks itself. It is too large for
a user query that matches millions of rows. For that reason, `query/3` refuses
a result over `:max_result_rows` (default 100 000) instead of spending the
heap.

`frame/3` is the read path for results nobody sized in advance. DuckDB's Arrow
stream goes straight to Polars in Rust, so no row becomes an Elixir term. The
frame also serializes to Parquet or Arrow IPC from Rust:

```elixir
{:ok, frame} = Smolquery.Engine.frame(MyEngine, "SELECT * FROM lake.analytics.events")
{:ok, parquet} = Explorer.DataFrame.dump_parquet(frame)
```

With `frame/3`, five million rows take 307 ms and no measurable heap. Through
`query/3`, the same rows take 11.5 s and 4.8 GiB. See the
[benchmarks](benchmarks.md).

## Segments and the catalog

The storage of record is write-once Parquet segments plus a DuckLake catalog.
`Smolquery.Segments.Writer` writes each segment with one DuckDB `COPY` over
the spooled NDJSON. It names each segment with a ULID (Universally Unique Lexicographically Sortable
Identifier). A `Smolquery.Segments.Store` commits the bytes. The store owns
what "durable" means. `Smolquery.Catalog` registers those files without a
copy:

```elixir
schema = Smolquery.Schema.new!([{"id", :int64, nullable: false}, {"ts", :timestamp}])
store = Smolquery.Segments.Store.Local.new(dir: "priv/data/segments")

{:ok, segment} = Smolquery.Segments.Writer.write(rows, schema, store: store)

{:ok, _lake} =
  Smolquery.Catalog.DuckLake.start_link(
    name: MyLake,
    metadata: "sqlite:priv/data/catalog.sqlite",
    data_path: "priv/data/ducklake"
  )

catalog = Smolquery.Catalog.DuckLake.new(engine: MyLake)

:ok = Smolquery.Catalog.create_dataset(catalog, "analytics")
:ok = Smolquery.Catalog.create_table(catalog, {"analytics", "events"}, schema)
{:ok, snapshot} = Smolquery.Catalog.register_segments(catalog, {"analytics", "events"}, [segment])

Smolquery.Engine.query!(MyLake, ~s|SELECT count(*) FROM lake."analytics"."events"|)
```

Properties worth knowing:

- **The store owns durability. The store is also swappable.** `Store.put/3`
  returns only when the segment is durable *by that store's definition*.
  Everything above the store writes against that one contract. That includes
  the buffer service's "acked means durable" promise. No layer above the store
  names a storage medium. `Store.Local` fsyncs the file, then hard-links it
  into place, both under one root. A reader therefore sees nothing or a
  complete segment. The store fsyncs the contents, not the directory entry.
  An acked segment survives a process, BEAM, or node crash. A hard
  power cut can lose the link. That window is strictly smaller than this store's
  single-copy exposure to a lost disk. `Store.shared?/1` says whether a
  segment's location means anything from another node. That answer decides
  whether the segment needs an HTTP serving path.
- **A committed key can never be blind-overwritten.** `Store.put/3` writes are
  conditional: `Store.S3` sends `If-None-Match: *`, `Store.Local` publishes the
  key with `link(2)`, which is create-if-absent in one atomic step. A retry
  that targets a key an earlier, successful attempt already committed gets
  that rejected (a `412` on S3, `:eexist` locally) and treats it as a no-op
  instead of re-uploading — so a retry that itself dies mid-write can never
  clobber a fully-committed segment with truncated bytes (T-308). The no-op
  reports the committed object's size, not the discarded retry's.
- **A truncated file is refused before it is ever committed.** `Store.put/3`
  checks `Store.validate_parquet/1` — the `PAR1` magic at both ends of the
  staged file, plus the 12-byte structural minimum — right after the encoder
  returns and before the upload or link. The dispatcher wraps the encoder,
  so every implementation gets the check; none can forget it. This is a
  floor, not a footer parse: it catches a write that died partway through,
  not corruption that leaves both magic markers intact. A file the validator
  cannot read reports its posix reason, never `:truncated_parquet` — an
  environment fault is not a corruption verdict (T-309).
- **Registration is idempotent.** `register_segments/3` diffs against the paths
  the catalog already holds. DuckLake itself would register a path twice and
  double-count its rows. A sealer that crashed mid-handoff can retry safely.
- **Snapshots are the read contract.** Every mutation reports the snapshot it
  committed at. `segments/3` lists a table's files as of a snapshot. That
  listing is the basis of exactly-once sealing.
- **Pruning is free, but only if the parameter types match.** DuckLake reads
  each Parquet footer at registration and keeps min-max stats. A filtered
  query then touches only the segments it must. A segment also carries its own
  stats for the hot tier. Pruning is lost silently when a predicate compares
  mismatched types: the query returns the right rows but reads every file. So
  `Smolquery.Engine.Params` binds timestamps to the type the columns declare.
  It does not let ADBC infer one.
- **Compaction is not free.** `ducklake_merge_adjacent_files` crashes DuckDB on
  externally-registered files, so smolquery never calls it. smolquery builds
  compaction on `replace_segments/4`. That function registers the merged
  segment and drops its inputs inside one metadata transaction
  (`Smolquery.Catalog.DuckLake.Swap`). A single snapshot carries both changes.
  No snapshot ever double-counts the rows or loses them.

One table in `Smolquery.Schema` maps the types: logical type ↔ Explorer
dtype ↔ DuckDB type (`:int64`/`{:s, 64}`/`BIGINT`, `{:numeric, p, s}` ↔
`DECIMAL(p,s)`, and so on). Three types have no Explorer dtype —
`MAP(STRING, STRING)`, `ARRAY<T>` and `VARIANT` — so only DuckDB writes them (the one
flush writer since PL-57), and a variant is stored as `JSON` and cast to `VARIANT` in every table
view, because DuckLake does not register DuckDB's variant Parquet encoding.
The caller-facing limits of both are listed once, in the
[API doc](api.md#schema-types).

### Column identity (PL-62)

A column's name is not its identity. A name can be dropped and given to a new
column (T-430); the column that had it before is a different column, and any
file still carrying the old one must not be read as if it held the new one.
The identity is DuckLake's own `column_id`, read from `ducklake_column` with
the snapshot the column began at, and carried on every
`Smolquery.Schema.Field` as `id` and `since`. The API never shows it.

Every Parquet file smolquery writes — a micro-segment from the buffer, a
sealed segment from the merge — stamps those ids into the file as Parquet
field ids (`COPY ... (FIELD_IDS {...})`), which DuckDB's `parquet_schema()`
reads back. DuckLake ignores the stamp when it registers a file, mapping by
name; so a sealed file keeps the catalog's current names, and the id is for
smolquery's own projections. A file written before this existed carries no
ids and is readable by name, as it always was: the writer stamps all of a
schema's columns or none, never some.

The hot tier reads by id. A micro-segment's manifest entry records the ids
its file was written under (`"field_ids"`, in the log and over the hot
server), and every read of the hot tier — the planner's view, the Top-N
probe, a distributed shard, and the sealer projecting a claim — renders
through one primitive: `Smolquery.Schema.projection_by_id/2` sources each
catalog column from the input column carrying its *id*, whatever that column
is named, and a typed `NULL` where no input carries it, including when the
input has a column of the same name under another id.
`Smolquery.QueryService.Views.sources_select/2` groups files by their
`field_ids`, projects each group onto the catalog's names, and unions the
groups by name. Every file in one group was written with the same columns in
the same order and types, so the group's `read_parquet` does *not* union by
name (T-453): DuckDB binds the schema from the first file and opens the rest
as the scan reaches them, and a `LIMIT` stops after a handful of files
instead of after every footer — a `WHERE … LIMIT 10` over 8,000 hot files
went from 4.3 s to milliseconds. In steady state every file agrees and it is
one scan. Only a group of files without ids still unions by name, since
those may differ (T-455 removes it). The pruner resolves a query's column to its id and the id to
the file's name for it, so a bound from a dropped column never prunes its
successor. A file without ids is read by name, as it always was.

The sealed tier reads by id too. The compactor learns each input's ids from
the file itself — one `parquet_schema()` per chunk, top-level columns only —
and projects through the same grouped primitive. A sealed file written
before ids existed is projected by name *as of the snapshot it was
registered at* (`Catalog.segment_files/3` carries it): a column that began
after that snapshot cannot be in the file, so a column of that name there
is a dropped column's data and reads `NULL`. That rule is exact for the
sealed tier because DuckLake dates every column; the hot tier has no such
date for a legacy micro-segment, which reads by name until it seals — so the
one operational rule left is to wait one seal cycle after upgrading before
re-adding a name dropped earlier. With every tier reading by id, T-430's
dropped-name tombstone is gone: a dropped name is free again, and the column
that takes it is a new column.

### Changing columns (PL-61)

A column is added or dropped through `Smolquery.Catalog.alter_table/3`,
which the column routes call directly and `ALTER TABLE` reaches as a query
job: `Smolquery.QueryService.Runner` hands the SQL to `Smolquery.Ddl` before
the planner, and a statement it accepts runs the catalog call in the job's
task, without an engine, settling with the outcome on `job.ddl`. One
implementation, two surfaces — the HTTP query routes and the Postgres wire
both answer it, with the column routes' refusals mapped to their own
statuses and SQLSTATEs. `Smolquery.Ddl` is a parser of its own because the
planner's read-only gate is DuckDB's `json_serialize_sql`, which refuses
anything but a `SELECT`; the DDL grammar is two shapes, so the parser knows
exactly those and calls everything else the planner's.

A change that lands emits `[:smolquery, :catalog, :schema_change]`, which
`Smolquery.Lifecycle` rebroadcasts on the table's topic and on a
schema-wide topic. Every node's ingest schema cache subscribes to the latter
and drops the table the moment the broadcast lands, so a column added on
one node — or by a DDL job on a query node, which has no ingest cache of its
own to invalidate — is insertable on every node without waiting out
`schema_cache_ttl_ms`; the TTL remains the backstop for a node the broadcast
does not reach. The one change a stale cache could turn into silent loss —
a name dropped and added again, so a write under the old id reads `NULL`
under the new column — is closed at the buffer (T-439): the table's owner
confirms a batch's ids against the catalog before writing them, one
`schema_version` read per micro-segment (a group commit has one schema) and the schema again only when that
version moved, and refuses a stale batch so the ingest edge retries with
the schema the catalog holds now. For packed columns that commit to the log one
such read counts for a second, unless the broadcast of a schema change ends it
sooner, so only a change made in the catalog behind the cluster's back can go
unseen for that long. A buffer configured without a catalog
trusts its writers. Each `ALTER` is one DuckLake commit, atomic on its own and
unrelated to any client transaction: the Postgres wire refuses one inside a
`BEGIN` block rather than pretend a `ROLLBACK` could undo it.


### Materialized columns (PL-61 L4)

A materialized column is a normal nullable column in DuckLake plus one row in
`smolquery_materialized`, keyed by the column's id (PL-62): the expression
as written, DuckDB's canonical rendering of it, and the ids of the columns it
reads. `Catalog.table_schema/2` attaches it the way it attaches clustering,
so `Smolquery.Schema.Field.materialized` reaches the write path through the
ingest schema cache. The buffer's `Smolquery.Segments.Writer` evaluates the
canonical expression in the `COPY`'s select list, over the body's regular
columns and wrapped in `TRY`, so the micro-segment carries the value and a
row the expression cannot take stores `NULL`; the stats are read off the file,
so the column prunes like any other. The row-validating insert refuses a row
that supplies a value for it; the NDJSON path, which parses nothing per row,
ignores the key at the write.

The expression is the one place user SQL reaches an engine that is not
locked down — the write engine has its spool, and after L5 the storage
engine has the lake — so `Smolquery.Schema.Materialized.validate/2` is the
security boundary, run once at definition and never again: DuckDB parses the
expression and an allowlist walks the AST (a column reference must name a
regular column of this table; no subquery, window, star, parameter, or
lambda, cast to a time-zoned type); every function is a *scalar* function
and `CONSISTENT` in `duckdb_functions()` (an overload that only the session's
time zone moves counts, `Smolquery.Engine.FunctionStability`), which is what
makes a recompute at every rewrite sound and what refuses an aggregate, `now()` and `random()`,
with the wall-clock, environment and time-zone readers DuckDB calls
consistent (`current_localtimestamp()`, `version()`, `to_timestamp()`, ...)
refused by name; and the expression binds, casts to the column's type, and
yields no time-zoned value on a throwaway engine with `enable_external_access`
off, which is what
refuses an unknown function and anything that reads the file system. The
side row is written after the `ALTER` commits, in the metadata database's
own commit, because DuckDB's one-database-per-transaction rule keeps the two
apart; a side row that cannot be written drops the column again.

The value is `expr(row)` always. Every writer renders its `COPY` through
`Smolquery.Schema.computed_select/2`, which names a regular column and
recomputes a materialized one, so the sealer and the compactor store the
column over their projected inputs as a matter of course (L5), and nothing
stored can disagree with the expression — which is what the determinism
gate is for. A read does not wait for that: `Views.table_view/4` renders the
column as `coalesce(stored, expression)` wherever a file in the read may
lack it (T-440) — a hot entry whose ids miss the column's, a sealed file
registered before the column began, a file with neither — so a query is
exact the moment the column exists, and reads the stored column plainly
once no such file remains, which is what keeps DuckDB's row-group pruning
on the sealed tier. The planner learns which sealed files predate a column
from `Catalog.segment_files/3`, read only for a table that has one.

## The hot tier

`Smolquery.BufferService` owns the promise the rest of the system depends on:
rows are durable when, and only when, the owning buffer node has persisted
them. Writes go through one client module. The client returns an ack:

```elixir
batch = %{schema: schema, rows: [%{"id" => 1, "ts" => ~N[2026-07-31 12:00:00]}]}

{:ok, ack} =
  Smolquery.BufferService.Client.write_batch(
    Smolquery.BufferService,
    {"analytics", "events"},
    batch
  )
#=> {:ok, %{segment_id: "01K...", row_count: 1}}

{:ok, entries} =
  Smolquery.BufferService.Client.hot_manifest(Smolquery.BufferService, {"analytics", "events"})
```

What that ack means:

- **One event makes rows durable *and* queryable.** Batches group-commit into
  a micro-segment. The service withholds the ack until the segment is in the
  store and its entry is fsynced into the table's manifest log. There is no
  second mechanism for read-your-writes. The manifest a query plans against is
  the same record that made the rows durable.
- **Packed columns are durable first and a segment later.** Prometheus remote
  write arrives as packed columns, in many small requests, and a micro-segment
  for each costs more than its samples. On a table without replicas and
  without a shared store, such a commit is one record appended to the table's
  commit log (`<segment id>.rows`, beside the manifest log) and one fsync, and
  then the ack. It starts as soon as the commit before it is done and the
  callers that one answered are back; it waits for them no longer than
  `flush_idle_interval_ms`, so a quiet table commits at once. The rows stay in
  memory and become one micro-segment `flush_interval_ms` later, or at the flush
  thresholds, or when a read of the manifest asks for them. That read waits
  until the segment is in the manifest, so an acked row is still queryable at
  once. A log is deleted once the manifest holds its segment; the id they share
  tells a restart which logs are done and which it must write. A shutdown leaves
  the rows in the log. Any start of a release that knows the log writes them, and
  an earlier release does not see them until then, so going back has an order
  ([deployment.md](deployment.md#upgrade-notes)). A record names the version of
  its format, and a log of a later version is left alone.
- **A commit that fails leaves nothing in the commit log.** Its callers are
  told so and may send the batch again, so its record is cut off. A disk that
  refuses the cut too is reported as an error: after a crash those rows can be
  there although the commit failed, and twice if the batch was sent again. The
  directory is synced once for each log, before the first record, so the file
  has a name after a power cut. What a restart cannot read in a log is reported
  as an error and the file is kept with `.damaged` in its name: a record that a
  crash cut short, or one that the disk has damaged. The records behind it are
  read as long as its length is right.
- **Rows that no segment can take do not pile up.** While the disk refuses
  segments, acks go on until the rows in memory reach two flushes more than
  there are encoders (`SMOLQUERY_ENCODE_CONCURRENCY`). Then writers wait.
- **The manifest log is the authority, not the directory.** On restart, a
  table's buffer replays its log. It then reconciles against the store. A
  segment with no log record was never acked, so the buffer deletes it. To
  adopt such a segment would double-count a client's retry. The buffer drops a
  record whose segment is gone.
- **The log is compacted, so recovery stays proportional to the tail (T-319).**
  Every mutation appends a line and nothing removes one, so a log grows with
  the node's lifetime write count rather than with what it currently holds.
  That costs nothing on the commit path — an append through a held descriptor
  is O(1) whatever the file's length — and everything on restart, which
  replays the whole file before the hot server listens. A sandbox buffer node
  held 814 MB across 106 logs, 105 of them describing nothing, and took ~30 s
  to become Ready against ~3 s for a storage node. The owning `TableBuffer`
  now rewrites a table's log to its live tail on the maintenance tick, once
  the log passes `manifest_compact_min_bytes` and has grown to
  `manifest_compact_ratio` times what the last rewrite left behind. The
  trigger is measured in appended bytes rather than timed: a timer compacts
  idle tables for nothing and starves busy ones.
- **Backpressure is immediate. It bounds latency, not just memory.** A batch
  over `max_buffered_rows` or `max_buffered_bytes` gets
  `{:error, :buffer_full}`. A batch whose Little's-law wait estimate exceeds
  `ack_budget_ms` gets `{:error, {:overloaded, predicted_ms}}`. That refusal
  happens before the batch reaches the buffer's mailbox. Under overload, an
  unbounded 6 s p50 becomes p99 ≤ the budget ([benchmarks](benchmarks.md)).
  The ingest edge turns both errors into a 429. The prediction becomes the
  `retry-after` value.
- **The unsealed backlog is bounded too** (T-457). Those two bounds cover
  what is arriving. Nothing bounded what had arrived and not yet sealed, and
  one stalled seal path grew a node's hot manifest to 331,000 entries. The
  boot peak of adopting a backlog scales with it, so every container limit
  was temporary. `HotManifest.depth/2` keeps the unsealed entries and bytes
  per table and per node as O(1) counters. A commit is refused with
  `{:error, {:backlog_full, refusal}}` once the node's count reaches
  `backlog_max_entries`, derived from the container's memory limit so a
  node can always adopt what it holds, or its bytes reach
  `backlog_max_bytes` when that is set. The refusal names the table and
  the depth, and the ingest edge turns it into a 429 with `retry-after: 5`.
  The valve closes on ingest only. Sealing keeps draining a node that
  refuses, and a replicated shipment from a table's owner is never refused.
- **One table, one node.** `Smolquery.BufferService.Ring` maps a table to its
  owning buffer node by consistent hashing. A call for a table this node does
  not own is forwarded to the owner, not refused. In a cluster, the ring
  tracks live membership through `:pg`. On a single node, the ring is
  `[node()]`.
- **Ownership is fenced by epoch (T-92).** `:pg` is eventually consistent. Two
  nodes can therefore transiently each believe they own the same table. In a
  cluster, `Smolquery.BufferService.RingEpoch` anchors the member list to a
  compare-and-swap epoch in Postgres. That is the same database node discovery
  and the catalog already use. RingEpoch refuses writes the epoch-stamped
  configuration does not permit:
  - A non-owner answers `{:error, :not_owner}`.
  - A node that just acquired a table waits out the previous owner's lease:
    `{:error, :ownership_settling}`.
  - A node that cannot verify its configuration within `epoch_lease_ms`
    (default 10s) fails closed: `{:error, :ring_config_stale}`.

  All three surface as a 503 with `retry-after`. When Postgres is unreachable
  for longer than one lease, buffer writes pause. That is safer than the risk
  of a dual owner.
- **The loss window is honest.** With the default local store, a buffer node's
  disk holds a single copy of its unsealed tail. Acked rows survive a process,
  BEAM, or node crash. A lost disk loses that tail. Sealing bounds the window.
  What a commit requires beyond the local disk before it acks is a seam, not a
  constant. `Smolquery.BufferService.Replicator` (default `Replicator.None`,
  the single-copy policy above) is that seam. Segment shipping (T-96) or a
  shared-store manifest policy (T-26) plugs in there. The group commit does
  not know which policy runs.
- **Segment shipping closes the window (T-96).** With
  `Replicator.SegmentShipping` (`SMOLQUERY_BUFFER_REPLICATION=2`), a group
  commit ships the encoded segment and its manifest entry to the next
  `replication_factor - 1` ring successors. It waits for their fsync before
  any ack. That is one round-trip per flush, amortized like the fsync. The
  ack rule is all-replicas:
  - A follower that is down fails the write honestly.
  - A ring smaller than the factor refuses writes as `underreplicated`.
  - A failed shipment compensates the owner's local commit away. No side
    keeps rows the caller was told failed: the drop is shipped with the
    error, and also recorded as *owed* in the manifest log, re-shipped on
    the seal cadence until the replicas ack (F-2, `tla/FINDINGS.md`) —
    a follower copy whose ack was lost would otherwise be served by the
    planner's every-member manifest merge forever.

  Claims, retires, and drops replicate too. Followers go first, because they
  are idempotent. A follower's disk stays `Adopter`-replayable; promotion is
  the existing boot recovery. Seal signalling gates on epoch ownership, so
  only one manifest ever freezes a claim.
- **A batch with an id is exactly-once; one without is at-least-once.** A
  batch that carries a `:batch_id` idempotency key can be retried through any
  failure: a lost ack, a transport timeout, a buffer crash before the reply.
  Its rows land once. The ids are fsynced in the manifest log record with the
  commit they belong to, so the dedup index survives a restart. A retry of a
  committed batch gets the original ack before it is even admitted. An id
  lives as long as its entry, through seal and grace, and takes about 150 bytes
  of the node's memory for that time. That span covers any retry loop.
  `batch_id_keep_ms` makes it shorter, and a batch that is repeated after that
  time lands twice. The `insertId` field of the API (application programming
  interface) supplies the id.

### Inter-node transport

Calls reach the owning node through a transport seam, not a hardcoded hop.
`Client` resolves ownership and dispatches. `Transport.Local` is a direct call
for a table this node owns. `Transport.GenRpc` carries the rest over
`:gen_rpc`:

```elixir
config :gen_rpc,
  tcp_server_port: 5369,
  tcp_client_port: 5369,
  rpc_module_control: :whitelist,
  rpc_module_list: [Smolquery.BufferService.Endpoint],
  extra_process_flags: [fullsweep_after: 20]

config :smolquery, Smolquery.BufferService.Transport.GenRpc, bulk_channels: 4
```

- **Not Erlang distribution.** Forward-batches are large and constant. On the
  cluster's single distribution connection, they would sit in front of
  heartbeats and monitors. A `busy_dist_port` stall then looks to OTP like
  nodes going down. gen_rpc carries this traffic on its own sockets.
- **Bulk and control are separate channels.** gen_rpc keys one connection per
  destination. To route everything at a node through one key only moves the
  head-of-line blocking onto that socket. Writes and replica shipments travel
  on `{:bulk, table_ref}`. Manifest reads and retirements travel on
  `:control`.
- **Bulk is a pool.** The table ref hashes into one of `bulk_channels`
  connections per node pair (`GEN_RPC_BULK_CHANNELS`, default 4). One table
  keeps one socket, so its calls stay in order. Different tables spread over
  the pool, so a hot table does not block the others (T-29). The bench in
  `bench/results/ingest_transport.md` measured 2.5–2.6× for this shape.
- **Membership gates the socket.** A node outside `Node.list/0` is answered
  `{:error, {:badrpc, :nodedown}}` with no connect attempt (T-374). Without
  the guard a departed node costs a full `connect_timeout` per channel.
- **Socket processes sweep often.** `extra_process_flags` puts
  `fullsweep_after: 20` on every gen_rpc client and acceptor process. They
  carry each forward-batch binary, and a frequent full sweep keeps their
  heaps from pinning those binaries (T-373).
- **The allowlist is not optional.** gen_rpc's default `rpc_module_control` is
  `:disabled`. That default lets any peer with the cookie run arbitrary MFA
  (module, function, arguments) calls on a second port. The config names the
  two remote entry points: `Endpoint`, which every buffer transport
  dispatches to, and `QueryService.PartialWorker`, which runs a scattered
  shard (T-364). That closes the exposure. Per-node TLS (Transport Layer Security) is the other half
  (`GEN_RPC_TLS`).
- **Ownership routes, it does not refuse.** A call for a table this node does
  not own is forwarded. `Routing` answers ownership from configuration, even
  on a node that runs no buffer at all. That is what lets a query node ask a
  buffer node for a hot manifest.

### Serving the hot tier over HTTP

Segment *bytes* deliberately do not travel over gen_rpc. DuckDB opens them
itself via `httpfs`. It reads only the column chunks a query needs. A pull
through RPC (remote procedure call) would put every segment on the BEAM heap.
It would also lose that pushdown.

`Smolquery.BufferService.HotServer` is where DuckDB opens them. It is a Bandit
listener, one per instance. It serves three routes behind the internal secret
(`Smolquery.InternalSecret`, sent as `x-smolquery-internal`):

```
GET  /v1/datasets/:dataset/tables/:table/manifest                 # JSON entries
GET  /v1/datasets/:dataset/tables/:table/manifest?newest=N        # the N newest, newest first
POST /v1/datasets/:dataset/tables/:table/manifest                 # named entries only
GET  /v1/datasets/:dataset/tables/:table/segments/:id.parquet     # segment bytes
```

- **A manifest entry's `url` is built from the request that fetched it**, not
  from static configuration. The same response is correct whether this
  listener bound its configured port or an operating-system-assigned one. It
  is also correct behind a proxy or not. An entry backed by a *shared* store
  reports that store's own location instead. A shared store is one where
  `Smolquery.Segments.Store.shared?/1` is `true`, for example a future S3 hot
  tier. Such an entry never round-trips through this route at all.
- **The `GET` costs the serving node its whole unsealed backlog.** It scans
  the table's entries out of ETS, sorts them, builds a record each, and encodes
  the lot as one JSON document. The query planner wants exactly that when it
  prunes on each entry's flush-time bounds; a plan with nothing to prune on
  asks `GET …?stats=false` and gets the entries without them (T-449). The sealer does not: it holds a
  claim of at most 1,024 ids. So the sealer `POST`s the ids it wants, with
  `{"ids": [...], "stats": false}`, and pays for its claim rather than for the
  backlog it is draining (T-316). It is a `POST` because 1,024 ULIDs are about
  28 KB of request line. Nothing about the node's state changes either way.
- **A plan says which snapshot it reads** (T-328). A sealed entry stays in the
  manifest for `retire_grace_ms`, and a query at or after its seal only rejects
  it. So the planner fetches `GET …?snapshot=S`, and an entry with a claim and
  a `sealed_at` at or before `S` answers as `id`, `sealed_at` and `claim_keys`.
  It is reduced rather than left out because a replica can lag its owner: the
  planner keeps the copy furthest along the handoff, so a missing owner copy
  would let a laggard's unclaimed copy count its rows twice. The membership
  rule still decides on the claim keys. If it keeps a reduced entry, because
  snapshot expiry or a restored catalog took its key away, the plan logs the
  ids and reads the manifest whole. Measured on one node over 105 columns, a
  prunable query spent 254–351 ms in this fetch with 481 sealed entries, and
  9–13 ms with 540 once it read at the snapshot.
- **The preview reads the newest entries by page.** An unordered `LIMIT n`
  is answered by the newest micro-segments holding n rows, and the planner
  used to fetch the whole manifest to find them — 285,000 entries per buffer
  node the day that OOMKilled a query pod (T-449). `GET …?newest=N` answers
  the N newest, newest first, walking the index from its last key and
  stopping; a full page names the id to continue from in
  `x-smolquery-manifest-next`, and `&before=ID` continues from it. The
  planner asks for as many entries as rows it needs, then whole pages, and
  reads on only while the entries it keeps fall short.
- **A segment id is validated and resolved through the manifest**, never by a
  join of request input into a path. `Smolquery.Segments.Id.valid?/1` rejects
  anything that is not a well-formed ULID before it gets near the filesystem.
- **Both routes answer `HEAD` as well as `GET`.** `httpfs` sends a `HEAD`
  first to learn a segment's size. It then issues the ranged reads Parquet's
  footer-first format needs.

### Claims — how a seal is frozen

The other half of the hot tier is the data handoff. A table that crosses
`seal_max_bytes`, `seal_max_files`, or `seal_max_age_ms` signals a configured
consumer. A sealer then stamps the segments it committed:

```elixir
config :smolquery, Smolquery.BufferService, seal_consumer: {MyApp.Sealer, []}

:ok = Smolquery.BufferService.Client.retire(Smolquery.BufferService, table, ids, snapshot)
```

- **The signal carries a frozen claim, not the tail as it stands.** When a
  table crosses a threshold, the buffer first writes a `claim` record to the
  manifest log. The record holds the micro-segment ids plus the key of the
  sealed segment they will become. The key derives from those ids. Only then
  does the buffer signal. Rows written afterwards wait for the next claim. A
  sealer therefore merges the same inputs into the same output, no matter how
  many times it is told or which side crashed. That is what makes a retry safe
  instead of a source of duplicate rows.
- **A claim holds the oldest unsealed entries up to `claim_valve_factor` ×
  `seal_max_bytes` and `claim_valve_factor` × `seal_max_files`** (T-246,
  T-247, T-288). The factor is `16` by default, and
  `SMOLQUERY_CLAIM_VALVE_FACTOR` moves it (T-335): the claim is what the
  merge must swallow in one go, and every limit it has to fit inside is a
  separate setting. The byte valve bounds one
  sealed segment and the bytes the merge stages. The count valve bounds the
  merge's per-input footer round trips. Tiny micro-segments raise that count
  without a move of the byte valve. An outage's backlog must freeze as several
  sealable claims, not one unsealable claim. Within a claim, the merge bounds
  its own engine calls: it reads an input list over `merge_inputs_per_call` in
  capped chunks into a temp table. One `COPY` then writes the segment. No
  `read_parquet` call is unbounded. Each of those calls has its own budget —
  `merge_staging_timeout_ms` per chunk, `merge_describe_timeout_ms` per schema
  read, and `merge_copy_timeout_ms` for the final `COPY`. A merge that outruns
  one re-stages its whole claim on the next attempt. A merge without DuckDB, of
  packed columns, makes no such calls and has `merge_copy_timeout_ms` for all of
  it. All three print on the
  `storage shape:` line at boot, beside the merge engine's resolved memory
  limit and the seal concurrency. A backlog past either valve retires in
  valve-sized claims, back to back. A table under sustained ingest therefore
  self-corrects. A custom `seal_consumer` receives claims up to the valves. It
  must bound its own engine calls the same way. The valves also reach a claim
  frozen before they existed (T-294). A live claim over the current valves is
  released whole, never re-signalled. It then re-claims as valve-sized claims.
  A seal attempt still running for the released claim is refused at three
  gates: a liveness check before its merge, a liveness check before its
  register, and a claim-key fence on retire. The gates need the attempt alive
  and the entries present; a crash after register, or a retire delayed past
  the reap, evades all three (F-1 residuals, `tla/FINDINGS.md`). The release
  therefore also records a durable tombstone naming the claim's output keys.
  Once every released id is sealed under the re-derived claims, the owner
  signals `reconcile_released` — level-triggered, like seal signals — and the
  storage side drops any segment registered under the tombstoned keys, then
  confirms back to clear the tombstone (T-386).
- **The claim is how a query planner dedups, exactly.** Each manifest entry
  carries its claim's `claim_keys`. At catalog snapshot `S`, the rule is:
  include a micro-segment unless its claim's keys are all in the catalog's
  segment list at `S`. The commit that adds those keys is atomic. A
  micro-segment therefore stops counting at the instant its rows start
  counting. There is no window where both tiers hold them. Snapshot-stamp
  comparison could not achieve that.
- **Retiring one member of a claim retires all of them.** The sealed segment
  holds every input's rows. A stamp on only some inputs would leave the rest
  claimed but unsealed. The next re-signal would then rebuild that claim's
  segment from a subset. That would overwrite a committed segment with fewer
  rows.
  The other members come from the live-claim cache, one lookup per claim
  and one per id, never from a scan of the table's entries (T-459): on a
  partition holding 140,000 entries that scan copied every entry's stats
  out of ETS per retire, the retire timed out, and the backlog blocked its
  own drain.
- **The signal is level-triggered, not an event.** It repeats every
  `seal_retry_ms` until the claim is retired. A sealer that dies mid-handoff
  therefore costs one retry interval. It does not park that table's tail
  forever. Consumers must expect repeats. Consumers can rely on the repeats
  being identical.
- **Retirement is a stamp, not a delete.** `retire/4` records the catalog
  snapshot the sealer committed at. It leaves the segments readable. A query
  planned at an older snapshot is still entitled to them. Deletion happens
  `retire_grace_ms` later. That grace must exceed the longest query a planner
  can hold open. A retire of an already-sealed id is `:ok`. A retire of an id
  the sweep already deleted is also `:ok`. Those are all the directions a
  crashed sealer retries from.
  The retire is acknowledged once it is durable on the owner and its
  replicas; the maintenance it makes due — the grace reaper's drop and its
  replication round, a log compaction, the next claim — runs on a message
  the buffer sends itself, behind every call already waiting, so it counts
  against no caller's budget (T-459). The call waits `control_timeout_ms`,
  the budget the sealer's transport waits, and one that outlasts it is a
  named error rather than an exit; the buffer may still commit it once it
  gets to it, which the retry finds as `:ok`.
- **Boot adopts what is already on disk.** A buffer is what runs the seal
  check. A node that restarts with an unsealed tail for a table nobody writes
  to again would strand that tail. `Smolquery.BufferService.Adopter` starts a
  buffer for every owned table with a manifest log. It does so before the
  subtree reports started. A query that arrives mid-adoption would otherwise
  read an empty manifest. It would then quietly return results without that
  table's unsealed rows.

## The sealed tier

`Smolquery.StorageService` owns what happens after the hot tier. It merges a
table's micro-segments into large sealed segments. It commits them to the
catalog. It retires the inputs. The `:storage` role starts it. Seal signals go
to it —

```elixir
config :smolquery, Smolquery.BufferService,
  seal_consumer: {Smolquery.StorageService.Client, []}
```

— and the buffer service still names no storage module of its own. That is why
the wiring is configuration.

### Scheduling

- **One seal in flight per table, a bounded pool per node.**
  `Smolquery.StorageService.Sealer` coalesces a signal for a table it is
  already sealing. It sheds a signal that arrives at `max_concurrent_seals`.
  Both are safe because the signal is level-triggered. A dropped signal costs
  a `seal_retry_ms` delay, never a lost seal. The sealer therefore needs no
  queue of its own.
- **An attempt runs as a monitored task, not a linked one.** A merge that
  crashes frees its table. It leaves the sealer and its siblings alone. The
  next re-signal retries it.
- **A claim that can never seal retries forever, and is counted while it
  does.** A bound on the retries would be worse. The buffer holds the only
  durable record of what wants sealing. To give up would strand a table's tail
  with nothing left to notice. `Sealer.failures/1` reports consecutive failed
  attempts per table. The first success clears the count. The log escalates
  from a warning to an error once a table stops looking transient. The missing
  part was the distinction between "retrying" and "stuck". The missing part
  was not a stop.
- **A signal is routed to its ring owner, not cast blindly to whatever node
  raised it.** `Smolquery.StorageService.Client` resolves `table_ref`'s owner
  through `Smolquery.StorageService.Routing`. Routing is a second `Ring`. Its
  key is the storage-node subset of cluster membership, not the buffer's. The
  client casts to the owner node directly. In the same way, `Sealer` and
  `Scheduler` gate on `Routing.own?/2` before they act on a signal or a
  sweep's table. Two storage replicas therefore never double-merge the same
  table. Only a cluster with no storage node reachable anywhere is reported
  rather than raised. A raise would take down the `TableBuffer` that
  signalled. The `TableBuffer` signals from the write path.
- **Sealed segments get their own store handle**, separate from the buffer's.
  The two tiers have opposite write profiles: one put per flush against one
  per seal. That difference is what makes an object store plausible here long
  before it is for the hot tier.

### The merge

`Smolquery.StorageService.Merge` turns a claim into one sealed segment inside
DuckDB, except for [tables of packed columns](#packed-columns-without-duckdb).
It writes straight to the store's staging path:

```sql
COPY (SELECT <the catalog's columns> FROM read_parquet([urls], union_by_name := true))
TO staged
```

- **No segment's bytes become an Elixir term.** That matters most for the
  largest objects the system writes. The segment writer hands DuckDB a path
  for the same reason.
- **The inputs come over HTTP**, from `HotServer`. The bytes have to travel
  that way regardless: `httpfs` speaks HTTP and nothing else. The manifest
  comes the same way, scoped to the claim's ids. A remote buffer node needs
  nothing new in a cluster.
- **`union_by_name` is what makes additive schema evolution work.**
  Micro-segments written before and after a column was added merge into one
  segment that carries the union.
- **But the union of the inputs is not the schema the catalog declares.**
  Registration compares against the catalog. A claim whose inputs *all*
  predate an added column unions to the older, narrower schema.
  `add_data_files` then rejects the file. No retry can clear that rejection,
  because the claim's input set is frozen. So the merge projects onto the
  catalog's columns instead: each declared column in the catalog's order, cast
  to the catalog's type. A column the inputs do not carry becomes a typed
  `NULL`. The sealed file matches the table by construction.
- **A column the inputs carry and the catalog does not is projected away**
  (T-430). It is a dropped column's data: the catalog has said it is no longer
  wanted, the query view already stops showing it, and the seal is what stops
  storing it. This used to be refused, on the argument that dropping acked
  data is worse than a stuck claim; with a way to drop a column the refusal
  inverted its own purpose, since a claim's input set is frozen and every
  retry met the same column.
- **The output key comes from the claim, not from the merge.** A retry is
  therefore an idempotent overwrite of identical rows, not a second segment.
- **An input the manifest no longer lists is skipped, not fatal.** Its rows
  are gone either way. A refusal would strand the table's whole tail on one
  lost file. A claim with nothing left is an error, not an empty segment.

#### Packed columns, without DuckDB

A table whose columns can all be packed is sealed and compacted by
`Smolquery.StorageService.PackedMerge` instead, however its rows arrived. The
sort of a merge in DuckDB sets the peak memory of the node. The claim or the
plan, the output key, the store, the registration and the retirement are the
same for both.

- **It is an external sort**, in Rust (`native/packed_seal`). The inputs are
  read one after the other. Each time 16 MiB of rows are decoded they are
  sorted and written to a scratch file as a run. Then all runs are merged, one
  row group at a time. So the memory is one run and what an input holds, then one
  row group and 192 KiB for each run, which is about 1 % of the decoded rows. A
  micro-segment comes over HTTP and is held whole.
- **A sealed file is read in pieces.** It is opened by its path and read until
  one run is full, so of the file only one page of each column is in memory. A
  file in an object store is copied to local disk first
  (`Smolquery.Segments.Store.fetch/3`), one at a time, and deleted once its rows
  are in the runs. A copy that is not as long as the object is an error, and so is
  an answer without `content-length`: a store that never sends it, unlike S3, can
  hold these tables but not compact them.
- **It runs on dirty I/O schedulers**, away from the dirty CPU schedulers on which
  remote write decodes. On a node with two CPUs, two seals would hold both.
- **The schema and the inputs decide, before any work.** There are 8
  columns at most, since a row group is held in memory. Every column
  is `INT64`, `TIMESTAMP` or `FLOAT64`, not nullable and not materialized. The
  clustering key is not empty and holds no `FLOAT64`. Every input has the field
  id of every column, and an input of a seal is a URL of a buffer node. All else
  goes to DuckDB. An added column is nullable, so its table goes to DuckDB from
  then on. What counts is the table's column: DuckDB marks every column of a
  file as one that may be null, and such a file is taken.
- **An error is not a reason to try DuckDB.** It fails the attempt, and the next
  signal or sweep retries it the same way. The one exception is a segment that is
  sound and needs DuckDB: one with an LZ4 codec, or one where a column has another
  type than the table's, such as a time in milliseconds or an unsigned integer. It
  is found when the segment is opened, and sends the inputs to DuckDB, at every
  attempt. None of our writers makes a column of another type.
- **An error teaches the compactor nothing about memory.** This merge has no
  memory limit to run into and does not spill, so no row cap or row width follows
  from it. The table backs off. Only an input whose bytes are wrong counts toward
  the quarantine, under the input's URL.
- **One budget covers the whole merge.** It is `merge_copy_timeout_ms`, from the
  start to the last row group, for a seal and for a compaction. It is looked at
  between two inputs, two runs and two row groups. The copy of an input ends when
  it does, also when the store is silent, sends in drops or is asked again. The
  merge then fails with the step it was at. A compaction over a longer span takes
  half as many bytes the next time, and backs off once it cannot take fewer. Any
  other compaction backs off at once. No engine is recycled, since none is busy.
- **Columns are found by field id.** So a dropped column is not read. The
  inputs may be in any order, so a changed clustering key needs no rule.
- **The scratch file has no name.** It is unlinked when it is opened, and the
  system frees it however the node ends.
- **DuckDB still reads the footer** of the new file before the store takes it,
  and the number of rows must be the one the claim or the plan names. A
  compaction also asks DuckDB for the footers of its inputs, as every compaction
  does.
- **The disk it needs** is the runs, one copied object, and the new file. The
  runs are larger than the inputs and take about 8 bytes a value at most. A merge
  of 0.9 GB of values that hardly compress had 1.1 GB of runs, and 1.9 GB on disk
  with the new file. All of it is freed when the merge ends, and the next
  compaction or start of the node removes a copy that a killed one left. The
  spill floor of the span level (`compact_spill_floor_bytes`, 2 GiB) is checked
  before a sweep, for this merge too. A merge that fills the disk after that
  fails and backs off.

### The handoff

`Smolquery.StorageService.Handoff.Seal` composes the merge into the whole
handoff. This is the one cross-service sequence in smolquery:

```
merge → put → register → retire
```

An attempt starts with a catalog check: is the claim's sealed segment already
registered? If it is, an earlier attempt got that far before it died. This
attempt then skips to retirement. A crash therefore costs a `seal_retry_ms`
delay and nothing more, at every point:

- **before the commit** — nothing is registered. The next attempt merges
  again, writing to the same output key. If the earlier attempt's upload
  never landed, the retry's write lands normally. If it did land, the
  store's conditional write rejects the retry's re-upload instead of
  overwriting it — a truncated retry can never clobber a fully-committed
  segment (T-308).
- **after the commit, before retirement** — the rows are in the sealed tier.
  The micro-segments are still unretired. This is exactly the window the
  catalog-membership rule is built for: a query at any snapshot counts the
  rows once. The next attempt finds the keys registered and retires.
- **after retirement** — nothing is left to do. A repeated retire is `:ok`.

Retirement goes through `BufferService.Client`, not HTTP. It is a
control-plane call with no bulk data. `HotServer` is read-only. The client
already owns ownership routing and idempotence. This is the same bulk/control
split the buffer draws internally.

A table the catalog does not hold is an error. The sealer does not create it.
The ingest edge validated against the catalog before it forwarded. A table
with micro-segments is therefore a table the catalog already knows.

### Garbage collection

`Smolquery.StorageService.GC` collects the one kind of garbage the handoff can
leave: a segment put but never registered, because an attempt died in between.
Nothing will ever name that segment. The next attempt writes the same key and
registers that one.

- **The test is membership in every snapshot, not the current one.** A path
  dropped from the current snapshot is still the only copy of rows an older
  snapshot can read. `Catalog.known_segments/1` therefore spans all of
  history. Retention reclaims expired snapshots' files, not GC.
- **Two sightings, not a timestamp.** GC deletes an object only after the
  object has stayed unreferenced for `gc_grace_ms` continuously. A sealed
  segment's key encodes when its *inputs* were written. A claim that waited an
  hour for a sealer therefore produces an "old" key the moment it lands. A
  read of the key's age would sweep live work. So `gc_grace_ms` must exceed
  the longest merge, the way `retire_grace_ms` must exceed the longest query.
- **Staging is swept too.** A killed encoder leaves half-written bytes in the
  store's `.tmp` directory. No manifest or catalog will ever account for them.
  Each GC sweep clears staged files older than the same grace period. Buffer
  nodes clear theirs at boot, before any writer starts.

### Compaction

`Smolquery.StorageService.Scheduler` re-merges undersized sealed segments, so
a quiet table stops accreting files. Undersized segments are the residue of
eager and age-cap seals. The compactor sweeps every `compact_interval_ms`. It
needs no signals: the catalog itself says which segments are small, with sizes
from Parquet footers. Per table per sweep, it replaces one oldest-first run of
segments under `compact_below_bytes` with a single merged segment, capped at
`compact_max_bytes`.

Ownership shards on `{table, time bucket}` (T-269). A segment's bucket is its
ULID timestamp over `compact_bucket_ms` (set identically fleet-wide). The
storage ring owns each bucket independently. A group leaves its bucket only to
absorb a neighboring owned bucket's sub-`compact_min_inputs` stragglers. A hot
table's backlog therefore compacts on every storage node at once, with
disjoint work across nodes. Merged output stays time-local.

The group has no input-count cap (T-248). The merge reads its inputs in chunks
of `merge_inputs_per_call`. A backlog of any file count therefore merges in
one sweep. An input-count cap would instead make each sweep re-ingest the
previous sweep's still-undersized output.

- **The swap is atomic.** `Catalog.replace_segments/4` registers the merged
  segment and drops its inputs in one metadata transaction. A single snapshot
  carries both changes. No snapshot double-counts the rows or loses them.
  Readers pinned at earlier snapshots keep reading the old files. GC reclaims
  the old files once no snapshot references them.
- **The swap never conflicts with a seal** (T-600). It is written the way
  DuckLake writes its own compaction, tagged `merge_adjacent`, not as a
  `DELETE`. DuckLake refuses a delete from a table that another transaction
  inserted into, and a seal is an insert. So the swap used to lose to the
  table's own seals, and on a table sealing every 20 s nearly every swap
  lost. DuckLake still registers the merged file itself, into a hidden twin
  table, so it computes the file's statistics. The swap then moves that file
  onto the table. A retention delete that runs concurrently still conflicts,
  as it should.
- **The swap is verified.** File-level drops only work because the lake is
  attached with `DATA_INLINING_ROW_LIMIT 0`. When that setting is broken, the
  symptom is silently slower queries. After every swap, the compactor re-reads
  `segments/3`. It fails loudly if a dropped path survived.
- **A retry overwrites, never duplicates.** The merged segment's id derives
  from the sorted input ids. That is the same identity rule sealing uses. A
  compaction that crashed before its swap re-plans the same group into the
  same key on the next sweep.
- **The swap commits through its own catalog connection** (T-458). The
  catalog engine carries two connections. Seals, retention and GC use the
  first; the compactor takes the second at start. The swap's transaction
  holds a connection while DuckLake reads the merged file's footer, and on
  one shared connection `SELECT 1` waited 34.77 s behind a compacting node
  while every seal's catalog call timed out at 30 s. Sealing never queues
  behind compaction now.
- **A failing table backs off** (T-458). A merge that fails the same way
  every sweep, an OOM at the row cap's floor for instance, used to re-run
  every `compact_interval_ms`. The table now waits `compact_backoff_base_ms`,
  doubling per consecutive failure up to `compact_backoff_max_ms`, before
  the sweep looks at it again. A success clears the wait. A merge OOM while
  the row cap is still above its floor, and a corruption-shaped failure, are
  left to the row-cap calibration and the quarantine, which need the next
  sweep. The log escalates to an error at five consecutive failures, and
  `smolquery_compaction_backoffs_total` counts every deferral. A catalog
  commit conflict is contention with the table's own seals, not a repeating
  failure: it waits one `compact_interval_ms` and leaves the count alone
  (T-595). Quarantine
  is the stop for a corrupt input; this is the pace for everything else.

### Clustering key

A table may declare a clustering key: smolquery's analog of ClickHouse's
`ORDER BY`. The key is metadata. Set it with a `PATCH` on the table with
`{"clustering": ["project_id", "ts"]}`. Clear it with `{"clustering": []}`.
The columns must exist on the schema, or the request is a 422. The key
persists in a `smolquery_clustering` side table beside retention's. It reads
back onto `Smolquery.Schema.clustering`. The ingest schema cache carries it
into every flush.

Both side tables carry a primary key. A Postgres metadata database whose
tables a publication covers (CDC — change data capture — or logical
replication) then still accepts the `DELETE`s their writes start with.
DuckLake's own stats tables have no primary key. The replica-identity refusal
makes them unusable under a publication. A `PATCH` that sets retention and
clustering together applies them in one metadata transaction. On error,
neither sticks.

When `clustering` is non-empty, every write point stably sorts rows by those
columns in declared order, with nulls last. The write points are:

- the buffer's micro-segment flush (`Smolquery.Segments.Writer`)
- the seal merge
- compaction (`ORDER BY` on the storage service's `COPY`)

There is no new index structure. The sorted Parquet's row-group min/max stats
are the sparse index. The sealed tier's `ROW_GROUP_SIZE` is explicit
configuration (`seal_row_group_size`) on every table, clustered or not
(T-280). A sealed-tier scan over `httpfs` pays roughly one range request per
row group. The default of 1,048,576 rows therefore trades pruning granularity
for an ~8x smaller request count per segment.

The write path pays for the sort. Flush throughput at saturation is **~7%**
slower: DuckDB sorts the flush in its `COPY`, and on the ack path the
[ack budget](benchmarks.md) governs. Seal merge peaks **~+180 MiB** higher in
transient operating-system RSS (resident set size) under `memory_limit`
([`bench/results/clustering.md`](../bench/results/clustering.md)).

The sort compares column values logically, in DuckDB, never as Elixir terms.
Erlang term order on `NaiveDateTime`/`Date`/`Decimal` structs is not
chronological: struct fields compare alphabetically, `:day` before `:month`. A
sort of row maps with `Enum.sort_by` would therefore order January 31 after
February 1.

Two properties keep the key from ever being able to break a write:

1. An empty clustering key is a hard no-op. A table without one behaves
   exactly as before.
2. Both sort points intersect the key with the schema's own field names first.
   The side table outlives a `DROP TABLE`. An operator who recreates a table
   narrower would otherwise leave an `ORDER BY` that names a column that no
   longer exists. Such a merge fails identically on every retry. That strands
   the claim and pins the table's tail in the hot tier forever.

A set or a clear of the key affects future writes only. smolquery never
rewrites existing segments.

### Write partitions

A table's hot tier is one `TableBuffer` on one ring-assigned node. One node
therefore bounds a single table's ingest — and, symmetrically, its sealing —
no matter how many nodes the cluster has. `Smolquery.Partitions` lifts that
ceiling: it multiplies the table's buffer identity. Partition `i` of
`logs.events` is the ordinary ref `events__pN`. It is placed on the
`i mod N`-th distinct ring node from the parent. P partitions therefore cover
`min(P, N)` nodes exactly, on both the buffer ring and the storage ring. One
table's seal concurrency is `min(P, N) × max_concurrent_seals` (T-301).

The count has two sources (T-304):

- `SMOLQUERY_WRITE_PARTITIONS` is the deployment-wide default.
- A table can carry its own count in catalog metadata: a
  `smolquery_partitions` side table beside clustering's. The count reads back
  onto `Smolquery.Schema.partitions`. The ingest schema cache and the query
  planner's per-plan resolve carry it.

The effective count is the maximum of the two (`Smolquery.Partitions.count/2`,
at most `Smolquery.Partitions.max_count/0` = 64). The runbook answer to a
backed-up table is `PATCH {"partitions": N}`. That needs no config change. It
also needs no fleet-at-rest window, once every node runs a release with
catalog-count support.

The raise is safe online because the lag runs one way. The planner reads the
catalog on every plan. A writer's cached schema trails by at most one
`schema_cache_ttl_ms`. A reader therefore expands more partitions than writers
fill. It answers long, never short. An unfilled partition's manifest is empty.
That same cache window makes an `insertId` retry that straddles the raise
at-least-once, exactly like a retry that straddles a ring join.

A lower count is refused (422): partitions past the count still hold hot rows
a reader would no longer expand. The catalog write itself is monotonic. A
lower count is a no-op. Concurrent raises therefore converge on the maximum.
No racing writer can lower a stored count behind the API's check.

Two residual caveats remain:

1. To lower the deployment *default* still needs the fleet at rest, for every
   table without its own catalog count.
2. During the rolling deploy that first ships this feature, a not-yet-upgraded
   query node ignores catalog counts. It would answer short. Raise a count
   only after the rollout completes.

### Retention and snapshot expiry

`Smolquery.StorageService.Retention` ages data out, for tables that opt in
with a policy (`PATCH` the table with
`{"retention": {"column": ..., "ttlMs": ...}}`). Nothing ever deletes rows.
The unit of expiry is the whole segment. Retention drops a segment only once
the *maximum* of the policy column across its rows has passed the horizon. It
reads that maximum from Parquet footer stats. A segment that straddles the
boundary therefore keeps all its rows until it ages out entirely. Missing or
unreadable stats mean the segment is kept. Retention that guesses is deletion.

Each retention sweep ends with snapshot expiry: it expires catalog snapshots
older than `snapshot_keep_ms`. Expiry is what turns any logical drop —
retention's or compaction's — into a physically reclaimable file. GC spares
every path some snapshot still references. Only expiry makes that test say no.

The DuckLake tests pin the verification: `ducklake_expire_snapshots` is sound
over externally-registered files. A pinned read of an expired snapshot fails
cleanly. `known_segments/1` shrinks. The current snapshot survives.

`snapshot_keep_ms` is the deployment's time-travel promise. It must exceed the
longest pinned query. It must also exceed the buffer's `retire_grace_ms`,
because expiry erases the registration history the planner's seal-membership
rule reads (defaults: 24 h against 10 min).

## Queries

`Smolquery.QueryService` is the read path. It runs async query jobs planned
against the catalog ∪ the hot tier. The `:query` role starts it. The surface
is `Smolquery.QueryService.Client`:

```elixir
{:ok, job, frame} = Smolquery.QueryService.Client.query(Smolquery.QueryService,
  "SELECT count(*) FROM analytics.events")

{:ok, job} = Smolquery.QueryService.Client.submit(name, sql)   # async
{:ok, job, frame} = Smolquery.QueryService.Client.fetch(name, job.id)
:ok = Smolquery.QueryService.Client.cancel(name, job.id)
```

Each job runs in its own process with its own private DuckDB engine. Two jobs'
views never collide. Cancellation kills the engine, and the query dies with
it. `job_memory_limit` binds one job, not the node. The engine's bootstrap
costs ~50 ms locally and ~650 ms on a production node — three extension
loads and an `ATTACH` to a catalog in another availability zone — so
`Smolquery.QueryService.EnginePool` keeps `warm_engines` of them built
ahead of demand (PL-50). A job takes one warm and owns it from then on;
the pool starts a replacement in the background and never blocks a job.
The pool also vouches for its engines — one probe statement when a build
finishes and one per engine on each recycle tick — so the checkout does no
I/O; with a lake in the catalog that probe is a DuckLake metadata read that
used to cost every query 230 to 440 ms at checkout (T-548).
`[:smolquery, :query, :engine]` reports which path served each job, and
`[:smolquery, :query, :engine_probe]` each probe's outcome.

DuckDB checks the signature of an extension's file on every `LOAD`, by hashing
all of it, and most of the CPU of a bootstrap is that check. With
`SMOLQUERY_EXTENSION_CHECK=once` the node remembers the files DuckDB checked
(`Smolquery.Engine.ExtensionLoader`), and a later engine loads the same,
unchanged files without a second check (T-775). DuckDB's check is on again
before the engine runs any statement of the bootstrap, and a running database
cannot turn it off. `[:smolquery, :engine, :extension_load]` reports each load.

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant A as API edge
    participant J as Job runner
    participant Cat as DuckLake catalog
    participant B as Buffer nodes
    participant E as The job's DuckDB engine

    C->>A: POST /v1/queries
    A->>J: submit(sql)
    J->>J: parse with DuckDB — single SELECT only
    J->>Cat: current snapshot S + table schemas
    J->>B: hot manifests (every expected buffer node)
    B-->>J: entries + claim keys + min-max stats
    J->>J: prune by WHERE, drop entries sealed by S
    J->>E: ORDER BY col LIMIT n over one table: probe the newest entries for the n-th value, drop entries short of it
    J->>E: CREATE OR REPLACE VIEW per table — lake pinned at S, unioned with read_parquet(urls)
    J->>E: disable + lock external access, then run the user's SQL
    E-->>J: Arrow → Explorer frame
    J-->>C: job + first page of rows
```

The planner never rewrites SQL (Structured Query Language). One step after
planning does wrap the statement, and only on the path that returns rows:
when a referenced table declares a `VARIANT` column, the runner describes the
result and casts each `VARIANT` result column to JSON in an outer `SELECT`
(`Smolquery.QueryService.VariantResults`), because Arrow cannot carry a
variant. An `EXPLAIN` sees the statement as written. The planner finds each
table the query references with DuckDB's own parser. The parser doubles as the
read-only gate: only a single SELECT serializes. For each table, the planner
creates `<dataset>.<table>` as a view in the job engine's own catalog. The
view shadows the attached lake:

```sql
CREATE OR REPLACE VIEW "analytics"."events" AS SELECT "id", "ts" FROM (
  SELECT * FROM "lake"."analytics"."events" AT (VERSION => 42)   -- sealed, pinned
  UNION ALL BY NAME
  SELECT CAST("id" AS BIGINT) AS "id", CAST("ts" AS TIMESTAMP) AS "ts"        -- hot, by column id
  FROM read_parquet(['http://…/01A.parquet', 'http://…/01B.parquet'])       -- lazy: no union_by_name (T-453)
)
```

Properties worth knowing:

- **One snapshot per job, and rows count exactly once while sealing — and
  compaction — run underneath.** The sealed side is pinned
  `AT (VERSION => S)`. The planner includes a hot micro-segment if, and only
  if, it carries no claim, or its claim's sealed keys were not all *registered
  by* `S`. The test is `Catalog.registered_through/3`, not the at-`S` file
  listing: compaction may have dropped a sealed file a live hot entry still
  names, and a drop never un-commits a seal. The commit that makes rows appear
  in the sealed tier is the same event that excludes their micro-segments.
  There is no gap, at any crash point. The reader-side and maintenance crash
  matrices walk that through the public surface.
- **Hot rows have no snapshot.** An acked write is visible to the next query.
  That is read-your-writes, not an inconsistency.
- **Both tiers project onto the catalog's schema.** A micro-segment written
  before a column was added reads back with NULLs there. A sealed segment does
  the same.
- **Manifest-level pruning drops hot files before DuckDB pays an HTTP footer
  read for each** (~0.7 ms/file). The pruning applies WHERE conjuncts
  against flush-time min-max stats: the statement's own, and those of a CTE
  body, a subquery that is a whole FROM, and each side of a set operation
  (T-532), which is where a ClickHouse client such as HyperDX writes its
  window. A bound may be a constant, a TIMESTAMP or DATE cast, or
  `fromUnixTimestamp64Milli(n)` and its kin. It is conservative in every
  uncertain case, and a table the statement reads twice is one: every
  reference reads the table's one view, so one reference's WHERE prunes
  nothing (T-533). The sealed tier prunes itself: DuckLake keeps stats at
  registration.
- **A last-N query reads the newest hot files, not all of them** (T-400). An
  `ORDER BY col DESC LIMIT n` is not a WHERE conjunct, and DuckDB applies it
  only after a footer read per file — hundreds of round trips under ingest
  for the one or two files that hold the answer. When the statement is one
  SELECT over one table, ordered by a plain column with a constant LIMIT,
  the planner probes the newest entries (by their stats) with the user's own
  WHERE for the n-th value of `col`, then keeps only the entries whose stats
  can reach it. The probe's rows are real rows of the answer set, so the
  bound is sound; a WHERE naming a volatile function (`random()`) is not
  probed, and a probe that finds fewer than n rows, or fails, keeps every
  entry. The probe runs before lockdown, with extension autoload off. `SMOLQUERY_TOP_N_PROBE_ROWS` sizes the second probe round
  and `0` turns the bound off.
- **An unordered, unfiltered `LIMIT n` reads the fewest hot files that hold
  n rows** (T-449). `SELECT * FROM t LIMIT 50` — the table page's preview, the
  editor's sample query — is answered by any n rows, so the planner covers n
  with the sealed tier's row count at the snapshot and then the newest
  micro-segments, and hands DuckDB only those. The hot read unions files by
  name, which makes DuckDB open every listed file before its first row, so
  the LIMIT alone never stopped early: a preview over 8,000 hot files scanned
  all 8,000. A WHERE, an ORDER BY, an aggregate, or any function call in the
  select list disqualifies; the plan then reads every file as before.
- **A plan that cannot use flush-time stats does not fetch them** (T-449).
  Only the WHERE pruner and the Top-N probe read an entry's stats, and they
  are most of its bytes (~7.6 KB with, ~0.4 KB without, T-328). An
  unfiltered, unordered query fetches the manifest as `GET …?stats=false`;
  planning the preview of a table with 8,000 hot files took 5.3 s and peaked
  1.1 GiB above baseline in the BEAM with the stats, which is what OOMKilled
  the sandbox's query pods at a 3 Gi limit.
- **An unreachable buffer owner fails the query.** Sealed-only rows behind a
  green status would be a wrong answer.
- **A `catalog.schema.table` reference federates** (T-324). A catalog name
  matching a connection registered through `/v1/connections` attaches that
  Postgres into the job engine, read-only, and the user's SQL reaches it
  directly. A name matching nothing keeps the error it has always been, so a
  typo stays a typo. Federated tables get no view and no snapshot: the remote
  database moves on its own, so a query joining a smolquery table against a
  federated one reads the local side at a pinned snapshot and the remote side
  as of whenever DuckDB scans it. The catalog is asked about connections only
  when a catalog-qualified reference actually appears, so a query that never
  federates pays nothing for the feature.
- **User SQL is locked down, in two places.** The planner allowlists the table
  functions a FROM clause may name — pure generators (`range`,
  `generate_series`, `repeat`, `unnest`) and nothing that reads a file, a
  catalog, or a socket. After planning, each job engine also disables DuckDB's
  external access, and so does every shard engine a scattered query runs on
  a peer or a burst runner (T-690). Readable is exactly the runtime's
  `allowed_directories` (the data dir and catalog paths by default) plus the
  plan's own micro-segment URLs; a shard engine adds only its own fresh
  output directory, which is where its partial is written. The configuration
  is locked in full (`Smolquery.QueryService.Lockdown`), so SQL cannot turn
  it back on. `lockdown: false` restores the trusted
  posture, and drops both gates together. A deployment whose sealed segments
  live outside the data dir names them in `allowed_directories`.

  The parser gate is not redundant with the engine's (T-321). `refs/1`
  collects `BASE_TABLE` nodes, and a table function is not one, so table
  functions used to reach the engine unclassified — safe for `read_csv`, which
  external access stops, and not safe for DuckDB's `postgres` extension, which
  connects regardless of that setting. That extension is already loaded
  wherever catalog metadata is Postgres, because the job engine's `ATTACH
  'ducklake:postgres:...'` autoloads it before lockdown applies. Under full
  lockdown, `duckdb_databases()` returned the catalog's own connection string
  with its password, and `postgres_scan` accepted that string and read the
  catalog. Both are table functions. An allowlist, not a denylist, because the
  unaudited surface is large and the next extension ships its own readers.

### Clustered fan-out

In a cluster, the planner ignores `buffer_base_url`. Instead, it fans each
table's manifest fetch out to *every* ring member, at URLs derived from node
names (`http://<host-part-of-node-name>:<buffer_hot_port>`). The planner asks
every member, not just the table's current owner. A ring change moves
ownership instantly while the previous owner still holds the table's acked,
unsealed tail. A fetch from only the new owner would silently drop those rows
from results until they seal.

"Member" means the live ring *plus* the fleet `SMOLQUERY_BUFFER_NODES` says to
expect. A crashed node leaves `:pg` indistinguishably from a drained one. It
would otherwise be absent rather than unreachable. Any member that cannot
answer fails the whole plan with a `503`, the same honesty as single-node. The
failure is deliberately coarse: one dead buffer node fails every query, not
only those over tables it held. Nothing durable records which nodes hold
unsealed rows for which table. A per-table holder registry would narrow the
failure (tracked as T-95).

`Smolquery.BufferService.Drain.drain/2` is the planned counterpart. It takes a
node out of the ring on purpose. It force-seals everything the node owns. It
waits for the seal to land before the node stops being an owner. A planned
fleet shrink therefore loses nothing an unplanned node death would not already
risk. A drained node is still expected to answer reads until it is dropped
from `SMOLQUERY_BUFFER_NODES`. Draining leaves it holding nothing, so it
answers an honest empty manifest.

To shrink the fleet:

1. Drain the node.
2. Stop the node.
3. Remove the node from the configuration.

### Distributed execution (PL-49)

DuckDB parallelizes one query across threads inside one instance, and no
further. A query that decomposes — `count`, `sum`, `min`, `max`, `avg`,
with or without `GROUP BY`, ordered and limited only at the end — can go
wider than one instance (`Smolquery.QueryService.Scatter`):

1. `Smolquery.QueryService.Decomposer` splits the SQL into a *partial*
   query and a *final* query, by surgery on DuckDB's own AST (abstract
   syntax tree). A query it cannot split exactly refuses, and the job runs
   the single-engine path above. Refusal is the common case and costs
   nothing. So does a query with no scan to shard: a bare
   `SELECT count(*) FROM t` is answered from parquet footers and
   hot-manifest row counts, and scattering it only adds the fixed costs
   (T-448 measured it 2.7× slower distributed).
2. The job's file list — the sealed segments at the pinned snapshot, plus
   the pruned hot-tier URLs — is sharded round-robin across the workers.
3. Each worker (`Smolquery.QueryService.PartialWorker`) starts its own
   private DuckDB engine, defines the table view over its shard, runs the
   partial, and returns the result as parquet bytes.
4. The job engine merges the partials with the final query, inside the
   same result bound as any other query.

Any worker failure falls back to the single-engine path, so distribution
never fails a query that works without it. A distributed answer carries
`scatter` on the job (shard count, partial bytes); `null` means the ordinary
scan answered, fallbacks included. It is on by default;
`SMOLQUERY_DISTRIBUTED_QUERY=false` is the kill switch, and a job's own
`distributed` option overrides it either way, except on one query node with
no runners (below).

**Where the workers are.** The workers are the nodes that hold
the `:query` role — the members of the query service's own `:pg` group, the
same membership mechanism the buffer and storage rings use, with no per-query
probing. The split is the scan only: the coordinator is always the node that
received the request, because `Smolquery.QueryService.Client` is node-local.

**One query node never scatters (T-769).** A second engine on the same machine
has no spare CPU to use, and it still pays the fixed costs: in the
bench-matrix ClickBench runs, Q1 took 382 to 516 ms on one engine and 1,262 to
2,134 ms over four.
This holds whatever a job's `distributed` option says. The coordinator refuses
before the job engine plans anything. On a node that leases runners, an `auto`
job is judged from the plan's own sealed bytes, with no catalog read. It also
refuses whenever only one shard would be left after the deal, such as a burst
job whose files are all hot.

A leased burst runner is a second machine, so one node with runners still
scatters, unless the backend is `local`, whose runners share this machine. A
runner shard that fails there does not retry on the only peer: each failed
runner's retry would land on that one machine, so the job falls back to one
engine at once, and a failed runner merge shard leaves its inputs to the final
merge. The shard the node ran for itself stops when the scatter gives up on it:
its engine's canceller cancels the statement when the shard's task is killed,
so it does not scan beside the fallback.

What the spike measured (PL-48, `bench/results/distributed_query.md`): at a
constant thread budget, K instances match one instance on every shape and
beat it by 1.3–1.4× on a high-cardinality group-by. The cost is the partial
size — kilobytes for global aggregates, ~10 MiB per shard when the partial
is a ~500k-group group-by.

## Roles

One release holds four services plus five edges: the HTTP front door, the
web UI (user interface), the Postgres wire listener, the ClickHouse HTTP
listener, and the VictoriaMetrics listener. A node starts only
the subtrees its roles name.
`SMOLQUERY_ROLES` is a comma-separated list, or `all`:

```sh
SMOLQUERY_ROLES=all                # default when unset — single-node dev
SMOLQUERY_ROLES=query              # a query-only node
SMOLQUERY_ROLES=api,ingest,buffer
SMOLQUERY_ROLES=web,query          # the UI and the jobs it runs
```

| role | subtree |
|---|---|
| `api` | `SmolqueryApi` — the HTTP front door, a Phoenix endpoint on Bandit |
| `ingest` | `Smolquery.IngestService` — schema lookup and batching; validation is deferred to flush/salvage |
| `buffer` | `Smolquery.BufferService` — the hot tier and `HotServer`; since T-439 it holds a catalog engine of its own, to confirm a batch's column ids before writing them |
| `storage` | `Smolquery.StorageService` — seal, compact, retention, GC |
| `query` | `Smolquery.QueryService` — query jobs, and a scatter worker for every other query node's jobs |
| `web` | `SmolqueryWeb` — the LiveView UI |
| `pg` | `SmolqueryPg` — the Postgres wire listener, a `ThousandIsland` server that runs `SELECT` through the node's query service ([postgres-wire.md](postgres-wire.md)) |
| `clickhouse` | `SmolqueryClickHouse` — the ClickHouse HTTP listener, a Bandit server that writes `RowBinary` through the node's ingest service and runs queries through its query service ([clickhouse.md](clickhouse.md)) |
| `victoriametrics` | `SmolqueryVictoriaMetrics` — the VictoriaMetrics listener, a Bandit server that writes Prometheus remote write from vmagent or Prometheus through the node's ingest service, one row per sample, and answers Grafana's MetricsQL and label queries through its query service ([victoriametrics.md](victoriametrics.md)) |

Unknown role names fail the boot. They do not silently start nothing. See
`Smolquery.Roles`.

A cluster is `CATALOG_DATABASE_URL` plus one Postgres every node can reach.
You stand up nothing else. The variable tiers the DuckLake catalog onto
Postgres. It also enables node discovery (`Smolquery.Cluster`, over
`libcluster_postgres`) through that same database. It also flips `HotServer`'s
bind from loopback to `0.0.0.0`, because peers read each other's hot tiers
over HTTP.

## Observability

Every service emits plain `:telemetry` events at its seams. The events cover:

- ingest accept/reject
- buffer group commits (count, rows, time)
- admission refusals
- batch-dedup hits
- seal attempts
- compaction swaps
- hot-tier reads, by route
- retention drops
- snapshot expiry
- GC sweeps
- terminal query jobs
- API requests

`Smolquery.Telemetry` aggregates the events into counters. `GET /metrics`
renders Prometheus text. The route lives on the API endpoint and on
`Smolquery.MetricsServer`. The MetricsServer is a role-independent listener
(`SMOLQUERY_METRICS_PORT`, default 4003). Every node starts it, so a
buffer-only or storage-only node is scrapable too (T-302). An exporter that
wants a different backend attaches to the same events. It touches no call
site.

The metrics are counters only, with paired totals for means
(`smolquery_buffer_commit_microseconds_total / smolquery_buffer_commits_total`).
Labels come from closed sets, so code bounds cardinality, not traffic.

Commit **size** and **frequency** are first-class, not derived (T-333). Tuning
the group commit needs both, and a mean answers neither on its own.

- `smolquery_buffer_flush_trigger_total{reason}` says *why* a window closed:
  `rows`, `bytes`, `interval`, `idle`, `schema`, `flush`, `drain`, or
  `shutdown`, and for packed columns also `returned` (every caller to expect is
  waiting) and `ready` (no commit and no caller to wait for). This is the single
  fact that names the knob in control. Raising `flush_max_bytes` from 2 MB to
  48 MB once changed nothing at 2-8 virtual users, because the 1 s interval was
  closing every window. That took a before-and-after latency comparison to
  establish. This counter says it outright.
- `smolquery_buffer_log_commits_total` and its `microseconds` total count the
  commits of packed columns to the commit log, which is what their callers wait
  for. `smolquery_buffer_commits_total` counts the micro-segments they become.
- `smolquery_buffer_commit_rows_bucket{le}` is the size distribution. A mean of
  5,292 rows is equally consistent with every commit being 5,292 and with half
  being 800 and half 10,000. Seal cost scales as roughly `segments^1.21`, so
  those two have very different consequences. The buckets are cumulative
  counters, not a histogram family.
- `smolquery_buffer_commit_bytes_total` is the unit `flush_max_bytes` gates on.
  Row width varies by table, so rows do not substitute for bytes.
- `smolquery_buffer_commit_scanned_columns_total` counts columns of committed
  group commits whose stats the writer had to take from a scan of the staged
  file, because the `COPY`'s `RETURN_STATS` gave none or gave text it could not
  read. Only `MAP` columns are expected there. A rise on a
  table without maps means a type has started falling back, which costs a
  read of the file on every flush.
- `smolquery_seal_segment_bytes_total` is compressed Parquet as written, which
  is what seal and compaction actually pay for. `smolquery_seal_segments_total`
  counts segments, not their size.

Hot-tier reads count their *bytes*, not only their requests (T-315). The two
manifest routes and the segment route differ by orders of magnitude, so a
request count alone cannot say which one is spending a buffer node.
`smolquery_hot_manifest_entries_total{route="manifest",method="get"}` divided by
that series' request count is the unsealed backlog depth, which is the pass or
fail criterion for any sustained-rate measurement.

`smolquery_hot_manifest_index_entries_total{change}` is the one series that says
whether a node's hot manifest index is in steady state or growing (T-320).
`smolquery_buffer_unsealed_entries` and `smolquery_buffer_unsealed_bytes` are
the depth itself, as gauges the manifest republishes on every change, beside
`smolquery_buffer_unsealed_entries_limit`, the count the node refuses commits
at (T-457). Alert on the ratio well before it reaches one;
`smolquery_buffer_backlog_refused_rows_total` counts the rows refused once it
has.

Memory is the one family of gauges beside the `_info` shapes (T-451).
`Smolquery.MemoryMetrics` samples every 250 ms what the cgroup charges the
container (`smolquery_memory_cgroup_bytes{kind="current|anon|file|slab"}`), the
highest charge of the last 60 s (`smolquery_memory_cgroup_peak_bytes` — a scrape
interval is longer than the spike that kills a pod), the limit
(`smolquery_memory_cgroup_limit_bytes`), the kernel's cumulative ceiling hits
and kills (`smolquery_memory_cgroup_events_total{kind="max|oom_kill"}`), the
resident set (`smolquery_memory_rss_bytes`, `_peak_bytes`) and the BEAM's own
split (`smolquery_memory_beam_bytes{kind="total|processes|binary|ets"}`). The
difference between the cgroup's charge and the BEAM's total is DuckDB and its
allocator, which neither accounts for; that gap is where the buffer pods' OOM
kills lived.
`added + recovered - reaped` is the resident entry count, which nothing else
reports. `retired` falling behind `added` means sealing is not keeping up — the
one condition under which nothing is ever reaped, because an entry is only
droppable `retire_grace_ms` after a sealer retires it. Even when sealing keeps
up, the grace window holds a floor of roughly `flush_rate x retire_grace_ms / 1000`
entries — the flush rate times the grace window in seconds, and nothing bounds the index: `max_buffered_rows` and
`max_buffered_bytes` bound the accumulator, not this.

`smolquery_hot_manifest_compaction_bytes_reclaimed_total` is the same question
asked of the *log* rather than the index (T-319): it is the dead history that
would otherwise sit on the buffer's volume and be replayed on every restart. A
flat series alongside a live commit rate means compaction has stopped running,
which a node only notices at its next boot. Its companion
`smolquery_hot_manifest_compactions_total` prices the trigger — a rate that
tracks the commit rate means `manifest_compact_ratio` is too low to damp
anything, and the rewrite is running far more often than it repays.

They also carry a `method` label, narrowed to `get`, `head`, `post` or `other`.
A `HEAD` counts zero bytes, because `httpfs` sends one before every segment read
and counting the size it asked about would double every segment. But a `HEAD`
still pays for the work: one on the manifest route builds the whole document
before discarding it. The label is what keeps those two facts readable together
— duration and entries are real on a `HEAD`, bytes are zero — so the pair says
how much of a route's cost never reaches the wire.

`Smolquery.Lifecycle` is the second consumer of the same events (T-295). It
rebroadcasts the per-table events (commits, seal attempts, compaction swaps)
over `Smolquery.PubSub`. The PubSub's pg adapter spans the cluster. The table
page's lifecycle card therefore updates live from whichever node did the work.
The two consumers stay strictly parallel: `/metrics` remains per-node state
that counts only what that node emitted. Nothing carried over PubSub lands in
another node's counters.

Terminal jobs are recorded in a `smolquery_jobs` table. The table lives inside
the same SQLite database that backs the DuckLake catalog (via DuckDB's
`sqlite` extension). Job status therefore outlives the result TTL
(time to live), even though the rows do not.

## Security posture (v1)

Three layers protect the system. Each layer fails closed:

- **The front door** requires the static Bearer key on every `/v1` route. A
  node that holds the `:api` role with no key refuses to boot.
- **Internal HTTP** (`HotServer`'s manifest and segment routes) requires the
  internal secret. Readers attach it: `HotClient` as a header, the DuckDB
  engines via an http `CREATE SECRET`. A single node generates one at boot. A
  cluster sets `SMOLQUERY_INTERNAL_SECRET` everywhere, or reads fail with
  401s.
- **User SQL** passes the planner's table-function allowlist, then runs with
  DuckDB's external access disabled and locked, on the job engine and on
  every shard engine alike (T-690). Readable is exactly
  `allowed_directories`, the micro-segment URLs the plan itself produced, and
  the sealed tier's `s3://<bucket>/` prefix when the sealed tier is an object
  store. The allowlist covers the readers external access does not — DuckDB's
  `postgres` extension connects with that setting off (T-321).

Single-tenant remains the model. Auth says *whether* you may query, not *which
tables*. Inter-node traffic can switch to mutual TLS (`GEN_RPC_TLS`,
`DIST_TLS`). Verification is chain-only against the cluster CA (certificate
authority), so the CA is the trust boundary.

The Postgres wire edge requires a password on every connection
(`SMOLQUERY_PG_PASSWORD`, or the API key), presented over SCRAM-SHA-256 by
default, so it does not cross the wire. `SSLRequest` upgrades to TLS when
`SMOLQUERY_PG_TLS_CERT`/`_KEY` are set, and is declined otherwise — the
listener binds loopback by default. A node with the `:pg` role refuses to
boot without the password.

The web UI requires its own basic-auth credential (`SMOLQUERY_WEB_USERNAME` /
`SMOLQUERY_WEB_PASSWORD`). The credential is not the API key, so a UI rotation
does not break an ingest client. A rotation also revokes existing UI sessions.
The UI binds loopback by default. A node with the `:web` role refuses to boot
without the credential.

## See also

- [Configuration reference](configuration.md) — every environment variable and
  application-config key.
- [HTTP API](api.md) — the `/v1` surface.
- [Postgres wire protocol](postgres-wire.md) — the `:pg` edge.
- [ClickHouse HTTP interface](clickhouse.md) — the `:clickhouse` edge.
- [VictoriaMetrics and Prometheus](victoriametrics.md) — the `:victoriametrics` edge: vmagent's remote write in, Grafana's MetricsQL out.
- [Benchmarks](benchmarks.md) — the measurements behind these decisions.
