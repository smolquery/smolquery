defmodule Smolquery.BufferService.Runtime do
  @moduledoc """
  A running buffer service's resolved configuration.

  Turning application config into handles — a store, a manifest, an ownership ring
  — costs a little work that the write path must not pay per batch. So it happens
  once at boot and lands in `:persistent_term`, where `Client` reads it for free.
  That is the whole reason this module exists: without it, `Client.write_batch/3`
  would rebuild a 128-point hash ring on every insert.

  Naming is derived from one instance name, the way `Smolquery.Engine` names its
  database and connection, so a test can run an isolated buffer service beside the
  application's own.

  ## Configuration

      config :smolquery, Smolquery.BufferService,
        dir: "priv/data/buffer",
        flush_interval_ms: 1_000,
        flush_idle_interval_ms: 5,
        commit_siblings: 5,
        flush_max_rows: 100_000,
        flush_max_bytes: 2_000_000,
        max_buffered_rows: 500_000,
        max_buffered_bytes: 64_000_000,
        ack_budget_ms: 5_000,
        write_timeout_ms: 15_000,
        control_timeout_ms: 15_000,
        seal_max_bytes: 67_108_864,
        seal_max_files: 64,
        seal_max_age_ms: 60_000,
        seal_retry_ms: 30_000,
        claim_valve_factor: 16,
        max_live_claims: 1,
        retire_grace_ms: 600_000,
        batch_id_keep_ms: nil,
        maintenance_interval_ms: 5_000,
        manifest_compact_min_bytes: 1_048_576,
        manifest_compact_ratio: 4,
        seal_consumer: {Smolquery.BufferService.SealLog, []},
        compression: :lz4raw,
        ring: [:"buffer1@host"]

  `:dir` is the root: segments go to a `Store.Local` beneath `segments/`, manifest
  logs to `manifests/`. They are separate because they answer to different rules —
  segments may move to an object store, while the log stays on the node that gave
  the ack.

  Pass `:store` to override the segment store outright:

      store: {Smolquery.Segments.Store.Local, dir: "/mnt/fast/buffer"}

  `:catalog` is where a table buffer confirms a batch's column ids before it
  writes them (T-439): a `Smolquery.Catalog` handle, DuckLake options, or
  nothing — in which case the application's `Smolquery.Catalog.DuckLake`
  configuration is resolved, as every other service resolves it, and the
  buffer starts a catalog engine of its own. `:none` runs the buffer without
  one, trusting the ids a writer sends; the test configuration does, so a
  buffer under test does not attach a lake it never reads, and a node whose
  configuration names no metadata database at all — a test peer brought up
  from a bare environment — runs the same way rather than fail to boot.

  `:write_pool_size` is how many DuckDB instances the flush spreads
  its encodes over — see `engine_for/2` for why it hashes on the segment id,
  and `engines/1` for the pool itself. It must be a positive integer no larger
  than `@max_write_pool_size`; `new/1` refuses anything else at boot rather
  than let a node come up looking configured. Each member is a whole
  `Smolquery.Engine` subtree carrying that module's own `:memory_limit`, so the
  declared DuckDB memory budget is `write_pool_size ×` it —
  `:backlog_max_entries` and `:backlog_max_bytes` (both default `nil`) are
  the ingest valve (T-457): a commit is refused with
  `{:error, {:backlog_full, refusal}}` once the node's unsealed manifest
  entries, or their bytes, reach a ceiling — before the batch reaches the
  buffer, and never on the seal path, which keeps draining. Entries left
  `nil` derive from the container's memory limit (`backlog_max_entries/2`),
  because the boot peak of adopting the backlog is what a deep hot tier
  turns into an OOM kill; bytes left `nil` are not gated.

  `:write_engine_memory_limit` (default `nil`) narrows the pool's members
  without touching the query engine's.

  Unset, it is `default_write_pool_size/0` — the node's scheduler count, capped
  at `@max_write_pool_size`. It used to be `1`, a quarter of the load rig's
  reference tuning and an eighth of what that rig measured fastest; a stock
  install was the one shape nobody benched. `:encode_concurrency` had the same
  problem at `2` and is now `default_encode_concurrency/0`, one encode per
  scheduler — so a single-scheduler container encodes serially, where it used to
  overlap two. That is the arithmetic saying what the node was told about its own
  CPU, and `2` was never a measurement.

  Both resolve in `new/1` rather than in the struct, because a struct default
  is evaluated when this module compiles: a release built on an eight-scheduler
  builder would carry that eight to every host it ran on. `Smolquery.Engine`
  resolves its absent thread setting at the same deployment-host boundary, so
  write-pool members and standalone engines see the same CPU budget. The `1`
  and `2` still sitting in the struct are the floor a hand-built `%Runtime{}`
  gets, not what a node boots on.

  Deriving the pool from the schedulers multiplies the declared DuckDB memory by
  the same factor, since nothing divides a size string — a sixteen-scheduler
  host inheriting a `2GB` engine limit declares 32 GB of write budget. Set
  `:write_engine_memory_limit` on a host where that matters;
  `Smolquery.DeployedShape` prints both factors on the `buffer shape:` line
  at boot.

  `:write_engine_threads` (default `nil`) does the same for threads. Left unset,
  the pool divides `Smolquery.Engine`'s thread count by its own size, in
  `Smolquery.BufferService.Supervisor`, where the size is known. That division
  describes a budget only while the pool is smaller than the thread count; above
  that it reaches its floor of one and stops dividing anything, which is where an
  operator states the number instead.

  `:replicator` is what a group commit requires beyond this node's disk
  before it acks (`Smolquery.BufferService.Replicator`), defaulting to the
  single-copy `Smolquery.BufferService.Replicator.None`:

      replicator: {Smolquery.BufferService.Replicator.None, []}

  `ack_budget_ms` is the write path's latency promise (PL-9): a batch whose
  Little's-law wait estimate exceeds it is refused at the `Endpoint` with
  `{:error, {:overloaded, predicted_ms}}` rather than queued in the buffer's
  mailbox toward a timeout. `:infinity` disables admission and restores
  silent queueing. It bounds *waiting*, where `max_buffered_rows`/`bytes`
  bound *memory* — the bench proved the queue that hurts is the mailbox,
  which the memory bounds never see.

  Every flush encodes through DuckDB: the spooled NDJSON bytes become Parquet
  in one `COPY` without ever being Elixir terms, and a rows batch is re-encoded
  to NDJSON on the way. There used to be a `flush_writer` choice with a Polars
  path behind it — the slower path, one that disabled the ingest edge's
  passthrough, and one that could not write a map or a variant. PL-57 removed
  it; a set `SMOLQUERY_FLUSH_WRITER` fails the boot so a pinned deployment
  notices.

  `flush_max_bytes` defaults to 2 MB rather than 8 MB. Measured on the
  comparison rig at 2,346-byte rows: 8 MB gave 24,067 rows/s at a 926 ms ack
  and 2 MB gave 29,533 at 780 ms. There is a floor under it — 1 MB drops to
  20,467 and 500 KB to 13,733 — because the encode has a fixed per-commit cost
  that stops being worth paying once the accumulate wait is short enough. The
  optimum is a function of how fast a partition fills, so re-measure it for a
  very different row width.

  `commit_siblings` and `flush_idle_interval_ms` make the group-commit wait
  adaptive, after Postgres's `commit_delay`/`commit_siblings` (T-202). An
  accumulation window that opens with fewer than `commit_siblings` inserts
  already in flight closes after `flush_idle_interval_ms` instead of
  `flush_interval_ms`. A window that opened long re-arms with the idle
  interval when a commit settles and the in-flight count falls below the
  threshold (T-285). The wait only buys batching when other writers are
  active; at one writer it is pure ack latency. `commit_siblings: 0` turns
  the short window off. See `Smolquery.BufferService.TableBuffer` for what
  counts as in flight and when the choice is made.

  A claim freezes the oldest unsealed entries up to `claim_valve_factor` ×
  `seal_max_bytes` and `claim_valve_factor` × `seal_max_files` — the byte
  valve bounds one sealed segment and the merge's staged bytes, the count
  valve bounds the merge's per-input footer round trips (T-288; see
  `Smolquery.BufferService.TableBuffer`).
  The storage side's merge bounds its own engine calls
  (`merge_inputs_per_call` on `Smolquery.StorageService.Runtime`), so a
  valve-sized claim is always safe to seal. A backlog past either valve
  retires in valve-sized claims, back to back, and a table under sustained
  ingest self-corrects (T-246, T-247). A custom `seal_consumer` inherits the
  same contract: a claim can hold up to the valves' bytes and file count, so
  a consumer that merges must bound its own calls the way
  `Smolquery.StorageService.Merge` does.

  `claim_valve_factor` is that multiplier, `16` by default. It was a module
  attribute until T-335, where a 488-segment claim on a 63-column table
  exhausted the merge engine's memory at 1 GiB, then its spill at 8 GiB, and
  then the merge's own call budget at 32 GiB — with no configuration that
  could shrink the claim. The factor is what sizes a claim against limits
  that live on the other side of the seal handoff, so it belongs with them:
  the merge's memory limit, its spill limit, and its call timeouts are all
  set per deployment, and the claim they must swallow was not.

  Lower it to seal a wide table in smaller pieces. Seal cost measured as
  roughly `segments^1.21`, so a claim four times smaller costs more than four
  times less, and a shorter merge shortens the window in which a table ref is
  blocked by its one live claim. Raise it to amortize the merge's fixed cost
  over more inputs on a table the engine can comfortably hold.

  `max_live_claims` is how many claims a ref may hold open at once (T-339,
  PL-47 phase 1). It defaults to `1`, the historical shape: one frozen claim,
  sealed serially. Above one, the maintenance pass keeps freezing valve-sized
  claims from the unclaimed tail while earlier claims are still merging, so a
  ref's seal work can occupy that many storage slots concurrently and its
  unsealed backlog drains toward zero instead of accumulating behind one
  merge. Sealed segments may then land out of input order within the ref;
  every consumer of the manifest is per-entry, so nothing reads that order.

  `retire_grace_ms` must exceed the longest query a planner can hold open — and
  the query service's `hot_pin_max_age_ms` (5 minutes), the lifetime of a
  pinned read such as a Postgres wire `REPEATABLE READ` block (PL-58 layer 8),
  by more than the cluster's clock skew. It is how long a retired micro-segment
  stays readable after a sealer committed it, and deleting one out from under
  an in-flight scan or a pinned block is exactly what it prevents.

  `batch_id_keep_ms` is how long a batch id is remembered, counted from the
  moment its micro-segment is added. `nil`, the default, remembers it as long as
  the micro-segment is held, which is until the seal plus `retire_grace_ms`. An id
  takes about 150 bytes, so a node that takes many small requests can need more
  memory for ids than for everything else. A shorter time costs exactly-once: a
  batch that is repeated after it is stored a second time. So it must exceed the
  longest time over which a client repeats a request.

  `manifest_compact_min_bytes` and `manifest_compact_ratio` decide when a
  table's manifest log is rewritten to hold only what it still describes
  (T-319). The log is append-only, so without this it grows with the node's
  lifetime write count and never with the tail it holds: a sandbox buffer node
  carried 814 MB across 106 logs, 105 of which described nothing, and paid to
  replay all of it on every restart before its hot server could listen.

  A log is compacted once it passes `manifest_compact_min_bytes` **and** has
  grown to `manifest_compact_ratio` times what the previous compaction left
  behind. The floor keeps a small log from being rewritten for no gain; the
  ratio makes the trigger scale with the table, so one carrying a genuinely
  large live set is not rewritten on every maintenance tick. A default of 4
  bounds the waste at 4x the live set, and the default floor of 1 MiB is
  roughly 350 records at the ~2,860 bytes/record measured on a 32-column
  table. Setting the floor to `0` compacts on the ratio alone; a ratio of `1`
  compacts on every tick that clears the floor, which is a benchmark setting
  rather than a production one.

  `fullsweep_after` is the spawn option that `TableBuffer` and its `Committer`
  start under (T-330). Both processes are long lived and both take a whole
  payload onto their heap per group commit, so the OTP default of 65,535 keeps
  every payload they ever handled resident: the garbage sits on the old heap,
  and only a fullsweep collects an old heap. A loaded buffer pod measured
  1,892 MB in process heaps against a live set of 0.0 MB, and one forced
  collection freed 2,394 MB in 70 ms. `0` therefore makes every collection a
  fullsweep. A small non-zero value does not help here: the same profile found
  one minor collection against 825 MB of garbage, so the sweep would still
  arrive gigabytes late. The cost is proportional to the live set, which is
  what makes `0` affordable on exactly these two processes.

  `fullsweep_after` only decides what a collection does, not that one happens,
  so both processes also hibernate at their idle points — see
  `Smolquery.BufferService.TableBuffer`.

  `hot_server_ip` / `hot_server_port` are where `HotServer` binds to serve
  micro-segments to DuckDB over `httpfs`. They say nothing about how a segment's
  URL is built — `HotServer` composes that from each request's own host and port,
  so the same manifest response is correct whether this bound its configured port
  or an OS-assigned one (`0`, what tests use to run many instances side by side).
  """

  require Logger

  alias Smolquery.BufferService.HotManifest
  alias Smolquery.BufferService.Replicator
  alias Smolquery.BufferService.Ring
  alias Smolquery.Catalog
  alias Smolquery.Engine
  alias Smolquery.Segments.Store

  @enforce_keys [:name, :manifest, :store, :ring, :replicator]
  defstruct [
    :name,
    :manifest,
    :store,
    :ring,
    :replicator,
    :spool_dir,
    :catalog,
    :catalog_opts,
    catalog_connections: 4,
    flush_interval_ms: 1_000,
    flush_idle_interval_ms: 5,
    commit_siblings: 5,
    flush_max_rows: 100_000,
    flush_max_bytes: 2_000_000,
    max_buffered_rows: 500_000,
    max_buffered_bytes: 64_000_000,
    ack_budget_ms: 5_000,
    write_timeout_ms: 15_000,
    control_timeout_ms: 15_000,
    seal_max_bytes: 67_108_864,
    seal_max_files: 64,
    seal_max_age_ms: 60_000,
    seal_retry_ms: 30_000,
    claim_valve_factor: 16,
    max_live_claims: 1,
    retire_grace_ms: 600_000,
    maintenance_interval_ms: 5_000,
    manifest_compact_min_bytes: 1_048_576,
    manifest_compact_ratio: 4,
    seal_consumer: {Smolquery.BufferService.SealLog, []},
    compression: :zstd,
    encode_concurrency: 2,
    write_pool_size: 1,
    write_engine_memory_limit: nil,
    write_engine_threads: nil,
    row_validator: nil,
    fullsweep_after: 0,
    hot_server_ip: {127, 0, 0, 1},
    hot_server_port: 4001,
    backlog_max_entries: nil,
    backlog_max_bytes: nil
  ]

  @type t :: %__MODULE__{
          name: atom(),
          manifest: HotManifest.t(),
          store: Store.t(),
          ring: Ring.t(),
          replicator: Replicator.t(),
          spool_dir: Path.t(),
          catalog: Catalog.t() | nil,
          catalog_opts: keyword() | nil,
          catalog_connections: pos_integer(),
          flush_interval_ms: pos_integer(),
          flush_idle_interval_ms: non_neg_integer(),
          commit_siblings: non_neg_integer(),
          flush_max_rows: pos_integer(),
          flush_max_bytes: pos_integer(),
          max_buffered_rows: pos_integer(),
          max_buffered_bytes: pos_integer(),
          ack_budget_ms: timeout(),
          write_timeout_ms: timeout(),
          control_timeout_ms: timeout(),
          seal_max_bytes: pos_integer(),
          seal_max_files: pos_integer(),
          seal_max_age_ms: pos_integer(),
          seal_retry_ms: pos_integer(),
          claim_valve_factor: pos_integer(),
          max_live_claims: pos_integer(),
          retire_grace_ms: pos_integer(),
          maintenance_interval_ms: pos_integer(),
          manifest_compact_min_bytes: non_neg_integer(),
          manifest_compact_ratio: number(),
          seal_consumer: {module(), term()},
          compression: atom(),
          encode_concurrency: pos_integer(),
          write_pool_size: pos_integer(),
          write_engine_memory_limit: String.t() | nil,
          write_engine_threads: pos_integer() | nil,
          row_validator: {module(), atom()} | nil,
          fullsweep_after: non_neg_integer(),
          hot_server_ip: :inet.ip_address(),
          hot_server_port: :inet.port_number(),
          backlog_max_entries: pos_integer() | nil,
          backlog_max_bytes: pos_integer() | nil
        }

  @limits [
    :catalog_connections,
    :flush_interval_ms,
    :flush_idle_interval_ms,
    :commit_siblings,
    :flush_max_rows,
    :flush_max_bytes,
    :max_buffered_rows,
    :max_buffered_bytes,
    :ack_budget_ms,
    :write_timeout_ms,
    :control_timeout_ms,
    :seal_max_bytes,
    :seal_max_files,
    :seal_max_age_ms,
    :seal_retry_ms,
    :claim_valve_factor,
    :max_live_claims,
    :retire_grace_ms,
    :maintenance_interval_ms,
    :manifest_compact_min_bytes,
    :manifest_compact_ratio,
    :seal_consumer,
    :compression,
    :encode_concurrency,
    :write_pool_size,
    :write_engine_memory_limit,
    :write_engine_threads,
    :row_validator,
    :fullsweep_after,
    :hot_server_ip,
    :hot_server_port,
    :backlog_max_entries,
    :backlog_max_bytes
  ]

  @codecs [:lz4raw, :zstd, :snappy, :gzip, :uncompressed]

  # What one unsealed manifest entry costs a buffer node to adopt at boot,
  # roughly: the sandbox's buffer-2 needed a 7,666 MiB peak to adopt 331,000
  # entries (T-451), and the task that filed the valve put the slope at about
  # 15 KB per entry. The ceiling keeps that peak inside half the container.
  @boot_bytes_per_entry 15_360
  @backlog_entries_floor 4_096
  @backlog_entries_fallback 200_000

  # A sanity ceiling, not a tuned one. Each pool member is a whole
  # `Smolquery.Engine` subtree — an `Adbc.Database`, a connection, and that
  # module's own `:memory_limit` and thread count — so the pool's declared budget
  # scales linearly with this number. The ceiling is here so a fat-fingered extra
  # digit is refused at boot rather than declaring tens of gigabytes of DuckDB
  # memory limits and a thread per member per scheduler.
  @max_write_pool_size 32

  @default_dir "priv/data/buffer"

  @doc """
  Resolves configuration into a runtime.

  Application config for `Smolquery.BufferService` supplies the defaults; `opts`
  overrides them, so a test passes what it needs and inherits the rest.

  `:write_pool_size` and `:encode_concurrency` are the two whose default is a
  measurement of the host rather than a number in this file — see
  `default_write_pool_size/0` and `default_encode_concurrency/0`. They are
  resolved here, at boot, for the reason the moduledoc gives: a struct default
  would freeze the *builder's* scheduler count into the release.

  Raises on a `compression` outside #{inspect(@codecs)}, for the same reason
  `Smolquery.StorageService.Runtime` does: a codec discovered bad per group
  commit would fail every flush rather than once, here, at boot. The default
  stays `:zstd` because switching to `:lz4raw` measured *neutral* on the
  replication rig (71.6k vs 73.2k rows/s, run-to-run noise) — the group
  commit's serial cost lives in its other legs, not the codec — and cheaper
  encode was the only reason to prefer lz4 for segments the sealer re-encodes
  within seconds anyway.
  A commit of packed columns is always written with zstd at level 1, whatever
  this says: `Smolquery.Segments.ColumnarWriter` has no other codec.

  Raises for the same reason on a `write_pool_size` that is not a usable pool
  size. `struct!/2` raises only on an *unknown* key, so a known key holding
  nonsense would be written verbatim and detonate somewhere that cannot report
  it: `0` names an engine `Engine-1` that was never started and then raises
  inside `:erlang.phash2/2` on the first flush, taking the committer and every
  unacked batch with it.

  `:encode_concurrency` gets the same gate: a `0` reaching the committer
  starts no encodes, and the table silently fills to `buffer_full`.

  `:commit_siblings` and `:flush_idle_interval_ms` are gated too: a negative
  idle interval detonates in `Process.send_after/3` at a table's first
  accumulation, far from the config that set it.

  `:claim_valve_factor` is gated because a `0` multiplies both seal valves to
  zero: `claim_batch/3` would take no entries and the table would freeze empty
  claims forever, never sealing a row.

  `:max_buffered_bytes` and `:max_buffered_rows` are checked against their
  flush triggers. An inverted pair parks the accumulator below the trigger
  and refuses writes with `buffer_full` until a timed flush drains it, so
  `new/1` logs a warning that names the pair. It stays a warning rather than
  a raise: a small ceiling under a large trigger is also the deliberate
  shed-first shape the backpressure tests boot.

  `Replicator.SegmentShipping` needs a replication factor of at least 2, in
  either configuration shape — a factor below that acks replicated durability
  with zero read tolerance.
  """
  @spec new(keyword()) :: t()
  def new(opts \\ []) do
    config =
      :smolquery
      |> Application.get_env(Smolquery.BufferService, [])
      |> Keyword.merge(opts)
      |> Keyword.put_new_lazy(:write_pool_size, &default_write_pool_size/0)
      |> Keyword.put_new_lazy(:encode_concurrency, &default_encode_concurrency/0)

    validate_compression!(Keyword.get(config, :compression, :zstd))
    validate_write_pool_size!(Keyword.fetch!(config, :write_pool_size))
    validate_encode_concurrency!(Keyword.fetch!(config, :encode_concurrency))
    validate_commit_siblings!(Keyword.get(config, :commit_siblings, 5))
    validate_flush_idle_interval!(Keyword.get(config, :flush_idle_interval_ms, 5))
    validate_fullsweep_after!(Keyword.get(config, :fullsweep_after, 0))
    validate_claim_valve_factor!(Keyword.get(config, :claim_valve_factor, 16))
    validate_max_live_claims!(Keyword.get(config, :max_live_claims, 1))

    Enum.each([:backlog_max_entries, :backlog_max_bytes, :batch_id_keep_ms], fn key ->
      validate_optional_positive!(key, Keyword.get(config, key))
    end)

    name = Keyword.get(config, :name, Smolquery.BufferService)
    dir = Keyword.get(config, :dir, @default_dir)
    store = build_store(config, dir)
    connections = Keyword.get(config, :catalog_connections, 4)
    validate_catalog_connections!(connections)
    {catalog, catalog_opts} = resolve_catalog(Keyword.get(config, :catalog), name, connections)

    runtime =
      struct!(
        %__MODULE__{
          name: name,
          store: store,
          catalog: catalog,
          catalog_opts: catalog_opts,
          spool_dir: Keyword.get(config, :spool_dir, Path.join(dir, "spool")),
          manifest:
            HotManifest.new(
              name: manifest(name),
              log_dir: Keyword.get(config, :log_dir, Path.join(dir, "manifests")),
              store: store,
              batch_id_keep_ms: Keyword.get(config, :batch_id_keep_ms)
            ),
          ring: Ring.new!(Keyword.get(config, :ring, [node()])),
          replicator:
            Replicator.new(
              Keyword.get(config, :replicator, {Smolquery.BufferService.Replicator.None, []})
            )
        },
        Keyword.take(config, @limits)
      )

    warn_inverted_capacity(runtime)
    validate_replicator!(runtime.replicator)

    runtime
  end

  defp resolve_catalog(:none, _name, _connections), do: {nil, nil}

  defp resolve_catalog(nil, name, connections) do
    if Keyword.has_key?(Application.get_env(:smolquery, Catalog.DuckLake, []), :metadata),
      do: resolve_catalog([], name, connections),
      else: {nil, nil}
  end

  defp resolve_catalog(catalog, name, connections) do
    case Catalog.DuckLake.resolve(catalog, catalog_engine(name)) do
      {catalog, nil} -> {catalog, nil}
      {catalog, opts} -> {catalog, Keyword.put(opts, :connections, connections)}
    end
  end

  defp validate_optional_positive!(_key, nil), do: :ok
  defp validate_optional_positive!(_key, count) when is_integer(count) and count > 0, do: :ok

  defp validate_optional_positive!(key, other) do
    raise ArgumentError,
          "config :smolquery, Smolquery.BufferService, #{key}: must be a positive integer " <>
            "or nil, got: #{inspect(other)}"
  end

  @doc """
  What one unsealed manifest entry costs the node to adopt at boot, in
  bytes, as the backlog ceiling assumes it (T-457).
  """
  @spec boot_bytes_per_entry() :: pos_integer()
  def boot_bytes_per_entry, do: @boot_bytes_per_entry

  @doc """
  The most unsealed manifest entries this node may hold before it refuses
  commits (T-457).

  An explicit `backlog_max_entries` wins. Left `nil`, the ceiling derives
  from the container's cgroup memory limit: adopting the backlog after a
  restart peaks at about `boot_bytes_per_entry/0` per entry, and a node
  must be able to adopt what it holds — a pod that cannot boot cannot run
  the heal that would drain it — so the ceiling is the limit over twice
  that, leaving the other half for the BEAM, the encodes and everything
  else the sampler charges the container with, and never below
  #{@backlog_entries_floor}. Without a cgroup limit it is
  #{@backlog_entries_fallback}, which is a 6 Gi container's derivation
  near enough, since bare metal states no ceiling of its own.

  The limit was raised three times in one day on the sandbox — 4 Gi, 6 Gi,
  8 Gi — and the backlog outgrew each one, because the boot peak follows the
  backlog. A ceiling on the backlog is what makes the container limit a
  fixed, checkable number instead of a moving target.
  """
  @spec backlog_max_entries(t(), {:ok, pos_integer()} | :none) :: pos_integer()
  def backlog_max_entries(runtime, cgroup \\ Smolquery.CgroupMemory.limit_bytes())

  def backlog_max_entries(%__MODULE__{backlog_max_entries: entries}, _cgroup)
      when is_integer(entries),
      do: entries

  def backlog_max_entries(%__MODULE__{}, {:ok, bytes}),
    do: max(div(bytes, 2 * @boot_bytes_per_entry), @backlog_entries_floor)

  def backlog_max_entries(%__MODULE__{}, :none), do: @backlog_entries_fallback

  @doc """
  The runtime with its entry ceiling resolved (`backlog_max_entries/2`),
  once, at boot: `Smolquery.BufferService.Supervisor` starts with this, so
  the valve on every commit reads a struct field and never the cgroup. A
  runtime nobody resolved keeps `nil` and admits everything, which is what
  a bare `new/1` in a test gets.
  """
  @spec with_backlog_ceiling(t()) :: t()
  def with_backlog_ceiling(%__MODULE__{} = runtime),
    do: %{runtime | backlog_max_entries: backlog_max_entries(runtime)}

  defp validate_catalog_connections!(count) when is_integer(count) and count > 0, do: :ok

  defp validate_catalog_connections!(other) do
    raise ArgumentError,
          "config :smolquery, Smolquery.BufferService, catalog_connections: must be a positive integer, got: #{inspect(other)}"
  end

  @doc """
  The engine instance the buffer's schema checks resolve the catalog through.
  """
  @spec catalog_engine(atom()) :: atom()
  def catalog_engine(name), do: Module.concat(name, "Catalog")

  @doc """
  The `spawn_opt` that a table's long-lived processes start under (T-330).
  """
  @spec spawn_opt(t()) :: [{:fullsweep_after, non_neg_integer()}]
  def spawn_opt(%__MODULE__{fullsweep_after: after_gcs}),
    do: [fullsweep_after: after_gcs]

  @doc """
  The `:write_pool_size` a node comes up on when nothing configures one.

  One DuckDB instance per scheduler, capped at #{@max_write_pool_size}. The
  pool exists to stop a table's flushes queueing behind one connection, so the
  count that bounds it is the node's own parallelism — the same number
  `write_engine_budget/1` then divides among the members.

  The cap is the reason this is `min/2` and not the raw scheduler count: a
  64-core host would otherwise declare 64 DuckDB instances, each with
  `Smolquery.Engine`'s whole memory limit.
  """
  @spec default_write_pool_size() :: pos_integer()
  def default_write_pool_size, do: min(System.schedulers_online(), @max_write_pool_size)

  @doc """
  The `:encode_concurrency` a node comes up on when nothing configures one.

  The scheduler count, with no floor and no ceiling. Up to
  `default_write_pool_size/0`'s cap that is one encode per pool member; past
  it the extra encodes queue on the members' connections.

  There is no special case for a single-scheduler host. Such a node is being
  told it has one core, and the honest reading of that is one encode — the
  standing `2` it replaces was never a measurement, only a number that had
  always been there.
  """
  @spec default_encode_concurrency() :: pos_integer()
  def default_encode_concurrency, do: System.schedulers_online()

  @doc """
  The DuckDB instance a `:duckdb` flush writes its segment with.

  Its own instance, not the query path's, for two reasons stated elsewhere in
  this codebase: `Smolquery.Engine.Connection` wraps one ADBC connection and is
  therefore a per-query mutex, and a DuckDB internal fault invalidates the whole
  database it happens on. Sharing one with reads would make a flush queue behind
  a user's scan, and let a scan's rare fault take unacked rows with it.
  """
  @spec engine(atom(), non_neg_integer()) :: atom()
  def engine(name, index), do: Module.concat(name, "Engine#{index}")

  @doc """
  The supervisor the `:duckdb` write pool's instances run under.

  Its own supervisor, below the buffers — see
  `Smolquery.BufferService.Supervisor` for why a pool member's restarts must not
  reach the process that holds a table's unacked rows.
  """
  @spec write_pool(atom()) :: atom()
  def write_pool(name), do: Module.concat(name, "WritePool")

  @doc """
  Which of the pool's DuckDB instances writes the segment named by `key`.

  Hashed on the segment id, not the table: a table has one buffer and one
  committer, so hashing on the table would send every one of its flushes to the
  same connection and the pool would do nothing for the case that needs it most.
  """
  @spec engine_for(t(), term()) :: atom()
  def engine_for(%__MODULE__{name: name, write_pool_size: size}, key),
    do: engine(name, :erlang.phash2(key, size))

  @doc """
  Every DuckDB instance the write pool runs, in index order.

  The step is explicit: `0..-1` defaults to a *descending* range in Elixir, so a
  `write_pool_size` of `0` used to name an engine `Engine-1` rather than name
  none. `new/1` refuses that value now, and this is what keeps the two from
  disagreeing again.
  """
  @spec engines(t()) :: [atom()]
  def engines(%__MODULE__{name: name, write_pool_size: size}),
    do: Enum.map(0..(size - 1)//1, &engine(name, &1))

  @doc """
  The `Smolquery.Engine` options that size one member of the write pool.

  Each member is sized for the pool rather than left to inherit
  `Smolquery.Engine`'s application config whole, because that config describes
  *one* instance: a pool of eight inheriting the engine's default thread budget
  declares eight times the node's schedulers, and `memory_limit: "2GB"` eight
  times over. Threads divide here. The memory limit cannot be divided without
  parsing DuckDB's size grammar, so it is a configured value instead —
  `:write_engine_memory_limit`, whose docstring above states the multiplication
  an operator is choosing when they leave it unset.

  The number divided is the same runtime-resolved budget used by
  `Smolquery.Engine`, including an explicit application setting when present and
  the deployment host's scheduler count otherwise. A node whose operator lowers
  `Smolquery.Engine`'s `:threads` to 4 on a sixteen-scheduler host gives a pool of
  one four threads; the shared resolver keeps the pool and standalone engines
  consistent.
  `config/test.exs` sets that value deliberately and is the case that shows it
  soonest.

  `:write_engine_threads` replaces the division outright, because the division
  only describes a budget while the pool is smaller than the thread count.
  Above that it reaches its floor of one and an operator who wants a different
  shape has to say the number rather than infer it.

  Two callers, deliberately: `Smolquery.BufferService.Supervisor` starts each
  pool member with exactly this, and `Smolquery.DeployedShape` announces it —
  the resolved budget is part of the shape a node came up on, or the division
  becomes one more derived value nothing states out loud.
  """
  @spec write_engine_budget(t()) :: keyword()
  def write_engine_budget(%__MODULE__{write_pool_size: size} = runtime) do
    threads = [threads: runtime.write_engine_threads || max(div(Engine.thread_count(), size), 1)]

    case runtime.write_engine_memory_limit do
      nil -> threads
      limit -> [{:memory_limit, limit} | threads]
    end
  end

  defp validate_compression!(compression) when compression in @codecs, do: :ok

  defp validate_compression!(compression) do
    raise ArgumentError,
          "unsupported hot-tier compression: #{inspect(compression)} " <>
            "(expected one of #{inspect(@codecs)})"
  end

  defp validate_write_pool_size!(size)
       when is_integer(size) and size > 0 and size <= @max_write_pool_size,
       do: :ok

  defp validate_write_pool_size!(size) do
    raise ArgumentError,
          "unusable write pool size: #{inspect(size)} " <>
            "(expected an integer in 1..#{@max_write_pool_size})"
  end

  defp validate_encode_concurrency!(concurrency)
       when is_integer(concurrency) and concurrency > 0,
       do: :ok

  defp validate_encode_concurrency!(concurrency) do
    raise ArgumentError,
          "unusable encode concurrency: #{inspect(concurrency)} " <>
            "(expected a positive integer)"
  end

  defp validate_commit_siblings!(count) when is_integer(count) and count >= 0, do: :ok

  defp validate_commit_siblings!(count) do
    raise ArgumentError,
          "unusable commit siblings: #{inspect(count)} " <>
            "(expected a non-negative integer)"
  end

  defp validate_flush_idle_interval!(interval) when is_integer(interval) and interval >= 0,
    do: :ok

  defp validate_flush_idle_interval!(interval) do
    raise ArgumentError,
          "unusable idle flush interval: #{inspect(interval)} " <>
            "(expected a non-negative integer of milliseconds)"
  end

  defp validate_fullsweep_after!(after_gcs) when is_integer(after_gcs) and after_gcs >= 0,
    do: :ok

  defp validate_fullsweep_after!(after_gcs) do
    raise ArgumentError,
          "unusable fullsweep_after: #{inspect(after_gcs)} " <>
            "(expected a non-negative integer of minor collections)"
  end

  defp validate_max_live_claims!(count) when is_integer(count) and count > 0, do: :ok

  defp validate_max_live_claims!(count) do
    raise ArgumentError,
          "unusable max_live_claims: #{inspect(count)} (expected a positive integer)"
  end

  defp validate_claim_valve_factor!(factor) when is_integer(factor) and factor > 0, do: :ok

  defp validate_claim_valve_factor!(factor) do
    raise ArgumentError,
          "unusable claim valve factor: #{inspect(factor)} " <>
            "(expected a positive integer)"
  end

  defp warn_inverted_capacity(%__MODULE__{} = runtime) do
    warn_inverted(
      {:max_buffered_bytes, runtime.max_buffered_bytes},
      {:flush_max_bytes, runtime.flush_max_bytes}
    )

    warn_inverted(
      {:max_buffered_rows, runtime.max_buffered_rows},
      {:flush_max_rows, runtime.flush_max_rows}
    )
  end

  defp warn_inverted({_ceiling_key, ceiling}, {_trigger_key, trigger}) when ceiling > trigger,
    do: :ok

  defp warn_inverted({ceiling_key, ceiling}, {trigger_key, trigger}) do
    Logger.warning(
      "#{ceiling_key} (#{ceiling}) is not above #{trigger_key} (#{trigger}): " <>
        "the accumulator parks below the flush trigger and refuses writes with " <>
        "buffer_full until a timed flush drains it"
    )
  end

  defp validate_replicator!(
         %Replicator{impl: Smolquery.BufferService.Replicator.SegmentShipping} = replicator
       ) do
    if Replicator.redundancy(replicator) < 1 do
      raise ArgumentError,
            "SegmentShipping needs a replication factor of at least 2 " <>
              "(SMOLQUERY_BUFFER_REPLICATION): a factor below that acks replicated " <>
              "durability with zero read tolerance"
    end

    :ok
  end

  defp validate_replicator!(%Replicator{} = _replicator), do: :ok

  use Smolquery.Runtime

  @doc """
  The top-level supervisor for an instance, as `Supervisor.start_link/1` names it.
  """
  @spec supervisor(atom()) :: atom()
  def supervisor(name), do: Module.concat(name, "Supervisor")

  @doc """
  The registry mapping a table to its `TableBuffer`.
  """
  @spec registry(atom()) :: atom()
  def registry(name), do: Module.concat(name, "Registry")

  @doc """
  The registry mapping a table to its `TableBuffer.Committer`.

  Separate from `registry/1` so everything that enumerates buffers — drain,
  load queries — keeps seeing exactly one process per table.
  """
  @spec committer_registry(atom()) :: atom()
  def committer_registry(name), do: Module.concat(name, "CommitterRegistry")

  @doc """
  The child id `HotServer`'s listener is started under.

  Bandit's own id is an opaque ref, so this is what lets a test find the
  listener's pid — to read the OS-assigned port back when `hot_server_port` is
  `0` — without depending on that ref.
  """
  @spec hot_server(atom()) :: atom()
  def hot_server(name), do: Module.concat(name, "HotServer")

  @doc """
  The partition supervisor `TableBuffer` processes start under.
  """
  @spec buffers(atom()) :: atom()
  def buffers(name), do: Module.concat(name, "Buffers")

  @doc """
  The process and ETS table holding the hot manifest.
  """
  @spec manifest(atom()) :: atom()
  def manifest(name), do: Module.concat(name, "HotManifest")

  @doc """
  The name a table's buffer registers under.
  """
  @spec via(t(), Store.table_ref()) :: GenServer.name()
  def via(%__MODULE__{name: name}, table_ref),
    do: {:via, Registry, {registry(name), table_ref}}

  @doc """
  The name a table's committer registers under.
  """
  @spec committer_via(t(), Store.table_ref()) :: GenServer.name()
  def committer_via(%__MODULE__{name: name}, table_ref),
    do: {:via, Registry, {committer_registry(name), table_ref}}

  defp build_store(config, dir) do
    Store.from_config(Keyword.get(config, :store)) ||
      Store.Local.new(dir: Path.join(dir, "segments"))
  end
end
