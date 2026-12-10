defmodule Smolquery.QueryService.Runtime do
  @moduledoc """
  A running query service's resolved configuration.

  The same shape as `Smolquery.StorageService.Runtime`, and for the same
  reason: configuration becomes handles once at boot and lands in
  `:persistent_term`, so answering "is the query service running here" and
  reading its catalog handle cost nothing per job.

  Naming derives from one instance name, so a test can run an isolated query
  service beside the application's own.

  ## Configuration

      config :smolquery, Smolquery.QueryService,
        buffer_base_url: "http://127.0.0.1:4001",
        buffer_timeout_ms: 30_000,
        engine_extensions: [:httpfs],
        max_concurrent_jobs: 8,
        default_timeout_ms: 60_000,
        job_memory_limit: "1GB",
        result_ttl_ms: 300_000,
        result_max_rows: 10_000

  `catalog` is where plans resolve tables: snapshot pins, segment lists,
  schemas. Given options (or nothing), the service starts its own
  `Smolquery.Catalog.DuckLake` engine and reads through it; given a
  `%Smolquery.Catalog{}` outright, it reads through that and starts nothing:

      catalog: [metadata: "postgres:dbname=smolquery", data_path: "/mnt/bulk/lake"]

  `buffer_base_url` is where the planner reaches `BufferService.HotServer` for
  a table's hot manifest, and where the job engines it plans for read
  micro-segment bytes — honest for a single-node deployment. With clustering
  on (Milestone 8 L5), `Planner` ignores this field per table and instead
  derives each owning node's URL from the node name itself:
  `http://<host-part-of-the-node-name>:<buffer_hot_port>` — which is exactly
  the pod DNS name `rel/env.sh.eex` sets `RELEASE_NODE` to in a k8s
  StatefulSet (Milestone 8 L1/L7), so no separate service-discovery call is
  needed. A table whose owner cannot be reached fails the whole plan rather
  than answering from the sealed tier alone (decided since M8's design,
  exercised for real once fan-out means more than one possible owner).

  `buffer_name` is the buffer service instance ownership questions go to —
  `BufferService.Client.owner/2` answers even on a node running no buffer.
  `buffer_hot_port` is the port every buffer node's `HotServer` binds
  (`Smolquery.BufferService`'s own `hot_server_port`) — only consulted when
  clustering is on, since a single node already knows its one true URL.

  `engine_extensions` are loaded into each job's private engine. `httpfs` is
  not optional in a real deployment — hot-tier micro-segments are read over
  HTTP — so it is the default rather than something a deployment has to
  remember. Tests that never touch the hot tier set it to `[]` and skip the
  extension download.

  `max_concurrent_jobs` bounds jobs in flight on this node; a submission past
  the bound is refused, not queued invisibly. `default_timeout_ms` is the sync
  path's wait and every job's runtime ceiling unless the caller says
  otherwise. `job_memory_limit` is handed to each job engine's DuckDB
  `memory_limit`. `result_ttl_ms` is how long a finished job holds its result
  frame for an async caller to fetch.

  `read_engine_threads` (default `nil`) is handed to each job engine's DuckDB
  `threads`, the read-side counterpart of the buffer's
  `:write_engine_threads`. Left unset, the job engine takes DuckDB's own core
  detection, which a cgroup-limited container can misreport. A sealed-tier
  scan overlaps its `httpfs` range requests per thread, so this value is also
  the scan's request concurrency ceiling. It is per job engine: jobs in
  flight multiply it, up to `max_concurrent_jobs`.

  `result_max_rows` bounds how many rows a job's result frame may hold
  (T-274). `job_memory_limit` binds only DuckDB's scan — the materialized
  frame lives in Polars memory outside it — so without this bound a
  `SELECT *` over a large table is an OOM, not an error. The runner enforces
  it inside the engine (a `LIMIT` around the user's SQL), so an over-budget
  query stops producing rows at the bound instead of materializing first and
  failing after. `:infinity` disables it, restoring the pre-T-274 posture.

  `job_bootstrap` is the SQL each job engine runs before its first query —
  by default, the `ATTACH` that binds the same lake the `catalog`
  configuration names (falling back to the application's
  `Smolquery.Catalog.DuckLake` settings). A deployment passing a
  `%Smolquery.Catalog{}` handle must pass the bootstrap too, or job engines
  see no sealed tier.

  `clickhouse_functions` is whether a job defines the ClickHouse function
  names its statement calls, as macros
  (`Smolquery.QueryService.ClickHouseFunctions`), so the SQL a ClickHouse
  client generates runs as written. On by default: the names collide with
  none of DuckDB's, and a statement that calls none pays one scan of its
  text. Nothing is defined at engine start.

  `history_metadata` is where `QueryService.History` durably records terminal
  jobs (PL-8 D8) — by default the same `sqlite:` database the catalog
  configuration names, resolved the same way `job_bootstrap` is: a deployment
  passing a `%Smolquery.Catalog{}` handle gets no history unless it passes
  `history_metadata` too, and `history_metadata: nil` switches history off.

  `lockdown` (PL-8 D7) is whether each job engine, after planning, disables
  DuckDB's external access for the user's SQL — leaving exactly
  `allowed_directories`, the plan's own micro-segment URLs, and the sealed
  tier's object-store prefix (when `store` is `Store.S3`) readable. On
  by default: SQL arriving over the HTTP API must not read arbitrary files.
  The Top-N probe (T-400) runs the user's WHERE before that point, to read
  the hot tier; under lockdown it runs with extension autoload off, so it
  can do nothing the locked-down query could not.
  `allowed_directories` defaults to the node's `:data_dir` (expanded) plus
  whatever the catalog configuration names; a deployment whose sealed
  segments live elsewhere on disk must say so here, or its queries will
  honestly fail to read them.

  `file_cache` (T-626) is the node's shared on-disk cache of sealed-tier
  reads, off by default. With `directory:` set, every job and shard engine
  loads the `cache_httpfs` extension and caches the object-store byte
  ranges it reads in that directory, so a job reading the files the
  previous job read finds them on local disk, not in S3. Each engine is
  still a fresh DuckDB instance; only the cached bytes outlive it. The
  hot tier (`http(s)://`) is never cached. A job whose scan has more than
  `bypass_bytes` (512 MiB) of sealed bytes not yet cached skips the cache
  and reads S3 directly (T-629): filling the cache costs a cold scan a write
  of every block to local disk, and on the sandbox's disk that made a
  1.26 GB scan 41 s instead of 15.5 s. A job's `file_cache:` option forces
  the cache on or off; `mode` and `decision` are that job's. `Smolquery.QueryService.FileCache`
  keeps the directory under `max_bytes` (2 GiB), oldest blocks first. The
  directory joins `allowed_directories`, so the cache keeps working under
  lockdown.

  `accounting` (T-706) is how a query's bytes are counted: `measure` says
  whether every shard engine and the job engine turn DuckDB's `HTTP` log on
  for the scan and report what they fetched (`true`), and `by` which of the
  two numbers the query is accounted for, `:plan` (the catalog's referenced
  columns over the files the planner keeps, the default) or `:measured`.
  Both are always reported, so they can be compared.

  `warm_engines` (PL-50) is how many job engines
  `Smolquery.QueryService.EnginePool` keeps bootstrapped ahead of demand —
  `2` by default, `0` to start every engine cold on the request path. A
  warm engine is recycled after `warm_engine_max_age_ms` (5 minutes) and
  probed with `warm_probe` by the pool — one DuckLake metadata read when
  the catalog configuration names a lake, `SELECT 1` otherwise — when its
  build finishes and on every recycle tick, so a stale catalog connection
  is replaced off the request path (T-548). Each warm engine holds one
  catalog connection and its DuckDB baseline memory while it waits.

  `top_n_probe_rows` (T-400) is the hot-row budget of the Top-N bound's
  second probe round: an `ORDER BY col LIMIT n` query over one table probes
  the newest micro-segments for the n-th value of `col` and reads only the
  entries that can reach it (`Smolquery.QueryService.TopN`). Round 1 probes
  the newest entries whose rows cover `n`; round 2, when the first found
  fewer than n matching rows, probes the newest whose rows cover this many.
  `1_000_000` by default; `0` turns the bound off.

  `hot_pin_max_age_ms` (PL-58 layer 8, T-418) is how long a caller's hot-tier
  pin stays honest: a job whose `hot_before_ms:` is older than this is refused
  with `{:pinned_hot_expired, age_ms, max_age_ms}` rather than planned. A
  micro-segment the pin needs may be retired and reaped from the hot tier
  `retire_grace_ms` after it was sealed, and a plan past that point would read
  short with no error. `300_000` by default; it must sit below the buffer's
  `retire_grace_ms` (`600_000`) by more than the cluster's clock skew.

  `hot_manifest_page` (T-449) caps how many entries one newest-first page of
  a table's hot manifest asks a buffer node for. The preview's unordered
  `LIMIT n` is answered from the newest micro-segments, and the planner
  fetches them a page at a time — as many entries as rows it needs, or this
  many, whichever is fewer, then whole pages — until the entries it keeps
  hold the rows the sealed tier does not. `1_024` by default: about 400 KB of stats-free
  entries per page per buffer node, against a whole manifest that ran to
  285,000 entries the day this was measured.

  `distributed` (PL-49) is whether a job may scatter across several DuckDB
  instances — `enabled: true` by default; the flag is the kill switch, and
  a job's own `distributed:` option overrides it either way, except that one
  query node with no runners never scatters (T-769). `min_files` is
  the smallest shardable file count worth the fixed costs.
  `value_list_max_rows` is the most rows a plan may read and still scatter
  an aggregate that ships values and not numbers, a `uniqExact` or a
  `quantile` (PL-68): the partials are as large as the data is distinct, and
  the plan's row count is the bound known before it runs.
  `row_partial_max_rows` is the largest `LIMIT n` a sampled subquery may
  have and still scatter (T-540): every shard ships up to `n` rows.
  `max_concurrent_shards` (`8`, `SMOLQUERY_DISTRIBUTED_MAX_CONCURRENT_SHARDS`) is
  `max_concurrent_jobs` for the scatter shards running on this node, its
  own and those its peers deal it:
  `Smolquery.QueryService.PartialWorker.run/2` refuses a shard past it with
  `{:error, :too_many_shards}` before it starts an engine, and the
  coordinator answers the job from its single engine. Shards are counted
  apart from jobs, so a node running `max_concurrent_jobs` jobs still takes
  its peers' shards. It lives in `distributed` because the struct is at the
  31-field ceiling `credo` enforces.
  `local_workers`
  is how many instances run on this node when clustering is off, `1` by
  default: fewer than two targets never scatters, so one query node answers
  on one engine (T-769), and only a test or a bench sets more. With
  clustering on, the workers are the group's member nodes. Each worker
  engine takes `worker_memory_limit` (default: `job_memory_limit`, whole)
  and `worker_threads` (default: `read_engine_threads`) — like the write
  pool, nothing divides a size string for you, so a scatter's declared
  budget on a node is its workers there `×` the worker limit *on top of* the
  job engine's own. Decomposition, dispatch, and fallback live in
  `Smolquery.QueryService.Scatter`.

  `burst` (PL-77) is whether a scattered job may also fan out to runners
  leased from `Smolquery.Burst`'s pool, and the policy it bursts under
  (`Smolquery.Burst.policy/0`, overridable here for a test): `enabled`,
  `pool`, the `backend` name a job record carries, the pool's `max`, the job `request` (`:auto` by default, set per
  job by its `burst:` option), the `:auto` threshold and target, the
  per-job cap, the checkout wait and retry floor, the in-flight cap, and
  the spill: a runner partial over `spill_inline_max_bytes` lands in the
  sealed `store` under `spill_prefix` instead of travelling as bytes, and
  the coordinator deletes it after the merge. Hot units never go to a
  runner.

  `store` names nothing this service writes through — the query path never
  writes — but when the sealed tier lives on `Segments.Store.S3` (Milestone
  8 L3), every job engine still needs the same credentials to
  `read_parquet('s3://...')` the locations the catalog hands back. Passing
  the identical store config `StorageService` was given (same bucket, same
  keys) gets each job's engine the matching `CREATE SECRET` — either shape
  `StorageService` accepts, `{Smolquery.Segments.Store.S3, opts}` or a built
  `%Smolquery.Segments.Store{}`, normalized here at boot; `nil` (the
  default) means no sealed data lives in an object store this service must
  authenticate to.
  """

  alias Smolquery.Catalog
  alias Smolquery.Segments.Store

  @enforce_keys [:name, :catalog]
  defstruct [
    :name,
    :catalog,
    :catalog_opts,
    :history_metadata,
    :allowed_directories,
    :store,
    lockdown: true,
    accounting: %{measure: true, by: :plan},
    clickhouse_functions: true,
    buffer_name: Smolquery.BufferService,
    buffer_base_url: "http://127.0.0.1:4001",
    buffer_hot_port: 4001,
    buffer_timeout_ms: 30_000,
    engine_extensions: [:httpfs],
    job_bootstrap: [],
    max_concurrent_jobs: 8,
    default_timeout_ms: 60_000,
    job_memory_limit: "1GB",
    read_engine_threads: nil,
    result_ttl_ms: 300_000,
    result_max_rows: 10_000,
    write_partitions: 1,
    warm_engines: 2,
    warm_engine_max_age_ms: 300_000,
    warm_probe: "SELECT 1",
    top_n_probe_rows: 1_000_000,
    hot_pin_max_age_ms: 300_000,
    hot_manifest_page: 1_024,
    file_cache: %{
      directory: nil,
      max_bytes: 2_147_483_648,
      bypass_bytes: 536_870_912,
      mode: :auto,
      decision: nil
    },
    distributed: %{
      enabled: true,
      min_files: 8,
      value_list_max_rows: 50_000_000,
      row_partial_max_rows: 10_000_000,
      local_workers: 1,
      max_concurrent_shards: 8,
      worker_memory_limit: nil,
      worker_threads: nil
    },
    burst: %{
      enabled: false,
      pool: Smolquery.Burst.Pool,
      backend: "local",
      max: 64,
      request: :auto,
      min_scan_bytes: 8_589_934_592,
      target_bytes: 268_435_456,
      max_per_job: 64,
      wait_ms: 10_000,
      retry_floor_ms: 5_000,
      max_inflight: 64,
      spill_inline_max_bytes: 4_194_304,
      spill_prefix: "burst-partials",
      merge_fan_in: 16,
      merge_target_bytes: 134_217_728,
      merge_min_bytes: 536_870_912,
      merge_peer_weight: 4,
      merge_partitions: 16,
      merge_max_files: 256
    }
  ]

  @type t :: %__MODULE__{
          name: atom(),
          catalog: Catalog.t(),
          catalog_opts: keyword() | nil,
          history_metadata: String.t() | nil,
          allowed_directories: [String.t()],
          lockdown: boolean(),
          accounting: %{measure: boolean(), by: :plan | :measured},
          clickhouse_functions: boolean(),
          buffer_name: atom(),
          buffer_base_url: String.t(),
          buffer_hot_port: :inet.port_number(),
          buffer_timeout_ms: timeout(),
          engine_extensions: [atom() | String.t()],
          job_bootstrap: [String.t()],
          max_concurrent_jobs: pos_integer(),
          default_timeout_ms: pos_integer(),
          job_memory_limit: String.t(),
          read_engine_threads: pos_integer() | nil,
          result_ttl_ms: pos_integer(),
          result_max_rows: pos_integer() | :infinity,
          write_partitions: pos_integer(),
          warm_engines: non_neg_integer(),
          warm_engine_max_age_ms: pos_integer(),
          warm_probe: String.t(),
          top_n_probe_rows: non_neg_integer(),
          hot_pin_max_age_ms: pos_integer(),
          hot_manifest_page: pos_integer(),
          store: Store.t() | nil,
          file_cache: %{
            directory: String.t() | nil,
            max_bytes: pos_integer(),
            bypass_bytes: non_neg_integer(),
            mode: :auto | boolean(),
            decision: Smolquery.QueryService.FileCache.decision()
          },
          distributed: %{
            enabled: boolean(),
            min_files: pos_integer(),
            value_list_max_rows: pos_integer(),
            row_partial_max_rows: pos_integer(),
            local_workers: pos_integer(),
            max_concurrent_shards: pos_integer(),
            worker_memory_limit: String.t() | nil,
            worker_threads: pos_integer() | nil
          },
          burst: %{
            enabled: boolean(),
            pool: atom(),
            backend: String.t(),
            max: pos_integer(),
            request: Smolquery.Burst.Policy.request(),
            min_scan_bytes: non_neg_integer(),
            target_bytes: pos_integer(),
            max_per_job: pos_integer(),
            wait_ms: pos_integer(),
            retry_floor_ms: non_neg_integer(),
            max_inflight: pos_integer(),
            spill_inline_max_bytes: non_neg_integer(),
            spill_prefix: String.t(),
            merge_fan_in: pos_integer(),
            merge_target_bytes: pos_integer(),
            merge_min_bytes: non_neg_integer(),
            merge_peer_weight: non_neg_integer(),
            merge_partitions: pos_integer(),
            merge_max_files: pos_integer()
          }
        }

  @limits [
    :lockdown,
    :clickhouse_functions,
    :buffer_name,
    :buffer_base_url,
    :buffer_hot_port,
    :buffer_timeout_ms,
    :engine_extensions,
    :max_concurrent_jobs,
    :default_timeout_ms,
    :job_memory_limit,
    :read_engine_threads,
    :result_ttl_ms,
    :result_max_rows,
    :write_partitions,
    :warm_engines,
    :warm_engine_max_age_ms,
    :top_n_probe_rows,
    :hot_pin_max_age_ms,
    :hot_manifest_page
  ]

  @doc """
  Resolves configuration into a runtime.

  Application config for `Smolquery.QueryService` supplies the defaults; `opts`
  overrides them, so a test passes what it needs and inherits the rest.
  """
  @spec new(keyword()) :: t()
  def new(opts \\ []) do
    config = Keyword.merge(Application.get_env(:smolquery, Smolquery.QueryService, []), opts)
    name = Keyword.get(config, :name, Smolquery.QueryService)

    {catalog, catalog_opts} =
      Catalog.DuckLake.resolve(Keyword.get(config, :catalog), catalog_engine(name))

    file_cache = file_cache(Keyword.get(config, :file_cache, []))

    %__MODULE__{
      name: name,
      catalog: catalog,
      catalog_opts: catalog_opts,
      store: build_store(config),
      job_bootstrap: Keyword.get_lazy(config, :job_bootstrap, fn -> bootstrap(catalog_opts) end),
      history_metadata:
        Keyword.get_lazy(config, :history_metadata, fn -> history_metadata(catalog_opts) end),
      allowed_directories:
        Keyword.get_lazy(config, :allowed_directories, fn -> allowed_directories(catalog_opts) end) ++
          List.wrap(file_cache.directory),
      file_cache: file_cache,
      warm_probe: Keyword.get_lazy(config, :warm_probe, fn -> warm_probe(catalog_opts) end),
      distributed: distributed(Keyword.get(config, :distributed, [])),
      accounting: accounting(Keyword.get(config, :accounting, [])),
      burst: burst(Keyword.get(config, :burst, []))
    }
    |> struct!(Keyword.take(config, @limits))
    |> with_metadata_driver(catalog_opts)
    |> validate_hot_manifest_page()
  end

  defp with_metadata_driver(%__MODULE__{} = runtime, nil), do: runtime

  defp with_metadata_driver(%__MODULE__{} = runtime, catalog_opts) do
    driver =
      catalog_opts |> lake() |> Keyword.get(:metadata) |> Catalog.DuckLake.metadata_extensions()

    %{runtime | engine_extensions: Enum.uniq(runtime.engine_extensions ++ driver)}
  end

  defp lake(catalog_opts),
    do: Keyword.merge(Application.get_env(:smolquery, Catalog.DuckLake, []), catalog_opts || [])

  # A page of zero entries would trip `HotClient.newest/4`'s guard inside
  # every preview's fetch task, and the plan would report the buffer node
  # unreachable; the boot is where a bad number belongs (T-449).
  defp validate_hot_manifest_page(%__MODULE__{hot_manifest_page: page} = runtime)
       when is_integer(page) and page > 0,
       do: runtime

  defp validate_hot_manifest_page(%__MODULE__{hot_manifest_page: page}) do
    raise ArgumentError,
          "unsupported hot_manifest_page: #{inspect(page)} (expected a positive integer)"
  end

  defp warm_probe(nil), do: "SELECT 1"

  defp warm_probe(catalog_opts) do
    merged = lake(catalog_opts)

    if Keyword.has_key?(merged, :metadata) and Keyword.has_key?(merged, :data_path) do
      lake = Keyword.get(merged, :catalog, Catalog.DuckLake.default_catalog())

      "SELECT id FROM ducklake_current_snapshot(#{Smolquery.Identifier.sql_string(lake)})"
    else
      "SELECT 1"
    end
  end

  defp file_cache(opts) do
    %{
      directory:
        case Keyword.get(opts, :directory) do
          "" -> nil
          directory -> directory
        end,
      max_bytes: Keyword.get(opts, :max_bytes, 2_147_483_648),
      bypass_bytes: Keyword.get(opts, :bypass_bytes, 536_870_912),
      mode: :auto,
      decision: nil
    }
  end

  defp distributed(opts) do
    %{
      enabled: Keyword.get(opts, :enabled, true),
      min_files: Keyword.get(opts, :min_files, 8),
      value_list_max_rows: Keyword.get(opts, :value_list_max_rows, 50_000_000),
      row_partial_max_rows: Keyword.get(opts, :row_partial_max_rows, 10_000_000),
      local_workers: Keyword.get(opts, :local_workers, 1),
      max_concurrent_shards: Keyword.get(opts, :max_concurrent_shards, 8),
      worker_memory_limit: Keyword.get(opts, :worker_memory_limit),
      worker_threads: Keyword.get(opts, :worker_threads)
    }
  end

  defp accounting(opts),
    do: %{measure: Keyword.get(opts, :measure, true), by: Keyword.get(opts, :by, :plan)}

  defp burst(opts) do
    policy = Keyword.merge(Smolquery.Burst.policy(), opts)

    %{
      enabled: Keyword.fetch!(policy, :enabled),
      pool: Keyword.get(opts, :pool, Smolquery.Burst.pool()),
      backend: Keyword.get_lazy(opts, :backend_name, &Smolquery.Burst.backend_name/0),
      max: Keyword.fetch!(policy, :max),
      request: Keyword.get(opts, :request, Keyword.fetch!(policy, :default)),
      min_scan_bytes: Keyword.fetch!(policy, :min_scan_bytes),
      target_bytes: Keyword.fetch!(policy, :target_bytes),
      max_per_job: Keyword.fetch!(policy, :max_per_job),
      wait_ms: Keyword.fetch!(policy, :wait_ms),
      retry_floor_ms: Keyword.fetch!(policy, :retry_floor_ms),
      max_inflight: Keyword.fetch!(policy, :max_inflight),
      spill_inline_max_bytes: Keyword.fetch!(policy, :spill_inline_max_bytes),
      spill_prefix: Keyword.fetch!(policy, :spill_prefix),
      merge_fan_in: Keyword.fetch!(policy, :merge_fan_in),
      merge_target_bytes: Keyword.fetch!(policy, :merge_target_bytes),
      merge_min_bytes: Keyword.fetch!(policy, :merge_min_bytes),
      merge_peer_weight: Keyword.fetch!(policy, :merge_peer_weight),
      merge_partitions: Keyword.fetch!(policy, :merge_partitions),
      merge_max_files: Keyword.fetch!(policy, :merge_max_files)
    }
  end

  defp build_store(config), do: config |> Keyword.get(:store) |> Store.from_config()

  use Smolquery.Runtime

  @doc """
  The top-level supervisor for an instance, as `Supervisor.start_link/1` names it.
  """
  @spec supervisor(atom()) :: atom()
  def supervisor(name), do: Module.concat(name, "Supervisor")

  @doc """
  The engine instance plans resolve through.

  Separate from the job engines because an `Adbc.Connection` serializes its
  queries: a snapshot pin waiting behind someone's ten-second scan would make
  planning as slow as the largest query in flight.
  """
  @spec catalog_engine(atom()) :: atom()
  def catalog_engine(name), do: Module.concat(name, "Catalog")

  @doc """
  The registry job runners are looked up in by job id.
  """
  @spec registry(atom()) :: atom()
  def registry(name), do: Module.concat(name, "Registry")

  @doc """
  The partitioned dynamic supervisor job runners start under.
  """
  @spec runners(atom()) :: atom()
  def runners(name), do: Module.concat(name, "Runners")

  @doc """
  The history store terminal jobs are recorded in.
  """
  @spec history(atom()) :: atom()
  def history(name), do: Module.concat(name, "History")

  @doc """
  The pool of warm job engines (`Smolquery.QueryService.EnginePool`).
  """
  @spec engine_pool(atom()) :: atom()
  def engine_pool(name), do: Module.concat(name, "EnginePool")

  @doc """
  The ETS table `Smolquery.QueryService.FileCache` keeps its index of cached
  bytes per sealed file in, for instance `name` (T-629).
  """
  @spec file_cache_index(atom()) :: atom()
  def file_cache_index(name), do: Module.concat(name, "FileCacheIndex")

  @doc """
  The ETS table `Smolquery.QueryService.DescriptionCache` keeps what sealed
  files say about their columns in, for instance `name` (T-723).
  """
  @spec description_cache(atom()) :: atom()
  def description_cache(name), do: Module.concat(name, "DescriptionCache")

  defp bootstrap(nil), do: []

  defp bootstrap(catalog_opts) do
    merged = lake(catalog_opts)

    with {:ok, metadata} <- Keyword.fetch(merged, :metadata),
         {:ok, data_path} <- Keyword.fetch(merged, :data_path) do
      lake = Keyword.get(merged, :catalog, Catalog.DuckLake.default_catalog())

      [Catalog.DuckLake.attach_statement(lake, metadata, data_path)]
    else
      :error -> []
    end
  end

  defp history_metadata(nil), do: nil

  defp history_metadata(catalog_opts) do
    case Keyword.get(lake(catalog_opts), :metadata) do
      "sqlite:" <> _path = metadata -> metadata
      _absent_or_not_sqlite -> nil
    end
  end

  defp allowed_directories(catalog_opts) do
    merged = lake(catalog_opts)

    [
      Application.get_env(:smolquery, :data_dir),
      Keyword.get(merged, :data_path),
      case Keyword.get(merged, :metadata) do
        "sqlite:" <> path -> Path.dirname(path)
        _not_a_file -> nil
      end,
      ".tmp"
    ]
    |> Enum.reject(&is_nil/1)
    |> Enum.map(&Path.expand/1)
    |> Enum.uniq()
  end
end
