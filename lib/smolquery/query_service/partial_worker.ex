defmodule Smolquery.QueryService.PartialWorker do
  @moduledoc """
  Runs one shard of a scattered query on whichever node it lands on (PL-49).

  `Smolquery.QueryService.WorkerTransport` calls `run/2`: directly on the
  coordinator's own node, and over gen_rpc from a peer (T-364). A direct
  call runs in the coordinator's shard task, so the scatter killing that
  task ends the shard; a peer shard is ended by its caller's watcher, below.
  Every request carries the job's deadline, and the partial query runs
  under it. The request also carries everything shard-specific: the table
  and its planned schema, this shard's files, the partial SQL that reads the
  planned table name, and the hot-tier URLs the shard may fetch. The view
  that defines the table over the files is rendered here, not on the
  coordinator, because a sealed file's column ids live in the file (PL-62):
  the worker reads them with one `parquet_schema()` over its shard —
  footers the scan is about to read anyway — and projects each file by id,
  or a file without ids as of the snapshot it was registered at, through
  `Smolquery.QueryService.Views.sources_select/2`, exactly as the planner's
  own view and the compactor do. A hot micro-segment brings its ids in its
  manifest entry and is not asked. Everything node-local comes from this node's own
  published `Smolquery.QueryService.Runtime`: the engine extensions and the
  same hot-tier and sealed-tier secrets a job engine gets.

  The engine is private and disposable
  (`Smolquery.QueryService.JobEngine.acquire/1` — warm from the node's
  pool when one is ready), then sized by the runtime's
  `distributed.worker_memory_limit` and `worker_threads`, which DuckDB
  accepts before `lock_configuration`. The partial
  result leaves DuckDB as a parquet file (`COPY`), not through Arrow →
  Polars — DuckDB intermittently fails to read Polars-written parquet
  (PL-48) — and returns to the coordinator as the file's bytes.

  ## Admission

  A node runs at most `max_concurrent_shards` shards at once: its own, and
  those its peers deal it. `run/2` registers each shard in the runtime's
  registry with the value `:shard`, which `Smolquery.QueryService.Client`
  does not count as a job, counts the registered shards the way the client
  counts jobs, and refuses with `{:error, :too_many_shards}` past the
  bound, before it builds an engine, counting the refusal in
  `[:smolquery, :query, :shard, :refused]`. It counts and then registers,
  as the client does, so shards that arrive together can overshoot the
  bound by a few. The registration goes when the shard ends, and with its
  process if that dies first. The coordinator treats the refusal as any
  shard failure: a refused scan shard makes the job fall back to its single
  engine, and a refused merge shard is retried on another peer. A retry
  waits for a slot by asking again until the retry floor
  (`Smolquery.QueryService.Scatter`), and each refusal on the way is
  counted. The bound counts this node's own shards too, so a node busy with
  its peers' shards answers its own jobs on one engine.

  ## A shard and its output die with its caller

  Once a shard's engine exists, a watcher owns the engine and the output
  directory with the shard. It monitors the shard and, for a peer's shard,
  the process that awaits it. When the shard ends, its own `after`
  removes both and then stops the watcher. When the shard is killed, which
  is how a scatter that halts, a cancelled or timed-out job and a runner
  losing its caller all end it, the `after` never runs, and the watcher,
  seeing the shard go down, stops the engine and removes the directory
  instead. A monitor, not a link: one on a process already gone fires at
  once, so there is no window before the watcher is ready, and the watcher
  cannot take the shard down. The `after` releases before it stops the
  watcher, so a shard killed in between still leaves the watcher to clean
  up; releasing twice is harmless.

  gen_rpc cannot link a peer's shard to the coordinator task that awaits
  it, so `Smolquery.QueryService.WorkerTransport` puts the process that
  awaits this attempt in a peer request as `caller`. When that process goes
  down for any reason, `:noconnection` included, the watcher stops the
  engine and removes the output directory, so a shard abandoned by a job
  that fell back or was cancelled, or by an attempt whose connection failed,
  frees its node at once instead of running to the deadline. Stopping the
  engine kills the processes the shard is linked to, so the shard dies too.
  A direct call and a standalone shard carry no `caller`: they run in a
  process that dies with the job, so the watcher watches the shard alone.

  ## Output a previous run left behind

  A node that crashes leaves its shards' output directories behind, with
  no process left to watch them. Each is named
  `smolquery-partial-<node>-<n>` after the node that ran it, so
  `sweep_abandoned/0`, which `Smolquery.Application` calls once before
  anything starts, removes exactly this node's: none of them can be live
  yet. The node name, not the OS pid, is what identifies them: a container
  restarts its VM under the same node name, often with the same pid, and
  two containers sharing a spill root can have the same pid, while two nodes
  of a cluster never share a name. Another node's directories and names of
  any other shape are left alone. VMs without a node name all go by
  `nonode@nohost`, so each of those needs a spill root of its own.

  ## A standalone shard (PL-77)

  A burst runner (`Smolquery.Burst`) has no `Runtime`: no catalog, no
  warm pool, no file cache, no internal secret. `run_standalone/1` runs the
  same shard from a request that also carries `engine`, the engine
  configuration the coordinator resolved with `engine_spec/1`: extensions,
  memory limit, threads, the sealed store's settings, lockdown and the
  directories it allows. Credentials never travel in it. The store arrives
  without keys, and the engine reads S3 with the runner's own: static keys
  from the runner's `SMOLQUERY_S3_*` configuration when it has them for
  that same bucket and endpoint, the AWS credential chain (the Lambda
  execution role, Pod Identity) otherwise. The engine is always cold
  (`JobEngine.start_standalone/1`), loads no `ducklake`, attaches no lake,
  loads no `cache_httpfs`, and renders no hot-tier secret: a runner is
  handed sealed units only (D4), so it never fetches a hot URL. Its spill
  directory is the host's own, the connection's default under the system
  temporary directory. `standalone_options/1` is the bootstrap, public so a
  test can read it.

  A spec for an S3 store allows no local directories but the shard's own
  output: the coordinator's data and cache directories do not exist on the
  runner. A spec for a local store keeps them, since a local store is only
  readable from a VM that shares the filesystem.

  The spec's memory limit and thread count are the coordinator's worker
  limits, sized for the coordinator's host. A runner's host is its own, so
  on a runner `standalone_options/1` takes the limits
  `Smolquery.Burst.runner_limits/1` reads from that host instead (T-695): a
  Lambda function's memory or the cgroup's, the VM's schedulers. A local
  runner shares the coordinator's host and keeps the spec's.

  `run/2` and `run_standalone/1` share everything after the engine exists:
  the settings, the field-id description, the view, the lockdown and the
  `COPY` out. Both build the statements they will run before they take an
  engine, so nothing can raise between the engine's start and the `after`
  that stops it.

  ## File cache

  The shard decides whether to read through this node's file cache itself
  (T-630): the request carries the job's `file_cache_mode` and the sealed
  files of every shard the job runs on this node (`node_files`), and
  `Smolquery.QueryService.FileCache.shard_decision/3` weighs them against
  this node's own index, which is where their blocks land. The reply
  carries the decision, and a shard that answered counts it in
  `[:smolquery, :query, :file_cache, :shard]`. A request from a
  coordinator older than T-630 has no mode, only that coordinator's own
  verdict as `file_cache`, and the shard follows it. A standalone shard has
  no cache and reports `nil`.

  ## Lockdown

  The partial SQL derives from user SQL, so the engine is confined the way
  a job engine is: `allowed_directories` is exactly this shard's own output
  directory, the node's own allowed data directories, and the sealed
  store's prefix; `allowed_paths` is the shard's hot URLs; and
  `Smolquery.QueryService.Lockdown` orders the rest, external access off,
  DuckLake's exempted options before the lock. The `COPY ... TO` that
  writes the partial lands in the output directory, which is allowed, so
  it needs no open access (T-690). The output directory is one fresh
  directory per shard, named by this OS process and a counter, under the
  node's spill root (`:spill_dir`, `SMOLQUERY_SPILL_DIR`, the same root the
  coordinator's partials use) or else the system temporary directory. Only
  that directory is allowed, never its root: on a runner the host's
  temporary directory also holds what the bootstrap wrote, and the shard
  may read none of it. The shard makes the directory itself and fails
  rather than adopt one that already exists, so a leftover from a crash is
  never readable; the directory goes with the engine. A shard honors the
  runtime's `lockdown` flag the same way `Runner` does.

  ## The spill (PL-77 D6)

  A standalone shard's partial travels back as bytes over the runner's own
  distribution connection, and the coordinator holds every reply until it
  is written, so a thousand wide partials would be gigabytes in one
  process. A request that carries `spill` names a key under the engine's
  store and a size: a partial over it is written to the store by the
  runner, with the store's own credentials and a staging directory under
  the runner's tmp, and the reply carries its location instead. The
  coordinator's merge reads that location like any sealed file and deletes
  it after. A peer scan shard never spills: its request has no `spill`. A
  peer merge shard does (T-701), through this node's own store, since a
  partial merged from hundreds of MB of inputs must not cross distribution
  as one message.

  A spill that carries `partitions` is written split (T-701): the partial
  is copied once more, `PARTITION_BY` the hash of its group keys modulo
  the count, and each bucket's file goes to the store under the spill key
  with a `-p<bucket>` suffix. The reply's `spilled` then has `parts` and
  no single location. A merge shard can take one bucket across every
  runner's partial and finish its groups in one level, since no group
  lands in two buckets. The count is the request's at most: a bucket is
  worth an object when it holds at least a quarter of what would travel
  inline, so a small partial splits into fewer buckets and the final does not
  open sixteen files for every 5 MB. A bucket no row
  hashed to writes no file, and a split that writes none spills whole.

  ## Row groups of about 32 MB (T-727)

  Every partial is written with `ROW_GROUP_SIZE_BYTES` 32 MB, which DuckDB
  holds to within a chunk. DuckDB 2.0 reads each Parquet data page with a
  buffer per thread, and the writer sizes a page by its row group: a partial
  of a long text or JSON column in DuckDB's default 122,880-row groups holds
  pages near 100 MB, and the merge reading many of them at 32 threads ran out
  of an 8 GB limit. A partial is read once and deleted, so its row-group
  count costs nothing that matters. DuckDB 2.0.0 keeps the cap with
  insertion order preserved and over a `read_parquet` scan, which is how a
  shard reads (checked: 205 groups of at most 34.8 MB from 87 MB pages).
  """

  alias Smolquery.AwsCredentials
  alias Smolquery.Engine.Connection
  alias Smolquery.EngineSecrets
  alias Smolquery.Identifier
  alias Smolquery.QueryService.ClickHouseFunctions
  alias Smolquery.QueryService.DescriptionCache
  alias Smolquery.QueryService.FileCache
  alias Smolquery.QueryService.JobEngine
  alias Smolquery.QueryService.Lockdown
  alias Smolquery.QueryService.ReadBytes
  alias Smolquery.QueryService.Runtime
  alias Smolquery.QueryService.ShardDescribe
  alias Smolquery.QueryService.Views
  alias Smolquery.Segments.Store
  alias Smolquery.Telemetry

  @partial_parquet "FORMAT parquet, ROW_GROUP_SIZE_BYTES 33554432"
  @output_prefix "smolquery-partial-"

  @type request :: %{
          required(:table_ref) => Smolquery.Catalog.table_ref(),
          required(:schema) => Smolquery.Schema.t(),
          required(:files) => [map()],
          required(:partial_sql) => String.t(),
          required(:allowed_paths) => [String.t()],
          optional(:timeout_ms) => timeout(),
          optional(:caller) => pid(),
          optional(:file_cache) => FileCache.decision(),
          optional(:file_cache_mode) => :auto | boolean(),
          optional(:node_files) => [map()],
          optional(:params) => [term()]
        }

  @typedoc """
  The engine a standalone shard builds, resolved on the coordinator from its
  `Runtime` by `engine_spec/1`. `store` carries no credentials.
  """
  @type engine_spec :: %{
          extensions: [atom() | String.t()],
          memory_limit: String.t(),
          threads: pos_integer() | nil,
          store: Store.t() | nil,
          lockdown: boolean(),
          allowed_directories: [String.t()],
          clickhouse_functions: boolean()
        }

  @typedoc """
  Where a standalone shard's partial goes when it is larger than
  `inline_max_bytes` (PL-77 D6): the key under the engine's store the
  runner writes it to, so the coordinator's merge reads it from there and
  deletes it after.
  """
  @type partitions :: %{count: pos_integer(), by: String.t()}

  @type spill :: %{
          required(:key) => Store.key(),
          required(:inline_max_bytes) => non_neg_integer(),
          optional(:partitions) => partitions()
        }

  @type part :: %{
          partition: non_neg_integer(),
          key: Store.key(),
          location: String.t(),
          bytes: non_neg_integer()
        }

  @type standalone_request :: %{
          required(:engine) => engine_spec(),
          required(:table_ref) => Smolquery.Catalog.table_ref(),
          required(:schema) => Smolquery.Schema.t(),
          required(:files) => [map()],
          required(:partial_sql) => String.t(),
          required(:allowed_paths) => [String.t()],
          optional(:timeout_ms) => timeout(),
          optional(:params) => [term()],
          optional(:spill) => spill(),
          optional(:read_bytes) => boolean()
        }

  @typedoc """
  What a shard answers: the partial as parquet bytes, or `nil` with
  `spilled` saying where in the store the runner put it and how big it is;
  its row count, what the shard did with the file cache, the node that ran
  it, and its timings (T-691): where the engine came from and how long it
  took, the field-id description, the scan, and `worker_us`, the whole of
  the worker's time from engine to reply, so a coordinator knows what of a
  shard's span was the worker and what was the wire. `read` is what the
  shard fetched over HTTP as `Smolquery.QueryService.ReadBytes` measured it
  (T-706), when the request asked with `read_bytes`; `nil` otherwise.
  """
  @type reply :: %{
          required(:parquet) => binary() | nil,
          optional(:spilled) =>
            %{location: String.t(), key: Store.key(), bytes: non_neg_integer()} | nil,
          required(:rows) => non_neg_integer(),
          required(:file_cache) => FileCache.decision(),
          required(:node) => node(),
          optional(:read) => ReadBytes.measured() | nil,
          required(:timings) => %{
            engine_us: non_neg_integer(),
            describe_us: non_neg_integer(),
            scan_us: non_neg_integer()
          }
        }

  @doc """
  Whether query service instance `name` runs on this node.
  """
  @spec available?(atom()) :: boolean()
  def available?(name), do: match?({:ok, _runtime}, Runtime.fetch(name))

  @doc """
  Runs `request`'s partial query over its shard and returns the result as
  parquet bytes with its row count and what the shard did with the file
  cache.
  """
  @spec run(atom(), request()) :: {:ok, reply()} | {:error, term()}
  def run(name, request) do
    case Runtime.fetch(name) do
      {:ok, runtime} -> admitted(runtime, request)
      :error -> {:error, :query_service_unavailable}
    end
  end

  @spec admitted(Runtime.t(), request()) :: {:ok, reply()} | {:error, term()}
  defp admitted(runtime, request) do
    registry = Runtime.registry(runtime.name)

    if running_shards(registry) < runtime.distributed.max_concurrent_shards do
      key = {:shard, make_ref()}
      {:ok, _owner} = Registry.register(registry, key, :shard)

      try do
        with_engine(runtime, request)
      after
        Registry.unregister(registry, key)
      end
    else
      :telemetry.execute([:smolquery, :query, :shard, :refused], %{}, %{})
      {:error, :too_many_shards}
    end
  end

  @spec running_shards(atom()) :: non_neg_integer()
  defp running_shards(registry) do
    registry
    |> Registry.select([{{:_, :_, :shard}, [], [true]}])
    |> length()
  end

  @doc """
  Runs `request`'s partial query on a cold engine built from
  `request.engine`, with nothing from this node but its S3 credentials.
  """
  @spec run_standalone(standalone_request()) :: {:ok, reply()} | {:error, term()}
  def run_standalone(%{engine: spec} = request) do
    plan = %{
      settings: [],
      functions: functions(spec.clickhouse_functions, request.partial_sql),
      lockdown: &lockdown(spec.lockdown, spec.allowed_directories, spec.store, &1, &2),
      store: spec.store,
      descriptions: nil,
      description_entries: 1
    }

    case Telemetry.timed(fn -> JobEngine.start_standalone(standalone_options(spec)) end) do
      {engine_us, {:ok, engine}} -> execute(engine, request, nil, plan, {:standalone, engine_us})
      {_engine_us, {:error, reason}} -> {:error, {:engine_failed, reason}}
    end
  end

  @doc """
  The engine a standalone shard of a job on `runtime` builds: the worker's
  limits, the sealed store without its credentials, and the lockdown the
  runtime applies.
  """
  @spec engine_spec(Runtime.t()) :: engine_spec()
  def engine_spec(%Runtime{} = runtime) do
    limits = limits(runtime)

    %{
      extensions: runtime.engine_extensions,
      memory_limit: Keyword.fetch!(limits, :memory_limit),
      threads: Keyword.get(limits, :threads),
      store: without_credentials(runtime.store),
      lockdown: runtime.lockdown,
      allowed_directories: shared_directories(runtime),
      clickhouse_functions: runtime.clickhouse_functions
    }
  end

  @doc """
  The bootstrap a standalone shard's engine runs: `spec`'s extensions plus
  what its store's credential needs, its limits as settings, and the sealed
  tier's secret with this node's own keys when it has them for that bucket.
  No lake, no hot tier, no file cache. On a runner the host's own limits
  (`Smolquery.Burst.runner_limits/1`) replace the spec's (T-695).
  """
  @spec standalone_options(engine_spec()) :: keyword()
  def standalone_options(spec) do
    store = with_local_credentials(spec.store)

    [
      extensions: EngineSecrets.sealed_tier_extensions(store, spec.extensions),
      settings: standalone_settings(spec),
      statements: EngineSecrets.sealed_tier(store),
      max_rows: :infinity
    ]
  end

  defp standalone_settings(spec) do
    [memory_limit: spec.memory_limit, threads: spec.threads]
    |> Smolquery.Burst.runner_limits()
    |> Enum.reject(&nil_value?/1)
  end

  defp nil_value?({_setting, value}), do: is_nil(value)

  defp shared_directories(%Runtime{store: %Store{impl: Store.S3}}), do: []
  defp shared_directories(%Runtime{allowed_directories: directories}), do: directories

  defp without_credentials(%Store{impl: Store.S3, config: config} = store),
    do: %{store | config: Store.S3.without_credentials(config)}

  defp without_credentials(store), do: store

  defp with_local_credentials(
         %Store{impl: Store.S3, config: %Store.S3{access_key_id: nil} = config} = store
       ) do
    case local_s3_options() do
      {bucket, endpoint, id, secret}
      when bucket == config.bucket and endpoint == config.endpoint and is_binary(id) and
             is_binary(secret) ->
        %{store | config: %{config | access_key_id: id, secret_access_key: secret}}

      _other_or_chain ->
        store
    end
  end

  defp with_local_credentials(store), do: store

  defp local_s3_options do
    case Keyword.get(Application.get_env(:smolquery, Smolquery.QueryService, []), :store) do
      {Store.S3, options} when is_list(options) ->
        {options[:bucket], options[:endpoint], options[:access_key_id],
         options[:secret_access_key]}

      %Store{impl: Store.S3, config: %Store.S3{} = config} ->
        {config.bucket, config.endpoint, config.access_key_id, config.secret_access_key}

      _none_or_local ->
        nil
    end
  end

  defp with_engine(runtime, request) do
    decision = cache_decision(runtime, request)

    plan = %{
      settings: set_statements(limits(runtime)) ++ FileCache.statements(decision),
      functions: functions(runtime.clickhouse_functions, request.partial_sql),
      lockdown: &lockdown(runtime.lockdown, runtime.allowed_directories, runtime.store, &1, &2),
      store: runtime.store,
      descriptions: Runtime.description_cache(runtime.name),
      description_entries: DescriptionCache.max_entries()
    }

    case Telemetry.timed(fn -> JobEngine.acquire(runtime) end) do
      {engine_us, {:ok, engine, source}} ->
        execute(engine, request, decision, plan, {source, engine_us})

      {_engine_us, {:error, reason}} ->
        {:error, {:engine_failed, reason}}
    end
  end

  defp execute(engine, request, decision, plan, {source, engine_us}) do
    started = System.monotonic_time(:microsecond)

    directory = output_directory_path()
    path = Path.join(directory, "partial.parquet")
    watcher = watch(request, engine, directory)

    try do
      with :ok <- output_directory(directory),
           :ok <- apply_statements(engine.connection, plan.settings),
           :ok <- apply_statements(engine.connection, plan.functions),
           logging = read_logging(engine.connection, request),
           {describe_us, {:ok, files}} <-
             Telemetry.timed(fn -> described(engine, request.files, plan) end),
           :ok <-
             apply_statements(
               engine.connection,
               view(request, files) ++ plan.lockdown.(directory, request.allowed_paths)
             ),
           {scan_us, {:ok, rows}} <-
             Telemetry.timed(fn ->
               copy_out(
                 engine.connection,
                 request.partial_sql,
                 Map.get(request, :params, []),
                 path,
                 Map.get(request, :timeout_ms, :infinity)
               )
             end),
           {:ok, partial} <- deliver(engine.connection, path, request, plan.store) do
        if decision do
          :telemetry.execute([:smolquery, :query, :file_cache, :shard], %{}, %{
            decision: decision
          })
        end

        {:ok,
         Map.merge(partial, %{
           rows: rows,
           file_cache: decision,
           node: node(),
           read: measured_read(engine.connection, logging),
           timings: %{
             engine: source,
             engine_us: engine_us,
             describe_us: describe_us,
             scan_us: scan_us,
             worker_us: engine_us + System.monotonic_time(:microsecond) - started
           }
         })}
      else
        {_elapsed_us, {:error, reason}} -> {:error, reason}
        {:error, reason} -> {:error, reason}
      end
    after
      release(engine, directory)
      unwatch(watcher)
    end
  end

  @spec release(JobEngine.t(), Path.t()) :: {:ok, [binary()]} | {:error, File.posix(), binary()}
  defp release(engine, directory) do
    JobEngine.stop(engine)
    File.rm_rf(directory)
  end

  @spec watch(request() | standalone_request(), JobEngine.t(), Path.t()) :: pid()
  defp watch(request, engine, directory) do
    owners = [self() | List.wrap(request[:caller])]
    spawn(fn -> watched(owners, engine, directory) end)
  end

  @spec watched([pid()], JobEngine.t(), Path.t()) ::
          {:ok, [binary()]} | {:error, File.posix(), binary()}
  defp watched(owners, engine, directory) do
    Enum.each(owners, &Process.monitor/1)

    receive do
      {:DOWN, _monitor, :process, _owner, _reason} -> release(engine, directory)
    end
  end

  @spec unwatch(pid()) :: :ok
  defp unwatch(watcher) do
    Process.exit(watcher, :kill)
    :ok
  end

  defp read_logging(connection, %{read_bytes: true}), do: ReadBytes.enabled?(connection)
  defp read_logging(_connection, _unasked), do: false

  defp measured_read(connection, true), do: ReadBytes.measured(connection)
  defp measured_read(_connection, false), do: nil

  @doc """
  Removes the shard output directories a previous run of this node left
  behind under the spill root, and answers their names. It must run before
  this VM starts any shard; see "Output a previous run left behind".
  """
  @spec sweep_abandoned() :: [String.t()]
  def sweep_abandoned do
    with root when is_binary(root) <- spill_root(),
         {:ok, entries} <- File.ls(root) do
      for entry <- entries,
          own_output?(entry),
          match?({:ok, _removed}, File.rm_rf(Path.join(root, entry))),
          do: entry
    else
      _nothing_to_sweep -> []
    end
  end

  @spec own_output?(String.t()) :: boolean()
  defp own_output?(entry),
    do: Regex.match?(~r/\A#{Regex.escape(node_prefix())}\d+\z/, entry)

  @spec node_prefix() :: String.t()
  defp node_prefix,
    do: @output_prefix <> URI.encode(Atom.to_string(node()), &URI.char_unreserved?/1) <> "-"

  @spec spill_root() :: Path.t() | nil
  defp spill_root, do: Application.get_env(:smolquery, :spill_dir) || System.tmp_dir()

  @spec output_directory_path() :: Path.t()
  defp output_directory_path do
    Path.join(
      spill_root() || System.tmp_dir!(),
      node_prefix() <> Integer.to_string(System.unique_integer([:positive]))
    )
  end

  defp output_directory(directory) do
    File.mkdir_p(Path.dirname(directory))

    case File.mkdir(directory) do
      :ok -> :ok
      {:error, posix} -> {:error, {:output_directory_failed, directory, posix}}
    end
  end

  defp view(_request, []), do: []

  defp view(%{table_ref: ref, schema: schema}, files),
    do:
      Views.table_view(
        ref,
        schema,
        Views.sources_select(schema, files),
        Views.recomputed(schema, files)
      )

  defp described(engine, files, plan) do
    {unknown, known} =
      Enum.split_with(files, &(Map.get(&1, "field_ids") == nil and Map.has_key?(&1, "snapshot")))

    case unknown do
      [] ->
        {:ok, files}

      sealed ->
        {held, missing} = DescriptionCache.fetch(plan.descriptions, sealed)

        with {:ok, read} <- ShardDescribe.files(engine, missing) do
          :ok = DescriptionCache.put(plan.descriptions, sealed, read, plan.description_entries)
          attach_ids(known, sealed, Map.merge(held, read))
        end
    end
  end

  defp attach_ids(known, sealed, described) do
    case Enum.find(sealed, &(not Map.has_key?(described, &1["url"]))) do
      nil -> {:ok, known ++ Enum.map(sealed, &describe_file(&1, described))}
      %{"url" => url} -> {:error, {:undescribed_file, url}}
    end
  end

  # A file the query did not describe is an error, never a by-name read: the
  # silent fallback would be the leak this projection exists to close.
  defp describe_file(%{"url" => url} = file, described) do
    %{ids: ids, columns: columns} = Map.fetch!(described, url)

    file |> Map.put("field_ids", ids) |> Map.put("columns", columns)
  end

  defp cache_decision(%Runtime{file_cache: %{directory: nil}}, _request), do: nil

  defp cache_decision(%Runtime{} = runtime, %{file_cache_mode: mode, node_files: node_files}),
    do: FileCache.shard_decision(runtime.name, %{runtime.file_cache | mode: mode}, node_files)

  defp cache_decision(_runtime, request), do: Map.get(request, :file_cache)

  defp limits(%Runtime{} = runtime) do
    memory_limit = runtime.distributed.worker_memory_limit || runtime.job_memory_limit

    case runtime.distributed.worker_threads || runtime.read_engine_threads do
      nil -> [memory_limit: memory_limit]
      threads -> [memory_limit: memory_limit, threads: threads]
    end
  end

  defp set_statements(settings) do
    Enum.map(settings, fn
      {setting, value} when is_binary(value) -> "SET #{setting} = #{Identifier.sql_string(value)}"
      {setting, value} -> "SET #{setting} = #{value}"
    end)
  end

  defp functions(false, _sql), do: []
  defp functions(true, sql), do: ClickHouseFunctions.statements_for(sql)

  defp apply_statements(connection, statements) do
    Enum.reduce_while(statements, :ok, fn statement, :ok ->
      case Connection.query(connection, statement, [], :infinity) do
        {:ok, _result} -> {:cont, :ok}
        {:error, reason} -> {:halt, {:error, {:statement_failed, reason}}}
      end
    end)
  end

  defp lockdown(false, _allowed_directories, _store, _output_directory, _allowed_paths), do: []

  defp lockdown(true, allowed_directories, store, output_directory, allowed_paths) do
    directories =
      [output_directory | allowed_directories] ++ EngineSecrets.sealed_prefixes(store)

    Lockdown.statements(directories, allowed_paths)
  end

  defp copy_out(connection, partial_sql, params, path, timeout_ms) do
    statement = "COPY (#{partial_sql}) TO #{Identifier.sql_string(path)} (#{@partial_parquet})"

    with {:ok, result} <- Connection.query(connection, statement, params, timeout_ms) do
      {:ok, copied_rows(result)}
    end
  end

  defp copied_rows(%{rows: [[count]]}) when is_integer(count), do: count
  defp copied_rows(_result), do: 0

  defp deliver(
         connection,
         path,
         %{spill: %{inline_max_bytes: max} = spill} = request,
         %Store{} = store
       ) do
    %File.Stat{size: size} = File.stat!(path)
    store = spill_store(store)

    cond do
      size <= max ->
        {:ok, %{parquet: File.read!(path), spilled: nil}}

      buckets(spill, size) > 1 ->
        split(connection, path, spill, buckets(spill, size), store, request)

      true ->
        spill_whole(path, spill, store)
    end
  end

  defp deliver(_connection, path, _inline, _store),
    do: {:ok, %{parquet: File.read!(path), spilled: nil}}

  defp buckets(%{partitions: %{count: count}, inline_max_bytes: max}, size) when count > 1,
    do: size |> div(max(div(max, 4), 1)) |> max(1) |> min(count)

  defp buckets(_whole, _size), do: 1

  defp spill_whole(path, %{key: key}, store) do
    case Store.put(store, key, &stage(path, &1)) do
      {:ok, %{location: location, byte_size: bytes}} ->
        {:ok, %{parquet: nil, spilled: %{location: location, key: key, bytes: bytes}}}

      {:error, reason} ->
        {:error, {:spill_failed, reason}}
    end
  end

  defp split(connection, path, %{key: key, partitions: %{by: by}} = spill, count, store, request) do
    directory = Path.join(Path.dirname(path), "parts")

    statement =
      "COPY (SELECT *, (#{by}) % #{count} AS __pq_part " <>
        "FROM read_parquet(#{Identifier.sql_string(path)})) " <>
        "TO #{Identifier.sql_string(directory)} (#{@partial_parquet}, PARTITION_BY (__pq_part))"

    with {:ok, _result} <-
           Connection.query(connection, statement, [], Map.get(request, :timeout_ms, :infinity)),
         {:ok, parts} <- upload_parts(directory, count, key, store) do
      case parts do
        [] ->
          spill_whole(path, spill, store)

        parts ->
          bytes = Enum.sum_by(parts, & &1.bytes)
          {:ok, %{parquet: nil, spilled: %{location: nil, key: key, bytes: bytes, parts: parts}}}
      end
    end
  end

  defp upload_parts(directory, count, key, store) do
    0..(count - 1)
    |> Enum.flat_map(fn partition ->
      directory
      |> Path.join("__pq_part=#{partition}/*.parquet")
      |> Path.wildcard()
      |> Enum.with_index(fn file, index -> {partition, part_key(key, partition, index), file} end)
    end)
    |> Task.async_stream(
      fn {partition, part_key, file} ->
        {partition, part_key, Store.put(store, part_key, &stage(file, &1))}
      end,
      max_concurrency: 4,
      ordered: true,
      timeout: :infinity
    )
    |> Enum.reduce_while({:ok, []}, fn
      {:ok, {partition, part_key, {:ok, %{location: location, byte_size: bytes}}}},
      {:ok, parts} ->
        part = %{partition: partition, key: part_key, location: location, bytes: bytes}
        {:cont, {:ok, [part | parts]}}

      {:ok, {_partition, _part_key, {:error, reason}}}, _acc ->
        {:halt, {:error, {:spill_failed, reason}}}
    end)
    |> case do
      {:ok, parts} -> {:ok, Enum.reverse(parts)}
      {:error, reason} -> {:error, reason}
    end
  end

  defp part_key(key, partition, index),
    do: String.replace_suffix(key, ".parquet", "-p#{partition}-#{index}.parquet")

  defp stage(path, staged) do
    case File.rename(path, staged) do
      {:error, :exdev} -> File.cp(path, staged)
      renamed -> renamed
    end
  end

  @doc """
  The store a standalone shard spills through: the request's store with
  this node's own keys when it has them for that bucket, as the engine's
  secret gets them; a staging directory under this node's tmp, since a
  Lambda's filesystem is read-only outside `/tmp`; and the credential
  chain started when the keys are its, because the store arrived in the
  request and was never built here.
  """
  @spec spill_store(Store.t()) :: Store.t()
  def spill_store(%Store{} = store) do
    case with_local_credentials(store) do
      %Store{impl: Store.S3, config: config} = s3 ->
        if Store.S3.credential_chain?(config), do: AwsCredentials.ensure_started()

        %{s3 | config: %{config | staging_dir: Path.join(System.tmp_dir!(), "smolquery-spill")}}

      local ->
        local
    end
  end
end
