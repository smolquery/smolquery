defmodule Smolquery.QueryService.JobEngine do
  @moduledoc """
  The lifecycle of one disposable DuckDB engine: an `Adbc.Database` and a
  bootstrapped `Smolquery.Engine.Connection`, linked to the caller, killed
  on teardown.

  `Smolquery.QueryService.Runner` (the job engine) and
  `Smolquery.QueryService.PartialWorker` (a shard engine) share this
  mechanic and the bootstrap `options/1` composes — the extensions, the
  settings, the tier secrets, and the lake attach. Keeping the start/kill
  choreography in one place is what stops the two from drifting (PL-49
  review): a half-started engine is killed rather than leaked, and `stop/1`
  unlinks before it kills, so a non-trapping caller — the worker runs inside
  a scatter task or a gen_rpc acceptor — never races its own teardown's
  exit signal against delivering its result.

  ## Warm engines (PL-50)

  That bootstrap costs ~650 ms on a production node — three extension loads
  and an `ATTACH` to a Postgres catalog in another availability zone — and
  every job used to pay it on the request path. `acquire/1` asks the
  instance's `Smolquery.QueryService.EnginePool` for an engine it already
  built and vouched for, and only starts a cold one when the pool is empty,
  disabled, or the engine died on the way over. Either way the caller ends
  up with a private, linked engine it alone owns; the pool never blocks a
  job. `[:smolquery, :query, :engine]` says which path served it.

  The vouching is `probe/2`: one statement, `runtime.warm_probe`, that a
  stale catalog connection fails. It used to run at checkout, and with a
  lake in the catalog it is a DuckLake metadata read through the attached
  Postgres — 230 to 440 ms on the sandbox, the floor under every query
  (T-548). The pool runs it instead, on build and on its recycle tick, off
  the request path; `[:smolquery, :query, :engine_probe]` reports each one.

  ## The shared file cache (T-626)

  An engine dies with its job, and DuckDB's caches die with it, so each job
  used to read every byte and footer the previous one had just read from
  S3 again. With the runtime's `file_cache` directory set, the engine loads
  `cache_httpfs` last and points its on-disk cache at that directory, which
  every engine on the node shares. The hot tier's `http(s)://` reads are
  excluded. Nothing of the extension outlives the engine but the blocks on
  disk: its settings and caches are per DuckDB instance, and its reader's
  own memory cache is off, so a hit is served from the page cache.

  Three settings keep it inside the engine's budget. A cold read is split
  into 512 KiB block requests, each fetched on a thread of its own, so
  `cache_httpfs_max_fanout_subrequest` caps them per read, or a read would
  bypass the request ceiling `read_engine_threads` sets. The extension's
  disk guard is a share of the filesystem's free space, which on an
  `emptyDir` is the node's disk, so `cache_httpfs_min_disk_bytes_for_cache`
  makes it an absolute floor; `Smolquery.QueryService.FileCache` is the real
  bound. And `LOAD` switches DuckDB's own external file cache off for the
  whole engine, the hot tier included, so it is switched back on.

  ## Extensions checked once (T-775)

  With the application key `:extension_check` set to `:once`, an engine whose
  extensions DuckDB has checked on this node starts on a database that
  `Smolquery.Engine.ExtensionLoader.open_checked/3` loaded without a second
  check. The database has its check on when it gets here, before any setting,
  secret or statement of the bootstrap. In every other case the engine checks
  each file itself.
  """

  require Logger

  alias Smolquery.DuckDB
  alias Smolquery.Engine.Canceller
  alias Smolquery.Engine.Connection
  alias Smolquery.Engine.ExtensionLoader
  alias Smolquery.EngineSecrets
  alias Smolquery.Identifier
  alias Smolquery.QueryService.EnginePool
  alias Smolquery.QueryService.Runtime
  alias Smolquery.Telemetry

  @probe_timeout_ms 5_000
  @cache_fanout 8
  @cache_min_disk_bytes 1_073_741_824

  @type t :: %{
          database: pid(),
          connection: pid(),
          canceller: pid(),
          bootstrap: keyword()
        }
  @type source :: :warm | :cold

  @doc """
  The bootstrap a job engine for `runtime` runs: extensions, settings,
  secrets, and the lake attach — `Smolquery.Engine.Connection.start_link/1`
  options minus `:database`.
  """
  @spec options(Runtime.t()) :: keyword()
  def options(%Runtime{} = runtime) do
    [
      extensions: extensions(runtime),
      settings: settings(runtime),
      statements: file_cache(runtime) ++ secrets(runtime) ++ runtime.job_bootstrap,
      max_rows: :infinity
    ]
  end

  @doc """
  A bootstrapped, private engine for `runtime`, linked to the caller — warm
  from the pool when one is ready, cold otherwise. The warm path does no
  I/O: the pool vouched for the engine already, and only an engine that
  died between the pool's unlink and this link falls back to a cold start —
  checked before the link, so a caller that does not trap exits (a shard
  worker) never links a dead pid, and caught at the link for the instant
  between.
  """
  @spec acquire(Runtime.t()) :: {:ok, t(), source()} | {:error, term()}
  def acquire(%Runtime{} = runtime) do
    Telemetry.span([:smolquery, :query, :engine], &acquired/1, fn ->
      case warm(runtime) do
        {:ok, engine} -> {:ok, engine, :warm}
        :cold -> cold(runtime)
      end
    end)
  end

  defp acquired({:ok, _engine, source}), do: {%{}, %{source: source}}
  defp acquired(_failed_or_raised), do: {%{}, %{source: :failed}}

  @doc """
  A cold engine for a node with no `Runtime` and no pool (a burst runner's
  standalone shard, PL-77), bootstrapped with `opts` and counted in
  `[:smolquery, :query, :engine]` as source `:standalone`.
  """
  @spec start_standalone(keyword()) :: {:ok, t()} | {:error, term()}
  def start_standalone(opts) do
    Telemetry.span([:smolquery, :query, :engine], &standalone/1, fn -> start(opts) end)
  end

  defp standalone({:ok, _engine}), do: {%{}, %{source: :standalone}}
  defp standalone(_failed_or_raised), do: {%{}, %{source: :failed}}

  @doc """
  Runs `runtime.warm_probe` on `engine` — `:ok` when the engine answered,
  `{:stale, reason}` when it errored, timed out, or died under the
  statement. The caller decides the engine's fate; this only reports.
  """
  @spec probe(Runtime.t(), t()) :: :ok | {:stale, term()}
  def probe(%Runtime{} = runtime, engine) do
    Telemetry.span([:smolquery, :query, :engine_probe], &probed/1, fn ->
      case Connection.query(engine.connection, runtime.warm_probe, [], @probe_timeout_ms) do
        {:ok, _result} -> :ok
        {:error, reason} -> {:stale, reason}
      end
    end)
  catch
    :exit, reason -> {:stale, {:exit, reason}}
  end

  defp probed(:ok), do: {%{}, %{outcome: :ok}}
  defp probed(_stale_or_raised), do: {%{}, %{outcome: :stale}}

  @doc """
  Starts a database and a connection bootstrapped with `opts`
  (`Smolquery.Engine.Connection.start_link/1` options, minus `:database`).

  A connection that fails to bootstrap takes the database with it. The
  engine carries the connection's `Smolquery.Engine.Canceller`, not its
  cancel handle: a handle in the engine map kept the whole DuckDB instance
  alive in every heap the map was copied to (T-724).

  It also carries `bootstrap`: what another connection to the same database
  needs to read as this one does (T-719). That is the extensions it loaded,
  and of its statements only the `SET`s: a `SET` of an extension's option
  holds for the connection that ran it, while extensions, settings such as
  `memory_limit`, an `ATTACH`, a secret and the file cache's exclusions belong
  to the database or the extension and are in place already.
  """
  @spec start(keyword()) :: {:ok, t()} | {:error, term()}
  def start(opts) do
    with {:ok, database, loaded?} <- open(Keyword.get(opts, :extensions, [])) do
      case Connection.start_link([database: database, extensions_loaded: loaded?] ++ opts) do
        {:ok, connection} ->
          with_canceller(database, connection, bootstrap(opts))

        {:error, reason} ->
          Process.exit(database, :kill)

          {:error, reason}
      end
    end
  end

  defp open(extensions) do
    case ExtensionLoader.open_checked(extensions) do
      {:ok, database} ->
        {:ok, database, true}

      {:error, reason} ->
        log_unless_unchecked(reason)
        with {:ok, database} <- DuckDB.start_link(), do: {:ok, database, false}
    end
  end

  defp log_unless_unchecked(:unchecked), do: :ok

  defp log_unless_unchecked(reason) do
    Logger.warning(
      "a job engine could not load its extensions from the files DuckDB checked before, " <>
        "so DuckDB checks them again: #{inspect(reason)}"
    )
  end

  defp bootstrap(opts) do
    [
      extensions: Keyword.get(opts, :extensions, []),
      statements: Enum.filter(Keyword.get(opts, :statements, []), &set?/1)
    ]
  end

  defp set?(statement), do: statement =~ ~r/\A\s*SET\s/i

  defp with_canceller(database, connection, bootstrap) do
    case Canceller.start(connection) do
      {:ok, canceller} ->
        {:ok,
         %{
           database: database,
           connection: connection,
           canceller: canceller,
           bootstrap: bootstrap
         }}

      {:error, reason} ->
        kill(database, connection)

        {:error, reason}
    end
  end

  @doc """
  Links the caller to both engine processes — how ownership transfers out
  of the pool.
  """
  @spec link(t()) :: :ok
  def link(%{database: database, connection: connection}) do
    Process.link(database)
    Process.link(connection)

    :ok
  end

  @doc """
  Unlinks the caller from both engine processes — the pool's half of the
  hand-over, and the first step of `stop/1`.
  """
  @spec unlink(%{:database => pid(), :connection => pid(), optional(atom()) => term()}) :: :ok
  def unlink(%{database: database, connection: connection}) do
    Process.unlink(connection)
    Process.unlink(database)

    :ok
  end

  @doc """
  Cancels the engine's running query, then unlinks and kills both engine
  processes.

  Killing alone does not stop DuckDB. A query runs inside a NIF, which a
  kill does not interrupt, so it would run on until it finished, holding a
  scheduler and DuckDB's threads. The canceller makes it fail now, without
  waiting on the busy connection process, and its exit drops the last
  reference to the instance.
  """
  @spec stop(t() | nil) :: :ok
  def stop(nil), do: :ok

  def stop(%{database: database, connection: connection, canceller: canceller}) do
    Canceller.cancel(canceller)
    kill(database, connection)
  end

  defp kill(database, connection) do
    unlink(%{database: database, connection: connection})
    Process.exit(connection, :kill)
    Process.exit(database, :kill)

    :ok
  end

  defp warm(%Runtime{warm_engines: 0}), do: :cold

  defp warm(%Runtime{} = runtime) do
    case EnginePool.checkout(runtime.name) do
      {:ok, engine} ->
        adopt(engine)

      :empty ->
        :cold
    end
  catch
    :exit, _pool_unavailable -> :cold
  end

  defp adopt(%{database: database, connection: connection} = engine) do
    if Process.alive?(database) and Process.alive?(connection) do
      link(engine)

      {:ok, engine}
    else
      stop(engine)

      :cold
    end
  catch
    :error, :noproc ->
      stop(engine)

      :cold
  end

  defp cold(runtime) do
    with {:ok, engine} <- start(options(runtime)) do
      {:ok, engine, :cold}
    end
  end

  defp extensions(%Runtime{} = runtime), do: base_extensions(runtime) ++ cache_extension(runtime)

  defp base_extensions(%Runtime{job_bootstrap: [], engine_extensions: extensions} = runtime),
    do: EngineSecrets.sealed_tier_extensions(runtime.store, extensions)

  defp base_extensions(%Runtime{engine_extensions: extensions} = runtime),
    do: EngineSecrets.sealed_tier_extensions(runtime.store, Enum.uniq([:ducklake | extensions]))

  defp cache_extension(%Runtime{file_cache: %{directory: nil}}), do: []
  defp cache_extension(%Runtime{}), do: [{:cache_httpfs, :community}]

  defp file_cache(%Runtime{file_cache: %{directory: nil}}), do: []

  defp file_cache(%Runtime{file_cache: %{directory: directory}}) do
    [
      "SET cache_httpfs_type = 'on_disk'",
      "SET cache_httpfs_cache_directory = #{Identifier.sql_string(directory)}",
      "SET cache_httpfs_disk_cache_reader_enable_memory_cache = false",
      "SET cache_httpfs_max_fanout_subrequest = #{@cache_fanout}",
      "SET cache_httpfs_min_disk_bytes_for_cache = #{@cache_min_disk_bytes}",
      "SET enable_external_file_cache = true",
      "SELECT cache_httpfs_add_exclusion_regex('^https?://')"
    ]
  end

  defp settings(%Runtime{read_engine_threads: nil} = runtime),
    do: [memory_limit: runtime.job_memory_limit]

  defp settings(%Runtime{read_engine_threads: threads} = runtime),
    do: [memory_limit: runtime.job_memory_limit, threads: threads]

  defp secrets(%Runtime{} = runtime) do
    EngineSecrets.hot_tier(runtime.engine_extensions, runtime.buffer_base_url) ++
      EngineSecrets.sealed_tier(runtime.store)
  end
end
