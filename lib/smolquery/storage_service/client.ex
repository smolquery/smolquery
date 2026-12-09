defmodule Smolquery.StorageService.Client do
  @moduledoc """
  The only way into the storage service.

  It carries the signals the buffer service needs, a seal and a reconcile, and
  two operator calls: `compact/3`, a forced compaction pass (PL-84 D2), and
  `background/2`, what each node knows of a table's background work (D3). It
  is a `Smolquery.BufferService.SealConsumer`, wired up as configuration rather
  than named in buffer code —

      config :smolquery, Smolquery.BufferService,
        seal_consumer: {Smolquery.StorageService.Client, []}

  — because the buffer service is forbidden from depending on this one. That
  indirection is the only thing crossing back from storage to buffer, and it
  exists so the buffer stays deployable alone.

  ## Naming the owner, not just casting locally

  A node running the `:buffer` role without `:storage` has no local sealer to
  reach — the buffer fleet is separate in Milestone 8, and a signal must reach
  whichever storage node the ring names as `table_ref`'s owner, which is
  routinely a different node than the one that signalled. `seal_ready/3`
  resolves that owner through `Smolquery.StorageService.Routing` (PL-11 D6)
  and casts to it directly (`Smolquery.StorageService.Sealer.seal_ready/4`
  takes the target node), the same way `Routing` is resolvable from a node
  with no local runtime at all so a query-only or buffer-only node still
  answers "who owns this."

  A cluster with no storage node running anywhere still cannot be reached, and
  that case is reported rather than raised: raising here would take down the
  `TableBuffer` that signalled, and it signals from the write path. The honest
  answer is a warning saying the hot tier is accumulating unsealed.

  ## Options

  `config` is a keyword list; `:name` selects the storage service instance,
  defaulting to `Smolquery.StorageService`.
  """

  @behaviour Smolquery.BufferService.SealConsumer

  require Logger

  alias Smolquery.BufferService.SealConsumer
  alias Smolquery.Cluster.PgGroup
  alias Smolquery.Segments.Store
  alias Smolquery.StorageService.Routing
  alias Smolquery.StorageService.Runtime
  alias Smolquery.StorageService.Scheduler
  alias Smolquery.StorageService.Sealer
  alias Smolquery.StorageService.Settle

  @default_compact_timeout_ms 300_000
  @background_timeout_ms 5_000

  @impl SealConsumer
  @spec seal_ready(keyword(), Store.table_ref(), SealConsumer.claim()) :: :ok
  def seal_ready(config, table_ref, claim) do
    name = Keyword.get(config, :name, Smolquery.StorageService)

    if reachable?(name) do
      owner = name |> Routing.resolve() |> Routing.owner(table_ref)
      Sealer.seal_ready(name, table_ref, claim, owner)
    else
      report_missing(name, table_ref, claim.ids)
    end
  end

  @impl SealConsumer
  @spec reconcile_released(keyword(), Store.table_ref(), SealConsumer.claim()) :: :ok
  def reconcile_released(config, table_ref, claim) do
    name = Keyword.get(config, :name, Smolquery.StorageService)

    if reachable?(name) do
      owner = name |> Routing.resolve() |> Routing.owner(table_ref)
      Sealer.reconcile_released(name, table_ref, claim, owner)
    else
      report_missing(name, table_ref, claim.ids)
    end
  end

  @typedoc "Why a node's forced pass did not answer a report."
  @type compact_error :: :busy | :timeout | :unavailable | {:failed, term()}

  @doc """
  Runs one compaction pass of `table_ref` now, on every storage node at once,
  and answers each node's result (PL-84 D2).

  Compaction is owned per time bucket, so every node owns a part of the
  table; each runs `Smolquery.StorageService.Scheduler.compact/3`. A node's
  answer is its pass report, with `more` set when the pass left work for
  another, or an error from a closed set: `:busy`, `:timeout`,
  `:unavailable` (no scheduler, or the node did not answer), or
  `{:failed, reason}` (the pass could not run, or raised on the node).
  `:timeout_ms` bounds each node's pass (default
  #{@default_compact_timeout_ms}); a merge cannot be cancelled, so a pass
  past it goes on.
  """
  @spec compact(atom(), Store.table_ref(), keyword()) ::
          %{node() => {:ok, map()} | {:error, compact_error()}}
  def compact(name, table_ref, opts \\ []) do
    timeout_ms = Keyword.get(opts, :timeout_ms, @default_compact_timeout_ms)
    started = System.monotonic_time(:microsecond)

    by_node =
      name
      |> Routing.resolve()
      |> Routing.nodes()
      |> Task.async_stream(&{&1, compact_at(&1, name, table_ref, timeout_ms)},
        ordered: false,
        timeout: :infinity
      )
      |> Map.new(fn {:ok, answer} -> answer end)

    :telemetry.execute(
      [:smolquery, :force, :compact],
      %{duration_us: System.monotonic_time(:microsecond) - started},
      %{result: compact_result(by_node)}
    )

    by_node
  end

  @doc """
  Every storage node's facts about `table_ref`'s background work
  (`Smolquery.StorageService.Settle.read/2`): its last compaction pass, if
  that pass left work, and its last seal or compaction commit (PL-84 D3).
  ETS reads on each node; no node's scheduler is called, so a long merge
  does not hold the answer. A node that did not answer is `:unavailable`;
  one whose read raised is `{:failed, reason}`.
  """
  @spec background(atom(), Store.table_ref()) ::
          %{node() => {:ok, Settle.facts()} | {:error, :unavailable | {:failed, term()}}}
  def background(name, table_ref) do
    name
    |> Routing.resolve()
    |> Routing.nodes()
    |> Task.async_stream(&{&1, background_at(&1, name, table_ref)},
      ordered: false,
      timeout: :infinity
    )
    |> Map.new(fn {:ok, answer} -> answer end)
  end

  defp background_at(node, name, table_ref) do
    {:ok, :erpc.call(node, Settle, :read, [name, table_ref], @background_timeout_ms)}
  catch
    :error, {:erpc, _unreachable} -> {:error, :unavailable}
    :error, {:exception, reason, _stack} -> {:error, {:failed, reason}}
    :exit, {:exception, reason} -> {:error, {:failed, reason}}
  end

  defp compact_at(node, name, table_ref, timeout_ms) do
    :erpc.call(node, Scheduler, :compact, [name, table_ref, timeout_ms], timeout_ms + 5_000)
  catch
    :error, {:erpc, :timeout} -> {:error, :timeout}
    :error, {:erpc, _unreachable} -> {:error, :unavailable}
    :error, {:exception, reason, _stack} -> {:error, {:failed, reason}}
    :exit, {:exception, reason} -> {:error, {:failed, reason}}
  end

  defp compact_result(by_node) do
    errors = for {_node, {:error, reason}} <- by_node, do: reason

    cond do
      by_node == %{} -> :unavailable
      errors == [] -> :ok
      :unavailable in errors -> :unavailable
      Enum.any?(errors, &match?({:failed, _reason}, &1)) -> :error
      :timeout in errors -> :timeout
      true -> :busy
    end
  end

  defp reachable?(name) do
    match?({:ok, _runtime}, Runtime.fetch(name)) or
      PgGroup.nodes(Smolquery.StorageService, name, []) != []
  end

  defp report_missing(name, {dataset, table}, ids) do
    Logger.warning(fn ->
      "seal_ready #{dataset}.#{table}: #{length(ids)} unsealed micro-segments, " <>
        "no node is running #{inspect(name)} — the hot tier is accumulating unsealed"
    end)

    :ok
  end
end
