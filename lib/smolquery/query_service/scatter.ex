defmodule Smolquery.QueryService.Scatter do
  @moduledoc """
  Distributes one planned query across several DuckDB instances (PL-49).

  PL-48 settled the shape: shard the file list, run a partial query per
  shard, merge the partials with a final query. This module is the
  coordinator. It runs inside the job's own execution task, after the
  planner's views exist on the job engine, and it either answers with the
  merged frame or says `:fallback` — never an error. Any refusal, any
  worker failure, any surprise falls back to the single-engine path the
  job would have taken anyway, so the flag cannot fail a query that works
  without it.

  ## The path

  1. `Smolquery.QueryService.Decomposer` splits the SQL, fed the `DESCRIBE`
     of the original statement from the job engine — whose views the plan
     just created, so the names and types are exactly the single-engine
     result's.
  2. The shard units are the sealed file list at the plan's pinned snapshot
     (`Smolquery.Catalog.segment_files/3`, each with the snapshot it was
     registered at) plus the plan's surviving hot entries, ids included. The
     worker projects each file by its column ids (PL-62), reading a sealed
     file's ids from the file itself — see
     `Smolquery.QueryService.PartialWorker`. Fewer than `min_files` units is a refusal: the fixed costs
     (engine start per worker, partial transfer) outweigh a small scan
     (PL-48).
  3. Units are dealt over the job's targets (`targets/1`): the peers, and
     the runners the job asked for with `burst: n` on a node that leases
     them (PL-77). With clustering on, the peers are the query service's
     own `Smolquery.Cluster.PgGroup` members — the nodes whose supervisors
     joined the group, no probing; without, `local_workers` instances on
     this node, one unless a test or a bench asks for more. Sealed files go
     round-robin over every target; hot units go round-robin over the peers
     alone, because a hot unit is a URL on a buffer pod that a runner can
     neither resolve nor authenticate to, so a burst answer reads the hot
     tier exactly as a peer-only one does. Fewer than two shards is a
     refusal: one machine has no spare CPU for a second engine to use, and
     the fixed costs are the same (T-769). A leased runner is a second
     machine, so one node with runners still scatters, unless the backend
     is `"local"`, whose runners share this machine. One node with no
     machine to lease refuses before anything else, and one that leases
     them judges an `:auto` job from the plan's own sealed bytes, so the
     common small query pays neither the job engine's planning nor a
     catalog read. A job left on one engine has no `scatter` to carry a
     burst refusal, so `[:smolquery, :query, :burst_refused]` counts it,
     when it asked for more than the node could give.
     Dispatch goes through `Smolquery.QueryService.WorkerTransport`: a
     direct call for this node, gen_rpc on its own sockets for a peer
     (T-364), a task placed on a leased runner with a self-contained request
     for a runner shard, each call bounded by what is left of the job's own
     deadline. A runner shard that fails, at the lease or on the runner, is
     retried once on a peer while more than the retry floor of the deadline
     remains (`Smolquery.Burst.Policy`); otherwise the job falls back. With
     a single peer it falls back at once, and counts `runners_unreachable`
     if the runner could not be reached: every failed runner's retry would
     land on that one machine, up to `max_inflight` engines at a time.
     A node runs only `max_concurrent_shards` shards at once and refuses
     the rest with `:too_many_shards`, a shard failure like any other: a
     refused scan shard makes the job fall back, and a refused merge shard
     is retried on another peer. A retry that is refused waits and asks the
     same peer again while more than the retry floor remains, since runners
     that fail together retry together, on peers whose slots free up as the
     retries finish. At the floor a scan shard makes the job fall back and a
     merge shard leaves its inputs to the final merge. A shard, here, on a
     peer or on a runner, lives as long as the task that awaits it, so a job
     that falls back or is cancelled leaves none running
     (`Smolquery.QueryService.WorkerTransport`).
  4. Each shard decides for itself whether to read through its node's file
     cache (T-630): the request carries the job's cache mode, not the
     coordinator's verdict, because the shard's blocks land in its own
     node's cache, which the coordinator's index cannot see. It also
     carries the sealed files, with their `"bytes"`, of every shard on the
     same node, which all fill one cache. The answer carries `file_cache`,
     the shards' decisions combined
     (`Smolquery.QueryService.FileCache.combined/1`); a shard on a node
     older than T-630 reports none and counts as the coordinator's verdict,
     which is what it followed.
  5. Each worker's parquet bytes land in the job's partials directory —
     `Runner` put it inside `allowed_directories` before lockdown — and the
     final query reads them back with `read_parquet` on the job's own
     engine, inside the same result bound as any other query.
  6. The fan-out is traced (T-691): `gather` spans the wait for every
     shard, `merge` the final query, and each shard is a `shard` span of
     its own under `gather`, timed on the coordinator from dispatch to
     reply and carrying what the worker measured on its side (engine,
     describe, scan) with the target node, its kind, files and bytes.
     The spans ride the job's phase collection, so they reach the
     `trace: true` answer, the query UI waterfall and the OpenTelemetry
     trace without a context crossing to the worker.
  7. Partials that spilled to the store merge in a tree before the final
     (T-685, PL-77 D6). The coordinator's merge over a hundred runners'
     group tables was the floor of every high-cardinality shape on the 92 GB
     bench (T-683): 2 to 3 GB of partials through one engine. So the
     coordinator deals the spilled partials into merge shards the way
     `Smolquery.Burst.Policy.merge_groups/2` sizes them, by bytes under a
     fan-in cap (T-700), and sends each to a peer or a runner
     (`Policy.merge_shards/3`, T-701: the peers first, a weighted share
     each, since a pod merges at four times a Lambda's rate for free),
     which runs the decomposition's re-partial
     (`Decomposer.repartial_sql/2`) over its group and answers one partial
     of the same shape, spilled or inline as any shard's; a peer merge
     shard spills through its own node's store, where a peer scan shard
     never does. The peers are rotated by job, so the merges of every
     coordinator in a cluster do not land on the same pod. A level runs
     only while there is enough spilled to be
     worth a lease and the level before it halved the bytes
     (`Policy.merge_shrank?/2`); what is left merges with the inline
     partials in the final. When `burst.merge_partitions` is over 1 and
     the decomposition has group keys, a runner spills its partial split
     by `hash(keys) % partitions` (`Decomposer.partition_hash/1`), and the
     level is dealt by partition instead (`Policy.partition_groups/2`): a
     shard takes whole buckets across every runner's partial, every group
     it answers is complete, and that one level is the merge; the final
     reads the shrunk outputs. A bucket is a file per runner, so a shard
     is bound by `merge_max_files` as well as by bytes, in the packing and
     in a peer's share (T-702). After the final the job's spill prefix is
     listed and swept, off the merge's critical path; the keys the
     coordinator can name are the fallback when the store cannot list, since
     a runner that went silent after uploading some of its buckets left
     objects nothing else names. A merge shard is a `shard` span
     with `merge_level` and `inputs`, and the levels sit under one
     `tree_merge` span. A merge shard that fails, on a runner or on a
     peer, is retried once on a peer, another than the one it failed on
     when there is one, while the retry floor of the deadline remains
     (T-703): a peer merge shard spills through its own store, so a peer
     answers a merge as a runner would. A runner merge shard with a single
     peer is not retried, for the reason a runner scan shard is not
     (T-769), and leaves its inputs to the coordinator. A level waits for
     every shard's reply, so the coordinator kills no merge shard for
     another's error.
     A shard that failed twice leaves only its own inputs to the
     coordinator, and its spill key is deleted; the shards that answered
     are kept, since the final re-aggregates whatever it reads. So the
     final takes the shrunk outputs plus the failed shards' inputs and
     never a whole level's bucket files; a level that failed is the last,
     and the `tree_merge` outcome is `:partial`. A retry writes the same
     spill key as the attempt before it, whose worker may still be
     uploading after a transport error, so a late object can land after
     the sweep, for the store's lifecycle rule. A level whose own task
     crashes still falls back whole. A failure anywhere after a level has
     landed sweeps the job's whole spill prefix.

  ## PoC limits

  Consistency holds — the sealed list is pinned to the plan's snapshot and
  the hot list is the plan's own. Sealed files the planner pruned by their
  catalog bounds (`Plan.sealed_skipped`, T-705) are not dealt; files only
  DuckLake would prune, on a string or decimal bound, still are, and the
  shard's engine prunes their row groups itself. Shards balance by file
  count, not bytes. Partials travel as whole parquet binaries over gen_rpc,
  off the distribution channel (T-364). Remote workers must reach the same
  sealed store, which in practice means S3 or a shared disk.

  Cleanup is layered: the `after` here removes the partials directory on
  every path it can see, and `Runner`'s settle removes it again — a
  cancelled or timed-out job brutal-kills this task, which skips `after`
  blocks. An in-flight worker, local or remote, bounds itself with the
  deadline the request carries.
  """

  require Logger

  alias Smolquery.Backoff
  alias Smolquery.Burst.Policy
  alias Smolquery.Catalog
  alias Smolquery.Cluster
  alias Smolquery.Cluster.PgGroup
  alias Smolquery.Engine.Connection
  alias Smolquery.Identifier
  alias Smolquery.QueryService.Decomposer
  alias Smolquery.QueryService.FileCache
  alias Smolquery.QueryService.PartialWorker
  alias Smolquery.QueryService.Plan
  alias Smolquery.QueryService.Runtime
  alias Smolquery.QueryService.Statistics
  alias Smolquery.QueryService.Trace
  alias Smolquery.QueryService.VariantResults
  alias Smolquery.QueryService.Views
  alias Smolquery.QueryService.WorkerTransport
  alias Smolquery.Segments.Store
  alias Smolquery.Telemetry

  @default_spill_root ".tmp"
  @slot_wait_base_ms 100
  @slot_wait_max_ms 1_000

  @typedoc """
  Where one shard runs: a peer node of this query service, or a runner
  leased from `Smolquery.Burst`'s pool when the shard is dispatched. The
  index is the shard's identity, so two runners from one pool never collapse
  onto one key the way nodes would.
  """
  @type target ::
          %{
            required(:index) => non_neg_integer(),
            required(:kind) => :peer,
            required(:node) => node(),
            optional(:merge) => merge(),
            optional(:retry) => true
          }
          | %{
              required(:index) => non_neg_integer(),
              required(:kind) => :runner,
              required(:pool) => atom(),
              optional(:merge) => merge()
            }

  @type merge :: %{
          required(:level) => pos_integer(),
          required(:locations) => [String.t()],
          optional(:partitions) => pos_integer()
        }

  @typedoc """
  How a scattered job was answered: its shard count and merged partial
  bytes, how many shards ran on peers and how many on runners, the longest
  wait a runner shard spent outside its worker, why burst was refused when
  the job asked for it, what the shards did with the file cache, and what
  the scan shards read of their files by the plan and fetched over HTTP
  (T-706).
  """
  @type answer :: %{
          scan_bytes: non_neg_integer(),
          read_bytes: non_neg_integer() | nil,
          shards: pos_integer(),
          partial_bytes: non_neg_integer(),
          peers: non_neg_integer(),
          burst: non_neg_integer(),
          burst_wait_ms: non_neg_integer(),
          burst_refused: Policy.refusal() | :runners_unreachable | :too_few_files | nil,
          backend: String.t() | nil,
          file_cache: FileCache.decision()
        }

  @doc """
  Where job `job_id`'s partial files land.

  `Runner` adds this to the engine's `allowed_directories` before lockdown,
  so the merge can read what the workers returned.
  """
  @spec dir(String.t()) :: String.t()
  def dir(job_id) do
    Path.join(
      Application.get_env(:smolquery, :spill_dir, @default_spill_root),
      "partials-" <> job_id
    )
  end

  @doc """
  Executes `plan` scattered across workers, or `:fallback`.

  `:fallback` is not an error: the flag is off, the query does not
  decompose, the scan is too small, or something along the distributed
  path failed and was logged. The caller runs the normal path. A
  distributed answer carries its shard count, merged partial bytes, and
  what its shards did with the file cache, so the job can say how it was
  served.
  """
  @spec execute(
          Runtime.t(),
          GenServer.server(),
          Plan.t(),
          String.t(),
          timeout(),
          [VariantResults.column()] | nil
        ) :: {:ok, Explorer.DataFrame.t(), answer()} | :fallback
  def execute(runtime, connection, plan, job_id, timeout_ms, outputs \\ nil)

  def execute(
        %Runtime{distributed: %{enabled: false}},
        _connection,
        _plan,
        _job_id,
        _timeout_ms,
        _outputs
      ),
      do: :fallback

  def execute(%Runtime{} = runtime, connection, plan, job_id, timeout_ms, outputs) do
    attempt(runtime, connection, plan, job_id, timeout_ms, outputs)
  catch
    kind, reason ->
      Logger.warning("distributed query fell back: #{inspect({kind, reason})}")

      :fallback
  end

  defp attempt(runtime, connection, plan, job_id, timeout_ms, outputs) do
    with :ok <- second_machine(runtime, plan),
         {:ok, ref} <- single_table(plan),
         {:ok, schema} <- planned_schema(plan, ref),
         {:ok, outputs} <- describe(connection, plan, outputs),
         {:ok, decomposition} <- decompose(connection, plan, outputs, schema),
         :ok <- value_lists(runtime, plan, decomposition),
         {:ok, units} <- units(runtime, plan, ref),
         {:ok, dealt} <- shards(runtime, units) do
      run(runtime, connection, decomposition, ref, schema, dealt, job_id, timeout_ms)
    else
      {:refused, reason} ->
        Logger.debug(fn -> "distributed query refused: #{inspect(reason)}" end)

        :fallback

      {:error, reason} ->
        Logger.warning("distributed query fell back: #{inspect(reason)}")

        :fallback
    end
  end

  defp planned_schema(%Plan{schemas: schemas}, ref) do
    case Map.fetch(schemas, ref) do
      {:ok, schema} -> {:ok, schema}
      :error -> {:refused, {:no_planned_schema, ref}}
    end
  end

  defp describe(_connection, _plan, outputs) when is_list(outputs), do: {:ok, outputs}

  defp describe(connection, %Plan{} = plan, nil),
    do: Connection.describe(connection, plan.canonical_sql, plan.params, :infinity)

  defp second_machine(%Runtime{burst: burst} = runtime, plan) do
    cond do
      several_workers?(runtime) ->
        :ok

      leases_machines?(burst) ->
        runners_in_reach(burst, plan)

      true ->
        count_burst_refused(one_machine_refusal(burst))
        {:refused, :one_node}
    end
  end

  defp runners_in_reach(%{request: request}, _plan) when request in [false, 0],
    do: {:refused, :one_node}

  defp runners_in_reach(burst, %Plan{statistics: %Statistics{sealed: %{file_bytes: bytes}}}) do
    case Policy.runners(burst.request, bytes, burst) do
      {:ok, _runners} -> :ok
      {:none, _under_threshold} -> {:refused, :one_node}
    end
  end

  defp runners_in_reach(_burst, _unsized_plan), do: :ok

  defp one_machine_refusal(%{enabled: enabled, request: request})
       when is_integer(request) and request > 0,
       do: if(enabled, do: :same_machine, else: :no_pool)

  defp one_machine_refusal(_burst), do: nil

  defp leases_machines?(%{enabled: true, backend: backend}), do: backend != "local"
  defp leases_machines?(_burst), do: false

  defp several_workers?(runtime), do: match?([_first, _second | _rest], workers(runtime))

  defp count_burst_refused(nil), do: :ok

  defp count_burst_refused(refusal) do
    :telemetry.execute([:smolquery, :query, :burst_refused], %{count: 1}, %{
      reason: Policy.reason(refusal)
    })
  end

  defp single_table(%Plan{federated: true}), do: {:refused, :federated}
  defp single_table(%Plan{tables: [ref]}), do: {:ok, ref}
  defp single_table(%Plan{tables: refs}), do: {:refused, {:table_count, length(refs)}}

  defp decompose(connection, plan, outputs, schema) do
    columns = Enum.map(schema.fields, & &1.name)

    case Decomposer.decompose(connection, plan.canonical_sql, outputs, columns, plan.params) do
      {:ok, decomposition} -> {:ok, decomposition}
      {:error, reason} -> {:refused, reason}
    end
  end

  defp value_lists(runtime, _plan, %Decomposer{rows: %{limit: limit}}) do
    if limit <= runtime.distributed.row_partial_max_rows,
      do: :ok,
      else: {:refused, {:row_partial_over, limit}}
  end

  defp value_lists(_runtime, _plan, %Decomposer{value_lists: false}), do: :ok

  defp value_lists(runtime, %Plan{statistics: %Statistics{} = statistics}, _decomposition) do
    rows = Statistics.rows_scanned(statistics)

    if rows <= runtime.distributed.value_list_max_rows,
      do: :ok,
      else: {:refused, {:value_lists_over, rows}}
  end

  defp value_lists(_runtime, _unsized_plan, _decomposition), do: {:refused, :value_lists_unsized}

  defp units(runtime, plan, ref) do
    with {:ok, sealed} <- Catalog.segment_files(runtime.catalog, ref, plan.snapshot) do
      hot =
        plan.hot
        |> Map.get(ref, [])
        |> Enum.map(&(&1 |> Map.take(["url", "field_ids"]) |> Map.put("hot", true)))

      skipped = Map.get(plan.sealed_skipped, ref, MapSet.new())
      scan_bytes = Map.get(plan.sealed_scan_bytes, ref, %{files: %{}, default: :file})

      units =
        for file <- sealed, not MapSet.member?(skipped, file.path) do
          %{
            "url" => file.path,
            "snapshot" => file.snapshot,
            "bytes" => file.bytes,
            "scan_bytes" => Map.get(scan_bytes.files, file.path, default_scan(scan_bytes, file))
          }
        end ++ hot

      if length(units) >= runtime.distributed.min_files do
        {:ok, units}
      else
        too_few_units(runtime, units)
      end
    end
  end

  defp too_few_units(%Runtime{burst: burst}, units) do
    if match?({:ok, _runners}, Policy.runners(burst.request, sealed_bytes(units), burst)),
      do: count_burst_refused(:too_few_files)

    {:refused, {:too_few_files, length(units)}}
  end

  defp sealed_bytes(units),
    do: units |> Enum.reject(&hot?/1) |> Enum.sum_by(&Map.get(&1, "bytes", 0))

  defp default_scan(%{default: :file}, %{bytes: bytes}), do: bytes
  defp default_scan(%{default: none}, _file), do: none

  defp shards(runtime, units) do
    {runners, refused} =
      case Policy.runners(runtime.burst.request, sealed_bytes(units), runtime.burst) do
        {:ok, runners} -> {runners, nil}
        {:none, :off} -> {0, nil}
        {:none, reason} -> {0, reason}
      end

    case targets(runtime, runners) do
      [] -> {:refused, :no_workers}
      targets -> dealt(deal(targets, units), runners, refused)
    end
  end

  defp dealt([_one_shard], runners, refused) do
    count_burst_refused(refused || too_few_files(runners, 0))

    {:refused, :one_shard}
  end

  defp dealt(shards, runners, refused) do
    runner_shards = Enum.count(shards, &(elem(&1, 0).kind == :runner))

    {:ok,
     %{
       shards: shards,
       runner_shards: runner_shards,
       refused: refused || too_few_files(runners, runner_shards)
     }}
  end

  defp too_few_files(runners, 0) when runners > 0, do: :too_few_files
  defp too_few_files(_runners, _runner_shards), do: nil

  @doc """
  Whether a job on `runtime` can scatter at all: there are several workers,
  or the node leases runners from a backend that is not this machine
  (T-769). One query node with neither answers every job on one engine, so
  a UI has nothing to offer it.
  """
  @spec second_machine?(Runtime.t()) :: boolean()
  def second_machine?(%Runtime{} = runtime),
    do: leases_machines?(runtime.burst) or several_workers?(runtime)

  @doc """
  The targets a job on `runtime` scatters over: every peer, then `runners`
  runners from the node's pool, as `Smolquery.Burst.Policy` sized them.
  Empty when there is no peer: a runner only ever works beside the peers,
  which is where the hot units go.
  """
  @spec targets(Runtime.t(), non_neg_integer()) :: [target()]
  def targets(%Runtime{} = runtime, runners) do
    case workers(runtime) do
      [] ->
        []

      peers ->
        runners = List.duplicate(%{kind: :runner, pool: runtime.burst.pool}, runners)

        Enum.map(peers, &%{kind: :peer, node: &1})
        |> Enum.concat(runners)
        |> Enum.with_index(&Map.put(&1, :index, &2))
    end
  end

  defp workers(%Runtime{} = runtime) do
    if Cluster.enabled?() do
      PgGroup.nodes(Smolquery.QueryService, runtime.name, [node()])
    else
      List.duplicate(node(), runtime.distributed.local_workers)
    end
  end

  @doc """
  Deals `units` over `targets`: hot units (tagged `"hot"` by `units/3`)
  round-robin over the peers alone, sealed files round-robin over every
  target, so a runner never holds a unit it cannot read (PL-77 D4). A
  target dealt nothing is dropped. Hot units with no peer to take them are
  an `ArgumentError`: `targets/1` never produces that list, and dropping a
  hot unit would answer short.
  """
  @spec deal([target()], [map()]) :: [{target(), [map()]}]
  def deal(targets, units) do
    {hot, sealed} = Enum.split_with(units, &hot?/1)
    peers = Enum.filter(targets, &(&1.kind == :peer))

    dealt =
      Map.merge(round_robin(hot, peers), round_robin(sealed, targets), fn _index, hot, sealed ->
        hot ++ sealed
      end)

    targets
    |> Enum.map(&{&1, Map.get(dealt, &1.index, [])})
    |> Enum.reject(fn {_target, files} -> files == [] end)
  end

  defp round_robin([], _targets), do: %{}

  defp round_robin(_units, []),
    do: raise(ArgumentError, "hot units need a peer target; runners cannot read the hot tier")

  defp round_robin(units, targets) do
    slots = List.to_tuple(targets)
    count = tuple_size(slots)

    units
    |> Enum.with_index()
    |> Enum.group_by(fn {_unit, index} -> elem(slots, rem(index, count)).index end, &elem(&1, 0))
  end

  defp hot?(unit), do: Map.get(unit, "hot", false)

  defp run(runtime, connection, decomposition, ref, schema, dealt, job_id, timeout_ms) do
    %{shards: shards} = dealt
    partials_dir = dir(job_id)
    File.mkdir_p!(partials_dir)
    context = context(runtime, decomposition, ref, schema, dealt, job_id, timeout_ms)

    try do
      gathered =
        Trace.span(:gather, &phase_meta(%{shards: length(shards)}, &1), fn ->
          gather(context, partials_dir)
        end)

      case gathered do
        {:ok, partials} ->
          {inputs, consumed} = fan_in(context, partials_dir, partials)
          answer(runtime, connection, decomposition, dealt, partials, {inputs, consumed}, job_id)

        {:error, reason} ->
          sweep_spills(runtime, job_id, spill_keys(runtime, dealt, job_id))
          count_runner_outage(context, reason)
          Logger.warning("distributed query fell back: #{inspect(reason)}")

          :fallback
      end
    catch
      kind, reason ->
        sweep_spills(runtime, job_id, spill_keys(runtime, dealt, job_id))
        :erlang.raise(kind, reason, __STACKTRACE__)
    after
      File.rm_rf(partials_dir)
    end
  end

  defp count_runner_outage(%{peers: [_only_peer]}, {:worker_unreachable, {:runner, _pool}, _why}),
    do: count_burst_refused(:runners_unreachable)

  defp count_runner_outage(_context, _reason), do: :ok

  defp answer(runtime, connection, decomposition, dealt, partials, {inputs, consumed}, job_id) do
    merged =
      Trace.span(:merge, &phase_meta(%{}, &1), fn ->
        merge(runtime, connection, decomposition, inputs)
      end)

    sweep_spills(
      runtime,
      job_id,
      consumed ++ cleanup_keys(runtime, dealt, partials, inputs, job_id)
    )

    case merged do
      {:ok, frame} ->
        %{shards: shards} = dealt

        measurements = %{
          shards: length(shards),
          partial_bytes: Enum.sum_by(partials, & &1.bytes),
          peers: Enum.count(partials, &(&1.kind == :peer)),
          burst: Enum.count(partials, &(&1.kind == :runner))
        }

        burst = %{
          burst_wait_ms: burst_wait_ms(partials),
          burst_refused: refused(dealt, measurements.burst),
          backend: backend(runtime)
        }

        :telemetry.execute(
          [:smolquery, :query, :scatter],
          Map.put(measurements, :burst_wait_ms, burst.burst_wait_ms),
          %{
            workers: shards |> peer_shards() |> Enum.map(&elem(&1, 0).node) |> Enum.uniq(),
            burst_refused: Policy.reason(burst.burst_refused),
            backend: burst.backend
          }
        )

        {:ok, frame,
         measurements
         |> Map.merge(burst)
         |> Map.merge(%{scan_bytes: scan_bytes(shards), read_bytes: read_bytes(partials)})
         |> Map.put(:file_cache, partials |> Enum.map(& &1.decision) |> FileCache.combined())}

      :fallback ->
        :fallback
    end
  end

  defp scan_bytes(shards),
    do: Enum.sum_by(shards, fn {_target, files} -> scan_bytes_of(files) end)

  defp scan_bytes_of(files), do: Enum.sum_by(files, &Map.get(&1, "scan_bytes", 0))

  defp read_bytes(partials) do
    if Enum.all?(partials, &match?(%{read: %{bytes: _bytes}}, &1)),
      do: Enum.sum_by(partials, & &1.read.bytes),
      else: nil
  end

  defp spill_key(%Runtime{burst: %{spill_prefix: prefix}}, job_id, index),
    do: "#{prefix}/#{job_id}/#{index}.parquet"

  defp sweep_spills(%Runtime{store: nil}, _job_id, _fallback_keys), do: :ok

  defp sweep_spills(
         %Runtime{store: store, burst: %{spill_prefix: prefix}} = runtime,
         job_id,
         keys
       ) do
    case Store.list(store, "#{prefix}/#{job_id}") do
      {:ok, listed} -> delete_spilled(runtime, listed)
      {:error, _unlisted} -> delete_spilled(runtime, keys)
    end
  end

  defp spill_keys(runtime, %{shards: shards}, job_id),
    do:
      for(
        {%{kind: :runner, index: index}, _files} <- shards,
        do: spill_key(runtime, job_id, index)
      )

  defp cleanup_keys(%Runtime{store: nil}, _dealt, _partials, _inputs, _job_id), do: []

  defp cleanup_keys(runtime, %{shards: shards}, partials, inputs, job_id) do
    reported = Enum.flat_map(inputs, &keys/1)
    answered = for %{kind: :runner, index: index} <- partials, do: index

    silent =
      for {%{kind: :runner, index: index}, _files} <- shards,
          index not in answered,
          do: spill_key(runtime, job_id, index)

    reported ++ silent
  end

  defp delete_spilled(_runtime, []), do: :ok

  defp delete_spilled(%Runtime{store: store}, keys) do
    keys
    |> Task.async_stream(&{&1, Store.delete(store, &1)},
      max_concurrency: 16,
      ordered: false,
      timeout: 30_000,
      on_timeout: :kill_task
    )
    |> Enum.each(fn
      {:ok, {_key, :ok}} ->
        :ok

      {:ok, {key, {:error, reason}}} ->
        Logger.warning("spill #{key} not deleted: #{inspect(reason)}")

      {:exit, reason} ->
        Logger.warning("spill delete exited: #{inspect(reason)}")
    end)
  end

  defp context(runtime, decomposition, ref, schema, dealt, job_id, timeout_ms) do
    %{shards: shards, runner_shards: runner_shards} = dealt

    base = %{
      table_ref: ref,
      schema: schema,
      partial_sql: decomposition.partial_sql,
      params: decomposition.params,
      read_bytes: runtime.accounting.measure
    }

    %{
      runtime: runtime,
      decomposition: decomposition,
      job_id: job_id,
      deadline_ms: deadline_ms(timeout_ms),
      base: base,
      runner_base: runner_base(runner_shards, base, runtime),
      node_files: node_files(shards),
      peers: shards |> peer_shards() |> Enum.map(&elem(&1, 0)),
      shards: shards,
      runner_shards: runner_shards
    }
  end

  defp gather(%{shards: shards, runner_shards: runner_shards, runtime: runtime} = context, dir) do
    shards
    |> Task.async_stream(fn {target, files} -> shard(target, files, context) end,
      max_concurrency: concurrency(shards, runner_shards, runtime),
      ordered: false,
      timeout: :infinity
    )
    |> collect(context, dir, :halt)
    |> case do
      {:ok, partials, []} -> {:ok, partials}
      {:ok, _partials, [{_target, reason} | _more]} -> {:error, reason}
      {:error, reason} -> {:error, reason}
    end
  end

  defp fan_in(%{runner_base: nil}, _dir, partials), do: {partials, []}

  defp fan_in(context, dir, partials) do
    case merge_deal(partials, context) do
      {[], _kept} ->
        {partials, []}

      {shards, kept} ->
        {inputs, stats} =
          Trace.span(:tree_merge, &tree_meta/1, fn ->
            levels(context, dir, {shards, kept}, %{
              level: 1,
              shards: 0,
              peer_shards: 0,
              failed: 0,
              partitioned: false,
              consumed: [],
              spilled_bytes: spilled_bytes(partials),
              next_index: 1 + Enum.max(for {%{index: index}, _files} <- context.shards, do: index)
            })
          end)

        {inputs, stats.consumed}
    end
  end

  defp merge_deal(partials, %{runtime: %Runtime{burst: burst}} = context) do
    {spilled, inline} = Enum.split_with(partials, &spilled?/1)
    {groups, left} = merge_groups(spilled, burst)

    case Policy.merge_shards(groups, rotated_peers(context), burst) do
      [] -> {[], partials}
      shards -> {shards, inline ++ left}
    end
  end

  defp rotated_peers(%{peers: []}), do: []

  defp rotated_peers(%{peers: peers, job_id: job_id}) do
    {head, tail} = Enum.split(peers, :erlang.phash2(job_id, length(peers)))
    tail ++ head
  end

  defp merge_groups(spilled, burst) do
    case Enum.split_with(spilled, &partitioned?/1) do
      {[], whole} -> Policy.merge_groups(whole, burst)
      {split, whole} -> {Policy.partition_groups(partitions(split), burst), whole}
    end
  end

  defp partitions(split) do
    split
    |> Enum.flat_map(& &1.parts)
    |> Enum.group_by(& &1.partition)
    |> Enum.sort()
    |> Enum.map(fn {partition, parts} ->
      %{
        partition: partition,
        parts: parts,
        bytes: Enum.sum_by(parts, & &1.bytes),
        files: length(parts)
      }
    end)
  end

  defp spilled?(%{spilled: key}), do: is_binary(key)

  defp partitioned?(partial), do: match?(%{parts: [_ | _]}, partial)

  defp spilled_bytes(partials),
    do: partials |> Enum.filter(&spilled?/1) |> Enum.sum_by(& &1.bytes)

  defp paths(%{parts: [_ | _] = parts}), do: Enum.map(parts, & &1.location)
  defp paths(%{path: path}), do: [path]

  defp keys(%{parts: [_ | _] = parts}), do: Enum.map(parts, & &1.key)
  defp keys(%{spilled: key}) when is_binary(key), do: [key]
  defp keys(_inline), do: []

  defp levels(context, dir, {shards, kept}, stats) do
    grouped = Enum.flat_map(shards, &elem(&1, 1))
    stats = %{stats | partitioned: Enum.any?(grouped, &Map.has_key?(&1, :partition))}
    descend(context, dir, {merge_targets(shards, context, stats), kept}, stats)
  end

  defp merge_targets(shards, %{runtime: %Runtime{burst: %{pool: pool}}}, stats) do
    Enum.with_index(shards, fn {host, group}, offset ->
      merge = %{level: stats.level, locations: Enum.flat_map(group, &paths/1)}
      merge = if stats.partitioned, do: Map.put(merge, :partitions, length(group)), else: merge
      {merge_target(host, pool, stats.next_index + offset, merge), group}
    end)
  end

  defp merge_target(:runner, pool, index, merge),
    do: %{kind: :runner, pool: pool, index: index, merge: merge}

  defp merge_target({:peer, peer}, _pool, index, merge),
    do: Map.merge(peer, %{index: index, merge: merge})

  defp descend(%{runtime: runtime} = context, dir, {targets, kept}, stats) do
    grouped = groups(targets)

    case level(context, dir, targets) do
      {:ok, merged, []} ->
        consumed = Enum.flat_map(grouped, &keys/1)
        stats = advanced(stats, targets, consumed, {on_peers(merged, []), 0})
        bytes = {Enum.sum_by(grouped, & &1.bytes), Enum.sum_by(merged, & &1.bytes)}
        next_level(context, dir, kept ++ merged, bytes, stats)

      {:ok, merged, [{_target, reason} | _more] = failed} ->
        Logger.warning(
          "tree merge level #{stats.level}: #{length(failed)} of #{length(targets)} shards " <>
            "left their inputs to the coordinator: #{inspect(reason)}"
        )

        failed_indexes = MapSet.new(failed, fn {target, _reason} -> target.index end)

        {lost, done} =
          Enum.split_with(targets, fn {target, _group} ->
            MapSet.member?(failed_indexes, target.index)
          end)

        delete_spilled(runtime, level_keys(runtime, context.job_id, lost))
        consumed = Enum.flat_map(groups(done), &keys/1)
        stats = advanced(stats, targets, consumed, {on_peers(merged, failed), length(failed)})
        inputs = kept ++ merged ++ Enum.map(groups(lost), &as_partial/1)
        {inputs, settled(stats, :partial, inputs)}

      {:error, reason} ->
        Logger.warning(
          "tree merge level #{stats.level} fell back to the coordinator: #{inspect(reason)}"
        )

        delete_spilled(runtime, level_keys(runtime, context.job_id, targets))
        {kept ++ grouped, settled(stats, :error, kept ++ grouped)}
    end
  end

  defp groups(targets), do: Enum.flat_map(targets, &elem(&1, 1))

  defp level_keys(runtime, job_id, targets),
    do: for({target, _group} <- targets, do: spill_key(runtime, job_id, target.index))

  defp on_peers(merged, failed) do
    Enum.count(merged, &(&1.kind == :peer)) +
      Enum.count(failed, fn {target, _reason} -> target.kind == :peer end)
  end

  defp as_partial(%{parts: [first | _more] = parts, bytes: bytes} = bucket)
       when not is_map_key(bucket, :spilled),
       do: partial(nil, first.key, bytes, parts)

  defp as_partial(partial), do: partial

  defp next_level(context, dir, partials, {bytes_in, bytes_out}, stats) do
    with false <- stats.partitioned,
         true <- Policy.merge_shrank?(bytes_in, bytes_out),
         {[_ | _] = groups, kept} <- merge_deal(partials, context) do
      levels(context, dir, {groups, kept}, stats)
    else
      _no_level -> {partials, settled(stats, :ok, partials)}
    end
  end

  defp settled(stats, outcome, partials) do
    Map.merge(stats, %{
      outcome: outcome,
      levels: stats.level - 1,
      left_bytes: spilled_bytes(partials)
    })
  end

  defp advanced(stats, targets, consumed, {peers, failed}) do
    shards = length(targets)

    %{
      stats
      | level: stats.level + 1,
        shards: stats.shards + shards,
        peer_shards: stats.peer_shards + peers,
        failed: stats.failed + failed,
        consumed: stats.consumed ++ consumed,
        next_index: stats.next_index + shards
    }
  end

  defp level(%{runtime: runtime} = context, dir, targets) do
    targets
    |> Task.async_stream(fn {target, _group} -> shard(target, [], context) end,
      max_concurrency: min(length(targets), runtime.burst.max_inflight),
      ordered: false,
      timeout: :infinity
    )
    |> collect(context, dir, :cont)
  end

  defp tree_meta({_inputs, %{outcome: outcome, levels: levels, shards: shards} = stats}) do
    %{
      outcome: outcome,
      levels: levels,
      shards: shards,
      peer_shards: stats.peer_shards,
      failed_shards: stats.failed,
      partitioned: stats.partitioned,
      consumed: length(stats.consumed),
      spilled_bytes: stats.spilled_bytes,
      left_bytes: stats.left_bytes
    }
  end

  defp tree_meta(raised), do: %{outcome: :error, error: error_text(raised)}

  defp collect(results, %{runtime: runtime}, partials_dir, on_failure) do
    results
    |> Enum.reduce_while({[], []}, fn
      {:ok, {target, wait_us, {:ok, reply}}}, {partials, failed} ->
        partial =
          reply
          |> landed(partials_dir, target.index)
          |> Map.merge(%{
            decision: Map.get(reply, :file_cache, runtime.file_cache.decision),
            read: Map.get(reply, :read),
            kind: target.kind,
            index: target.index,
            wait_us: wait_us
          })

        {:cont, {[partial | partials], failed}}

      {:ok, {target, _wait_us, {:error, reason}}}, {partials, failed} ->
        {on_failure, {partials, [{target, reason} | failed]}}

      {:exit, reason}, _acc ->
        {:halt, {:error, reason}}
    end)
    |> case do
      {:error, reason} -> {:error, reason}
      {partials, failed} -> {:ok, Enum.reverse(partials), Enum.reverse(failed)}
    end
  end

  defp landed(%{spilled: %{key: key, bytes: bytes, parts: [_ | _] = parts}}, _dir, _index),
    do: partial(nil, key, bytes, parts)

  defp landed(%{spilled: %{location: location, key: key, bytes: bytes}}, _dir, _index),
    do: partial(location, key, bytes, nil)

  defp landed(%{parquet: parquet}, partials_dir, index) do
    path = Path.join(partials_dir, "partial-#{index}.parquet")
    File.write!(path, parquet)

    partial(path, nil, byte_size(parquet), nil)
  end

  defp partial(path, key, bytes, parts),
    do: %{path: path, spilled: key, bytes: bytes, parts: parts}

  defp concurrency(shards, runner_shards, %Runtime{burst: %{max_inflight: max_inflight}}),
    do: max(length(shards) - runner_shards + min(runner_shards, max_inflight), 1)

  defp deadline_ms(:infinity), do: :infinity
  defp deadline_ms(timeout_ms), do: System.monotonic_time(:millisecond) + timeout_ms

  defp shard(target, files, context) do
    {elapsed_us, result} = dispatch(target, files, context)

    case result do
      {:error, _reason} -> retry_on_peer(target, files, context, {elapsed_us, result})
      _answered -> {target, wait_us(elapsed_us, result), result}
    end
  end

  defp retry_on_peer(target, files, context, {elapsed_us, result}) do
    case retry_target(target, context) do
      nil ->
        {target, wait_us(elapsed_us, result), result}

      peer ->
        {retry_us, retried} = dispatch(peer, files, context)
        {peer, wait_us(retry_us, retried), retried}
    end
  end

  defp retry_target(%{kind: :runner}, %{peers: [_only_peer]}), do: nil
  defp retry_target(%{merge: _level} = target, context), do: other_peer(target, context)
  defp retry_target(%{kind: :runner} = target, context), do: other_peer(target, context)
  defp retry_target(_scan_on_a_peer, _context), do: nil

  defp other_peer(target, %{peers: peers} = context) do
    case Enum.reject(peers, &(&1.node == Map.get(target, :node))) do
      [] -> retry_host(target, peers, context)
      others -> retry_host(target, others, context)
    end
  end

  defp retry_host(_target, [], _context), do: nil

  defp retry_host(%{index: index} = target, peers, context) do
    if time_to_retry?(context) do
      peers
      |> Enum.at(rem(index, length(peers)))
      |> Map.merge(%{index: index, retry: true})
      |> Map.merge(Map.take(target, [:merge]))
    end
  end

  @spec time_to_retry?(map()) :: boolean()
  defp time_to_retry?(%{deadline_ms: deadline_ms, runtime: runtime}),
    do: remaining_ms(deadline_ms) > runtime.burst.retry_floor_ms

  defp remaining_ms(:infinity), do: :infinity
  defp remaining_ms(deadline_ms), do: deadline_ms - System.monotonic_time(:millisecond)

  defp dispatch(target, files, context) do
    request = target |> request(files, context) |> merge_sql(target, context)

    Trace.span(:shard, &shard_meta(target, files, &1), fn ->
      Telemetry.timed(fn -> ask(target, request, context, 1) end)
    end)
  end

  @spec ask(target(), map(), map(), pos_integer()) ::
          {:ok, PartialWorker.reply()} | {:error, term()}
  defp ask(target, request, context, asked) do
    %{runtime: runtime, job_id: job_id, deadline_ms: deadline_ms} = context
    remaining_ms = remaining_ms(deadline_ms)
    request = Map.put(request, :timeout_ms, remaining_ms)

    answer =
      WorkerTransport.call(
        transport(target, runtime),
        runtime.name,
        request,
        job_id,
        remaining_ms
      )

    case {answer, target} do
      {{:error, :too_many_shards}, %{retry: true}} ->
        wait_for_slot(target, request, context, asked)

      _answered_or_first_dispatch ->
        answer
    end
  end

  @spec wait_for_slot(target(), map(), map(), pos_integer()) ::
          {:ok, PartialWorker.reply()} | {:error, term()}
  defp wait_for_slot(target, request, context, asked) do
    asked
    |> Backoff.exponential(@slot_wait_base_ms, @slot_wait_max_ms)
    |> :rand.uniform()
    |> Process.sleep()

    if time_to_retry?(context),
      do: ask(target, request, context, asked + 1),
      else: {:error, :too_many_shards}
  end

  defp runner_base(0, _base, _runtime), do: nil

  defp runner_base(_runner_shards, base, runtime),
    do: Map.put(base, :engine, PartialWorker.engine_spec(runtime))

  defp request(%{kind: :peer, node: node} = target, files, context) do
    %{runtime: runtime, base: base, node_files: node_files} = context

    base
    |> Map.merge(%{
      files: files,
      file_cache: runtime.file_cache.decision,
      file_cache_mode: runtime.file_cache.mode,
      node_files: Map.fetch!(node_files, node) ++ retried_sealed(target, files),
      allowed_paths: files |> Enum.filter(&hot?/1) |> Enum.map(& &1["url"])
    })
    |> peer_spill(target, context)
  end

  defp request(%{kind: :runner} = target, files, %{runner_base: runner_base} = context) do
    runner_base
    |> Map.merge(%{files: files, allowed_paths: []})
    |> with_spill(context, target)
  end

  defp peer_spill(request, %{merge: _level} = target, context),
    do: with_spill(request, context, target)

  defp peer_spill(request, _scan_target, _context), do: request

  defp merge_sql(request, %{merge: %{locations: locations}}, %{decomposition: decomposition}) do
    Map.merge(request, %{
      partial_sql: Decomposer.repartial_sql(decomposition, Views.read_parquet(locations)),
      params: []
    })
  end

  defp merge_sql(request, _scan_target, _context), do: request

  defp with_spill(request, %{runtime: %Runtime{store: nil}}, _target), do: request

  defp with_spill(request, %{runtime: runtime, job_id: job_id} = context, target) do
    spill = %{
      key: spill_key(runtime, job_id, target.index),
      inline_max_bytes: runtime.burst.spill_inline_max_bytes
    }

    Map.put(request, :spill, with_partitions(spill, target, context))
  end

  defp with_partitions(spill, %{merge: _level}, _context), do: spill

  defp with_partitions(spill, _scan_target, %{runtime: runtime, decomposition: decomposition}) do
    count = runtime.burst.merge_partitions

    case count > 1 && Decomposer.partition_hash(decomposition) do
      by when is_binary(by) -> Map.put(spill, :partitions, %{count: count, by: by})
      _none -> spill
    end
  end

  defp retried_sealed(%{retry: true}, files),
    do: for(%{"bytes" => bytes, "url" => url} <- files, do: %{"url" => url, "bytes" => bytes})

  defp retried_sealed(_first_dispatch, _files), do: []

  defp transport(%{kind: :peer, node: node}, _runtime), do: node

  defp transport(%{kind: :runner, pool: pool}, %Runtime{burst: %{wait_ms: wait_ms}}),
    do: %{kind: :runner, pool: pool, wait_ms: wait_ms}

  defp wait_us(elapsed_us, {:ok, %{timings: %{worker_us: worker_us}}}),
    do: max(elapsed_us - worker_us, 0)

  defp wait_us(_elapsed_us, _failed_or_older_worker), do: 0

  defp burst_wait_ms(partials) do
    partials
    |> Enum.filter(&(&1.kind == :runner))
    |> Enum.map(& &1.wait_us)
    |> Enum.max(fn -> 0 end)
    |> div(1000)
  end

  defp refused(%{refused: nil, runner_shards: runner_shards}, 0) when runner_shards > 0,
    do: :runners_unreachable

  defp refused(%{refused: refused}, _burst), do: refused

  defp backend(%Runtime{burst: %{enabled: true, backend: backend}}), do: backend
  defp backend(%Runtime{}), do: nil

  defp shard_meta(target, files, outcome) do
    base = %{
      shard: target.index,
      target: target_name(target),
      kind: target.kind,
      files: length(files),
      hot_files: Enum.count(files, &hot?/1),
      sealed_bytes: Enum.sum_by(files, &Map.get(&1, "bytes", 0)),
      scan_bytes: scan_bytes_of(files)
    }

    base = if Map.get(target, :retry), do: Map.put(base, :retry, true), else: base

    base =
      case target do
        %{merge: %{level: level, locations: locations} = merge} ->
          base
          |> Map.merge(%{merge_level: level, inputs: length(locations)})
          |> Map.merge(Map.take(merge, [:partitions]))

        _scan_target ->
          base
      end

    case outcome do
      {elapsed_us, {:ok, %{rows: rows, timings: timings} = reply}} ->
        base
        |> Map.merge(timings)
        |> Map.merge(%{
          rows: rows,
          partial_bytes: partial_bytes(reply),
          spilled: match?(%{spilled: %{}}, reply),
          node: Map.get(reply, :node, target_name(target)),
          wait_us: wait_us(elapsed_us, {:ok, reply})
        })
        |> Map.merge(read_meta(reply))

      {_elapsed_us, {:ok, _older_worker}} ->
        base

      {_elapsed_us, failed} ->
        Map.put(base, :error, error_text(failed))

      raised ->
        Map.put(base, :error, error_text(raised))
    end
  end

  defp read_meta(%{read: %{bytes: bytes, requests: requests}}),
    do: %{read_bytes: bytes, requests: requests}

  defp read_meta(_unmeasured), do: %{}

  defp target_name(%{kind: :peer, node: node}), do: node
  defp target_name(%{kind: :runner, pool: pool}), do: inspect(pool)

  defp partial_bytes(%{spilled: %{bytes: bytes}}), do: bytes
  defp partial_bytes(%{parquet: parquet}) when is_binary(parquet), do: byte_size(parquet)
  defp partial_bytes(_older_worker), do: 0

  defp phase_meta(base, outcome) do
    case Telemetry.outcome(outcome) do
      :ok -> Map.put(base, :outcome, :ok)
      :error -> base |> Map.put(:outcome, :error) |> Map.put(:error, error_text(outcome))
    end
  end

  defp error_text({:error, reason}), do: inspect(reason, limit: 20, printable_limit: 200)

  defp error_text({:raised, kind, reason}),
    do: inspect({kind, reason}, limit: 20, printable_limit: 200)

  defp error_text(other), do: inspect(other, limit: 20, printable_limit: 200)

  defp node_files(shards) do
    shards
    |> peer_shards()
    |> Enum.group_by(&elem(&1, 0).node, fn {_target, files} ->
      for %{"bytes" => bytes, "url" => url} <- files, do: %{"url" => url, "bytes" => bytes}
    end)
    |> Map.new(fn {node, sealed} -> {node, Enum.concat(sealed)} end)
  end

  defp peer_shards(shards), do: Enum.filter(shards, &(elem(&1, 0).kind == :peer))

  defp bounded(final, :infinity), do: final
  defp bounded(final, max_rows), do: "SELECT * FROM (#{final}) LIMIT #{max_rows + 1}"

  defp merge(runtime, connection, decomposition, partials) do
    paths = Enum.flat_map(partials, &paths/1)
    final = Decomposer.final_sql(decomposition, Views.read_parquet(paths))

    with :ok <- uncached_spill(runtime, connection, partials),
         {:ok, frame} <-
           Connection.frame(connection, bounded(final, runtime.result_max_rows), [], :infinity) do
      {:ok, frame}
    else
      {:error, reason} ->
        Logger.warning("distributed merge fell back: #{inspect(reason)}")

        :fallback
    end
  end

  defp uncached_spill(%Runtime{file_cache: %{directory: nil}}, _connection, _partials), do: :ok

  defp uncached_spill(%Runtime{} = runtime, connection, partials) do
    if Enum.any?(partials, &is_binary(&1.spilled)) do
      prefix = Store.location(runtime.store, runtime.burst.spill_prefix)
      pattern = Identifier.sql_string("^" <> Regex.escape(prefix))

      case Connection.query(
             connection,
             "SELECT cache_httpfs_add_exclusion_regex(#{pattern})",
             [],
             :infinity
           ) do
        {:ok, _result} -> :ok
        {:error, reason} -> {:error, {:spill_cache_exclusion, reason}}
      end
    else
      :ok
    end
  end
end
