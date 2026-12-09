defmodule Smolquery.StorageService.Supervisor do
  @moduledoc """
  Top-level subtree for the `:storage` role.

  Started only on nodes whose roles include `:storage` (see `Smolquery.Roles`).
  Holds the sealed tier's workers: a catalog to commit through, an engine to merge
  through, a task supervisor the merges run under, the sealer that answers seal
  signals, the compactor that re-merges undersized sealed segments, the retention
  sweeper that drops segments past their table's TTL and expires old snapshots,
  and the GC that deletes uploads whose commit never followed.

  The catalog, the merge, and compaction run on separate engines deliberately.
  An `Adbc.Connection` serializes the queries it is given, so sharing one would
  put every catalog commit behind whatever multi-gigabyte `COPY` happened to be
  in flight — and a timed-out compaction merge, whose statement keeps running
  after the caller gave up, would starve every seal and sizing call behind it
  (T-259). On its own engine, the compactor can also recycle the connection
  after a timeout without aborting a healthy in-flight seal. All three engines
  need the sealed tier's `CREATE SECRET` when the store is S3: the merge and
  compaction engines write and re-read segments, and the catalog engine reads
  each just-uploaded segment back when a commit registers it (DuckLake's
  add-data-files collects the file's footer stats).

  The catalog engine carries two connections
  (`Smolquery.StorageService.Runtime.catalog_connections/0`, T-458): the
  first for seal commits and every other caller, the second for compaction
  alone. Separate engines kept a compaction `COPY` off the catalog, but the
  swap's own catalog transaction still held the one connection for as long
  as DuckLake took to read the merged file's footer, and on the sandbox
  `SELECT 1` waited 34.77 s behind a compacting node while every seal's
  catalog call timed out at 30 s. The compactor takes the second connection
  once, at start (`Smolquery.StorageService.Runtime.compaction_catalog/1`).

  The merge engine carries one connection per seal slot
  (`max_concurrent_seals`, T-299). An `Adbc.Connection` serializes its
  callers, so on a single connection two "concurrent" seals only
  interleaved — one table's slow or doomed merge was every other table's
  wait, and one stuck claim stalled sealing cluster-wide. Per-slot
  connections share the one DuckDB instance and its memory limit, so the
  concurrency is real without splitting the memory budget.
  `Smolquery.StorageService.Sealer` pins each attempt to a free slot.

  The merge engine is sized to the pod it runs in: its memory limit resolves
  per `Smolquery.StorageService.Runtime.engine_memory_limit/2` — an explicit
  knob, else half the cgroup memory limit, else `Smolquery.Engine`'s
  application config — and the resolved value is logged at boot, because it
  is exactly the number an operator cannot read off their own configuration
  (T-250). The compaction engine resolves the same way one rung down —
  explicit knob, else a quarter of the cgroup limit — per
  `Smolquery.StorageService.Runtime.compact_engine_memory_limit/2`, and takes
  one thread per `compact_engine_mib_per_thread` of that limit, so its sort
  spills rather than failing to pin a block
  (`Smolquery.StorageService.Runtime.compact_engine_threads/3`, T-591). Merge
  and compaction sessions also set `preserve_insertion_order = false`,
  DuckDB's named mitigation for out-of-memory `COPY`: rows nobody asked to
  order may come out reordered, which no reader of a segment depends on,
  while the clustering sort is an explicit `ORDER BY` the setting leaves
  alone.

  The strategy is `rest_for_one`, in that order, because the dependency runs one
  way. A seal attempt commits through the catalog and merges through the engine and
  runs as a task, so all three must be up before the sealer accepts a signal; the
  sealer crashing disturbs none of them. Losing the catalog restarts everything
  above it, which is what abandons in-flight attempts — safe, because a
  level-triggered re-signal brings every unsealed table back and a claim fixes the
  input set. The compaction engine sits after the sealer for the same one-way
  rule: only the compactor uses it, so its death — including a recycle storm
  exceeding its restart intensity — restarts the compactor and the sweepers,
  never the sealer or an in-flight seal (T-259).

  A deployment that commits through a catalog it manages elsewhere passes a
  `%Smolquery.Catalog{}` in configuration, and then this subtree starts none.

  Nothing here holds durable state. The catalog and the sealed store do, which is
  what makes a storage node disposable: it can die mid-seal and another node (or
  this one, restarted) reconciles from what the catalog says.

  Ring membership is the first child, a `Smolquery.Cluster.PgGroup.Member`
  (Milestone 8 L6, PL-11 D6) — a no-op when clustering is off, and otherwise
  what puts this node in the storage ring at all. Its pid dies with this
  subtree, so an ungraceful crash removes the node from the ring the same way
  it does for the buffer side — and it re-asserts membership after a `:pg`
  scope restart, which a one-shot join from `init/1` would silently lose.
  """

  use Supervisor

  require Logger

  alias Smolquery.Catalog.DuckLake
  alias Smolquery.Cluster.PgGroup
  alias Smolquery.Engine
  alias Smolquery.Engine.Log
  alias Smolquery.EngineSecrets
  alias Smolquery.StorageService.GC
  alias Smolquery.StorageService.Retention
  alias Smolquery.StorageService.Runtime
  alias Smolquery.StorageService.Scheduler
  alias Smolquery.StorageService.Sealer
  alias Smolquery.StorageService.Settle

  @doc """
  Starts the storage service.

  Takes any `Smolquery.StorageService.Runtime` option; application config supplies
  whatever is not passed.
  """
  @spec start_link(keyword()) :: Supervisor.on_start()
  def start_link(opts \\ []) do
    runtime = Runtime.new(opts)
    Smolquery.DeployedShape.announce(runtime)

    Supervisor.start_link(__MODULE__, runtime, name: Runtime.supervisor(runtime.name))
  end

  @impl Supervisor
  def init(%Runtime{} = runtime) do
    Runtime.put(runtime)
    :ok = Settle.new(runtime.name)

    children =
      [{PgGroup.Member, {Smolquery.StorageService, runtime.name}}] ++
        DuckLake.children(catalog_opts(runtime), Runtime.catalog_engine(runtime.name)) ++
        [
          {Engine, engine_opts(runtime)},
          {Task.Supervisor, name: Runtime.seals(runtime.name)},
          {Sealer, runtime},
          Supervisor.child_spec({Engine, compact_engine_opts(runtime)},
            id: Runtime.compact_engine(runtime.name)
          ),
          {Scheduler, runtime},
          {Retention, runtime},
          {GC, runtime}
        ] ++
        Log.boot_engines(%{
          catalog: Runtime.catalog_engine(runtime.name),
          merge: Runtime.engine(runtime.name),
          compact: Runtime.compact_engine(runtime.name)
        })

    Supervisor.init(children, strategy: :rest_for_one)
  end

  defp engine_opts(%Runtime{} = runtime) do
    merge_limit =
      memory_limit(
        "storage merge engine",
        Runtime.engine_memory_limit(runtime),
        runtime.engine_memory_limit,
        "half the cgroup memory limit",
        Runtime.engine_memory_limit(%{runtime | engine_memory_limit: nil})
      )

    [
      {:name, Runtime.engine(runtime.name)},
      {:connections, runtime.max_concurrent_seals} | shared_engine_opts(runtime)
    ] ++ merge_limit
  end

  defp compact_engine_opts(%Runtime{} = runtime) do
    compact_limit =
      memory_limit(
        "storage compaction engine",
        Runtime.compact_engine_memory_limit(runtime),
        runtime.compact_engine_memory_limit,
        "a quarter of the cgroup memory limit",
        Runtime.compact_engine_memory_limit(%{runtime | compact_engine_memory_limit: nil})
      )

    [{:name, Runtime.compact_engine(runtime.name)} | shared_engine_opts(runtime)] ++
      compact_limit ++
      compact_threads(runtime) ++
      [max_temp_directory_size: fn -> compact_spill_cap(runtime) end]
  end

  defp compact_spill_cap(%Runtime{} = runtime) do
    cap = Runtime.compact_spill_cap(runtime)

    Logger.info(
      "storage compaction engine max_temp_directory_size=#{inspect(cap)} " <>
        "(1/#{runtime.compact_spill_share} of the free space under #{Runtime.spill_root()}, " <>
        "at most the configured max_temp_directory_size)"
    )

    cap
  end

  defp compact_threads(%Runtime{} = runtime) do
    case Runtime.compact_engine_threads(runtime) do
      nil ->
        []

      threads ->
        Logger.info(
          "storage compaction engine threads=#{threads} " <>
            "(one per #{runtime.compact_engine_mib_per_thread} MiB of memory_limit, " <>
            "at most #{Smolquery.Engine.thread_count()})"
        )

        [threads: threads]
    end
  end

  defp shared_engine_opts(%Runtime{} = runtime) do
    [
      extensions: engine_extensions(runtime),
      statements: ["SET preserve_insertion_order = false" | engine_secrets(runtime)]
    ]
  end

  # A configured limit is logged beside what the derivation would have
  # given, because the two drift apart silently: the sandbox ran compaction
  # at a configured 512 MiB in a 6 Gi container whose derived quarter was
  # 1536 MiB, and every merge of one table OOMed while five gigabytes sat
  # idle (T-458).
  defp memory_limit(_label, nil, _configured, _derivation, _derived), do: []

  defp memory_limit(label, limit, configured, derivation, derived) do
    source =
      cond do
        is_nil(configured) -> derivation
        is_nil(derived) -> "configured"
        true -> "configured; #{derivation} would be #{derived}"
      end

    Logger.info("#{label} memory_limit=#{limit} (#{source})")

    [memory_limit: limit]
  end

  defp engine_secrets(%Runtime{} = runtime) do
    EngineSecrets.hot_tier(runtime.engine_extensions, runtime.buffer_base_url) ++
      EngineSecrets.sealed_tier(runtime.store)
  end

  defp engine_extensions(%Runtime{} = runtime) do
    EngineSecrets.sealed_tier_extensions(runtime.store, runtime.engine_extensions)
  end

  defp catalog_opts(%Runtime{catalog_opts: nil}), do: nil

  defp catalog_opts(%Runtime{catalog_opts: opts} = runtime) do
    case EngineSecrets.sealed_tier(runtime.store) do
      [] ->
        opts

      secrets ->
        opts
        |> Keyword.update(:statements, secrets, &(&1 ++ secrets))
        |> Keyword.put(:store, runtime.store)
    end
  end
end
