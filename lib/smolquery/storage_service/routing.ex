defmodule Smolquery.StorageService.Routing do
  @moduledoc """
  Which storage node owns a table's seal work (Milestone 8 L6, PL-11 D6).

  The storage-side twin of `Smolquery.BufferService.Routing`: a second `Ring`
  instance, keyed by the StorageService node subset of cluster membership
  (`Smolquery.Cluster.PgGroup`, scoped to `Smolquery.StorageService` rather
  than the buffer's). Reusing `Ring` — already table-agnostic per its own
  moduledoc — rather than a Postgres advisory lock means naming an owner
  costs no round trip. The price is that ownership is advisory, not mutual
  exclusion: `:pg` propagates per node, so during a ring change two nodes can
  each pass their own `own?/2` for the same table and run the same merge.
  What keeps that from corrupting the catalog is
  `Smolquery.Catalog.DuckLake` re-deriving its registration diff inside every
  commit retry — the loser of a commit conflict re-reads what the winner
  registered instead of replaying a stale statement. The residual window —
  both nodes reading before either commits, and the metadata store accepting
  both appends without a conflict — is accepted and narrow (one merge each,
  same derived key, sub-second commit against a minute-scale merge), but it
  is a window, not a proof; closing it outright needs a per-table catalog
  lock, which PL-11 D6 declined for now.

  Two sources, in the same order `BufferService.Routing` uses and for the
  same reason — resolvable from a node that runs no storage subtree at all,
  which is what lets `Smolquery.StorageService.Client` name a *remote* owner
  for a seal signal instead of only ever reaching a sealer on its own node:

    * a published `Smolquery.StorageService.Runtime`, on nodes running the
      `:storage` role
    * otherwise application configuration — either way the built ring is
      cached against the member list it came from (`Smolquery.Cluster.RingCache`)

  Reusing `Ring` also carries its partition placement (T-301): a partition
  ref rotates off its parent's position (`Smolquery.Partitions`), so a
  table's P partitions seal on `min(P, N)` distinct storage nodes. One
  table's seal concurrency is therefore `min(P, N) x max_concurrent_seals`,
  and `write_partitions` is the knob that raises it.

  `Smolquery.StorageService.Sealer` and `Smolquery.StorageService.Scheduler`
  both call `own?/2` before acting on a signal or a sweep's table — the gate
  D6 describes. Routing to the right node in the first place (this module's
  `owner/2`) makes that gate meaningful rather than a permanent no-op: without
  it, a signal only ever reached whichever node happened to receive it.
  """

  alias Smolquery.BufferService.Ring
  alias Smolquery.Cluster.PgGroup
  alias Smolquery.Cluster.RingCache
  alias Smolquery.Segments.Store
  alias Smolquery.StorageService.Runtime

  @enforce_keys [:name, :ring]
  defstruct [:name, :ring]

  @type t :: %__MODULE__{name: atom(), ring: Ring.t()}

  @typedoc """
  What ownership is checked for: a table for seal, GC, and retention work,
  or a `{table_ref, bucket}` pair for compaction (T-269), where the bucket
  is a segment ULID's timestamp over `compact_bucket_ms`, or `{table_ref, {:span,
  span}}` for the span level, over `compact_span_ms` (T-592).
  """
  @type key ::
          Store.table_ref()
          | {Store.table_ref(), non_neg_integer()}
          | {Store.table_ref(), {:span, non_neg_integer()}}

  @doc """
  The routing for an instance.
  """
  @spec resolve(atom()) :: t()
  def resolve(name) do
    case Runtime.fetch(name) do
      {:ok, runtime} -> from_runtime(runtime)
      :error -> cached(name)
    end
  end

  @doc """
  The node owning `key`'s work.
  """
  @spec owner(t(), key()) :: node()
  def owner(%__MODULE__{ring: ring}, key), do: Ring.owner(ring, key)

  @doc """
  Every storage node in the ring.
  """
  @spec nodes(t()) :: [node()]
  def nodes(%__MODULE__{ring: ring}), do: Ring.nodes(ring)

  @doc """
  Whether this node owns `key`'s work right now.
  """
  @spec own?(t(), key()) :: boolean()
  def own?(%__MODULE__{} = routing, key), do: owner(routing, key) == node()

  @doc """
  Drops a cached routing, so the next resolve rebuilds it from configuration.
  """
  @spec forget(atom()) :: boolean()
  def forget(name), do: RingCache.forget(key(name))

  defp from_runtime(%Runtime{} = runtime) do
    members = PgGroup.nodes(Smolquery.StorageService, runtime.name, Ring.nodes(runtime.ring))

    RingCache.resolve(key(runtime.name), {:runtime, members}, fn ->
      %__MODULE__{name: runtime.name, ring: Ring.new!(members)}
    end)
  end

  defp cached(name) do
    config = Application.get_env(:smolquery, Smolquery.StorageService, [])
    static = Keyword.get(config, :ring, [node()])
    members = PgGroup.nodes(Smolquery.StorageService, name, static)

    RingCache.resolve(key(name), {:config, members}, fn ->
      %__MODULE__{name: name, ring: Ring.new!(members)}
    end)
  end

  defp key(name), do: {__MODULE__, name}
end
