defmodule SmolqueryVictoriaMetrics.SeriesCache do
  @moduledoc """
  Owns the one series cache of a node's columnar write path.

  The cache itself is native memory behind a reference
  (`SmolqueryVictoriaMetrics.RemoteWriteColumns.new_cache/1`), and every request
  reads and fills it directly. This process only gives it a lifetime: it
  publishes the reference in `:persistent_term` when it starts. A restart starts
  with an empty cache, which costs one more write of the labels of each series
  and loses nothing.
  """

  use GenServer

  alias SmolqueryVictoriaMetrics.RemoteWriteColumns
  alias SmolqueryVictoriaMetrics.Runtime

  @doc """
  The child specs of `runtime`: this process when its writes are columnar, and
  nothing otherwise.
  """
  @spec children(Runtime.t()) :: [Supervisor.child_spec()]
  def children(%Runtime{columnar: true} = runtime), do: [child_spec(runtime)]
  def children(%Runtime{}), do: []

  @doc "Starts the owner of the cache of `runtime`."
  @spec start_link(Runtime.t()) :: GenServer.on_start()
  def start_link(%Runtime{} = runtime),
    do: GenServer.start_link(__MODULE__, runtime, name: Runtime.series_cache(runtime.name))

  @doc "The cache of the instance `name`."
  @spec fetch!(atom()) :: RemoteWriteColumns.cache()
  def fetch!(name), do: :persistent_term.get({__MODULE__, name})

  @impl GenServer
  def init(runtime) do
    cache =
      RemoteWriteColumns.new_cache(
        max_entries: runtime.series_cache_entries,
        max_bytes: runtime.series_cache_bytes
      )

    :persistent_term.put({__MODULE__, runtime.name}, cache)

    {:ok, cache}
  end
end
