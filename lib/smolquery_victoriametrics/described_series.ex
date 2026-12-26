defmodule SmolqueryVictoriaMetrics.DescribedSeries do
  @moduledoc """
  Owns what a node remembers of the series it writes as packed columns, and
  creates their tables when they are missing.

  The memory itself is native, behind a reference
  (`t:SmolqueryVictoriaMetrics.RemoteWriteColumns.memory/0`), and every request
  reads and fills it directly. This process gives it a lifetime: it publishes
  the reference in `:persistent_term` when it starts. A restart starts with an
  empty memory, which costs one more write of the labels of each series and
  loses nothing.

  ## A missing table

  A table that a write does not find was never created, or was dropped behind
  this node. In both cases what the described set says about it is wrong.
  `tables_missing/1` empties the set and then creates what is missing. The set
  goes first: a body that is decoded in between lists all its label rows, and one
  that was decoded before it cannot put its rows into the set any more.

  One process does this for all writers, one after another. Creating the tables
  takes several catalog transactions, and writers that all try at once make each
  other's conflict and run again: with 32 writers the first answer took 1.3 s and
  2.8 CPU seconds, against 0.19 s for one writer. A caller that missed the tables
  before they were created is answered without another look at the catalog, and
  the set stays as it is.
  """

  use GenServer

  alias SmolqueryVictoriaMetrics.RemoteWriteColumns
  alias SmolqueryVictoriaMetrics.Runtime
  alias SmolqueryVictoriaMetrics.Tables

  @timeout_ms 60_000

  @doc """
  The child specs of `runtime`: this process when its writes are columnar, and
  nothing otherwise.
  """
  @spec children(Runtime.t()) :: [Supervisor.child_spec()]
  def children(%Runtime{columnar: true} = runtime), do: [child_spec(runtime)]
  def children(%Runtime{}), do: []

  @doc "Starts the owner of the memory of `runtime`."
  @spec start_link(Runtime.t()) :: GenServer.on_start()
  def start_link(%Runtime{} = runtime),
    do: GenServer.start_link(__MODULE__, runtime, name: Runtime.described_series(runtime.name))

  @doc "The memory of the instance `name`."
  @spec memory!(atom()) :: RemoteWriteColumns.memory()
  def memory!(name), do: :persistent_term.get({__MODULE__, name})

  @doc """
  Empties the described set of the instance `name` and creates its tables that
  are missing. For a write that did not find one of them, which then runs again
  from the start.
  """
  @spec tables_missing(atom()) :: :ok | {:error, term()}
  def tables_missing(name) do
    call = {:tables_missing, System.monotonic_time()}
    GenServer.call(Runtime.described_series(name), call, @timeout_ms)
  end

  @impl GenServer
  def init(runtime) do
    memory =
      RemoteWriteColumns.new_memory(
        max_runs: runtime.series_cache_entries,
        max_run_bytes: runtime.series_cache_bytes,
        max_described: runtime.described_series_entries
      )

    :persistent_term.put({__MODULE__, runtime.name}, memory)

    {:ok, %{runtime: runtime, memory: memory, created_at: nil}}
  end

  @impl GenServer
  def handle_call({:tables_missing, asked_at}, _from, %{created_at: created_at} = state)
      when is_integer(created_at) and asked_at < created_at,
      do: {:reply, :ok, state}

  def handle_call({:tables_missing, _asked_at}, _from, state) do
    :ok = RemoteWriteColumns.forget_described(state.memory)

    case Tables.create(state.runtime, :points) do
      :ok -> {:reply, :ok, %{state | created_at: System.monotonic_time()}}
      {:error, reason} -> {:reply, {:error, reason}, state}
    end
  end
end
