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

  ## The check

  Every `label_check_interval_ms` the described set is compared with the label
  table (`SmolqueryVictoriaMetrics.LabelCheck`), in a process of its own, so a
  slow read holds up no writer that misses a table. A check that finds no label
  table is answered as a write that finds none. One that fails keeps the set and
  is logged, and the next one is an interval away.

  It runs as long as the set holds a series, also when nothing was written since
  the last one. A sender can be slower than the check, and its next sample is
  acknowledged on the word of the set, however old the loss is by then. The set of
  a node that nobody writes to empties itself: a label row speaks for a day at most
  after the last sample of its series, and a check drops a series without one. An
  empty set claims nothing, so there is nothing to check.

  Every ten seconds this process publishes the size of the memory and the age of
  the last check that succeeded (`Smolquery.Telemetry`).
  """

  use GenServer

  require Logger

  alias Smolquery.Telemetry
  alias SmolqueryVictoriaMetrics.LabelCheck
  alias SmolqueryVictoriaMetrics.RemoteWriteColumns
  alias SmolqueryVictoriaMetrics.Runtime
  alias SmolqueryVictoriaMetrics.Tables

  @timeout_ms 60_000
  @measure_interval_ms 10_000

  @typedoc """
  `checked_at` is when the set was last known to be right, `checking` the check
  that runs: the monitor of its process and who waits for it.
  """
  @type state :: %{
          runtime: Runtime.t(),
          memory: RemoteWriteColumns.memory(),
          created_at: integer() | nil,
          checked_at: integer(),
          checking: {reference(), [GenServer.from()]} | nil
        }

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

  @doc """
  Checks the described set of the instance `name` against the label table now,
  whether or not anything was written, and answers when it is done.
  """
  @spec check(atom()) :: LabelCheck.outcome()
  def check(name), do: GenServer.call(Runtime.described_series(name), :check, 2 * @timeout_ms)

  @impl GenServer
  def init(runtime) do
    memory =
      RemoteWriteColumns.new_memory(
        max_runs: runtime.series_cache_entries,
        max_run_bytes: Runtime.series_cache_bytes(runtime),
        max_described: runtime.described_series_entries
      )

    :persistent_term.put({__MODULE__, runtime.name}, memory)

    state = %{
      runtime: runtime,
      memory: memory,
      created_at: nil,
      checked_at: System.monotonic_time(),
      checking: nil
    }

    publish(state)
    Process.send_after(self(), :check, runtime.label_check_interval_ms)
    Process.send_after(self(), :measure, @measure_interval_ms)
    {:ok, state}
  end

  @impl GenServer
  def handle_call({:tables_missing, asked_at}, _from, %{created_at: created_at} = state)
      when is_integer(created_at) and asked_at < created_at,
      do: {:reply, :ok, state}

  def handle_call({:tables_missing, _asked_at}, _from, state) do
    {created, state} = create_missing(state)
    {:reply, created, state}
  end

  def handle_call(:check, from, state), do: {:noreply, start_check(state, [from])}

  @impl GenServer
  def handle_info(:check, state) do
    Process.send_after(self(), :check, state.runtime.label_check_interval_ms)

    case RemoteWriteColumns.memory_stats(state.memory) do
      %{described: 0} -> {:noreply, %{state | checked_at: System.monotonic_time()}}
      _claims -> {:noreply, start_check(state, [])}
    end
  end

  def handle_info(:measure, state) do
    Process.send_after(self(), :measure, @measure_interval_ms)
    publish(state)
    {:noreply, state}
  end

  def handle_info(
        {:DOWN, monitor, :process, _pid, reason},
        %{checking: {monitor, waiting}} = state
      ) do
    {outcome, state} = checked(outcome(reason), %{state | checking: nil})
    Enum.each(waiting, &GenServer.reply(&1, outcome))
    publish(state)
    {:noreply, state}
  end

  @spec start_check(state(), [GenServer.from()]) :: state()
  defp start_check(%{checking: {monitor, waiting}} = state, more),
    do: %{state | checking: {monitor, more ++ waiting}}

  defp start_check(%{runtime: runtime, memory: memory} = state, waiting) do
    {_pid, monitor} =
      spawn_monitor(fn ->
        exit(
          {:shutdown, {:checked, LabelCheck.run(runtime, memory, System.os_time(:millisecond))}}
        )
      end)

    %{state | checking: {monitor, waiting}}
  end

  @spec outcome(term()) :: LabelCheck.outcome()
  defp outcome({:shutdown, {:checked, outcome}}), do: outcome
  defp outcome(reason), do: {:error, {:crashed, reason}}

  @spec checked(LabelCheck.outcome(), state()) :: {LabelCheck.outcome(), state()}
  defp checked(:ok, state), do: {:ok, %{state | checked_at: System.monotonic_time()}}

  defp checked(:missing, state) do
    case create_missing(state) do
      {:ok, state} -> checked(:ok, state)
      {{:error, reason}, state} -> checked({:error, {:create_failed, reason}}, state)
    end
  end

  defp checked(:superseded, state), do: {:superseded, state}

  defp checked({:error, reason}, state) do
    Logger.warning(
      "the described series were not checked against the label table: #{because(reason)}. " <>
        "They stay as they are, next attempt in #{state.runtime.label_check_interval_ms} ms"
    )

    {{:error, reason}, state}
  end

  @spec because(term()) :: String.t()
  defp because({:job, {:result_too_large, most}}) do
    "it describes more than #{most} series, ten times described_series_entries, so no check " <>
      "can end well and labels that were lost are not written again; raise " <>
      "SMOLQUERY_VICTORIAMETRICS_DESCRIBED_SERIES_ENTRIES on every node that writes"
  end

  defp because(reason), do: inspect(reason)

  @spec create_missing(state()) :: {:ok | {:error, term()}, state()}
  defp create_missing(state) do
    :ok = RemoteWriteColumns.forget_described(state.memory)

    case Tables.create(state.runtime, :points) do
      :ok -> {:ok, %{state | created_at: System.monotonic_time()}}
      {:error, reason} -> {{:error, reason}, state}
    end
  end

  @spec publish(state()) :: :ok
  defp publish(state) do
    %{runs: runs, run_bytes: bytes, described: described} =
      RemoteWriteColumns.memory_stats(state.memory)

    age = System.monotonic_time() - state.checked_at
    seconds = System.convert_time_unit(age, :native, :second)

    Telemetry.put_gauge("smolquery_victoriametrics_described_series", [], described)
    Telemetry.put_gauge("smolquery_victoriametrics_label_cache_runs", [], runs)
    Telemetry.put_gauge("smolquery_victoriametrics_label_cache_bytes", [], bytes)
    Telemetry.put_gauge("smolquery_victoriametrics_label_check_age_seconds", [], seconds)
  end
end
