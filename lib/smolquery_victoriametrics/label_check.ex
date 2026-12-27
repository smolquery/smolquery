defmodule SmolqueryVictoriaMetrics.LabelCheck do
  @moduledoc """
  Compares the series that this node believes to have a durable label row with
  what `metrics.samples_series` holds. After it, the described set
  (`SmolqueryVictoriaMetrics.RemoteWriteColumns`) says of each of them what the
  table says.

  Every remote write request carries all labels of its series, and the node
  leaves them out when it believes that they are stored. A dropped table, a lost
  disk or a deleted segment makes that wrong, and nothing tells the node. Once
  the set is corrected, the next request of each series writes its labels again.
  They get the same id, because it is computed from the labels, so the samples
  that were stored in between are found too, up to 48 hours back.

  ## What is read

      SELECT series, epoch_ms(max(until)) AS until FROM metrics.samples_series
      WHERE until > now AND until <= now + 48 hours GROUP BY series

  These are the rows that describe a sample of this moment
  (`SmolqueryVictoriaMetrics.SeriesId.described/2`). A series that stopped has
  none after a day and leaves the set. The latest row of a series can be one of a
  sample from the future. It is not among these, so one wrong clock does not keep
  the row that the present needs out of the set.

  The table has the series of all nodes, and those that this node has not written
  stay out of its set. Taken in, they would fill it, and a new series of this node
  would find no room and write its labels with every body. So each node writes its
  own row for a series, once a day: behind a load balancer a series has as many
  rows a day as there are nodes that got a sample of it in time.

  ## History

  Rows for other times are read only when samples needed some since the last
  check, and only those between the first and the last `until` of them:

      SELECT DISTINCT series, epoch_ms(until) AS until FROM (
        SELECT series, until FROM metrics.samples_series
        WHERE until BETWEEN first AND last LIMIT ten times described_series_entries)

  The set keeps the ones that are there and were needed. So a sender of history
  writes a row once, and a lost one again within the same time as a sender of the
  present. The set forgets a row that nothing needed between two checks, or it
  would fill with every day that was ever sent.

  The table can hold any number of rows for those days, from other nodes or from an
  import that has moved on to other series. The limit bounds what is read. A row
  that it leaves out is forgotten, and the next body that needs it writes it again.
  When this second read fails, that happens to all of them, and it is logged. The
  check goes on: a sender with a wrong clock must not stop the repair of the labels
  that the present needs.

  ## Rows that arrive meanwhile

  A check begins in the memory before the table is read, and claims of bodies
  that were decoded before that moment no longer count. Their rows may have gone
  to what was lost. When they are there, the read finds them, and when it does
  not, they are written once more. Rows of bodies decoded later may be missing in
  the read, and stay.
  """

  require Logger

  alias Explorer.DataFrame
  alias Explorer.Series, as: ExplorerSeries
  alias Smolquery.Catalog
  alias SmolqueryVictoriaMetrics.RemoteWriteColumns
  alias SmolqueryVictoriaMetrics.Runtime
  alias SmolqueryVictoriaMetrics.Samples
  alias SmolqueryVictoriaMetrics.SeriesId
  alias SmolqueryVictoriaMetrics.Tables

  @timeout_ms 60_000
  @most_rows_an_entry 10

  @typedoc """
  `:missing` when there is no such table, and `:superseded` when the set was
  emptied while the table was read. The set stays in each case but `:ok`.
  """
  @type outcome :: :ok | :missing | :superseded | {:error, term()}

  @doc """
  Checks `memory` against the label table of `runtime` as of `now_ms`.
  """
  @spec run(Runtime.t(), RemoteWriteColumns.memory(), integer()) :: outcome()
  def run(%Runtime{} = runtime, memory, now_ms) do
    epoch = RemoteWriteColumns.begin_check(memory)

    case described(runtime, memory, SeriesId.described(now_ms, now_ms)) do
      {:ok, present, others} ->
        finished(RemoteWriteColumns.finish_check(memory, epoch, present, others))

      unanswered ->
        :ok = RemoteWriteColumns.abandon_check(memory, epoch)
        unanswered
    end
  end

  @spec finished(boolean()) :: :ok | :superseded
  defp finished(true), do: :ok
  defp finished(false), do: :superseded

  @spec described(Runtime.t(), RemoteWriteColumns.memory(), {integer(), integer()}) ::
          {:ok, RemoteWriteColumns.table_rows(), RemoteWriteColumns.table_rows()}
          | :missing
          | {:error, term()}
  defp described(runtime, memory, bounds) do
    case Catalog.table_schema(runtime.catalog, Runtime.series_table(runtime)) do
      {:ok, _schema} ->
        with {:ok, present} <- present(runtime, bounds),
             do: {:ok, present, others(runtime, RemoteWriteColumns.spans_in_use(memory, bounds))}

      {:error, {:unknown_table, _table}} ->
        :missing

      {:error, reason} ->
        {:error, reason}
    end
  end

  @spec present(Runtime.t(), {integer(), integer()}) ::
          {:ok, RemoteWriteColumns.table_rows()} | {:error, term()}
  defp present(runtime, {after_ms, up_to_ms}) do
    sql =
      "SELECT series, epoch_ms(max(until)) AS until FROM #{Tables.series(runtime)} " <>
        "WHERE until > $1 AND until <= $2 GROUP BY series"

    read(runtime, sql, [after_ms, up_to_ms])
  end

  @spec others(Runtime.t(), [{integer(), integer()}]) :: RemoteWriteColumns.table_rows()
  defp others(_runtime, []), do: {"", ""}

  defp others(runtime, spans) do
    within =
      Enum.map_join(0..(length(spans) - 1), " OR ", fn index ->
        "until BETWEEN $#{2 * index + 1} AND $#{2 * index + 2}"
      end)

    sql =
      "SELECT DISTINCT series, epoch_ms(until) AS until FROM " <>
        "(SELECT series, until FROM #{Tables.series(runtime)} WHERE #{within} " <>
        "LIMIT #{most_rows(runtime)})"

    case read(runtime, sql, Enum.flat_map(spans, &Tuple.to_list/1)) do
      {:ok, rows} ->
        rows

      {:error, reason} ->
        Logger.warning(
          "the label rows of samples from other days were not read: #{inspect(reason)}. " <>
            "Those that are needed again are written again"
        )

        {"", ""}
    end
  end

  @spec read(Runtime.t(), String.t(), [integer()]) ::
          {:ok, RemoteWriteColumns.table_rows()} | {:error, term()}
  defp read(runtime, sql, times_ms) do
    opts = [timeout_ms: @timeout_ms, result_max_rows: most_rows(runtime)]

    with {:ok, times} <- times(times_ms),
         {:ok, frame} <- Samples.run(runtime, sql, times, opts) do
      {:ok, {packed(frame, "series"), packed(frame, "until")}}
    end
  end

  @spec times([integer()]) :: {:ok, [NaiveDateTime.t()]} | {:error, term()}
  defp times(times_ms) do
    Enum.reduce_while(Enum.reverse(times_ms), {:ok, []}, fn time_ms, {:ok, times} ->
      case Samples.time(time_ms) do
        {:ok, time} -> {:cont, {:ok, [time | times]}}
        error -> {:halt, error}
      end
    end)
  end

  @spec most_rows(Runtime.t()) :: pos_integer()
  defp most_rows(runtime), do: @most_rows_an_entry * runtime.described_series_entries

  @spec packed(DataFrame.t(), String.t()) :: binary()
  defp packed(frame, column) do
    frame |> DataFrame.pull(column) |> ExplorerSeries.cast({:s, 64}) |> ExplorerSeries.to_binary()
  end
end
