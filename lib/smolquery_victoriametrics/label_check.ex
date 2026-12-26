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
  none after a day and leaves the set. A row of a sample from the future is not
  read either, so one wrong clock does not keep the row that the present needs
  out of the set.

  The table has the series of all nodes, and those that this node has not written
  stay out of its set. Taken in, they would fill it, and a new series of this node
  would find no room and write its labels with every body. So each node writes its
  own row for a series, once a day: behind a load balancer a series has as many
  rows a day as there are nodes that got a sample of it in time.

  Rows for older samples are not read, because a sender of history is rare and
  the table can hold any number of them. So the set forgets the ones it knew, and
  the next body that needs one writes it again. That costs a sender of history one
  repeated row for each series and day it sends, once a check, and repairs a lost
  one in the same time.

  ## Rows that arrive meanwhile

  A check begins in the memory before the table is read, and claims of bodies
  that were decoded before that moment no longer count. Their rows may have gone
  to what was lost. When they are there, the read finds them, and when it does
  not, they are written once more. Rows of bodies decoded later may be missing in
  the read, and stay.
  """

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

    case described(runtime, now_ms) do
      {:ok, series, untils} ->
        finished(RemoteWriteColumns.finish_check(memory, epoch, series, untils))

      unanswered ->
        :ok = RemoteWriteColumns.abandon_check(memory, epoch)
        unanswered
    end
  end

  @spec finished(boolean()) :: :ok | :superseded
  defp finished(true), do: :ok
  defp finished(false), do: :superseded

  @spec described(Runtime.t(), integer()) ::
          {:ok, binary(), binary()} | :missing | {:error, term()}
  defp described(runtime, now_ms) do
    case Catalog.table_schema(runtime.catalog, Runtime.series_table(runtime)) do
      {:ok, _schema} -> read(runtime, SeriesId.described(now_ms, now_ms))
      {:error, {:unknown_table, _table}} -> :missing
      {:error, reason} -> {:error, reason}
    end
  end

  @spec read(Runtime.t(), {integer(), integer()}) ::
          {:ok, binary(), binary()} | {:error, term()}
  defp read(runtime, {after_ms, up_to_ms}) do
    sql =
      "SELECT series, epoch_ms(max(until)) AS until FROM #{Tables.series(runtime)} " <>
        "WHERE until > $1 AND until <= $2 GROUP BY series"

    opts = [
      timeout_ms: @timeout_ms,
      result_max_rows: @most_rows_an_entry * runtime.described_series_entries
    ]

    with {:ok, earliest} <- Samples.time(after_ms),
         {:ok, latest} <- Samples.time(up_to_ms),
         {:ok, frame} <- Samples.run(runtime, sql, [earliest, latest], opts) do
      {:ok, packed(frame, "series"), packed(frame, "until")}
    end
  end

  @spec packed(DataFrame.t(), String.t()) :: binary()
  defp packed(frame, column) do
    frame |> DataFrame.pull(column) |> ExplorerSeries.cast({:s, 64}) |> ExplorerSeries.to_binary()
  end
end
