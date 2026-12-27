defmodule SmolqueryVictoriaMetrics.WriteColumns do
  @moduledoc """
  Writes a remote write body as packed columns: the path
  `SmolqueryVictoriaMetrics.Write` takes when the runtime is `columnar`.

  Two tables hold what `metrics.samples` holds in one, `metrics.samples_points`
  a series id, a time and a value for each sample, and `metrics.samples_series`
  the name and the labels of each series, once a day
  (`SmolqueryVictoriaMetrics.Tables`, `SmolqueryVictoriaMetrics.SeriesId`). A
  query finds a sample only through a label row whose `until` is later than the
  sample by 48 hours at most. So every sample needs such a row.

  ## Order

  A sample is never durable before the row that describes it is:

    1. The body is decoded. It lists the label rows it needs, which are the ones
       that this node does not know to be durable
       (`SmolqueryVictoriaMetrics.RemoteWriteColumns`).
    2. They are written as NDJSON. The insert answers when they are durable.
    3. They go into the described set, so the next body does not list them.
    4. The samples are inserted, and answered when they are durable.
    5. The client gets its 204.

  Either table's part of a body has to fit into the buffer at once. One that never
  can, whose samples or label rows are more than an empty buffer of a table takes,
  is refused for good and not as a buffer that is full: the sender would repeat it
  forever, with everything it has to send behind it.

  A write that ends in between leaves labels without samples, which no query
  shows except the label lists. Its retry starts from the first step.

  `metrics.samples_series` can hold a row more than once: after a restart, from
  two nodes, or when bodies that bring the same new series arrive together. A
  query folds them. For the same reason the label rows have no batch id. After a
  loss the same rows have to be written once more, and a batch id would make that
  second write disappear.

  ## A table that is not there

  A write that finds one of the tables missing has them created and the described
  set emptied (`SmolqueryVictoriaMetrics.DescribedSeries.tables_missing/1`), and
  then runs again from the first step, once. The ingest service can keep the
  schema of a dropped table for a minute, and then it is the buffer that finds the
  table missing in the catalog, so both answers count.

  Only a write that reaches the table can find it missing. A body whose series are
  all described writes no label rows, so it does not notice that the label table
  is gone. `SmolqueryVictoriaMetrics.LabelCheck` does, within a minute.
  """

  alias Smolquery.IngestService
  alias SmolqueryVictoriaMetrics.DescribedSeries
  alias SmolqueryVictoriaMetrics.RemoteWrite
  alias SmolqueryVictoriaMetrics.RemoteWriteColumns
  alias SmolqueryVictoriaMetrics.Runtime
  alias SmolqueryVictoriaMetrics.Write

  @doc """
  Decodes `body`, writes the label rows it needs and then its samples. Answers
  once the samples are durable, with how many there were and what the body
  carried that is not stored.
  """
  @spec write(Runtime.t(), binary(), RemoteWrite.encoding(), String.t()) ::
          {:ok, non_neg_integer(), RemoteWrite.dropped()} | {:error, term()}
  def write(%Runtime{} = runtime, body, encoding, batch_id) do
    written = write_once(runtime, body, encoding, batch_id)

    if missing_table?(written) do
      case DescribedSeries.tables_missing(runtime.name) do
        :ok -> write_once(runtime, body, encoding, batch_id)
        {:error, reason} -> {:error, {:create_failed, reason}}
      end
    else
      written
    end
  end

  @spec write_once(Runtime.t(), binary(), RemoteWrite.encoding(), String.t()) ::
          {:ok, non_neg_integer(), RemoteWrite.dropped()} | {:error, term()}
  defp write_once(runtime, body, encoding, batch_id) do
    memory = DescribedSeries.memory!(runtime.name)

    limits = [
      max_bytes: runtime.max_decoded_bytes,
      max_samples: runtime.max_buffered_rows,
      max_label_bytes: runtime.max_buffered_bytes
    ]

    with {:ok, columns} <- RemoteWriteColumns.decode(memory, body, encoding, limits),
         :ok <- write_label_rows(runtime, columns),
         :ok <- RemoteWriteColumns.describe(memory, columns),
         {:ok, written} <- write_points(runtime, columns, batch_id) do
      {:ok, written, columns.dropped}
    end
  end

  @spec missing_table?({:ok, non_neg_integer(), RemoteWrite.dropped()} | {:error, term()}) ::
          boolean()
  defp missing_table?({:error, {:catalog_unavailable, reason}}),
    do: missing_table?({:error, reason})

  defp missing_table?({:error, {missing, _name}}),
    do: missing in [:unknown_table, :unknown_dataset]

  defp missing_table?(_written), do: false

  @spec write_label_rows(Runtime.t(), RemoteWriteColumns.t()) :: :ok | {:error, term()}
  defp write_label_rows(_runtime, %{label_rows: %{count: 0}}), do: :ok

  defp write_label_rows(runtime, %{label_rows: label_rows, count: count}) do
    opts = [
      skip_invalid_rows: false,
      row_count: label_rows.count,
      first_row: first_row(label_rows.first)
    ]

    inserted =
      IngestService.Client.insert_ndjson(
        runtime.ingest_name,
        Runtime.series_table(runtime),
        label_rows.ndjson,
        opts
      )

    case inserted do
      {:ok, %{errors: []}} -> count_label_rows(label_rows.count)
      {:ok, %{errors: errors}} -> {:error, {:labels_refused, count, errors}}
      {:error, reason} -> {:error, reason}
    end
  end

  @spec count_label_rows(pos_integer()) :: :ok
  defp count_label_rows(count),
    do: :telemetry.execute([:smolquery, :victoriametrics, :label_rows], %{count: count}, %{})

  @spec first_row(RemoteWriteColumns.label_row()) :: %{String.t() => term()}
  defp first_row({until_ms, series, name, labels}) do
    {:ok, until} = Write.timestamp(until_ms)
    %{"until" => until, "series" => series, "name" => name, "labels" => Map.new(labels)}
  end

  @spec write_points(Runtime.t(), RemoteWriteColumns.t(), String.t()) ::
          {:ok, non_neg_integer()} | {:error, term()}
  defp write_points(_runtime, %{count: 0}, _batch_id), do: {:ok, 0}

  defp write_points(runtime, columns, batch_id) do
    packed = %{
      count: columns.count,
      columns: %{"series" => columns.series, "ts" => columns.ts_us, "value" => columns.value}
    }

    IngestService.Client.insert_columns(
      runtime.ingest_name,
      Runtime.points_table(runtime),
      packed,
      batch_id: batch_id
    )
  end
end
