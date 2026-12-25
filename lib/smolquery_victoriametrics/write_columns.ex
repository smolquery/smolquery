defmodule SmolqueryVictoriaMetrics.WriteColumns do
  @moduledoc """
  Writes a remote write body as packed columns: the path
  `SmolqueryVictoriaMetrics.Write` takes when the runtime is `columnar`.

  Two tables hold what `metrics.samples` holds in one. Both are named after the
  runtime's table, and `SmolqueryVictoriaMetrics.ColumnTables` creates them on
  the first write that misses them:

  | table | columns | clustered by |
  |---|---|---|
  | `metrics.samples_points` | `series INT64`, `ts TIMESTAMP`, `value FLOAT64` | `series, ts` |
  | `metrics.samples_series` | `series INT64`, `name STRING`, `labels MAP(STRING, STRING)` | `name, series` |

  ## Order

  A sample is never durable before its labels are. The series this node has not
  stored yet are written first, as NDJSON, and the insert answers when they are
  durable. Only then are they put into the cache, and only then are the samples
  inserted. A body that fails in between leaves labels without samples, and its
  retry lists the same series again.

  `metrics.samples_series` can hold a series more than once: after a restart,
  from two nodes, or when bodies with different sets of new series arrive
  together. A reader groups it by `series`. The batch id of the labels is a hash
  of their text, so bodies that bring the same new series at the same time write
  them once.
  """

  alias Smolquery.IngestService
  alias SmolqueryVictoriaMetrics.ColumnTables
  alias SmolqueryVictoriaMetrics.RemoteWrite
  alias SmolqueryVictoriaMetrics.RemoteWriteColumns
  alias SmolqueryVictoriaMetrics.Runtime
  alias SmolqueryVictoriaMetrics.SeriesCache

  @doc """
  Decodes `body`, writes the labels of its new series and then its samples.
  Answers once the samples are durable, with how many there were and what the
  body carried that is not stored.
  """
  @spec write(Runtime.t(), binary(), RemoteWrite.encoding(), String.t()) ::
          {:ok, non_neg_integer(), RemoteWrite.dropped()} | {:error, term()}
  def write(%Runtime{} = runtime, body, encoding, batch_id) do
    cache = SeriesCache.fetch!(runtime.name)

    with {:ok, columns} <-
           RemoteWriteColumns.decode(cache, body, encoding, max_bytes: runtime.max_decoded_bytes),
         :ok <- write_series(runtime, columns.new_series),
         :ok <- RemoteWriteColumns.remember(cache, columns),
         {:ok, written} <- write_points(runtime, columns, batch_id) do
      {:ok, written, columns.dropped}
    end
  end

  @spec write_series(Runtime.t(), [RemoteWriteColumns.new_series()]) :: :ok | {:error, term()}
  defp write_series(_runtime, []), do: :ok

  defp write_series(runtime, new_series) do
    ndjson = new_series |> Enum.map(&series_line/1) |> IO.iodata_to_binary()

    opts = [
      batch_id: :sha256 |> :crypto.hash(ndjson) |> Base.encode16(case: :lower),
      skip_invalid_rows: false,
      row_count: length(new_series)
    ]

    inserted =
      created_when_missing(runtime, fn ->
        IngestService.Client.insert_ndjson(
          runtime.ingest_name,
          Runtime.series_table(runtime),
          ndjson,
          opts
        )
      end)

    case inserted do
      {:ok, %{errors: []}} -> :ok
      {:ok, %{errors: errors}} -> {:error, {:rows_refused, length(errors), errors}}
      {:error, reason} -> {:error, reason}
    end
  end

  @spec series_line(RemoteWriteColumns.new_series()) :: iodata()
  defp series_line({series, name, labels}) do
    [
      ~s({"series":),
      Integer.to_string(series),
      ~s(,"name":),
      JSON.encode_to_iodata!(name),
      ~s(,"labels":{),
      Enum.map_intersperse(labels, ?,, fn {label, value} ->
        [JSON.encode_to_iodata!(label), ?:, JSON.encode_to_iodata!(value)]
      end),
      "}}\n"
    ]
  end

  @spec write_points(Runtime.t(), RemoteWriteColumns.t(), String.t()) ::
          {:ok, non_neg_integer()} | {:error, term()}
  defp write_points(_runtime, %{count: 0}, _batch_id), do: {:ok, 0}

  defp write_points(runtime, columns, batch_id) do
    packed = %{
      count: columns.count,
      columns: %{"series" => columns.series, "ts" => columns.ts_us, "value" => columns.value}
    }

    created_when_missing(runtime, fn ->
      IngestService.Client.insert_columns(
        runtime.ingest_name,
        Runtime.points_table(runtime),
        packed,
        batch_id: batch_id
      )
    end)
  end

  @spec created_when_missing(Runtime.t(), (-> result)) :: result | {:error, term()}
        when result: term()
  defp created_when_missing(runtime, insert) do
    case insert.() do
      {:error, {missing, _name}} when missing in [:unknown_table, :unknown_dataset] ->
        case ColumnTables.create(runtime.name) do
          :ok -> insert.()
          {:error, reason} -> {:error, {:create_failed, reason}}
        end

      result ->
        result
    end
  end
end
