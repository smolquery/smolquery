defmodule Smolquery.RemoteWriteColumnsInElixir do
  @moduledoc """
  `SmolqueryVictoriaMetrics.RemoteWriteColumns.decode/4` in Elixir, for the tests
  that compare the native decoder with it. It is made of the two modules that the
  row path decodes with, so it also holds the refusals of both paths to one text.
  The label rows are terms here, `t:SmolqueryVictoriaMetrics.RemoteWriteColumns.label_row/0`,
  and NDJSON there. `rows/1` and `ndjson/1` lead from one to the other.
  """

  alias SmolqueryVictoriaMetrics.RemoteWrite
  alias SmolqueryVictoriaMetrics.RemoteWriteColumns
  alias SmolqueryVictoriaMetrics.SeriesId
  alias SmolqueryVictoriaMetrics.Write

  @doc """
  Decodes a body without a memory: no series of it is described yet. The label
  rows are in `rows`.
  """
  @spec decode(binary(), :snappy | :identity, max_bytes: non_neg_integer()) ::
          {:ok, map()} | {:error, RemoteWrite.error() | Write.series_error()}
  def decode(body, encoding, opts) do
    empty = %{count: 0, series: <<>>, ts_us: <<>>, value: <<>>, rows: %{}}

    with {:ok, columns, dropped} <-
           RemoteWrite.reduce_body(body, encoding, empty, &append_series/2, opts) do
      rows =
        for {{series, until_ms}, {name, labels}} <- columns.rows,
            do: {until_ms, series, name, labels}

      {:ok, Map.merge(columns, %{rows: rows, dropped: dropped, epoch: 0})}
    end
  end

  @doc "The label rows of a body that the native decoder has decoded, as terms."
  @spec rows(RemoteWriteColumns.t()) :: [RemoteWriteColumns.label_row()]
  def rows(%{label_rows: %{ndjson: ndjson, series: series, until_ms: untils}}) do
    lines = String.split(ndjson, "\n", trim: true)

    Enum.zip_with([lines, integers(series), integers(untils)], fn [line, id, until_ms] ->
      %{"series" => ^id, "name" => name, "labels" => labels} = JSON.decode!(line)
      {until_ms, id, name, Enum.sort(labels)}
    end)
  end

  @spec integers(binary()) :: [integer()]
  defp integers(packed), do: for(<<value::native-signed-64 <- packed>>, do: value)

  @doc "Label rows as the lines that `JSON` and `NaiveDateTime` make of them."
  @spec ndjson([RemoteWriteColumns.label_row()]) :: binary()
  def ndjson(rows), do: Enum.map_join(rows, &line/1)

  @spec line(RemoteWriteColumns.label_row()) :: binary()
  defp line({until_ms, series, name, labels}) do
    {:ok, until} = Write.timestamp(until_ms)
    pairs = Enum.map_join(labels, ",", fn {l, v} -> JSON.encode!(l) <> ":" <> JSON.encode!(v) end)

    ~s({"until":"#{NaiveDateTime.to_iso8601(until)}","series":#{series},) <>
      ~s("name":#{JSON.encode!(name)},"labels":{#{pairs}}}\n)
  end

  @spec append_series(RemoteWrite.series(), map()) ::
          {:ok, map()} | {:error, Write.series_error()}
  defp append_series(series, columns) do
    with {:ok, name, labels} <- Write.name_and_labels(series),
         do: append_samples(series.samples, {SeriesId.new(name, labels), name, labels}, columns)
  end

  @spec append_samples(
          [{integer(), float()}],
          {integer(), String.t(), [{String.t(), String.t()}]},
          map()
        ) :: {:ok, map()} | {:error, Write.series_error()}
  defp append_samples([], _series, columns), do: {:ok, columns}

  defp append_samples([{timestamp_ms, value} | samples], {id, name, labels} = series, columns) do
    case Write.timestamp(timestamp_ms) do
      {:ok, _timestamp} ->
        row = {id, SeriesId.until(id, timestamp_ms)}

        append_samples(samples, series, %{
          columns
          | count: columns.count + 1,
            series: <<columns.series::binary, id::little-signed-64>>,
            ts_us: <<columns.ts_us::binary, timestamp_ms * 1_000::little-signed-64>>,
            value: <<columns.value::binary, value::little-float-64>>,
            rows: Map.put_new(columns.rows, row, {name, labels})
        })

      :error ->
        {:error, {:invalid_timestamp, timestamp_ms}}
    end
  end
end
