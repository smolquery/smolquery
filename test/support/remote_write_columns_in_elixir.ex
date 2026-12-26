defmodule Smolquery.RemoteWriteColumnsInElixir do
  @moduledoc """
  `SmolqueryVictoriaMetrics.RemoteWriteColumns.decode/4` in Elixir, for the tests
  that compare the native decoder with it. It is made of the two modules that the
  row path decodes with, so it also holds the refusals of both paths to one text.
  """

  alias SmolqueryVictoriaMetrics.RemoteWrite
  alias SmolqueryVictoriaMetrics.RemoteWriteColumns
  alias SmolqueryVictoriaMetrics.SeriesId
  alias SmolqueryVictoriaMetrics.Write

  @doc """
  Decodes a body without a memory: no series of it is described yet.
  """
  @spec decode(binary(), :snappy | :identity, max_bytes: non_neg_integer()) ::
          {:ok, RemoteWriteColumns.t()} | {:error, RemoteWrite.error() | Write.series_error()}
  def decode(body, encoding, opts) do
    empty = %{count: 0, series: <<>>, ts_us: <<>>, value: <<>>, label_rows: %{}}

    with {:ok, columns, dropped} <-
           RemoteWrite.reduce_body(body, encoding, empty, &append_series/2, opts) do
      label_rows =
        for {{series, until_ms}, {name, labels}} <- columns.label_rows,
            do: {until_ms, series, name, labels}

      {:ok, Map.merge(columns, %{label_rows: label_rows, dropped: dropped, epoch: 0})}
    end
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
            label_rows: Map.put_new(columns.label_rows, row, {name, labels})
        })

      :error ->
        {:error, {:invalid_timestamp, timestamp_ms}}
    end
  end
end
