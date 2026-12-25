defmodule SmolqueryVictoriaMetrics.RemoteWriteColumns do
  @moduledoc """
  A Prometheus remote write body as packed columns.

  Every sample repeats its labels on the wire. `decode/4` reads the labels of a
  series once: a cache in native memory maps the raw bytes of its label fields
  to the `series` id, and a sample of a series it holds costs one comparison of
  bytes. The cache is one resource shared by every process of the node, off
  every process heap.

  The rows are the ones `SmolqueryVictoriaMetrics.RemoteWrite` and
  `SmolqueryVictoriaMetrics.Write.lines/2` make from the same body, in the order
  sent: NaN is dropped and counted, the infinities become the largest finite
  doubles, `series` is `SmolqueryVictoriaMetrics.Write.fingerprint/2`.

  ## New series

  `new_series` lists the series of the body that the cache does not hold, once
  each, labels sorted, with the ones whose every sample was NaN among them.
  Decoding does not put them into the cache. The caller writes them, and then
  calls `remember/2`: until it does, every body that names them lists them
  again, so a write that failed loses no labels.

  A series can be listed again later: after a restart, after it left the cache,
  or when a sender starts to send its labels in another order. Whoever stores
  the labels has to take a series it already has.

  ## Refusals

  The native decoder refuses a body without a reason. The body is then decoded
  by `SmolqueryVictoriaMetrics.RemoteWrite`, which words the error, so a refusal
  reads as it always did.

  ## Encodings

  Snappy is inflated natively. Zstd is inflated by `Smolquery.Zstd`, which is
  native code of the runtime already, and handed over as `:identity`.
  """

  require Logger

  alias Smolquery.Zstd
  alias SmolqueryVictoriaMetrics.RemoteWrite
  alias SmolqueryVictoriaMetrics.RemoteWriteColumns.Native
  alias SmolqueryVictoriaMetrics.Write

  @typedoc """
  One series: its id, its name, and its other labels sorted by name.
  """
  @type new_series :: {integer(), String.t(), [{String.t(), String.t()}]}

  @typedoc """
  The columns of a body: `count` little-endian 64-bit values each, integers in
  `series` and `ts_us`, floats in `value`. `unsaved` is for `remember/2`.
  """
  @type t :: %{
          count: non_neg_integer(),
          series: binary(),
          ts_us: binary(),
          value: binary(),
          dropped: RemoteWrite.dropped(),
          new_series: [new_series()],
          unsaved: reference() | nil
        }

  @type cache :: reference()

  @doc """
  An empty cache.

  ## Options

    * `:max_entries`: required; the most label runs it holds.
    * `:max_bytes`: required; the most bytes of runs and their index it holds.

  Half of either limit starts a new generation and frees the one before the
  last, so it holds between half and all of a limit once it has filled up.
  """
  @spec new_cache(max_entries: pos_integer(), max_bytes: pos_integer()) :: cache()
  def new_cache(opts),
    do: Native.new_cache(Keyword.fetch!(opts, :max_entries), Keyword.fetch!(opts, :max_bytes))

  @doc """
  The entries and bytes a cache holds.
  """
  @spec cache_stats(cache()) :: %{entries: non_neg_integer(), bytes: non_neg_integer()}
  def cache_stats(cache), do: Native.cache_stats(cache)

  @doc """
  Inflates and decodes a body.

  ## Options

    * `:max_bytes`: required; the most bytes the uncompressed protobuf may be.
  """
  @spec decode(cache(), binary(), RemoteWrite.encoding(), max_bytes: non_neg_integer()) ::
          {:ok, t()} | {:error, RemoteWrite.error() | Write.series_error()}
  def decode(cache, body, :zstd, opts) do
    with {:ok, protobuf} <- Zstd.decode(body, opts), do: decode(cache, protobuf, :identity, opts)
  end

  def decode(cache, body, encoding, opts) do
    case native(cache, body, encoding, Keyword.fetch!(opts, :max_bytes)) do
      {:ok, columns} -> {:ok, columns}
      :refused -> decode_in_elixir(body, encoding, opts)
    end
  end

  @doc """
  Puts the new series of a body into the cache, once they are written.
  """
  @spec remember(cache(), t()) :: :ok
  def remember(_cache, %{unsaved: nil}), do: :ok
  def remember(cache, %{unsaved: unsaved}), do: Native.remember(cache, unsaved)

  @spec native(cache(), binary(), :snappy | :identity, non_neg_integer()) :: {:ok, t()} | :refused
  defp native(cache, body, encoding, max_bytes) do
    Native.decode(cache, body, encoding, max_bytes)
  rescue
    error in ErlangError ->
      Logger.error("the native remote write decoder failed: #{Exception.message(error)}")
      :refused
  end

  @doc """
  What `decode/4` answers for a snappy or uncompressed body, without native code
  and without a cache: every series of the body is new.
  """
  @spec decode_in_elixir(binary(), :snappy | :identity, max_bytes: non_neg_integer()) ::
          {:ok, t()} | {:error, RemoteWrite.error() | Write.series_error()}
  def decode_in_elixir(body, encoding, opts) do
    empty = %{count: 0, series: <<>>, ts_us: <<>>, value: <<>>, new_series: %{}}

    with {:ok, columns, dropped} <-
           RemoteWrite.reduce_body(body, encoding, empty, &append_series/2, opts) do
      new_series =
        for {series, {name, labels}} <- columns.new_series, do: {series, name, labels}

      {:ok, Map.merge(columns, %{new_series: new_series, dropped: dropped, unsaved: nil})}
    end
  end

  @spec append_series(RemoteWrite.series(), map()) ::
          {:ok, map()} | {:error, Write.series_error()}
  defp append_series(series, columns) do
    with {:ok, name, labels} <- Write.name_and_labels(series) do
      id = Write.fingerprint(name, labels)
      new_series = Map.put_new(columns.new_series, id, {name, labels})
      append_samples(series.samples, id, %{columns | new_series: new_series})
    end
  end

  @spec append_samples([{integer(), float()}], integer(), map()) ::
          {:ok, map()} | {:error, Write.series_error()}
  defp append_samples([], _id, columns), do: {:ok, columns}

  defp append_samples([{timestamp_ms, value} | samples], id, columns) do
    case Write.timestamp(timestamp_ms) do
      {:ok, _timestamp} ->
        append_samples(samples, id, %{
          columns
          | count: columns.count + 1,
            series: <<columns.series::binary, id::little-signed-64>>,
            ts_us: <<columns.ts_us::binary, timestamp_ms * 1_000::little-signed-64>>,
            value: <<columns.value::binary, value::little-float-64>>
        })

      :error ->
        {:error, {:invalid_timestamp, timestamp_ms}}
    end
  end
end
