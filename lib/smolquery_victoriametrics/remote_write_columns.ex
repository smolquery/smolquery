defmodule SmolqueryVictoriaMetrics.RemoteWriteColumns do
  @moduledoc """
  A Prometheus remote write body as packed columns, and the label rows it needs.

  The rows are the ones `SmolqueryVictoriaMetrics.RemoteWrite` and
  `SmolqueryVictoriaMetrics.Write.lines/2` make from the same body, in the order
  sent: NaN is dropped and counted, the infinities become the largest finite
  doubles. `series` is `SmolqueryVictoriaMetrics.SeriesId.new/2`.

  ## What a node remembers

  Every sample repeats its labels on the wire. A `t:memory/0` keeps `decode/4`
  from reading them each time. It is native memory, one for all processes of the
  node, off every process heap, and holds two separate things:

    * the *cache* maps the raw bytes of the label fields of a series to its id,
      so a sample of a known series costs one comparison of bytes. The id is
      computed from the labels, so an entry is never wrong. One that is gone
      costs a hash.
    * the *described set* maps an id to the latest `until`
      (`SmolqueryVictoriaMetrics.SeriesId.until/2`) for which this node knows a
      durable label row. That is a claim about a table, and it becomes false when
      the table is dropped or loses a segment. `forget_described/1` empties the
      set, and `SmolqueryVictoriaMetrics.LabelCheck` compares it with the table.

  ## Label rows

  `label_rows` lists the rows of the label table that the body needs: one for
  each sample that no known `until` describes, which is one that has not
  `until - 48 h <= ts < until`. Rows of one series and one `until` are listed
  once. A series with no sample left after NaN is dropped has none.

  The caller writes them and then calls `describe/2`. Until it does, every body
  that needs them lists them again, so a write that failed loses no labels. A
  row can be listed again later: after a restart, when the set is full, or for a
  sample more than 48 hours older than the latest one. A reader of the label
  table has to take a row it already has.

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
  alias SmolqueryVictoriaMetrics.SeriesId
  alias SmolqueryVictoriaMetrics.Write

  @typedoc """
  One row of the label table: its `until` in milliseconds, the id of the series,
  its name, and its other labels sorted by name.
  """
  @type label_row :: {integer(), integer(), String.t(), [{String.t(), String.t()}]}

  @typedoc """
  The columns of a body: `count` little-endian 64-bit values each, integers in
  `series` and `ts_us`, floats in `value`. `epoch` is for `describe/2`.
  """
  @type t :: %{
          count: non_neg_integer(),
          series: binary(),
          ts_us: binary(),
          value: binary(),
          dropped: RemoteWrite.dropped(),
          label_rows: [label_row()],
          epoch: non_neg_integer() | nil
        }

  @type memory :: reference()

  @doc """
  An empty memory.

  ## Options

    * `:max_runs`: required; the most label runs the cache holds.
    * `:max_run_bytes`: required; the most bytes of runs and their index it holds.
    * `:max_described`: required; the most series the described set holds, about
      40 bytes each. A full set takes no more.

  Half of either limit of the cache starts a new generation and frees the one
  before the last, so it holds between half and all of a limit once it has filled
  up.
  """
  @spec new_memory(
          max_runs: pos_integer(),
          max_run_bytes: pos_integer(),
          max_described: pos_integer()
        ) :: memory()
  def new_memory(opts) do
    Native.new_memory(
      Keyword.fetch!(opts, :max_runs),
      Keyword.fetch!(opts, :max_run_bytes),
      Keyword.fetch!(opts, :max_described)
    )
  end

  @doc """
  The label runs and their bytes, and the described series, that a memory holds,
  and how many bodies were decoded with it.
  """
  @spec memory_stats(memory()) :: %{
          runs: non_neg_integer(),
          run_bytes: non_neg_integer(),
          described: non_neg_integer(),
          bodies: non_neg_integer()
        }
  def memory_stats(memory), do: Native.memory_stats(memory)

  @doc """
  Inflates and decodes a body.

  ## Options

    * `:max_bytes`: required; the most bytes the uncompressed protobuf may be.
  """
  @spec decode(memory(), binary(), RemoteWrite.encoding(), max_bytes: non_neg_integer()) ::
          {:ok, t()} | {:error, RemoteWrite.error() | Write.series_error()}
  def decode(memory, body, :zstd, opts) do
    with {:ok, protobuf} <- Zstd.decode(body, opts), do: decode(memory, protobuf, :identity, opts)
  end

  def decode(memory, body, encoding, opts) do
    case native(memory, body, encoding, Keyword.fetch!(opts, :max_bytes)) do
      {:ok, columns} -> {:ok, columns}
      :refused -> decode_in_elixir(body, encoding, opts)
    end
  end

  @doc """
  Puts the label rows of a body into the described set, once they are durable.

  Does nothing when the set was emptied, or a check of it began, after the body
  was decoded, because the rows may have gone to a table that is no longer there.
  A later body then lists them again, unless the check has found them.
  """
  @spec describe(memory(), t()) :: :ok
  def describe(_memory, %{label_rows: []}), do: :ok
  def describe(_memory, %{epoch: nil}), do: :ok

  def describe(memory, %{label_rows: label_rows, epoch: epoch}) do
    rows = for {until_ms, series, _name, _labels} <- label_rows, do: {series, until_ms}
    Native.describe(memory, epoch, rows)
  end

  @doc """
  Empties the described set: no label row is known to be durable any more.
  """
  @spec forget_described(memory()) :: :ok
  def forget_described(memory), do: Native.forget_described(memory)

  @doc """
  Begins a check of the described set against the label table, to be called
  before the table is read. Answers the epoch that ends it. A check that another
  one follows is over.
  """
  @spec begin_check(memory()) :: non_neg_integer()
  def begin_check(memory), do: Native.begin_check(memory)

  @doc """
  Ends the check of `epoch` when the table did not answer. The set stays.
  """
  @spec abandon_check(memory(), non_neg_integer()) :: :ok
  def abandon_check(memory, epoch), do: Native.abandon_check(memory, epoch)

  @doc """
  Ends the check of `epoch`: the described set becomes what the table held, one
  native 64-bit integer a row in `series` and in `until_ms`, and what
  `describe/2` added since `begin_check/1`.

  Answers false, and leaves the set alone, when it was emptied in between.
  Writers are held up for the exchange only, not while the new set is built.
  """
  @spec finish_check(memory(), non_neg_integer(), binary(), binary()) :: boolean()
  def finish_check(memory, epoch, series, until_ms),
    do: Native.finish_check(memory, epoch, series, until_ms)

  @spec native(memory(), binary(), :snappy | :identity, non_neg_integer()) ::
          {:ok, t()} | :refused
  defp native(memory, body, encoding, max_bytes) do
    Native.decode(memory, body, encoding, max_bytes)
  rescue
    error in ErlangError ->
      Logger.error("the native remote write decoder failed: #{Exception.message(error)}")
      :refused
  end

  @doc """
  What `decode/4` answers for a snappy or uncompressed body, without native code
  and without a memory: no series of the body is described yet.
  """
  @spec decode_in_elixir(binary(), :snappy | :identity, max_bytes: non_neg_integer()) ::
          {:ok, t()} | {:error, RemoteWrite.error() | Write.series_error()}
  def decode_in_elixir(body, encoding, opts) do
    empty = %{count: 0, series: <<>>, ts_us: <<>>, value: <<>>, label_rows: %{}}

    with {:ok, columns, dropped} <-
           RemoteWrite.reduce_body(body, encoding, empty, &append_series/2, opts) do
      label_rows =
        for {{series, until_ms}, {name, labels}} <- columns.label_rows,
            do: {until_ms, series, name, labels}

      {:ok, Map.merge(columns, %{label_rows: label_rows, dropped: dropped, epoch: nil})}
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
