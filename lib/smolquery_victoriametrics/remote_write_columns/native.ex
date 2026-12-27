defmodule SmolqueryVictoriaMetrics.RemoteWriteColumns.Native do
  @moduledoc """
  The Rust side of `SmolqueryVictoriaMetrics.RemoteWriteColumns`, in
  `native/remote_write`. Call it through that module.
  """

  use Rustler, otp_app: :smolquery, crate: "remote_write", mode: :release

  @doc """
  An empty memory: a cache bounded by bytes, and a described set bounded by
  series.
  """
  @spec new_memory(pos_integer(), pos_integer()) :: reference()
  def new_memory(_max_run_bytes, _max_described), do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  What a memory holds.
  """
  @spec memory_stats(reference()) :: %{
          runs: non_neg_integer(),
          run_bytes: non_neg_integer(),
          described: non_neg_integer(),
          described_past: non_neg_integer()
        }
  def memory_stats(_memory), do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Decodes one body on a dirty CPU scheduler. A repeated label comes with the name
  of its series and the first labels of it, for `RemoteWriteColumns` to word.
  """
  @spec decode(reference(), binary(), :snappy | :identity, %{
          max_bytes: non_neg_integer(),
          max_samples: non_neg_integer(),
          max_label_bytes: non_neg_integer()
        }) ::
          {:ok, SmolqueryVictoriaMetrics.RemoteWriteColumns.t()}
          | {:error,
             SmolqueryVictoriaMetrics.RemoteWriteColumns.error()
             | {:duplicate_label, String.t(), [{String.t(), String.t()}], String.t()}}
  def decode(_memory, _body, _encoding, _limits), do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Puts label rows into the described set, unless it was emptied or a check of it
  began since `epoch`. They come as two columns of native 64-bit integers, the
  series and the `until` in milliseconds.
  """
  @spec describe(reference(), non_neg_integer(), binary(), binary()) :: :ok
  def describe(_memory, _epoch, _series, _until_ms), do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Empties the described set.
  """
  @spec forget_described(reference()) :: :ok
  def forget_described(_memory), do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Begins a check of the described set and answers its epoch.
  """
  @spec begin_check(reference()) :: non_neg_integer()
  def begin_check(_memory), do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Ends the check of `epoch` and keeps the set.
  """
  @spec abandon_check(reference(), non_neg_integer()) :: :ok
  def abandon_check(_memory, _epoch), do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  The rows that samples needed since the last check, by `until`, but the latest of
  each series with an `until` after the second argument and up to the third.
  """
  @spec rows_in_use(reference(), integer(), integer()) :: {binary(), binary()}
  def rows_in_use(_memory, _after_ms, _up_to_ms), do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Ends the check of `epoch` with the rows of the table, those of the present and
  the others, each as two columns of native 64-bit integers. False when the set
  was emptied since, or another check began.
  """
  @spec finish_check(
          reference(),
          non_neg_integer(),
          {binary(), binary()},
          {binary(), binary()}
        ) :: boolean()
  def finish_check(_memory, _epoch, _present, _others),
    do: :erlang.nif_error(:nif_not_loaded)
end
