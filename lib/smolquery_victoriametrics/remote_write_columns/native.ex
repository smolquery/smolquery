defmodule SmolqueryVictoriaMetrics.RemoteWriteColumns.Native do
  @moduledoc """
  The Rust side of `SmolqueryVictoriaMetrics.RemoteWriteColumns`, in
  `native/remote_write`. Call it through that module.
  """

  use Rustler, otp_app: :smolquery, crate: "remote_write", mode: :release

  @doc """
  An empty memory: a cache bounded by runs and by bytes, and a described set
  bounded by series.
  """
  @spec new_memory(pos_integer(), pos_integer(), pos_integer()) :: reference()
  def new_memory(_max_runs, _max_run_bytes, _max_described),
    do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  What a memory holds.
  """
  @spec memory_stats(reference()) :: %{
          runs: non_neg_integer(),
          run_bytes: non_neg_integer(),
          described: non_neg_integer()
        }
  def memory_stats(_memory), do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Decodes one body on a dirty CPU scheduler. `:refused` carries no reason.
  """
  @spec decode(reference(), binary(), :snappy | :identity, non_neg_integer()) ::
          {:ok, SmolqueryVictoriaMetrics.RemoteWriteColumns.t()} | :refused
  def decode(_memory, _body, _encoding, _max_bytes), do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Puts label rows, each a series and its `until` in milliseconds, into the
  described set, unless it was emptied since `epoch`.
  """
  @spec describe(reference(), non_neg_integer(), [{integer(), integer()}]) :: :ok
  def describe(_memory, _epoch, _rows), do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Empties the described set.
  """
  @spec forget_described(reference()) :: :ok
  def forget_described(_memory), do: :erlang.nif_error(:nif_not_loaded)
end
