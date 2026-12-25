defmodule SmolqueryVictoriaMetrics.RemoteWriteColumns.Native do
  @moduledoc """
  The Rust side of `SmolqueryVictoriaMetrics.RemoteWriteColumns`, in
  `native/remote_write`. Call it through that module.
  """

  use Rustler, otp_app: :smolquery, crate: "remote_write", mode: :release

  @doc """
  An empty series cache, bounded by entries and by bytes.
  """
  @spec new_cache(pos_integer(), pos_integer()) :: reference()
  def new_cache(_max_entries, _max_bytes), do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  The entries and bytes a cache holds.
  """
  @spec cache_stats(reference()) :: %{entries: non_neg_integer(), bytes: non_neg_integer()}
  def cache_stats(_cache), do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Decodes one body on a dirty CPU scheduler. `:refused` carries no reason.
  """
  @spec decode(reference(), binary(), :snappy | :identity, non_neg_integer()) ::
          {:ok, SmolqueryVictoriaMetrics.RemoteWriteColumns.t()} | :refused
  def decode(_cache, _body, _encoding, _max_bytes), do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Puts the runs of a decoded body into the cache.
  """
  @spec remember(reference(), reference()) :: :ok
  def remember(_cache, _unsaved), do: :erlang.nif_error(:nif_not_loaded)
end
