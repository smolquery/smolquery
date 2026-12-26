defmodule Smolquery.BufferService.HotManifest.BatchIds do
  @moduledoc """
  The idempotency keys of a micro-segment's batches, packed into one binary.

  A segment covers thousands of batches when many clients write small bodies,
  and each id is kept until the reaper drops the segment. As a list of strings
  the ids lie in the manifest's ETS row, and ETS copies all of them for every
  caller that reads the entry. A binary of more than 64 bytes lies outside of
  the row, and a read copies a reference to it.

  The binary is the JSON list of the ids, compressed with zstd. The manifest
  log wants that text, so a rewrite of the log decompresses it and encodes
  nothing. Measured with 1,000 ids of 64 hex characters: 35 bytes an id, against
  119 as a list.

  ## The packed form stays in the memory of a node

  The manifest log and a replicated entry carry the ids as a list of strings,
  which is what a node without this module reads too.

  ## The key an id is found by

  `key/2` is the first 128 bits of the SHA-256 over dataset, table and id. Two
  ids with the same key would lose a batch, because the second would be answered
  as a repeat of the first. A client picks its own ids, so the hash must be one
  that nobody can find such a pair for: with 128 bits of SHA-256 that takes about
  2^64 hashes. The table is part of the hash, so an id of one table never answers
  for another.
  """

  alias Smolquery.Segments.Store

  @compression %{compressionLevel: 1}
  @empty "[]" |> :zstd.compress(@compression) |> IO.iodata_to_binary()

  defstruct packed: @empty

  @opaque t :: %__MODULE__{packed: binary()}

  @typedoc "What a node finds an id by."
  @type key :: non_neg_integer()

  @doc """
  Packs a list of ids. Packed ids come back as they are.
  """
  @spec pack([String.t()] | t()) :: t()
  def pack(%__MODULE__{} = ids), do: ids
  def pack([]), do: %__MODULE__{}

  def pack(ids) when is_list(ids) do
    packed = ids |> JSON.encode!() |> :zstd.compress(@compression) |> IO.iodata_to_binary()

    %__MODULE__{packed: packed}
  end

  @doc """
  The ids as strings, in the order they were packed in.
  """
  @spec to_list([String.t()] | t()) :: [String.t()]
  def to_list(ids) when is_list(ids), do: ids

  def to_list(%__MODULE__{} = ids),
    do: ids |> to_json() |> IO.iodata_to_binary() |> JSON.decode!()

  @doc """
  The ids as a JSON list of strings.
  """
  @spec to_json(t()) :: iodata()
  def to_json(%__MODULE__{packed: packed}), do: :zstd.decompress(packed)

  @doc """
  The key of each id, as `key/2` makes it.
  """
  @spec keys(t(), Store.table_ref()) :: [key()]
  def keys(%__MODULE__{} = ids, table_ref) do
    prefix = table_prefix(table_ref)

    ids |> to_list() |> Enum.map(&digest(prefix, &1))
  end

  @doc """
  The key of one id of one table.
  """
  @spec key(Store.table_ref(), String.t()) :: key()
  def key(table_ref, id), do: table_ref |> table_prefix() |> digest(id)

  @spec table_prefix(Store.table_ref()) :: binary()
  defp table_prefix({dataset, table}),
    do: <<byte_size(dataset)::32, dataset::binary, byte_size(table)::32, table::binary>>

  @spec digest(binary(), String.t()) :: key()
  defp digest(prefix, id) do
    <<key::128, _rest::binary>> = :crypto.hash(:sha256, [prefix, id])

    key
  end

  defimpl JSON.Encoder do
    @spec encode(Smolquery.BufferService.HotManifest.BatchIds.t(), JSON.encoder()) :: iodata()
    def encode(ids, _encoder), do: @for.to_json(ids)
  end
end
