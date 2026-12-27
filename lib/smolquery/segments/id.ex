defmodule Smolquery.Segments.Id do
  @moduledoc """
  ULIDs for segment filenames.

  A segment's id is its identity everywhere: the filename on disk, the path
  registered in the catalog, and the key a hot manifest entry is retired by.
  ULIDs suit that better than random ids — the 48-bit millisecond prefix makes
  a directory listing chronological, which is what retention, GC, and
  debugging all want, and the 80 random bits keep ids unique across buffer
  nodes without coordination.

  Ids sort chronologically to the millisecond; within a millisecond the random
  tail decides, so ordering is not strictly monotonic.
  """

  import Bitwise

  @alphabet ~c"0123456789ABCDEFGHJKMNPQRSTVWXYZ"
  @symbols List.to_tuple(@alphabet)
  @values @alphabet |> Enum.with_index() |> Map.new()
  @encoded_length 26
  @random_bits 80
  @max_timestamp (1 <<< 48) - 1

  @doc """
  A new ULID, stamped with the current time.
  """
  @spec generate() :: String.t()
  def generate, do: generate(System.system_time(:millisecond))

  @doc """
  A new ULID stamped with `timestamp` in milliseconds since the Unix epoch.

  A timestamp must fit the 48-bit ULID prefix; one that does not is refused
  rather than silently truncated into a different id.
  """
  @spec generate(non_neg_integer()) :: String.t()
  def generate(timestamp)
      when is_integer(timestamp) and timestamp >= 0 and timestamp <= @max_timestamp do
    <<value::128>> = <<timestamp::48, :crypto.strong_rand_bytes(10)::binary>>

    from_integer(value)
  end

  @doc """
  A ULID derived from `timestamp` and `seed` rather than from randomness.

  Same inputs, same id — which is what lets a sealed segment be named before it
  is written and named identically by a retry. The 80 random bits become 80 bits
  of SHA-256 over `seed`, so the result is still a well-formed ULID and still
  sorts by `timestamp`; only its uniqueness argument changes, from randomness to
  the caller's promise that distinct outputs get distinct seeds.

  Not a substitute for `generate/0`: an id that a caller can predict is exactly
  wrong for a micro-segment, where two writers must never collide.

  A timestamp past the 48-bit prefix is refused rather than truncated — a
  truncating input would let two distinct inputs share an id, which is exactly
  the collision this function's contract rules out.
  """
  @spec derive(non_neg_integer(), iodata()) :: String.t()
  def derive(timestamp, seed)
      when is_integer(timestamp) and timestamp >= 0 and timestamp <= @max_timestamp do
    <<random::size(@random_bits), _rest::bits>> = :crypto.hash(:sha256, seed)
    <<value::128>> = <<timestamp::48, random::size(@random_bits)>>

    from_integer(value)
  end

  @doc """
  The millisecond timestamp a ULID was stamped with.
  """
  @spec timestamp(term()) :: {:ok, non_neg_integer()} | :error
  def timestamp(id) do
    with {:ok, value} <- to_integer(id) do
      <<timestamp::48, _random::size(@random_bits)>> = <<value::128>>

      {:ok, timestamp}
    end
  end

  @doc """
  Whether `id` is a well-formed ULID.
  """
  @spec valid?(term()) :: boolean()
  def valid?(id) do
    match?({:ok, _value}, to_integer(id))
  end

  @doc """
  The ULID whose 128 bits are `value`.
  """
  @spec from_integer(non_neg_integer()) :: String.t()
  def from_integer(value) when is_integer(value) and value >= 0 and value < 1 <<< 128 do
    {symbols, _remaining} =
      Enum.map_reduce(1..@encoded_length, value, fn _index, remaining ->
        {elem(@symbols, remaining &&& 31), remaining >>> 5}
      end)

    symbols |> Enum.reverse() |> List.to_string()
  end

  @doc """
  The 128 bits of a ULID as an integer, which takes half the memory of the
  string.
  """
  @spec to_integer(term()) :: {:ok, non_neg_integer()} | :error
  def to_integer(id) when is_binary(id) and byte_size(id) == @encoded_length do
    decoded =
      Enum.reduce_while(String.to_charlist(id), 0, fn symbol, acc ->
        case Map.fetch(@values, symbol) do
          {:ok, value} -> {:cont, (acc <<< 5) + value}
          :error -> {:halt, :error}
        end
      end)

    case decoded do
      :error -> :error
      value when value < 1 <<< 128 -> {:ok, value}
      _overflow -> :error
    end
  end

  def to_integer(_id), do: :error
end
