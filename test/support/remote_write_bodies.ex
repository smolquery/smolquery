defmodule Smolquery.RemoteWriteBodies do
  @moduledoc """
  Hand-encoded `prometheus.WriteRequest` bodies, ordinary and odd, for the tests
  that hold `SmolqueryVictoriaMetrics.RemoteWriteColumns` to the Elixir decoder.
  """

  import Bitwise

  @special_bits [
    0x7FF8_0000_0000_0001,
    0x7FF0_0000_0000_0002,
    0xFFF8_0000_0000_0000,
    0x7FF0_0000_0000_0000,
    0xFFF0_0000_0000_0000,
    0x8000_0000_0000_0000,
    0x0000_0000_0000_0001,
    0
  ]

  @odd_timestamps [
    0,
    -1,
    -1_000,
    -377_705_116_800_000,
    253_402_300_799_999,
    -377_705_116_800_001,
    253_402_300_800_000,
    9_223_372_036_854_775_807,
    -9_223_372_036_854_775_808
  ]

  @doc "An unsigned varint; a negative integer is written as its two's complement."
  @spec varint(integer()) :: binary()
  def varint(value) when value < 0, do: varint(value + (1 <<< 64))
  def varint(value) when value < 0x80, do: <<value>>
  def varint(value), do: <<1::1, value &&& 0x7F::7, varint(value >>> 7)::binary>>

  @doc "A length-delimited field."
  @spec bytes(pos_integer(), binary()) :: binary()
  def bytes(field, value), do: varint(field <<< 3 ||| 2) <> varint(byte_size(value)) <> value

  @doc "A varint field."
  @spec integer(pos_integer(), integer()) :: binary()
  def integer(field, value), do: varint(field <<< 3) <> varint(value)

  @doc "A fixed 64-bit field."
  @spec fixed64(pos_integer(), non_neg_integer()) :: binary()
  def fixed64(field, bits), do: varint(field <<< 3 ||| 1) <> <<bits::little-64>>

  @doc "A label field of a series."
  @spec label(binary(), binary()) :: binary()
  def label(name, value), do: bytes(1, bytes(1, name) <> bytes(2, value))

  @doc "A sample field of a series; the value is a float or its 64 bits."
  @spec sample(integer(), float() | non_neg_integer()) :: binary()
  def sample(timestamp_ms, value) when is_float(value) do
    <<bits::64>> = <<value::float-64>>
    sample(timestamp_ms, bits)
  end

  def sample(timestamp_ms, bits), do: bytes(2, fixed64(1, bits) <> integer(2, timestamp_ms))

  @doc "A series field of a request, of already encoded fields."
  @spec series(iodata()) :: binary()
  def series(fields), do: bytes(1, IO.iodata_to_binary(fields))

  @doc "A snappy block of literals."
  @spec snappy(binary()) :: binary()
  def snappy(protobuf) do
    literals =
      for <<chunk::binary-size(50) <- protobuf>>, into: <<>>, do: <<49 <<< 2, chunk::binary>>

    tail = binary_part(protobuf, byte_size(protobuf), -rem(byte_size(protobuf), 50))
    last = if tail == "", do: "", else: <<(byte_size(tail) - 1) <<< 2, tail::binary>>
    varint(byte_size(protobuf)) <> literals <> last
  end

  @doc """
  A random body of up to eight series out of a small pool, drawn from the
  process' `:rand` state. `oddness` is the share of fields that are not what a
  sender usually writes: odd values, odd orders, unknown fields, refusals.
  """
  @spec random(float()) :: binary()
  def random(oddness) do
    for _series <- 1..:rand.uniform(8), into: <<>> do
      if odd?(oddness / 4), do: noise(), else: random_series(oddness)
    end
  end

  @doc "`body` with one byte changed, its end cut off, or a few bytes put in."
  @spec damage(binary()) :: binary()
  def damage(<<>>), do: <<:rand.uniform(255)>>

  def damage(body) do
    at = :rand.uniform(byte_size(body)) - 1
    <<before::binary-size(^at), byte, rest::binary>> = body

    case :rand.uniform(3) do
      1 -> <<before::binary, bxor(byte, 1 <<< (:rand.uniform(8) - 1)), rest::binary>>
      2 -> before
      3 -> <<before::binary, :rand.bytes(:rand.uniform(12))::binary, byte, rest::binary>>
    end
  end

  @spec random_series(float()) :: binary()
  defp random_series(oddness) do
    index = :rand.uniform(12)
    long = String.duplicate("long-", 26 + index)

    labels = [
      label("__name__", "metric_#{rem(index, 3)}"),
      label("instance", "host-#{index}:9100"),
      label("job", if(rem(index, 4) == 0, do: long, else: "node")),
      label("zone", "ünïcode-#{index}")
    ]

    labels = if odd?(oddness), do: labels ++ [odd_label(long)], else: labels
    labels = if odd?(oddness), do: Enum.shuffle(labels), else: labels
    labels = if odd?(oddness / 8), do: tl(labels), else: labels

    samples = for _sample <- 1..:rand.uniform(4), do: random_sample(oddness)
    samples = if odd?(oddness), do: [noise() | samples], else: samples
    samples = if odd?(oddness / 4), do: [], else: samples

    fields = labels ++ samples
    fields = if odd?(oddness), do: Enum.shuffle(fields), else: fields
    series(fields)
  end

  @spec odd_label(String.t()) :: binary()
  defp odd_label(long) do
    Enum.random([
      label("empty", ""),
      label("", ""),
      label("", "unnamed"),
      label(long, "v"),
      label("job", "again"),
      label("job", ""),
      label("__name__", "again"),
      label("__name__", ""),
      label("broken", <<0xC3>>),
      label(<<0xFF>>, "v"),
      bytes(1, bytes(2, "value first") <> bytes(1, "swapped")),
      bytes(1, integer(9, 300) <> bytes(1, "extra") <> bytes(2, "value") <> fixed64(7, 1)),
      bytes(1, bytes(1, "only_name")),
      bytes(1, <<>>),
      <<0x8A, 0x00>> <> varint(9) <> bytes(1, "a") <> bytes(2, "long"),
      <<0x0A, 0x86, 0x00>> <> bytes(1, "b") <> bytes(2, "c")
    ])
  end

  @spec random_sample(float()) :: binary()
  defp random_sample(oddness) do
    timestamp_ms = 1_767_225_600_000 + 10_000 * :rand.uniform(3)

    cond do
      not odd?(oddness) ->
        sample(timestamp_ms, 100 * :rand.uniform())

      odd?(0.1) ->
        sample(Enum.random(@odd_timestamps), Enum.random(@special_bits))

      true ->
        Enum.random([
          sample(timestamp_ms, Enum.random(@special_bits)),
          bytes(2, integer(2, timestamp_ms)),
          bytes(2, fixed64(1, 1)),
          bytes(2, <<>>),
          bytes(2, integer(2, timestamp_ms) <> integer(5, 7) <> fixed64(1, 5)),
          bytes(2, integer(1, 1) <> integer(2, 5) <> integer(2, timestamp_ms))
        ])
    end
  end

  @spec noise() :: binary()
  defp noise do
    Enum.random([
      bytes(3, "exemplar or metadata"),
      bytes(4, "histogram"),
      bytes(11, "unknown"),
      integer(9, 1 <<< 40),
      fixed64(10, 1),
      varint(12 <<< 3 ||| 5) <> <<7::little-32>>,
      integer(1, 1),
      integer(2, 5)
    ])
  end

  @spec odd?(float()) :: boolean()
  defp odd?(share), do: :rand.uniform() < share
end
