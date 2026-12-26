defmodule SmolqueryVictoriaMetrics.SeriesId do
  @moduledoc """
  The id of a series in `metrics.samples_points` and `metrics.samples_series`,
  and the hour at which its label row is written again.

  ## The id

      | 8 bits                             | 56 bits                                     |
      | the first byte of SHA-256 of the   | the low 56 bits of the fingerprint of the   |
      | metric name                        | name and the labels (`Write.fingerprint/2`) |

  read as one signed 64-bit integer. `metrics.samples_points` is clustered by
  `series, ts`, so the samples of one metric lie together, and a query for one
  metric reads `range/1` of the ids.

  `metrics.samples` holds the whole fingerprint. `from_fingerprint/2` makes the
  id of it, given the name, and `sql/2` is the same in SQL, which is how a
  query over both tables sees one series and not two. It hashes the name, so a
  query computes it once for each series.

  ## The hour

  `until/2` is the first whole UTC hour after a sample whose hour of the day is
  the id modulo 24. The label row that `until` stands in speaks for the
  48 hours before it, so a series writes its labels about once a day, and the
  series of a node do it in 24 groups instead of all at midnight.
  `described/2` and `listed/2` are the bounds on `until` for a time range.
  """

  alias SmolqueryVictoriaMetrics.Write

  @name_bits 8
  @series_bits 56
  @series_mask Bitwise.bsl(1, @series_bits) - 1
  @prefix_size Bitwise.bsl(1, @series_bits)
  @half Bitwise.bsl(1, @name_bits - 1)
  @prefixes Bitwise.bsl(1, @name_bits)

  @hour_ms 3_600_000
  @day_ms 24 * @hour_ms
  @last_ms 253_402_300_799_999

  @doc """
  The id of the series with this metric name and these other labels, in any
  order.
  """
  @spec new(String.t(), [{String.t(), String.t()}]) :: integer()
  def new(name, labels), do: from_fingerprint(name, Write.fingerprint(name, labels))

  @doc """
  The id of the series of metric `name` that `metrics.samples` holds under
  `fingerprint`.
  """
  @spec from_fingerprint(String.t(), integer()) :: integer()
  def from_fingerprint(name, fingerprint) do
    <<_replaced::bitstring-size(@name_bits), rest::bitstring>> = <<fingerprint::signed-64>>
    <<id::signed-64>> = <<prefix(name)::bitstring, rest::bitstring>>
    id
  end

  @doc """
  The lowest and the highest id a series of metric `name` can have.
  """
  @spec range(String.t()) :: {integer(), integer()}
  def range(name) do
    <<low::signed-64>> = <<prefix(name)::bitstring, 0::size(@series_bits)>>
    {low, low + @series_mask}
  end

  @doc """
  `from_fingerprint/2` as a SQL expression over the SQL expressions `name` and
  `fingerprint`.
  """
  @spec sql(String.t(), String.t()) :: String.t()
  def sql(name, fingerprint) do
    "((('0x' || left(sha256(#{name}), 2))::BIGINT + #{@half}) % #{@prefixes} - #{@half}) * " <>
      "#{@prefix_size} + (#{fingerprint} & #{@series_mask})"
  end

  @doc """
  The `until` of the label row that a sample of series `id` at `ts_ms` needs,
  in milliseconds: later than the sample, by a day at most. In the last day
  that a `TIMESTAMP` holds it is the last millisecond.

      iex> SmolqueryVictoriaMetrics.SeriesId.until(25, 0)
      3_600_000
      iex> SmolqueryVictoriaMetrics.SeriesId.until(25, 3_600_000)
      90_000_000
  """
  @spec until(integer(), integer()) :: integer()
  def until(id, ts_ms) do
    offset = Integer.mod(id, 24) * @hour_ms
    min(ts_ms + @day_ms - Integer.mod(ts_ms - offset, @day_ms), @last_ms)
  end

  @doc """
  The bounds on `until` of the label rows that describe the samples in
  `[from_ms, to_ms]`: greater than the first, at most the second.
  """
  @spec described(integer(), integer()) :: {integer(), integer()}
  def described(from_ms, to_ms), do: {from_ms, min(to_ms + 2 * @day_ms, @last_ms)}

  @doc """
  The bounds on `until` of the label rows written for samples in
  `[from_ms, to_ms]`, for a list of labels or series: greater than the first,
  at most the second. A sample more than a day older than the row that
  describes it is not found by them.
  """
  @spec listed(integer(), integer()) :: {integer(), integer()}
  def listed(from_ms, to_ms), do: {from_ms, min(to_ms + @day_ms, @last_ms)}

  @spec prefix(String.t()) :: bitstring()
  defp prefix(name) do
    <<prefix::bitstring-size(@name_bits), _rest::bitstring>> = :crypto.hash(:sha256, name)
    prefix
  end
end
