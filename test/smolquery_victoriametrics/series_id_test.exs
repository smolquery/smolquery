defmodule SmolqueryVictoriaMetrics.SeriesIdTest do
  use ExUnit.Case, async: true

  alias Smolquery.Engine
  alias SmolqueryVictoriaMetrics.SeriesId
  alias SmolqueryVictoriaMetrics.Write

  doctest SeriesId

  @hour 3_600_000
  @day 24 * @hour
  @t0 1_789_812_000_000

  @names ["up", "cpu_usage_user", "http_requests_total", "é", "", "a'b"]

  defp fingerprints(name),
    do: for(label <- 1..50, do: Write.fingerprint(name, [{"label", "#{label}"}]))

  describe "new/2" do
    test "keeps the low 56 bits of the fingerprint, under the first byte of the name's hash" do
      labels = [{"job", "a"}, {"instance", "b"}]

      <<_first::8, kept::56>> = <<Write.fingerprint("up", labels)::signed-64>>
      <<prefix::8, _rest::binary>> = :crypto.hash(:sha256, "up")

      assert <<SeriesId.new("up", labels)::signed-64>> == <<prefix::8, kept::56>>
    end

    test "does not depend on the order of the labels" do
      assert SeriesId.new("up", [{"job", "a"}, {"instance", "b"}]) ==
               SeriesId.new("up", [{"instance", "b"}, {"job", "a"}])
    end
  end

  test "range/1 holds every id of the metric and is one of 256 equal parts" do
    for name <- @names do
      {low, high} = SeriesId.range(name)
      assert high - low == Bitwise.bsl(1, 56) - 1

      for fingerprint <- fingerprints(name) do
        assert SeriesId.from_fingerprint(name, fingerprint) in low..high
      end
    end
  end

  test "sql/2 answers what from_fingerprint/2 does" do
    engine = :"series_id_#{:erlang.unique_integer([:positive])}"
    start_supervised!({Engine, name: engine})
    sql = "SELECT #{SeriesId.sql("$1::VARCHAR", "$2::BIGINT")}"
    edges = [0, -1, 9_223_372_036_854_775_807, -9_223_372_036_854_775_808]

    for name <- @names, fingerprint <- edges ++ fingerprints(name) do
      assert {:ok, %{rows: [[id]]}} = Engine.query(engine, sql, [name, fingerprint])
      assert id == SeriesId.from_fingerprint(name, fingerprint), "#{name} #{fingerprint}"
    end
  end

  describe "until/2" do
    test "is a whole hour of the id's own, later than the sample by a day at most" do
      for id <- [0, 23, 24, -1, -24, -25, 9_223_372_036_854_775_807],
          ts <- [0, 1, @t0, @t0 + 1, @t0 + @hour - 1, @t0 + 17 * @hour] do
        until = SeriesId.until(id, ts)

        assert until > ts
        assert until <= ts + @day
        assert rem(until, @hour) == 0
        assert Integer.mod(div(until, @hour), 24) == Integer.mod(id, 24)
      end
    end

    test "a sample exactly at the hour belongs to the next day" do
      boundary = SeriesId.until(7, @t0)

      assert SeriesId.until(7, boundary - 1) == boundary
      assert SeriesId.until(7, boundary) == boundary + @day
    end

    test "in the last day of a TIMESTAMP is its last millisecond" do
      last = 253_402_300_799_999
      assert SeriesId.until(0, last - @day) == last + 1 - @day
      for id <- 0..23, do: assert(SeriesId.until(id, last) == last)
    end
  end

  test "described/2 and listed/2 hold the row of every sample in the range" do
    for id <- 0..23, ts <- [@t0, @t0 + 30 * 60_000, @t0 + 2 * @hour] do
      until = SeriesId.until(id, ts)

      for bounds <- [SeriesId.described(@t0, ts), SeriesId.listed(@t0, ts)] do
        {after_ms, up_to_ms} = bounds
        assert until > after_ms and until <= up_to_ms
      end
    end

    assert {@t0, last} = SeriesId.described(@t0, 253_402_300_799_999)
    assert last == 253_402_300_799_999
    assert SeriesId.listed(@t0, last) == {@t0, last}
  end
end
