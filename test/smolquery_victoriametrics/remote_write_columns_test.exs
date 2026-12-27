defmodule SmolqueryVictoriaMetrics.RemoteWriteColumnsTest do
  @moduledoc """
  The native decoder against the Elixir one, on hand-made and random bodies, and
  which label rows it lists: against a plain model of the described set, over
  random times, failed writes and dropped tables.
  """

  use ExUnit.Case, async: true

  import Bitwise
  import ExUnit.CaptureLog
  import Smolquery.RemoteWriteBodies

  alias Smolquery.RemoteWriteColumnsInElixir
  alias Smolquery.Snappy
  alias SmolqueryVictoriaMetrics.RemoteWriteColumns
  alias SmolqueryVictoriaMetrics.SeriesId
  alias SmolqueryVictoriaMetrics.Write

  @fixtures Path.expand("../support/fixtures/victoriametrics", __DIR__)
  @limit [max_bytes: 33_554_432]
  @now_ms 1_767_225_600_000
  @hour 3_600_000
  @day 24 * @hour
  @max_double 1.797_693_134_862_315_7e308

  defp memory(opts \\ []) do
    [max_run_bytes: 10_000_000, max_described: 10_000]
    |> Keyword.merge(opts)
    |> RemoteWriteColumns.new_memory()
  end

  defp decode(memory, body, encoding \\ :identity, limits \\ @limit) do
    with {:ok, decoded} <- RemoteWriteColumns.decode(memory, body, encoding, limits) do
      rows = RemoteWriteColumnsInElixir.rows(decoded)
      assert decoded.label_rows.ndjson == RemoteWriteColumnsInElixir.ndjson(rows)
      assert decoded.label_rows.first == List.first(rows)
      assert decoded.label_rows.count == length(rows)
      {:ok, Map.put(decoded, :rows, rows)}
    end
  end

  defp describe!(memory, body) do
    {:ok, decoded} = decode(memory, body)
    :ok = RemoteWriteColumns.describe(memory, decoded)
    decoded
  end

  defp integers(packed), do: for(<<value::little-signed-64 <- packed>>, do: value)
  defp floats(packed), do: for(<<value::little-float-64 <- packed>>, do: value)

  defp columns({:ok, columns}), do: Map.take(columns, [:count, :series, :ts_us, :value, :dropped])
  defp columns({:error, reason}), do: {:error, reason}

  defp one(name, labels \\ [{"job", "api"}]) do
    series([
      label("__name__", name),
      Enum.map(labels, fn {label, value} -> label(label, value) end),
      sample(@now_ms, 1.5)
    ])
  end

  defp up(times, labels \\ [{"job", "a"}]) do
    series([
      label("__name__", "up"),
      Enum.map(labels, fn {label, value} -> label(label, value) end),
      Enum.map(times, &sample(&1, 1.0))
    ])
  end

  defp untils({:ok, decoded}), do: untils(decoded)

  defp untils(%{rows: rows}),
    do: for({until_ms, _series, _name, _labels} <- rows, do: until_ms)

  defp row_count(decoded), do: decoded |> untils() |> length()

  defp assert_same(memory, body) do
    expected = RemoteWriteColumnsInElixir.decode(body, :identity, @limit)

    case decode(memory, body) do
      {:ok, decoded} ->
        assert columns({:ok, decoded}) == columns(expected)
        {:ok, %{rows: every_row}} = expected
        assert decoded.rows -- every_row == []
        decoded

      refused ->
        assert refused == expected
        nil
    end
  end

  describe "decode/4" do
    test "packs the samples in the order sent and lists a label row once" do
      body =
        series([
          label("__name__", "up"),
          label("zone", "b"),
          label("job", "api"),
          sample(@now_ms, 1.0),
          sample(@now_ms + 1, -0.5)
        ]) <> one("down") <> one("down")

      assert {:ok, decoded} = decode(memory(), body)
      up = SeriesId.new("up", [{"job", "api"}, {"zone", "b"}])
      down = SeriesId.new("down", [{"job", "api"}])

      assert decoded.count == 4
      assert integers(decoded.series) == [up, up, down, down]

      assert integers(decoded.ts_us) ==
               Enum.map([0, 1, 0, 0], &((@now_ms + &1) * 1_000))

      assert floats(decoded.value) == [1.0, -0.5, 1.5, 1.5]

      assert decoded.rows == [
               {SeriesId.until(up, @now_ms), up, "up", [{"job", "api"}, {"zone", "b"}]},
               {SeriesId.until(down, @now_ms), down, "down", [{"job", "api"}]}
             ]
    end

    test "NaN is dropped and counted, infinities are the largest finite doubles" do
      body =
        series([
          label("__name__", "m"),
          sample(1, 0x7FF8_0000_0000_0001),
          sample(2, 0x7FF0_0000_0000_0000),
          sample(3, 0xFFF0_0000_0000_0000),
          bytes(3, "exemplar"),
          bytes(4, "histogram")
        ]) <> bytes(3, "metadata")

      assert {:ok, decoded} = decode(memory(), body)
      assert floats(decoded.value) == [@max_double, -@max_double]
      assert decoded.dropped == %{nan: 1, exemplars: 1, histograms: 1, metadata: 1}
    end

    test "the order of labels, and samples between them, do not change the series" do
      name = label("__name__", "m")
      {job, zone, point} = {label("job", "api"), label("zone", "b"), sample(@now_ms, 1.0)}
      memory = memory()

      for fields <- [
            [name, job, zone, point],
            [zone, name, job, point],
            [point, name, job, zone],
            [name, point, job, point, zone],
            [name, job, label("empty", ""), zone, point]
          ] do
        decoded = assert_same(memory, series(fields))
        RemoteWriteColumns.describe(memory, decoded)
        assert %{rows: []} = assert_same(memory, series(fields))
      end
    end

    test "a series whose labels start with those of the one expected is another series" do
      memory = memory()
      short = one("m", [{"a", "1"}])
      long = one("m", [{"a", "1"}, {"b", "2"}])

      RemoteWriteColumns.describe(memory, assert_same(memory, short <> short))

      assert %{rows: [{_until, _id, "m", [{"a", "1"}, {"b", "2"}]}]} =
               assert_same(memory, short <> long)
    end

    test "long labels take a two byte length" do
      long = String.duplicate("v", 300)
      memory = memory()
      body = one("m", [{"job", long}, {long, "x"}])

      RemoteWriteColumns.describe(memory, assert_same(memory, body))
      assert %{rows: [], count: 1} = assert_same(memory, body)
    end

    test "a refusal reads as the Elixir decoder words it" do
      unnamed = series([label("job", "api"), sample(1, 1.0)])

      for {body, reason} <- [
            {unnamed, :unnamed_series},
            {one("m", [{"a", "1"}, {"a", "2"}]), {:duplicate_label, "m{a=\"1\",a=\"2\"}", "a"}},
            {series([label("__name__", "m"), sample(253_402_300_800_000, 1.0)]),
             {:invalid_timestamp, 253_402_300_800_000}}
          ] do
        assert decode(memory(), body) == {:error, reason}

        assert {:error, {:invalid_write_request, _message}} =
                 decode(memory(), body <> <<0x0A, 9>>)
      end

      assert {:error, {:too_large, 4, 3}} =
               RemoteWriteColumns.decode(memory(), "abcd", :identity, max_bytes: 3)

      assert {:error, {:too_large, 4_294_967_295, 33_554_432}} =
               decode(memory(), <<0xFF, 0xFF, 0xFF, 0xFF, 0x0F, 0>>, :snappy)
    end

    test "a snappy, a zstd and an uncompressed body decode the same" do
      snappy = File.read!(Path.join(@fixtures, "write_snappy.bin"))
      {:ok, protobuf} = Snappy.decode(snappy)
      zstd = protobuf |> :zstd.compress() |> IO.iodata_to_binary()
      plain = columns(decode(memory(), protobuf))

      assert %{count: count} = plain
      assert count > 100
      assert columns(decode(memory(), snappy, :snappy)) == plain
      assert columns(decode(memory(), zstd, :zstd)) == plain
    end

    test "random bodies, ordinary, odd and damaged, decode as in Elixir" do
      :rand.seed(:exsss, 1)

      for opts <- [[], [max_run_bytes: 500], [max_run_bytes: 1_500], [max_described: 3]] do
        memory = memory(opts)

        for _body <- 1..2_000 do
          body = random(Enum.random([0.0, 0.02, 0.1, 0.4]))
          body = if :rand.uniform(3) == 1, do: damage(body), else: body
          decoded = assert_same(memory, body)
          if decoded, do: RemoteWriteColumns.describe(memory, decoded)
        end
      end
    end

    test "random names and labels get the id of SeriesId.new/2, from either decoder" do
      :rand.seed(:exsss, 2)
      memory = memory()

      for _body <- 1..1_000 do
        name = random_text()

        others =
          for index <- 1..:rand.uniform(6), do: {random_text() <> "#{index}", random_text()}

        fields = Enum.shuffle([{"__name__", name} | others])

        body =
          series(Enum.map(fields, fn {key, value} -> label(key, value) end) ++ [sample(1, 1.0)])

        id = SeriesId.new(name, others)

        assert {:ok, natively} = decode(memory, body)
        assert {:ok, in_elixir} = RemoteWriteColumnsInElixir.decode(body, :identity, @limit)
        assert integers(natively.series) == [id]
        assert natively.rows == [{SeriesId.until(id, 1), id, name, Enum.sort(others)}]
        assert natively.rows == in_elixir.rows
      end
    end

    defp random_text do
      letters = ~c"abcXYZ019_:/=\",{}'\\ \n\0" ++ [?é, ?ї, ?漢, 0x1F600]
      for _letter <- 1..:rand.uniform(12), into: "", do: <<Enum.random(letters)::utf8>>
    end

    test "processes that share a cache in constant turnover each get their own rows" do
      memory = memory(max_run_bytes: 700)

      1..8
      |> Task.async_stream(fn seed ->
        :rand.seed(:exsss, seed)

        for _body <- 1..500 do
          decoded = assert_same(memory, random(0.0))
          RemoteWriteColumns.describe(memory, decoded)
        end
      end)
      |> Enum.each(fn result -> assert {:ok, _decoded} = result end)
    end
  end

  describe "a refused body" do
    defp without_snappy_text({:error, {:invalid_snappy, text}}) when is_binary(text),
      do: {:error, :invalid_snappy}

    defp without_snappy_text(decoded), do: columns(decoded)

    defp assert_same_block(memory, block) do
      expected =
        block |> RemoteWriteColumnsInElixir.decode(:snappy, @limit) |> without_snappy_text()

      assert without_snappy_text(decode(memory, block, :snappy)) == expected
      expected
    end

    defp random_element do
      case :rand.uniform(4) do
        1 -> <<4 <<< 2, :rand.bytes(5)::binary>>
        2 -> <<60 <<< 2, 2, :rand.bytes(3)::binary>>
        3 -> <<Enum.random(0..255), :rand.bytes(:rand.uniform(4))::binary>>
        4 -> <<3 <<< 2 ||| 2, :rand.uniform(6) - 1, 0>>
      end
    end

    test "that is a damaged snappy block is one for Smolquery.Snappy too" do
      :rand.seed(:exsss, 5)
      memory = memory()
      whole = File.read!(Path.join(@fixtures, "write_snappy.bin"))

      damaged = for _ <- 1..300, do: assert_same_block(memory, damage(whole))

      for _block <- 1..5_000 do
        elements = for _ <- 1..:rand.uniform(5), into: "", do: random_element()
        assert_same_block(memory, varint(:rand.uniform(20)) <> elements)
      end

      for block <- ["", <<0x80>>, <<0>>, <<0xFF, 0xFF, 0xFF, 0xFF, 0x1F, 0>>],
          do: assert_same_block(memory, block)

      assert {:error, :invalid_snappy} in damaged

      assert decode(memory, <<9, 0, "a">>, :snappy) ==
               {:error,
                {:invalid_snappy,
                 "snappy: corrupt input (header mismatch; expected 9 decompressed bytes but got 1)"}}
    end

    test "names a repeated label with the first 100 of its series" do
      labels = for index <- 1..150, do: {"l#{index}", "v"}
      body = one("m", labels ++ [{"l1", "again"}])

      assert {:error, {:duplicate_label, series, "l1"}} = decode(memory(), body)
      assert String.starts_with?(series, ~s(m{l1="v",l2="v",))
      assert String.ends_with?(series, ~s(,l100="v"}))
    end

    test "leaves the memory as it was" do
      memory = memory()
      before = RemoteWriteColumns.memory_stats(memory)
      assert {:error, _reason} = decode(memory, one("m") <> <<0x0A, 9>>)
      assert RemoteWriteColumns.memory_stats(memory) == before
    end
  end

  describe "the samples of a body" do
    @present_ms 1_798_290_000_000

    test "are at most one for each 8 bytes it may be" do
      name = label("__name__", "m")
      body = fn count -> series([name, :binary.copy(bytes(2, ""), count)]) end

      assert {:ok, %{count: 1_000}} =
               RemoteWriteColumns.decode(memory(), body.(1_000), :identity, max_bytes: 8_007)

      for encoded <- [body.(1_001), body.(1_001) <> <<0x0A, 9>>, one("n") <> body.(1_000)],
          do:
            assert(
              RemoteWriteColumns.decode(memory(), encoded, :identity, max_bytes: 8_007) ==
                {:error, {:too_many_samples, 1_000}}
            )
    end

    test "are at most as many as the caller takes" do
      body = series([label("__name__", "m"), :binary.copy(bytes(2, ""), 11)])

      for {most, answer} <- [{10, {:error, {:too_many_samples, 10}}}, {11, :ok}, {5_000, :ok}] do
        decoded =
          RemoteWriteColumns.decode(memory(), body, :identity, max_bytes: 800, max_samples: most)

        assert decoded == answer or match?({:ok, %{count: 11}}, decoded)
      end
    end

    test "do not count when they are NaN" do
      nan = sample(@now_ms, 0x7FF8_0000_0000_0001)
      body = series([label("__name__", "m"), :binary.copy(nan, 50), sample(@now_ms, 1.0)])

      assert {:ok, %{count: 1, dropped: %{nan: 50}}} =
               RemoteWriteColumns.decode(memory(), body, :identity, max_bytes: 2_000)
    end

    test "fit when the body is full of the shortest ones with a present time" do
      shortest = bytes(2, integer(2, @present_ms))
      assert byte_size(shortest) == 9
      body = series([label("__name__", "m"), :binary.copy(shortest, 10_000)])

      assert {:ok, %{count: 10_000}} =
               RemoteWriteColumns.decode(memory(), body, :identity, max_bytes: byte_size(body))
    end
  end

  describe "the label rows as NDJSON" do
    @code_points [0..127, 0x80..0x7FF, 0x800..0xD7FF, 0xE000..0xFFFF, 0x10000..0x10FFFF]
    @first_ms -377_705_116_800_000
    @last_ms 253_402_300_799_999

    defp random_unicode do
      for _character <- 1..:rand.uniform(12),
          do: <<Enum.random(Enum.random(@code_points))::utf8>>,
          into: ""
    end

    test "are what Elixir writes, whatever is in the labels" do
      :rand.seed(:exsss, 21)
      every_ascii = for byte <- 0..127, do: <<byte>>, into: ""

      for others <- [
            [],
            [{"a", every_ascii}],
            [{every_ascii, "b"}, {"c", "\u2028\u2029\uFEFF"}]
            | for(
                _ <- 1..2_000,
                do: for(n <- 1..3, do: {"#{n}" <> random_unicode(), random_unicode()})
              )
          ] do
        name = random_unicode()

        assert {:ok, %{rows: [{_until, _id, ^name, sorted}]}} =
                 decode(memory(), one(name, others))

        assert sorted == Enum.sort(others)
      end
    end

    test "are what Elixir writes, whatever the time is" do
      :rand.seed(:exsss, 22)

      at_borders =
        for year <- [-9999, -401, -400, -1, 0, 1, 1600, 1900, 1970, 2000, 2100, 9999],
            {month, day} <- [{1, 1}, {2, 28}, {3, 1}, {12, 31}] do
          noon = DateTime.new!(Date.new!(year, month, day), ~T[12:00:00.000])
          DateTime.to_unix(noon, :millisecond)
        end

      anywhere = for _time <- 1..5_000, do: Enum.random(@first_ms..@last_ms)
      times = Enum.uniq([@first_ms, @last_ms | at_borders ++ anywhere])
      assert row_count(decode(memory(), up(times))) >= length(times) - 5
    end

    test "take no more bytes than they may" do
      body = up(for day <- 1..10, do: @now_ms - day * @day)
      {:ok, %{rows: [_ | _], label_rows: %{ndjson: ndjson}}} = decode(memory(), body)
      exactly = byte_size(ndjson)
      limited = &decode(memory(), body, :identity, max_bytes: 10_000, max_label_bytes: &1)

      assert {:ok, _decoded} = limited.(exactly)

      for fewer <- [exactly - 1, 1, 0],
          do: assert(limited.(fewer) == {:error, {:too_many_label_bytes, fewer}})

      memory = memory()
      too_few = [max_bytes: 10_000, max_label_bytes: exactly - 1]
      describe!(memory, up([@now_ms - @day]))
      assert {:ok, _described_in_part} = decode(memory, body, :identity, too_few)
    end

    test "fit when each series needs one row, down to the shortest series" do
      for {count, fields} <- [
            {1, fn _index -> [label("__name__", "m"), bytes(2, integer(2, @now_ms))] end},
            {500, fn index -> [label("__name__", "m#{index}"), sample(@now_ms, 1.0)] end},
            {500,
             fn index ->
               [
                 label("__name__", "http_requests_total"),
                 for(n <- 1..30, do: label("label_#{n}", "value-#{n}-of-#{index}")),
                 sample(@now_ms, 1.0)
               ]
             end}
          ] do
        body = for index <- 1..count, into: "", do: series(fields.(index))

        assert {:ok, %{label_rows: %{count: ^count}}} =
                 decode(memory(), body, :identity, max_bytes: byte_size(body))
      end
    end

    test "of a series with a long label and many days are refused before they are all counted" do
      labels = [{"big", String.duplicate("x", 1_000_000)}]
      body = up(for(day <- 1..50_000, do: @now_ms - day * @day), labels)

      assert {:error, {:too_many_label_bytes, 64_000_000}} =
               decode(memory(), body, :identity, @limit ++ [max_label_bytes: 64_000_000])
    end
  end

  describe "a cache" do
    @seed_of_a_known_hash 0xC0AC_29B7_C97C_50DD

    defp crafted_runs(seed) do
      for index <- 1..8_000, into: "" do
        value = <<index::64, 0::size(40)-unit(8), seed::little-64, 0::size(228)-unit(8)>>
        series([label("__name__", value)])
      end
    end

    defp microseconds(body) do
      times =
        for _round <- 1..3 do
          memory = memory()
          {us, {:error, _not_text}} = :timer.tc(fn -> decode(memory, body) end)
          us
        end

      Enum.min(times)
    end

    test "is not slowed down by runs that share a hash under a known seed" do
      crafted = microseconds(crafted_runs(@seed_of_a_known_hash))
      assert crafted < 10 * microseconds(crafted_runs(@seed_of_a_known_hash + 1)) + 1_000
    end
  end

  test "a native call that fails is logged and answered, and not tried again in Elixir" do
    log =
      capture_log(fn ->
        assert {:error, {:decoder_failed, message}} = decode(make_ref(), one("m"))
        assert message =~ "argument"

        assert {500, "internal", text, nil} =
                 Write.failure({:error, {:decoder_failed, message}}, nil)

        assert text =~ "the decoder failed"
      end)

    assert log =~ "the native remote write decoder failed"
  end

  describe "the label rows of a body" do
    test "are listed until they are described" do
      memory = memory()
      assert {:ok, first} = decode(memory, one("m"))
      assert {:ok, %{rows: [row]}} = decode(memory, one("m"))
      assert first.rows == [row]

      assert RemoteWriteColumns.describe(memory, first) == :ok
      assert {:ok, %{rows: []} = again} = decode(memory, one("m"))
      assert again.series == first.series
      assert RemoteWriteColumns.describe(memory, again) == :ok
    end

    test "are due at the until of the series, and for a sample 48 hours before it" do
      memory = memory()
      until = SeriesId.until(SeriesId.new("up", [{"job", "a"}]), @now_ms)
      assert untils(describe!(memory, up([@now_ms]))) == [until]

      for time_ms <- [until - 1, until - 2 * @day],
          do: assert(untils(decode(memory, up([time_ms]))) == [])

      assert untils(decode(memory, up([until]))) == [until + @day]
      assert untils(decode(memory, up([until - 2 * @day - 1]))) == [until - 2 * @day]
    end

    test "of a body that crosses the until of its series are two" do
      memory = memory()
      until = SeriesId.until(SeriesId.new("up", [{"job", "a"}]), @now_ms)

      assert untils(decode(memory, up([until - 1, until]))) == [until, until + @day]
      assert untils(decode(memory, up([until - 1]) <> up([until]))) == [until, until + @day]

      describe!(memory, up([until - 1]))
      assert untils(decode(memory, up([until - 1, until, until + 1]))) == [until + @day]
    end

    test "are none for a series whose samples are all NaN" do
      stale = series([label("__name__", "m"), sample(@now_ms, 0x7FF8_0000_0000_0001)])
      memory = memory()

      assert {:ok, %{count: 0, rows: [], dropped: %{nan: 1}}} = decode(memory, stale)
      assert RemoteWriteColumns.memory_stats(memory).described == 0
    end

    test "of a sender of history are listed once" do
      memory = memory()
      describe!(memory, up([@now_ms]))
      days = for ago <- 3..7, do: @now_ms - 2 * ago * @day

      assert row_count(describe!(memory, up(days))) == 5
      assert %{described: 1, described_past: 5} = RemoteWriteColumns.memory_stats(memory)

      assert untils(decode(memory, up([@now_ms | days]))) == []
      assert untils(decode(memory, up(days) <> up([@now_ms]))) == []
      assert untils(decode(memory, up([@now_ms - 7 * @day]))) == []
      assert [_other] = untils(decode(memory, up([hd(days)], [{"job", "b"}])))
      assert [_until] = untils(decode(memory, up([@now_ms - 20 * @day | days])))
    end

    test "are known to be there when a later until of the series follows" do
      memory = memory()
      future = @now_ms + 30 * @day
      describe!(memory, up([@now_ms - 5 * @day]))
      describe!(memory, up([@now_ms]))
      describe!(memory, up([future]))

      assert untils(decode(memory, up([@now_ms - 5 * @day, @now_ms, future]))) == []
    end
  end

  describe "the past rows" do
    defp past(memory), do: RemoteWriteColumns.memory_stats(memory).described_past

    defp history(days), do: up(for(ago <- days, do: @now_ms - 2 * ago * @day))

    test "are never more than the described set may hold, and start again when they are" do
      memory = memory(max_described: 5)
      describe!(memory, up([@now_ms]))
      describe!(memory, history(3..7))
      assert past(memory) == 5
      assert untils(decode(memory, history(3..7))) == []

      describe!(memory, history([8]))
      assert past(memory) == 1
      assert untils(decode(memory, history([8]))) == []
      assert row_count(describe!(memory, history(3..6))) == 4
      assert past(memory) == 5
    end

    test "stay when a full set gets one of them again" do
      memory = memory(max_described: 5)
      describe!(memory, up([@now_ms]))
      {:ok, slow} = decode(memory, history([3]))
      describe!(memory, history(3..7))
      :ok = RemoteWriteColumns.describe(memory, slow)

      assert past(memory) == 5
      assert untils(decode(memory, history(3..7))) == []
    end

    test "are empty after the set is" do
      memory = memory()
      describe!(memory, up([@now_ms]) <> history(3..7))
      :ok = RemoteWriteColumns.forget_described(memory)

      assert past(memory) == 0
      assert row_count(decode(memory, history(3..7))) == 5
    end
  end

  describe "the 48 hour rule against a plain model" do
    @jobs for job <- 1..6, do: [{"job", "#{job}"}]

    defp speaks_for?(until_ms, time_ms),
      do: until_ms - 2 * @day <= time_ms and time_ms < until_ms

    defp random_time(id, now_ms) do
      until = SeriesId.until(id, now_ms)

      case :rand.uniform(10) do
        1 -> until + :rand.uniform(3) - 2
        2 -> until - 2 * @day + :rand.uniform(3) - 2
        3 -> now_ms - :rand.uniform(6 * @day)
        4 -> now_ms + :rand.uniform(3 * @day)
        5 -> -:rand.uniform(400 * @day)
        _recent -> now_ms - :rand.uniform(@hour)
      end
    end

    defp random_body(now_ms) do
      Enum.map(1..:rand.uniform(8), fn _series ->
        labels = Enum.random(@jobs)
        id = SeriesId.new("up", labels)
        {id, labels, for(_sample <- 1..:rand.uniform(4), do: random_time(id, now_ms))}
      end)
    end

    defp encoded(body),
      do: for({_id, labels, times} <- body, into: "", do: up(times, labels))

    defp random_step(memory, now_ms, written, bounded?) do
      body = random_body(now_ms)
      {:ok, decoded} = decode(memory, encoded(body))
      samples = for {id, _labels, times} <- body, time_ms <- times, do: {id, time_ms}
      listed = for {until_ms, id, _name, _labels} <- decoded.rows, do: {id, until_ms}
      assert Enum.uniq(listed) == listed

      durable = MapSet.union(written, MapSet.new(listed))
      for sample <- samples, do: assert(described?(durable, sample))

      if not bounded?, do: assert(listed -- due(written, samples) == [])

      memory
      |> outcome(decoded, :rand.uniform(20))
      |> model(written, durable)
    end

    defp described?(rows, {id, time_ms}),
      do:
        Enum.any?(rows, fn {row_id, until_ms} ->
          row_id == id and speaks_for?(until_ms, time_ms)
        end)

    defp due(written, samples) do
      for {id, time_ms} = sample <- samples,
          not described?(written, sample),
          uniq: true,
          do: {id, SeriesId.until(id, time_ms)}
    end

    defp latest({id, until_ms}, known), do: Map.update(known, id, until_ms, &max(&1, until_ms))

    defp outcome(memory, decoded, 1) do
      :ok = RemoteWriteColumns.forget_described(memory)
      :ok = RemoteWriteColumns.describe(memory, decoded)
      :table_dropped
    end

    defp outcome(_memory, _decoded, drawn) when drawn <= 5, do: :failed

    defp outcome(memory, decoded, _drawn) do
      :ok = RemoteWriteColumns.describe(memory, decoded)
      :written
    end

    defp model(:table_dropped, _before, _durable), do: MapSet.new()
    defp model(:failed, before, _durable), do: before
    defp model(:written, _before, durable), do: durable

    for {name, opts} <- [
          {"with room for every series", []},
          {"with a cache in constant turnover", [max_run_bytes: 350]},
          {"with a described set that is full", [max_described: 2]},
          {"with past rows in constant turnover", [max_described: length(@jobs)]}
        ] do
      test "every sample has a row in the table, and no row is listed without need, #{name}" do
        :rand.seed(:exsss, 3)
        opts = unquote(opts)
        memory = memory(opts)
        bounded? = Keyword.has_key?(opts, :max_described)

        Enum.reduce(1..3_000, MapSet.new(), fn step, written ->
          random_step(memory, @now_ms + step * div(@hour, 10), written, bounded?)
        end)
      end
    end
  end

  describe "forget_described/1" do
    test "has every row listed again, and keeps the ids" do
      memory = memory()
      first = describe!(memory, one("m"))
      assert %{runs: 1, described: 1} = RemoteWriteColumns.memory_stats(memory)

      assert RemoteWriteColumns.forget_described(memory) == :ok
      assert %{runs: 1, described: 0} = RemoteWriteColumns.memory_stats(memory)
      assert {:ok, %{rows: rows}} = decode(memory, one("m"))
      assert rows == first.rows
    end

    test "a body decoded before it describes nothing after it" do
      memory = memory()
      {:ok, before} = decode(memory, one("m"))
      :ok = RemoteWriteColumns.forget_described(memory)
      :ok = RemoteWriteColumns.describe(memory, before)

      assert {:ok, %{rows: [_row]}} = decode(memory, one("m"))
    end
  end

  describe "a check of the described set" do
    defp packed(integers), do: for(value <- integers, into: "", do: <<value::native-signed-64>>)

    defp finish(memory, epoch, present, others \\ []) do
      RemoteWriteColumns.finish_check(memory, epoch, table_rows(present), table_rows(others))
    end

    defp table_rows(rows) do
      {series, untils} = Enum.unzip(rows)
      {packed(series), packed(untils)}
    end

    defp in_use(memory, now_ms \\ @now_ms) do
      {series, until_ms} =
        RemoteWriteColumns.rows_in_use(memory, SeriesId.described(now_ms, now_ms))

      Enum.zip(unpacked(series), unpacked(until_ms))
    end

    defp unpacked(column), do: for(<<value::native-signed-64 <- column>>, do: value)

    defp by_until(rows), do: Enum.sort_by(rows, fn {series, until_ms} -> {until_ms, series} end)

    defp rows(%{rows: rows}),
      do: for({until_ms, series, _name, _labels} <- rows, do: {series, until_ms})

    test "leaves the series of this node that the table holds, and no others" do
      memory = memory()
      kept = describe!(memory, one("kept"))
      describe!(memory, one("lost"))
      {:ok, other} = decode(memory, one("of_another_node"))

      epoch = RemoteWriteColumns.begin_check(memory)
      assert finish(memory, epoch, rows(kept) ++ rows(other))

      assert %{described: 1} = RemoteWriteColumns.memory_stats(memory)
      assert {:ok, %{rows: []}} = decode(memory, one("kept"))

      for absent <- ["lost", "of_another_node"],
          do: assert({:ok, %{rows: [{_, _, ^absent, _}]}} = decode(memory, one(absent)))
    end

    test "keeps a row of a body decoded after it began, which the read has missed" do
      for described_before_the_end? <- [true, false] do
        memory = memory()
        epoch = RemoteWriteColumns.begin_check(memory)
        {:ok, body} = decode(memory, one("m"))

        if described_before_the_end?, do: RemoteWriteColumns.describe(memory, body)
        assert finish(memory, epoch, [])
        if not described_before_the_end?, do: RemoteWriteColumns.describe(memory, body)

        assert {:ok, %{rows: []}} = decode(memory, one("m"))
      end
    end

    test "takes no claim of a body decoded before it began, during it or after it" do
      for described_before_the_end? <- [true, false] do
        memory = memory()
        {:ok, slow} = decode(memory, one("m"))
        describe!(memory, one("m"))
        epoch = RemoteWriteColumns.begin_check(memory)

        if described_before_the_end?, do: RemoteWriteColumns.describe(memory, slow)
        assert finish(memory, epoch, [])
        if not described_before_the_end?, do: RemoteWriteColumns.describe(memory, slow)

        assert {:ok, %{rows: [_row]}} = decode(memory, one("m"))
      end
    end

    test "leaves the set alone when the table did not answer, and while it is read" do
      memory = memory()
      describe!(memory, one("m"))
      epoch = RemoteWriteColumns.begin_check(memory)
      assert {:ok, %{rows: []}} = decode(memory, one("m"))

      assert RemoteWriteColumns.abandon_check(memory, epoch) == :ok
      assert {:ok, %{rows: []}} = decode(memory, one("m"))
      refute finish(memory, epoch, [])
      assert {:ok, %{rows: []}} = decode(memory, one("m"))
    end

    test "is over when the set was emptied, or another check began" do
      memory = memory()
      {:ok, body} = decode(memory, one("m"))
      emptied = RemoteWriteColumns.begin_check(memory)
      :ok = RemoteWriteColumns.forget_described(memory)
      refute finish(memory, emptied, rows(body))
      assert %{described: 0} = RemoteWriteColumns.memory_stats(memory)

      describe!(memory, one("m"))
      first = RemoteWriteColumns.begin_check(memory)
      second = RemoteWriteColumns.begin_check(memory)
      refute finish(memory, first, rows(body))
      assert RemoteWriteColumns.abandon_check(memory, first) == :ok
      assert finish(memory, second, rows(body))
      assert %{described: 1} = RemoteWriteColumns.memory_stats(memory)
    end

    test "drops the past rows that the table has lost, but not those of a later body" do
      memory = memory()
      present = describe!(memory, up([@now_ms]))
      old = rows(describe!(memory, history(3..5)))
      {:ok, slow} = decode(memory, history([6]))

      epoch = RemoteWriteColumns.begin_check(memory)
      assert in_use(memory) == by_until(old)
      assert untils(decode(memory, history(3..5))) == []
      :ok = RemoteWriteColumns.describe(memory, slow)
      describe!(memory, history([7]))
      assert finish(memory, epoch, rows(present), tl(old))

      assert past(memory) == 3
      assert row_count(decode(memory, up([@now_ms]) <> history(3..7))) == 2
    end

    test "keeps the rows of a sender of history, and only while it needs them" do
      for live? <- [true, false] do
        memory = memory()
        present = if live?, do: rows(describe!(memory, up([@now_ms]))), else: []
        old = rows(describe!(memory, history(3..5)))

        for _check <- 1..3 do
          assert untils(decode(memory, history(3..5))) == []
          epoch = RemoteWriteColumns.begin_check(memory)
          assert in_use(memory) == by_until(old)
          assert finish(memory, epoch, present, old)
        end

        assert untils(decode(memory, history([4]))) == []
        epoch = RemoteWriteColumns.begin_check(memory)
        assert finish(memory, epoch, present, old)
        assert untils(decode(memory, history(3..5))) |> length() == 2

        for _check <- 1..2 do
          epoch = RemoteWriteColumns.begin_check(memory)
          assert finish(memory, epoch, present, old)
        end

        assert in_use(memory) == []
        assert %{described_past: 0} = stats = RemoteWriteColumns.memory_stats(memory)
        assert stats.described == length(present)
      end
    end

    test "takes only the rows of other times that this node needed" do
      memory = memory()
      old = rows(describe!(memory, history([3])))
      {:ok, other} = decode(memory, up([@now_ms - 6 * @day], [{"job", "of_another_node"}]))
      [{series, until_ms}] = old

      epoch = RemoteWriteColumns.begin_check(memory)
      assert finish(memory, epoch, [], old ++ rows(other) ++ [{series, until_ms - @day}])
      assert %{described: 1, described_past: 0} = RemoteWriteColumns.memory_stats(memory)
      assert untils(decode(memory, history([3]))) == []
    end

    test "knows a row in use again when the sender stays with labels that are read each time" do
      memory = memory(max_run_bytes: 1)
      old = rows(describe!(memory, history(3..5)))

      for _check <- 1..3 do
        assert untils(decode(memory, history(3..5))) == []
        epoch = RemoteWriteColumns.begin_check(memory)
        assert in_use(memory) == by_until(old)
        assert finish(memory, epoch, [], old)
      end
    end

    test "asks for the rows in use that a read of the present does not tell about" do
      memory = memory()
      {after_ms, up_to_ms} = SeriesId.described(@now_ms, @now_ms)

      for {series, until_ms, asked?} <- [
            {1, after_ms, true},
            {2, after_ms + 1, false},
            {3, up_to_ms, false},
            {4, up_to_ms + 1, true},
            {5, 1, true}
          ] do
        :ok = add(memory, [{series, until_ms}])
        assert {series, until_ms} in in_use(memory) == asked?
      end

      :ok = add(memory, [{3, after_ms + 1}, {3, 7}])
      asked = [{5, 1}, {3, 7}, {1, after_ms}, {3, after_ms + 1}, {4, up_to_ms + 1}]
      assert in_use(memory) == asked

      epoch = RemoteWriteColumns.begin_check(memory)
      assert in_use(memory) == asked
      assert finish(memory, epoch, [{2, after_ms + 1}, {3, up_to_ms}], tl(asked))
      assert in_use(memory) == []
      assert %{described: 4, described_past: 2} = RemoteWriteColumns.memory_stats(memory)
    end

    defp add(memory, rows) do
      {series, until_ms} = table_rows(rows)

      RemoteWriteColumns.describe(memory, %{
        label_rows: %{count: length(rows), series: series, until_ms: until_ms},
        epoch: 0
      })
    end

    test "keeps many rows that arrive while it runs" do
      memory = memory()
      epoch = RemoteWriteColumns.begin_check(memory)
      body = for index <- 1..5_000, into: "", do: one("m#{index}")
      describe!(memory, body)

      assert finish(memory, epoch, [])
      assert %{described: 5_000} = RemoteWriteColumns.memory_stats(memory)
      assert {:ok, %{rows: []}} = decode(memory, body)
    end

    test "leaves room for new series of this node, however many the other nodes write" do
      memory = memory(max_described: 100)
      own = for index <- 1..50, into: "", do: one("own#{index}")
      written = describe!(memory, own)
      others = for series <- 1..10_000, do: {series, @now_ms + @hour}

      epoch = RemoteWriteColumns.begin_check(memory)
      assert finish(memory, epoch, others ++ rows(written))
      assert %{described: 50} = RemoteWriteColumns.memory_stats(memory)

      all = own <> for index <- 51..100, into: "", do: one("own#{index}")
      describe!(memory, all)
      assert {:ok, %{rows: []}} = decode(memory, all)
    end

    test "columns that do not belong together are refused" do
      memory = memory()
      epoch = RemoteWriteColumns.begin_check(memory)

      for wrong <- [{packed([1]), ""}, {"1", "1"}],
          {present, others} <- [{wrong, {"", ""}}, {{"", ""}, wrong}],
          do:
            assert_raise(ArgumentError, fn ->
              RemoteWriteColumns.finish_check(memory, epoch, present, others)
            end)
    end

    defp read(table, now_ms, asked) do
      {after_ms, up_to_ms} = SeriesId.described(now_ms, now_ms)
      present = Enum.filter(table, fn {_, until} -> until > after_ms and until <= up_to_ms end)
      {present |> Enum.reduce(%{}, &latest/2) |> Map.to_list(), answered(table, asked)}
    end

    defp answered(table, asked) do
      held = Enum.filter(asked, &(&1 in table))
      if :rand.uniform(4) == 1, do: Enum.take_random(held, div(length(held), 2)), else: held
    end

    defp event(model, :decode, now_ms) do
      body = random_body(now_ms)
      {:ok, decoded} = decode(model.memory, encoded(body))
      listed = MapSet.new(rows(decoded))

      if not model.lost? do
        rows = MapSet.union(model.table, listed)

        for {id, _labels, times} <- body,
            time_ms <- times,
            do: assert(described?(rows, {id, time_ms}))
      end

      %{model | in_flight: [{:decoded, decoded} | model.in_flight]}
    end

    defp event(%{in_flight: []} = model, :advance, _now_ms), do: model

    defp event(model, :advance, _now_ms) do
      {body, others} = List.pop_at(model.in_flight, :rand.uniform(length(model.in_flight)) - 1)

      case body do
        {:decoded, decoded} ->
          table = MapSet.union(model.table, MapSet.new(rows(decoded)))
          %{model | table: table, in_flight: [{:written, decoded} | others]}

        {:written, decoded} ->
          :ok = RemoteWriteColumns.describe(model.memory, decoded)
          %{model | in_flight: others}
      end
    end

    defp event(model, :lose, _now_ms) do
      table = MapSet.filter(model.table, fn _row -> :rand.uniform(3) == 1 end)
      %{model | table: table, lost?: true, lost_since_begin?: true}
    end

    defp event(%{check: nil} = model, :check, now_ms) do
      epoch = RemoteWriteColumns.begin_check(model.memory)
      asked = in_use(model.memory, now_ms)
      at_the_start = read(model.table, now_ms, asked)
      %{model | check: {epoch, now_ms, asked, at_the_start}, lost_since_begin?: false}
    end

    defp event(%{check: {epoch, began_ms, asked, at_the_start}} = model, :check, _now_ms) do
      {present, others} =
        if :rand.uniform(2) == 1, do: at_the_start, else: read(model.table, began_ms, asked)

      assert finish(model.memory, epoch, present, others)
      %{model | check: nil, lost?: model.lost_since_begin?}
    end

    test "after it, no sample is taken for described that is not, whatever was lost before" do
      :rand.seed(:exsss, 4)

      events =
        List.duplicate(:decode, 6) ++ List.duplicate(:advance, 12) ++ [:lose, :check, :check]

      model = %{
        memory: memory(),
        table: MapSet.new(),
        in_flight: [],
        check: nil,
        lost?: false,
        lost_since_begin?: false
      }

      Enum.reduce(1..30_000, model, fn step, model ->
        event(model, Enum.random(events), @now_ms + step * div(@hour, 40))
      end)
    end
  end

  describe "memory_stats/1" do
    test "counts runs and holds their bytes under the limit" do
      memory = memory(max_run_bytes: 4_000)

      assert RemoteWriteColumns.memory_stats(memory) == %{
               runs: 0,
               run_bytes: 0,
               described: 0,
               described_past: 0
             }

      for index <- 1..100 do
        describe!(memory, one("m#{index}"))
        assert RemoteWriteColumns.memory_stats(memory).run_bytes <= 4_200
      end
    end

    test "a series still written keeps its run, and a run that is gone needs no label row" do
      memory = memory(max_run_bytes: 1_000)
      describe!(memory, one("stopped"))

      for index <- 1..30 do
        describe!(memory, one("short_lived_#{index}"))
        assert RemoteWriteColumns.memory_stats(memory).runs < 20
      end

      assert %{described: 31} = RemoteWriteColumns.memory_stats(memory)
      assert {:ok, %{rows: []}} = decode(memory, one("stopped"))
    end

    test "a full described set lists the rows it has no room for with every body" do
      memory = memory(max_described: 1)
      describe!(memory, one("first"))

      for _body <- 1..3 do
        assert %{rows: [{_until, _id, "second", _labels}]} =
                 describe!(memory, one("first") <> one("second"))
      end

      assert RemoteWriteColumns.memory_stats(memory).described == 1
    end
  end
end
