defmodule SmolqueryVictoriaMetrics.RemoteWriteColumnsTest do
  @moduledoc """
  The native decoder against the Elixir one, on hand-made and random bodies, and
  what its series cache keeps, forgets and must not remember too early.
  """

  use ExUnit.Case, async: true

  import Smolquery.RemoteWriteBodies

  alias Smolquery.Snappy
  alias SmolqueryVictoriaMetrics.RemoteWriteColumns
  alias SmolqueryVictoriaMetrics.RemoteWriteColumns.Native
  alias SmolqueryVictoriaMetrics.Write

  @fixtures Path.expand("../support/fixtures/victoriametrics", __DIR__)
  @limit [max_bytes: 33_554_432]
  @now_ms 1_767_225_600_000
  @max_double 1.797_693_134_862_315_7e308

  defp cache(opts \\ []) do
    [max_entries: 10_000, max_bytes: 10_000_000]
    |> Keyword.merge(opts)
    |> RemoteWriteColumns.new_cache()
  end

  defp decode(cache, body, encoding \\ :identity),
    do: RemoteWriteColumns.decode(cache, body, encoding, @limit)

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

  defp assert_same(cache, body) do
    expected = RemoteWriteColumns.decode_in_elixir(body, :identity, @limit)

    case Native.decode(cache, body, :identity, @limit[:max_bytes]) do
      {:ok, decoded} ->
        assert columns({:ok, decoded}) == columns(expected)
        {:ok, %{new_series: all}} = expected
        assert Enum.all?(decoded.new_series, &(&1 in all))
        decoded

      :refused ->
        assert {:error, _reason} = expected
        assert decode(cache, body) == expected
        nil
    end
  end

  describe "decode/4" do
    test "packs the samples in the order sent and lists each new series once" do
      body =
        series([
          label("__name__", "up"),
          label("zone", "b"),
          label("job", "api"),
          sample(@now_ms, 1.0),
          sample(@now_ms + 1, -0.5)
        ]) <> one("down") <> one("down")

      assert {:ok, decoded} = decode(cache(), body)
      up = Write.fingerprint("up", [{"job", "api"}, {"zone", "b"}])
      down = Write.fingerprint("down", [{"job", "api"}])

      assert decoded.count == 4
      assert integers(decoded.series) == [up, up, down, down]

      assert integers(decoded.ts_us) ==
               Enum.map([0, 1, 0, 0], &((@now_ms + &1) * 1_000))

      assert floats(decoded.value) == [1.0, -0.5, 1.5, 1.5]

      assert decoded.new_series == [
               {up, "up", [{"job", "api"}, {"zone", "b"}]},
               {down, "down", [{"job", "api"}]}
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

      assert {:ok, decoded} = decode(cache(), body)
      assert floats(decoded.value) == [@max_double, -@max_double]
      assert decoded.dropped == %{nan: 1, exemplars: 1, histograms: 1, metadata: 1}
    end

    test "the order of labels, and samples between them, do not change the series" do
      name = label("__name__", "m")
      {job, zone, point} = {label("job", "api"), label("zone", "b"), sample(@now_ms, 1.0)}
      cache = cache()

      for fields <- [
            [name, job, zone, point],
            [zone, name, job, point],
            [point, name, job, zone],
            [name, point, job, point, zone],
            [name, job, label("empty", ""), zone, point]
          ] do
        decoded = assert_same(cache, series(fields))
        RemoteWriteColumns.remember(cache, decoded)
        assert %{new_series: []} = assert_same(cache, series(fields))
      end
    end

    test "a series whose labels start with those of the one expected is another series" do
      cache = cache()
      short = one("m", [{"a", "1"}])
      long = one("m", [{"a", "1"}, {"b", "2"}])

      RemoteWriteColumns.remember(cache, assert_same(cache, short <> short))

      assert %{new_series: [{_id, "m", [{"a", "1"}, {"b", "2"}]}]} =
               assert_same(cache, short <> long)
    end

    test "long labels take a two byte length" do
      long = String.duplicate("v", 300)
      cache = cache()
      body = one("m", [{"job", long}, {long, "x"}])

      RemoteWriteColumns.remember(cache, assert_same(cache, body))
      assert %{new_series: [], count: 1} = assert_same(cache, body)
    end

    test "a refusal reads as the Elixir decoder words it" do
      unnamed = series([label("job", "api"), sample(1, 1.0)])

      for {body, reason} <- [
            {unnamed, :unnamed_series},
            {one("m", [{"a", "1"}, {"a", "2"}]), {:duplicate_label, "m{a=\"1\",a=\"2\"}", "a"}},
            {series([label("__name__", "m"), sample(253_402_300_800_000, 1.0)]),
             {:invalid_timestamp, 253_402_300_800_000}}
          ] do
        assert decode(cache(), body) == {:error, reason}
        assert {:error, {:invalid_write_request, _message}} = decode(cache(), body <> <<0x0A, 9>>)
      end

      assert {:error, {:too_large, 4, 3}} =
               RemoteWriteColumns.decode(cache(), "abcd", :identity, max_bytes: 3)

      assert {:error, {:too_large, 4_294_967_295, 33_554_432}} =
               decode(cache(), <<0xFF, 0xFF, 0xFF, 0xFF, 0x0F, 0>>, :snappy)
    end

    test "a snappy, a zstd and an uncompressed body decode the same" do
      snappy = File.read!(Path.join(@fixtures, "write_snappy.bin"))
      {:ok, protobuf} = Snappy.decode(snappy)
      zstd = protobuf |> :zstd.compress() |> IO.iodata_to_binary()
      plain = columns(decode(cache(), protobuf))

      assert %{count: count} = plain
      assert count > 100
      assert columns(decode(cache(), snappy, :snappy)) == plain
      assert columns(decode(cache(), zstd, :zstd)) == plain
    end

    test "random bodies, ordinary, odd and damaged, decode as in Elixir" do
      :rand.seed(:exsss, 1)

      for opts <- [[], [max_entries: 6], [max_bytes: 1_500]] do
        cache = cache(opts)

        for _body <- 1..2_000 do
          body = random(Enum.random([0.0, 0.02, 0.1, 0.4]))
          body = if :rand.uniform(3) == 1, do: damage(body), else: body
          decoded = assert_same(cache, body)
          if decoded, do: RemoteWriteColumns.remember(cache, decoded)
        end
      end
    end

    test "processes that share a cache in constant turnover each get their own rows" do
      cache = cache(max_entries: 8)

      1..8
      |> Task.async_stream(fn seed ->
        :rand.seed(:exsss, seed)

        for _body <- 1..500 do
          decoded = assert_same(cache, random(0.0))
          RemoteWriteColumns.remember(cache, decoded)
        end
      end)
      |> Enum.each(fn result -> assert {:ok, _decoded} = result end)
    end
  end

  describe "remember/2" do
    test "a series is new until its body is remembered" do
      cache = cache()
      assert {:ok, first} = decode(cache, one("m"))
      assert {:ok, %{new_series: [_series]}} = decode(cache, one("m"))

      assert RemoteWriteColumns.remember(cache, first) == :ok
      assert {:ok, %{new_series: [], unsaved: nil} = again} = decode(cache, one("m"))
      assert again.series == first.series
      assert RemoteWriteColumns.remember(cache, again) == :ok
    end

    test "a series still written stays, one that stopped leaves" do
      cache = cache(max_entries: 10)
      save = fn body -> RemoteWriteColumns.remember(cache, elem(decode(cache, body), 1)) end
      save.(one("kept"))
      save.(one("stopped"))

      for index <- 1..30 do
        save.(one("short_lived_#{index}"))
        assert {:ok, %{new_series: []}} = decode(cache, one("kept"))
        assert RemoteWriteColumns.cache_stats(cache).entries <= 10
      end

      assert {:ok, %{new_series: [_series]}} = decode(cache, one("stopped"))
    end
  end

  describe "cache_stats/1" do
    test "counts entries and holds bytes under the limit" do
      cache = cache(max_bytes: 4_000)
      assert RemoteWriteColumns.cache_stats(cache) == %{entries: 0, bytes: 0}

      for index <- 1..100 do
        {:ok, decoded} = decode(cache, one("m#{index}"))
        RemoteWriteColumns.remember(cache, decoded)
        assert RemoteWriteColumns.cache_stats(cache).bytes <= 4_200
      end
    end
  end

  describe "decode_in_elixir/3" do
    test "answers the columns without a cache" do
      assert {:ok, %{count: 1, unsaved: nil, new_series: [{id, "m", [{"job", "api"}]}]} = decoded} =
               RemoteWriteColumns.decode_in_elixir(snappy(one("m")), :snappy, @limit)

      assert integers(decoded.series) == [id]
      assert integers(decoded.ts_us) == [@now_ms * 1_000]
      assert floats(decoded.value) == [1.5]
    end
  end
end
