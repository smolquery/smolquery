defmodule Smolquery.StorageService.MergePackedTest.CopyingStore do
  @moduledoc """
  A local store that is read like one of objects: `fetch/3` makes a copy. It
  calls the function it is given before each copy, with the path of the copy.
  """

  @behaviour Smolquery.Segments.Store

  alias Smolquery.Segments.Store

  @spec new(Store.t(), (Path.t() -> :ok | {:error, term()})) :: Store.t()
  def new(inner, before), do: %Store{impl: __MODULE__, config: {inner, before}}

  @impl Store
  def put({inner, _before}, key, encoder), do: Store.put(inner, key, encoder)

  @impl Store
  def location({inner, _before}, key), do: Store.location(inner, key)

  @impl Store
  def fetch(_config, location, into) when location == into, do: {:error, :same_file}

  def fetch({_inner, before}, location, into) do
    with :ok <- before.(into),
         {:ok, _bytes} <- File.copy(location, into),
         do: {:ok, into}
  end

  @impl Store
  def list({inner, _before}, prefix), do: Store.list(inner, prefix)

  @impl Store
  def delete({inner, _before}, key), do: Store.delete(inner, key)

  @impl Store
  def shared?(_config), do: true

  @impl Store
  def sweep_staging({inner, _before}, age_ms), do: Store.sweep_staging(inner, age_ms)
end

defmodule Smolquery.StorageService.MergePackedTest do
  @moduledoc """
  `Merge.compact/5` of a table whose columns can all be packed, so
  `Smolquery.StorageService.PackedMerge` writes it.

  The measure is what DuckDB makes of the same files. A second table differs in
  one thing, a column that may be null, and that sends it to DuckDB.
  """

  use ExUnit.Case, async: true

  alias Smolquery.Catalog
  alias Smolquery.Catalog.DuckLake
  alias Smolquery.Engine
  alias Smolquery.Schema
  alias Smolquery.Schema.Field
  alias Smolquery.Segments.ColumnarWriter
  alias Smolquery.Segments.Id
  alias Smolquery.Segments.Store
  alias Smolquery.StorageService.Merge
  alias Smolquery.StorageService.MergePackedTest.CopyingStore
  alias Smolquery.StorageService.Runtime
  alias Smolquery.StorageService.Scheduler.Failure
  alias Smolquery.Test.PackedSegment
  alias Smolquery.Test.SegmentServer

  @moduletag :tmp_dir

  @packed {"metrics", "samples_points"}
  @by_duckdb {"metrics", "samples_nullable"}
  @ids "{series: 1, ts: 2, value: 3}"
  @key "01KYWPEEGAM8FQVQS5S2QF26W0"
  @other_key "01KYWPEEGAM8FQVQS5S2QF26W1"

  setup context do
    storage = :"merge_packed_#{System.unique_integer([:positive])}"

    start_supervised!(
      {DuckLake,
       name: Runtime.catalog_engine(storage),
       metadata: "sqlite:#{Path.join(context.tmp_dir, "catalog.sqlite")}",
       data_path: Path.join(context.tmp_dir, "ducklake")}
    )

    catalog = DuckLake.new(engine: Runtime.catalog_engine(storage))
    :ok = Catalog.create_dataset(catalog, "metrics")

    for {table, nullable} <- [{@packed, false}, {@by_duckdb, true}] do
      fields = [
        Field.new!("series", :int64, nullable: false),
        Field.new!("ts", :timestamp, nullable: false),
        Field.new!("value", :float64, nullable: nullable)
      ]

      :ok = Catalog.create_table(catalog, table, Schema.new!(fields))
      :ok = Catalog.put_clustering(catalog, table, ["series", "ts"])
    end

    start_supervised!({Engine, name: Runtime.engine(storage)}, id: Runtime.engine(storage))

    runtime =
      Runtime.new(
        name: storage,
        dir: Path.join(context.tmp_dir, "sealed"),
        catalog: catalog,
        seal_row_group_size: 102_400
      )

    on_exit(fn -> Merge.clear_scratch(runtime) end)
    %{runtime: runtime}
  end

  test "gives the file that DuckDB gives, whoever wrote the inputs", context do
    nullable = duckdb_file(context, "nullable", rows(1..90_000, 3), "ROW_GROUP_SIZE 20000")

    renamed =
      duckdb_file(
        context,
        "renamed",
        "SELECT value AS old_value, 'gone' AS dropped, ts AS value, series AS old_series " <>
          "FROM (#{rows(1..50_000, 7)})",
        "COMPRESSION GZIP",
        "{old_value: 3, dropped: 9, value: 2, old_series: 1}"
      )

    packed = packed_file(context, "packed", for(row <- 1..5_000, do: {rem(row, 40), row, row}))
    {:ok, sealed} = compact(context.runtime, @packed, @other_key, [nullable, packed])
    assert writer(context, sealed) == "smolquery packed seal"

    inputs = [renamed, Store.location(context.runtime.store, sealed.key), packed]

    {:ok, merged} = compact(context.runtime, @packed, @key, inputs)
    {:ok, reference} = compact(context.runtime, @by_duckdb, @key, inputs)

    assert writer(context, merged) == "smolquery packed seal"
    assert writer(context, reference) =~ "DuckDB"
    assert merged.row_count == 150_000
    assert merged.id == reference.id
    assert missing(context, merged, reference) == 0
    assert missing(context, reference, merged) == 0
    assert out_of_order(context, merged) == 0
    assert layout(context, merged) == layout(context, reference)
    assert left_behind(context) == []
  end

  test "keeps every bit of a value, and the ends of the integers and times", context do
    bits = [
      0x7FF8000000000000,
      0x7FF00000DEADBEEF,
      0xFFF8000000000001,
      0x7FF0000000000000,
      0xFFF0000000000000,
      0x8000000000000000,
      0
    ]

    {least, greatest} = {-9_223_372_036_854_775_808, 9_223_372_036_854_775_807}

    first =
      packed_file(context, "first", [
        {greatest, greatest - 1, 1},
        {5, 6, Enum.at(bits, 6)},
        {5, 4, Enum.at(bits, 4)},
        {5, 2, Enum.at(bits, 2)},
        {5, 0, Enum.at(bits, 0)}
      ])

    second =
      packed_file(context, "second", [
        {least, 2 - greatest, 2},
        {5, 5, Enum.at(bits, 5)},
        {5, 3, Enum.at(bits, 3)},
        {5, 1, Enum.at(bits, 1)}
      ])

    runtime = %{context.runtime | compression: :uncompressed}
    assert {:ok, merged} = compact(runtime, @packed, @key, [first, second])

    in_order = for value <- [2 | bits] ++ [1], into: <<>>, do: <<value::little-64>>
    assert :binary.match(File.read!(location(context, merged)), in_order) != :nomatch

    keys =
      "SELECT series, epoch_us(ts) FROM read_parquet($1, file_row_number := true) " <>
        "ORDER BY file_row_number"

    assert query!(context, keys, [location(context, merged)]) ==
             [[least, 2 - greatest]] ++
               for(ts <- 0..6, do: [5, ts]) ++ [[greatest, greatest - 1]]
  end

  test "leaves to DuckDB the files it cannot take", context do
    good = duckdb_file(context, "good", rows(1..100, 3))
    without_ids = Path.join(context.tmp_dir, "without_ids.parquet")
    query!(context, "COPY (#{rows(1..100, 7)}) TO '#{without_ids}' (FORMAT PARQUET)")
    lz4 = duckdb_file(context, "lz4", rows(1..100, 7), "COMPRESSION LZ4_RAW")

    for {other, key} <- [{lz4, @key}, {without_ids, @other_key}] do
      assert {:ok, merged} = compact(context.runtime, @packed, key, [good, other])
      assert writer(context, merged) =~ "DuckDB"
      assert merged.row_count == 200
      assert left_behind(context) == []
    end
  end

  test "takes the files of every writer that a table can have", context do
    lake = Runtime.catalog_engine(context.runtime.name)
    rows = rows(1..100, 3)
    Engine.query!(lake, ~s|INSERT INTO lake."metrics"."samples_points" #{rows}|, [])

    {:ok, [by_ducklake]} = Catalog.segments(context.runtime.catalog, @packed, :current)
    by_duckdb = duckdb_file(context, "duckdb", rows)

    with_zone =
      duckdb_file(context, "zone", "SELECT * REPLACE (ts::TIMESTAMPTZ AS ts) FROM (#{rows})")

    by_test = packed_file(context, "packed", [{1, 2, 3}])
    by_buffer = columnar_file(context, {4, 5, 6.5})
    {:ok, sealed} = compact(context.runtime, @packed, @other_key, [by_buffer, by_test])
    by_seal = location(context, sealed)

    for {input, count} <- [
          {by_ducklake, 100},
          {by_duckdb, 100},
          {with_zone, 100},
          {by_buffer, 1},
          {by_seal, 2}
        ] do
      key = Id.generate()
      assert {:ok, merged} = compact(context.runtime, @packed, key, [input])
      assert {input, writer(context, merged)} == {input, "smolquery packed seal"}
      assert merged.row_count == count

      if count == 100 do
        {:ok, reference} = compact(context.runtime, @by_duckdb, key, [by_duckdb])
        assert missing(context, merged, reference) == 0
      end
    end
  end

  test "gives what DuckDB gives for a column of another type", context do
    good = duckdb_file(context, "good", rows(1..100, 3))
    time = "'2025-01-02 03:04:05'"

    for {column, other, expected} <- [
          {"ts", "#{time}::TIMESTAMP_MS", {:ok, "ts", ~N[2025-01-02 03:04:05.000000]}},
          {"ts", "#{time}::TIMESTAMP_NS", {:ok, "ts", ~N[2025-01-02 03:04:05.000000]}},
          {"series", "812.34::DECIMAL(18, 2)", {:ok, "series", 812}},
          {"series", "807::INTEGER", {:ok, "series", 807}},
          {"series", "18446744073709551615::UBIGINT", :error},
          {"ts", "'01:02:03'::TIME", :error}
        ] do
      select = "SELECT * REPLACE (#{other} AS #{column}) FROM (#{rows(1..1, 7)})"
      input = duckdb_file(context, "other", select)
      key = Id.generate()

      merged = compact(context.runtime, @packed, key, [good, input])
      reference = compact(context.runtime, @by_duckdb, key, [good, input])

      case expected do
        {:ok, name, value} ->
          assert {:ok, merged} = merged
          assert {:ok, reference} = reference
          assert writer(context, merged) =~ "DuckDB"
          assert missing(context, merged, reference) == 0
          assert missing(context, reference, merged) == 0

          found = "SELECT count(*) FROM read_parquet($1) WHERE #{name} = $2"
          assert query!(context, found, [location(context, merged), value]) == [[1]]

        :error ->
          assert {:error, {:put_failed, _key, {:merge_failed, %Adbc.Error{message: message}}}} =
                   merged

          assert {:error, {:put_failed, _key, {:merge_failed, %Adbc.Error{message: ^message}}}} =
                   reference
      end

      assert left_behind(context) == []
    end
  end

  test "names a damaged input by its URL, the same at every attempt, and leaves nothing",
       context do
    good = duckdb_file(context, "good", rows(1..100, 3))
    bad = duckdb_file(context, "bad", rows(1..100, 7))
    <<"PAR1", _page_header::binary-size(64), rest::binary>> = File.read!(bad)
    File.write!(bad, ["PAR1", :binary.copy(<<255>>, 64), rest])

    for runtime <- [context.runtime, copying(context.runtime, fn _into -> :ok end)] do
      assert {:error, {:put_failed, _key, {:packed_input_damaged, ^bad, _message}} = reason} =
               compact(runtime, @packed, @key, [good, bad])

      assert compact(runtime, @packed, @key, [good, bad]) == {:error, reason}
      assert Failure.counts_toward_quarantine?(reason)
      assert left_behind(context) == []
    end
  end

  test "other rows than the footers named are an error that leaves nothing", context do
    input = duckdb_file(context, "input", rows(1..100, 3))

    assert {:error, {:put_failed, _key, {:row_count_mismatch, 99, 100}}} =
             compact(context.runtime, @packed, @key, [input], row_count: 99)

    assert left_behind(context) == []
  end

  test "holds the copy of one object at a time, and none at the end", context do
    inputs = for part <- 1..3, do: duckdb_file(context, "part#{part}", rows(1..100, part))
    test = self()

    runtime =
      copying(context.runtime, fn into ->
        send(test, {:before_copy, scratch_files(context)})
        assert Path.extname(into) == ".parquet"
        :ok
      end)

    assert {:ok, %{row_count: 300}} = compact(runtime, @packed, @key, inputs)

    for _part <- 1..3, do: assert_received({:before_copy, []})
    assert left_behind(context) == []
  end

  test "an object that cannot be copied is an error that leaves nothing", context do
    inputs = for part <- 1..2, do: duckdb_file(context, "part#{part}", rows(1..100, part))
    second = List.last(inputs)
    failed = {:fetch_failed, second, :enospc}
    attempts = :counters.new(1, [])

    runtime =
      copying(context.runtime, fn into ->
        :counters.add(attempts, 1, 1)
        File.write!(into, "half a copy")
        if :counters.get(attempts, 1) == 2, do: {:error, failed}, else: :ok
      end)

    assert {:error, {:put_failed, _key, ^failed}} = compact(runtime, @packed, @key, inputs)
    refute Failure.counts_toward_quarantine?(failed)
    assert left_behind(context) == []
  end

  test "a seal leaves the files of a running compaction, and a killed one is cleared", context do
    inputs = for part <- 1..2, do: duckdb_file(context, "part#{part}", rows(1..100, part))
    test = self()

    runtime =
      copying(context.runtime, fn into ->
        File.write!(into, "half a copy")
        send(test, {:copies, into})
        receive do: (:go_on -> :ok)
      end)

    compaction = spawn(fn -> compact(runtime, @packed, @key, inputs) end)
    assert_receive {:copies, copy}, 10_000

    assert {:ok, %{row_count: 100}} = seal(context, hd(inputs))
    assert File.exists?(copy)

    monitor = Process.monitor(compaction)
    Process.exit(compaction, :kill)
    assert_receive {:DOWN, ^monitor, :process, ^compaction, :killed}
    assert scratch_files(context) == [copy]

    assert Merge.clear_scratch(context.runtime) == :ok
    assert left_behind(context) == []
  end

  defp seal(context, path) do
    server = start_supervised!(SegmentServer.bandit_spec(Path.dirname(path)))

    entry = %{
      "id" => "one",
      "url" => SegmentServer.base_url(server) <> "/" <> Path.basename(path),
      "row_count" => 100,
      "field_ids" => %{"series" => 1, "ts" => 2, "value" => 3}
    }

    claim = %{ids: ["one"], keys: [key(@packed, @other_key)]}
    Merge.run(context.runtime, @packed, claim, [entry])
  end

  defp copying(runtime, before), do: %{runtime | store: CopyingStore.new(runtime.store, before)}

  defp compact(runtime, table, id, urls, opts \\ []),
    do: Merge.compact(runtime, table, key(table, id), urls, opts)

  defp key(table, id) do
    {:ok, prefix} = Store.prefix(table)
    {:ok, key} = Store.key(prefix, id)
    key
  end

  defp rows(first..last//1, seed) do
    "SELECT (i * #{seed} % 50 - 25)::BIGINT AS series, " <>
      "make_timestamp(1767225600000000 + i * #{seed}) AS ts, " <>
      "CASE WHEN i % 100 = 0 THEN 'nan'::DOUBLE WHEN i % 3 = 0 THEN -0.0 ELSE i / 7 END AS value " <>
      "FROM range(#{first}, #{last + 1}) t(i)"
  end

  defp duckdb_file(context, name, select, options \\ "COMPRESSION SNAPPY", ids \\ @ids) do
    path = Path.join(context.tmp_dir, name <> ".parquet")

    query!(
      context,
      "COPY (#{select}) TO '#{path}' (FORMAT PARQUET, FIELD_IDS #{ids}, #{options})"
    )

    path
  end

  defp packed_file(context, name, rows) do
    path = Path.join(context.tmp_dir, name <> ".parquet")
    File.write!(path, PackedSegment.encode(rows))
    path
  end

  defp columnar_file(context, {series, ts, value}) do
    {:ok, schema} = Catalog.table_schema(context.runtime.catalog, @packed)

    columns = %{
      "series" => <<series::little-64>>,
      "ts" => <<ts::little-64>>,
      "value" => <<value::float-little-64>>
    }

    store = Store.Local.new(dir: context.tmp_dir)
    {:ok, segment} = ColumnarWriter.write(%{count: 1, columns: columns}, schema, store: store)
    segment.path
  end

  defp missing(context, segment, other) do
    bits = "SELECT series, ts, printf('%a', value) FROM read_parquet"

    [[count]] =
      query!(
        context,
        "SELECT count(*) FROM (#{bits}($1) EXCEPT ALL #{bits}($2))",
        [location(context, segment), location(context, other)]
      )

    count
  end

  defp out_of_order(context, segment) do
    sql = """
    SELECT count(*) FROM (
      SELECT file_row_number > 0 AND (series, ts) < (lag(series) OVER rows, lag(ts) OVER rows) AS before
      FROM read_parquet($1, file_row_number := true) WINDOW rows AS (ORDER BY file_row_number)
    ) WHERE before
    """

    [[count]] = query!(context, sql, [location(context, segment)])
    count
  end

  defp layout(context, segment) do
    schema = "SELECT name, type, converted_type, field_id FROM parquet_schema($1)"

    groups =
      "SELECT DISTINCT row_group_id, row_group_num_rows, path_in_schema, compression " <>
        "FROM parquet_metadata($1) ORDER BY ALL"

    for sql <- [schema, groups],
        do: query!(context, sql, [location(context, segment)])
  end

  defp writer(context, segment) do
    sql = "SELECT created_by FROM parquet_file_metadata($1)"
    [[writer]] = query!(context, sql, [location(context, segment)])
    writer
  end

  defp query!(context, sql, params \\ []),
    do: Engine.query!(Runtime.engine(context.runtime.name), sql, params).rows

  defp location(context, segment), do: Store.location(context.runtime.store, segment.key)

  defp left_behind(context) do
    staged = Path.wildcard(Path.join(context.tmp_dir, "sealed/.tmp/*"))
    scratch_files(context) ++ staged
  end

  defp scratch_files(context) do
    [Runtime.spill_root(), "merge_windows", "#{context.runtime.name}", "**"]
    |> Path.join()
    |> Path.expand()
    |> Path.wildcard()
    |> Enum.reject(&File.dir?/1)
  end
end
