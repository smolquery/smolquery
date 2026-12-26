defmodule Smolquery.Segments.WriterNdjsonTest do
  use ExUnit.Case, async: false

  alias Smolquery.Engine
  alias Smolquery.Schema
  alias Smolquery.Segments.Store
  alias Smolquery.Segments.Writer

  @moduletag :tmp_dir
  @engine __MODULE__.Engine

  setup do
    start_supervised!({Engine, name: @engine, extensions: []})

    :ok
  end

  defp store(dir), do: Store.Local.new(dir: dir)

  defp schema(clustering \\ []) do
    %{
      Schema.new!([
        {"tenant", :string},
        {"id", :int64},
        {"ratio", :float64}
      ])
      | clustering: clustering
    }
  end

  defp spool(dir, name, rows) do
    path = Path.join(dir, name)
    File.write!(path, Enum.map_join(rows, "\n", &JSON.encode!/1) <> "\n")

    path
  end

  test "writes one segment from several spooled bodies", %{tmp_dir: dir} do
    a = spool(dir, "a.ndjson", [%{"tenant" => "b", "id" => 2, "ratio" => 0.5}])
    b = spool(dir, "b.ndjson", [%{"tenant" => "a", "id" => 1, "ratio" => 1.5}])

    {:ok, segment} =
      Writer.write({:ndjson, [a, b]}, schema(), store: store(dir), engine: @engine)

    assert segment.row_count == 2
    assert segment.byte_size > 0
  end

  test "reads the row count from the Parquet footer, not the caller", %{tmp_dir: dir} do
    rows = for i <- 1..37, do: %{"tenant" => "t", "id" => i, "ratio" => i / 2}
    path = spool(dir, "many.ndjson", rows)

    {:ok, segment} = Writer.write({:ndjson, [path]}, schema(), store: store(dir), engine: @engine)

    assert segment.row_count == 37
  end

  test "carries min-max stats DuckDB can compare, strings included", %{tmp_dir: dir} do
    rows = [
      %{"tenant" => "c", "id" => 3, "ratio" => 3.0},
      %{"tenant" => "a", "id" => 1, "ratio" => 1.0}
    ]

    path = spool(dir, "stats.ndjson", rows)

    {:ok, segment} = Writer.write({:ndjson, [path]}, schema(), store: store(dir), engine: @engine)

    assert segment.stats["tenant"].min == "a"
    assert segment.stats["tenant"].max == "c"
    assert segment.stats["id"] == %{min: 1, max: 3, null_count: 0}
  end

  test "sorts on the clustering key", %{tmp_dir: dir} do
    rows = [
      %{"tenant" => "c", "id" => 3, "ratio" => 3.0},
      %{"tenant" => "a", "id" => 1, "ratio" => 1.0},
      %{"tenant" => "b", "id" => 2, "ratio" => 2.0}
    ]

    path = spool(dir, "sorted.ndjson", rows)

    {:ok, segment} =
      Writer.write({:ndjson, [path]}, schema(["tenant"]), store: store(dir), engine: @engine)

    {:ok, %{rows: read}} =
      Engine.query(@engine, "SELECT tenant FROM read_parquet($1)", [segment.path])

    assert List.flatten(read) == ~w(a b c)
  end

  test "refuses an empty path list rather than writing an empty segment", %{tmp_dir: dir} do
    assert {:error, :no_rows} =
             Writer.write({:ndjson, []}, schema(), store: store(dir), engine: @engine)
  end

  # The whole batch fails, not one row — the trade this path makes for never
  # building a term. The message names the file and the value, because a caller
  # who cannot be told which row failed must at least be told what did.
  test "reports a value the schema cannot take as a failed flush", %{tmp_dir: dir} do
    path = spool(dir, "bad.ndjson", [%{"tenant" => "a", "id" => "not-an-integer"}])

    assert {:error, {:put_failed, _key, {:ndjson_copy_failed, message}}} =
             Writer.write({:ndjson, [path]}, schema(), store: store(dir), engine: @engine)

    assert message =~ "not-an-integer"
  end

  describe "a MAP(STRING, STRING) column" do
    defp map_schema do
      Schema.new!([{"id", :int64}, {"attrs", {:map, :string, :string}}])
    end

    test "is written as a Parquet MAP that DuckDB reads by key", %{tmp_dir: dir} do
      path =
        spool(dir, "map.ndjson", [
          %{"id" => 1, "attrs" => %{"host" => "h1", "pod" => "api-7"}},
          %{"id" => 2, "attrs" => %{"host" => "h2"}},
          %{"id" => 3},
          %{"id" => 4, "attrs" => %{}}
        ])

      {:ok, segment} =
        Writer.write({:ndjson, [path]}, map_schema(), store: store(dir), engine: @engine)

      {:ok, %{rows: rows}} =
        Engine.query(
          @engine,
          "SELECT id, attrs['host'], cardinality(attrs) FROM read_parquet($1) ORDER BY id",
          [segment.path]
        )

      assert rows == [[1, "h1", 2], [2, "h2", 1], [3, nil, nil], [4, nil, 0]]

      {:ok, %{rows: [[type]]}} =
        Engine.query(@engine, "SELECT typeof(attrs) FROM read_parquet($1) LIMIT 1", [
          segment.path
        ])

      assert type == "MAP(VARCHAR, VARCHAR)"
    end

    test "carries a null count but no bounds, so nothing prunes on it", %{tmp_dir: dir} do
      path =
        spool(dir, "map_stats.ndjson", [
          %{"id" => 1, "attrs" => %{"host" => "h1"}},
          %{"id" => 2}
        ])

      {:ok, segment} =
        Writer.write({:ndjson, [path]}, map_schema(), store: store(dir), engine: @engine)

      assert segment.stats["attrs"] == %{min: nil, max: nil, null_count: 1}
      assert segment.stats["id"] == %{min: 1, max: 2, null_count: 0}
    end

    test "stringifies a non-string value exactly as value_from_json/2 does", %{tmp_dir: dir} do
      attrs = %{
        "n" => 1,
        "ratio" => 1.5,
        "ok" => true,
        "tags" => ["a", "b"],
        "nested" => %{"k" => "v"},
        "none" => nil
      }

      path = spool(dir, "map_mixed.ndjson", [%{"id" => 1, "attrs" => attrs}])

      {:ok, segment} =
        Writer.write({:ndjson, [path]}, map_schema(), store: store(dir), engine: @engine)

      {:ok, %{rows: [[read]]}} =
        Engine.query(@engine, "SELECT attrs FROM read_parquet($1)", [segment.path])

      assert {:ok, coerced} = Schema.value_from_json({:map, :string, :string}, attrs)
      assert read == coerced
    end

    test "refuses a value that is not an object as a failed flush", %{tmp_dir: dir} do
      path = spool(dir, "map_bad.ndjson", [%{"id" => 1, "attrs" => "host=h1"}])

      assert {:error, {:put_failed, _key, {:ndjson_copy_failed, message}}} =
               Writer.write({:ndjson, [path]}, map_schema(), store: store(dir), engine: @engine)

      assert message =~ "OBJECT"
    end
  end

  describe "an ARRAY<T> column (T-489)" do
    defp array_schema do
      Schema.new!([
        {"id", :int64},
        {"counts", {:array, :int64}},
        {"bounds", {:array, :float64}}
      ])
    end

    test "is written as a Parquet LIST that DuckDB reads by element, with a null count and no bounds",
         %{tmp_dir: dir} do
      path =
        spool(dir, "array.ndjson", [
          %{"id" => 1, "counts" => [1, 2, 3], "bounds" => [0.5, 1.5]},
          %{"id" => 2, "counts" => [], "bounds" => nil},
          %{"id" => 3, "counts" => [7, nil]}
        ])

      {:ok, segment} =
        Writer.write({:ndjson, [path]}, array_schema(), store: store(dir), engine: @engine)

      {:ok, %{rows: rows}} =
        Engine.query(
          @engine,
          "SELECT id, counts, len(counts), counts[1], bounds, typeof(counts), typeof(bounds) " <>
            "FROM read_parquet($1) ORDER BY id",
          [segment.path]
        )

      assert rows == [
               [1, [1, 2, 3], 3, 1, [0.5, 1.5], "BIGINT[]", "DOUBLE[]"],
               [2, [], 0, nil, nil, "BIGINT[]", "DOUBLE[]"],
               [3, [7, nil], 2, 7, nil, "BIGINT[]", "DOUBLE[]"]
             ]

      assert segment.stats["counts"] == %{min: nil, max: nil, null_count: 0}
      assert segment.stats["bounds"] == %{min: nil, max: nil, null_count: 2}
      assert segment.stats["id"] == %{min: 1, max: 3, null_count: 0}
    end

    test "refuses a value that is not an array of the element type as a failed flush", %{
      tmp_dir: dir
    } do
      path = spool(dir, "array_bad.ndjson", [%{"id" => 1, "counts" => "1,2,3"}])

      assert {:error, {:put_failed, _key, {:ndjson_copy_failed, _message}}} =
               Writer.write({:ndjson, [path]}, array_schema(), store: store(dir), engine: @engine)
    end
  end

  describe "a VARIANT column" do
    defp variant_schema do
      Schema.new!([{"id", :int64}, {"attrs", :variant}])
    end

    test "is written as JSON text that reads as a VARIANT keeping each value's type", %{
      tmp_dir: dir
    } do
      path =
        spool(dir, "variant.ndjson", [
          %{"id" => 1, "attrs" => %{"host" => "h1", "n" => 1, "tags" => ["a", "b"]}},
          %{"id" => 2, "attrs" => %{"host" => "h2", "n" => "x"}},
          %{"id" => 3},
          %{"id" => 4, "attrs" => "just a string"},
          %{"id" => 5, "attrs" => [1, 2]}
        ])

      {:ok, segment} =
        Writer.write({:ndjson, [path]}, variant_schema(), store: store(dir), engine: @engine)

      {:ok, %{rows: rows}} =
        Engine.query(
          @engine,
          "SELECT id, attrs['host']::VARCHAR, TRY_CAST(attrs['n'] AS BIGINT), variant_typeof(attrs), " <>
            "attrs::JSON::VARCHAR FROM (SELECT id, attrs::VARIANT AS attrs FROM read_parquet($1)) ORDER BY id",
          [segment.path]
        )

      assert rows == [
               [1, "h1", 1, "OBJECT(host, n, tags)", ~s({"host":"h1","n":1,"tags":["a","b"]})],
               [2, "h2", nil, "OBJECT(host, n)", ~s({"host":"h2","n":"x"})],
               [3, nil, nil, "VARIANT_NULL", nil],
               [4, nil, nil, "VARCHAR", ~s("just a string")],
               [5, nil, nil, "ARRAY(2)", "[1,2]"]
             ]

      {:ok, %{rows: [[type]]}} =
        Engine.query(@engine, "SELECT typeof(attrs) FROM read_parquet($1) LIMIT 1", [
          segment.path
        ])

      assert type == "JSON"
    end

    test "carries a null count but no bounds", %{tmp_dir: dir} do
      path =
        spool(dir, "variant_stats.ndjson", [%{"id" => 1, "attrs" => %{"a" => 1}}, %{"id" => 2}])

      {:ok, segment} =
        Writer.write({:ndjson, [path]}, variant_schema(), store: store(dir), engine: @engine)

      assert segment.stats["attrs"] == %{min: nil, max: nil, null_count: 1}
    end

    test "takes any JSON value, so readable_ndjson?/3 never refuses a shape", %{tmp_dir: dir} do
      path =
        spool(dir, "variant_ok.ndjson", [
          %{"id" => 1, "attrs" => %{"a" => [1]}},
          %{"id" => 2, "attrs" => "s"}
        ])

      assert Writer.readable_ndjson?(@engine, path, variant_schema())
    end
  end

  describe "ndjson_problem/3" do
    test "names what DuckDB refuses, in DuckDB's words", %{tmp_dir: dir} do
      path = spool(dir, "refused.ndjson", [%{"tenant" => "a", "id" => "not-an-integer"}])

      assert {:refused, message} = Writer.ndjson_problem(@engine, path, schema())
      assert message =~ "not-an-integer"
      refute Writer.readable_ndjson?(@engine, path, schema())

      fine = spool(dir, "fine.ndjson", [%{"tenant" => "a", "id" => 1, "ratio" => 1.0}])
      assert Writer.ndjson_problem(@engine, fine, schema()) == :ok
    end

    test "names the column that must not be null and has no value", %{tmp_dir: dir} do
      schema = Schema.new!([{"id", :int64, nullable: false}, {"tenant", :string}])

      for {name, row} <- [{"missing", %{"tenant" => "a"}}, {"null", %{"id" => nil}}] do
        path = spool(dir, "#{name}.ndjson", [%{"id" => 1}, row])

        assert Writer.ndjson_problem(@engine, path, schema) ==
                 {:refused, "column id must not be null"}
      end

      whole = spool(dir, "whole.ndjson", [%{"id" => 1}, %{"id" => 2, "tenant" => nil}])
      assert Writer.ndjson_problem(@engine, whole, schema) == :ok
    end
  end

  describe "a column that must not be null" do
    @valued [
      {:int64, 1},
      {:float64, 1.5},
      {:string, "x"},
      {:bool, false},
      {:timestamp, "2026-01-01T00:00:00"},
      {:timestamp_ns, "2026-01-01T00:00:00"},
      {:date, "2026-01-01"},
      {{:numeric, 38, 2}, "1.50"},
      {{:map, :string, :string}, %{"a" => nil}},
      {{:array, :int64}, [nil, 1]},
      {:variant, %{"a" => nil}}
    ]

    for {type, value} <- @valued do
      test "of type #{inspect(type)} fails the write when a row has no value for it, and no file stays",
           %{tmp_dir: dir} do
        schema =
          Schema.new!([
            {"id", :int64},
            {"required", unquote(Macro.escape(type)), nullable: false}
          ])

        full = %{"id" => 1, "required" => unquote(Macro.escape(value))}
        good = spool(dir, "good.ndjson", [full, full])

        assert {:ok, %{row_count: 2, stats: %{"required" => %{null_count: 0}}}} =
                 Writer.write({:ndjson, [good]}, schema,
                   store: store(Path.join(dir, "good")),
                   engine: @engine
                 )

        for {name, lacking} <- [
              {"missing", %{"id" => 2}},
              {"null", %{"id" => 2, "required" => nil}}
            ] do
          bad = spool(dir, "#{name}.ndjson", [full, lacking])

          assert {:error, {:put_failed, _key, {:ndjson_copy_failed, message}}} =
                   Writer.write({:ndjson, [good, bad]}, schema,
                     store: store(Path.join(dir, name)),
                     engine: @engine
                   )

          assert message == "column required must not be null"

          assert dir |> Path.join("#{name}/**") |> Path.wildcard() |> Enum.reject(&File.dir?/1) ==
                   []
        end
      end
    end

    test "every one without a value is named", %{tmp_dir: dir} do
      schema =
        Schema.new!([
          {"id", :int64, nullable: false},
          {"note", :string},
          {"day", :date, nullable: false}
        ])

      path = spool(dir, "two.ndjson", [%{"id" => 1}, %{"day" => "2026-01-01"}])

      assert {:error, {:put_failed, _key, {:ndjson_copy_failed, message}}} =
               Writer.write({:ndjson, [path]}, schema, store: store(dir), engine: @engine)

      assert message == "column id must not be null, column day must not be null"
    end
  end

  describe "materialized columns (PL-61 L4)" do
    defp computed_schema do
      Schema.new!([
        {"id", :int64},
        {"ts_int", :int64},
        {"ts", :timestamp,
         materialized: %Smolquery.Schema.Materialized{
           expression: "epoch_ms(ts_int)",
           canonical: "epoch_ms(ts_int)",
           sources: [2]
         }},
        {"n", :int64,
         materialized: %Smolquery.Schema.Materialized{
           expression: "CAST(id AS INTEGER) / 0",
           canonical: "CAST(CAST(id AS INTEGER) AS BIGINT) // 0",
           sources: [1]
         }}
      ])
    end

    test "the file carries the computed value, in schema order, with stats", %{tmp_dir: dir} do
      path =
        spool(dir, "computed.ndjson", [%{"id" => 1, "ts_int" => 1_700_000_000_000}, %{"id" => 2}])

      {:ok, segment} =
        Writer.write({:ndjson, [path]}, computed_schema(), store: store(dir), engine: @engine)

      {:ok, result} =
        Engine.query(@engine, "SELECT id, ts_int, ts, n FROM read_parquet($1) ORDER BY id", [
          segment.path
        ])

      assert result.columns == ["id", "ts_int", "ts", "n"]

      assert [[1, 1_700_000_000_000, ~N[2023-11-14 22:13:20.000000], nil], [2, nil, nil, nil]] =
               result.rows

      assert segment.stats["ts"].min == ~N[2023-11-14 22:13:20.000000]
      assert segment.stats["ts"].null_count == 1
    end

    test "a value the expression cannot take stores NULL, and the batch still lands", %{
      tmp_dir: dir
    } do
      path = spool(dir, "bad.ndjson", [%{"id" => 1, "ts_int" => 9_999_999_999_999_999}])

      {:ok, segment} =
        Writer.write({:ndjson, [path]}, computed_schema(), store: store(dir), engine: @engine)

      assert segment.row_count == 1
      assert segment.stats["ts"].null_count == 1
    end

    test "a variant key stores the scalar a query answers, and the variant its JSON text untouched (T-508)",
         %{tmp_dir: dir} do
      schema =
        Schema.new!([
          {"id", :int64},
          {"attrs", :variant},
          {"host", :string, materialized: "attrs['host']::VARCHAR"},
          {"n", :int64, materialized: "attrs['n']::BIGINT"}
        ])

      path =
        spool(dir, "variant_key.ndjson", [
          %{"id" => 1, "attrs" => %{"host" => "web-1", "n" => 5}},
          %{"id" => 2, "attrs" => %{"host" => nil}},
          %{"id" => 3}
        ])

      {:ok, segment} = Writer.write({:ndjson, [path]}, schema, store: store(dir), engine: @engine)

      {:ok, result} =
        Engine.query(
          @engine,
          "SELECT id, typeof(attrs), attrs::VARCHAR, host, n FROM read_parquet($1) ORDER BY id",
          [segment.path]
        )

      assert result.rows == [
               [1, "JSON", ~s({"host":"web-1","n":5}), "web-1", 5],
               [2, "JSON", ~s({"host":null}), nil, nil],
               [3, "JSON", nil, nil, nil]
             ]

      assert segment.stats["host"].min == "web-1"
    end

    test "an insert is refused where a non-nullable materialized column would have no value, and says which (T-516)",
         %{tmp_dir: dir} do
      schema =
        Schema.new!([
          {"id", :int64},
          {"ts_int", :int64},
          {"ts", :timestamp, materialized: "epoch_ms(ts_int)", nullable: false}
        ])

      good = spool(dir, "required_good.ndjson", [%{"id" => 1, "ts_int" => 1_700_000_000_000}])
      missing = spool(dir, "required_missing.ndjson", [%{"id" => 2}])

      unfit =
        spool(dir, "required_unfit.ndjson", [%{"id" => 3, "ts_int" => 9_999_999_999_999_999}])

      {:ok, segment} = Writer.write({:ndjson, [good]}, schema, store: store(dir), engine: @engine)
      assert segment.stats["ts"].null_count == 0
      assert Writer.ndjson_problem(@engine, good, schema) == :ok

      for bad <- [missing, unfit] do
        assert {:error, {:put_failed, _key, {:ndjson_copy_failed, message}}} =
                 Writer.write({:ndjson, [good, bad]}, schema, store: store(dir), engine: @engine)

        assert message =~ "column ts is NOT NULL and its expression gave no value"

        assert Writer.ndjson_problem(@engine, bad, schema) ==
                 {:refused, "column ts is NOT NULL and its expression gave no value for the row"}
      end
    end

    test "a body naming the materialized column is readable: the value is ignored, not read",
         %{tmp_dir: dir} do
      path =
        spool(dir, "named.ndjson", [%{"id" => 1, "ts_int" => 0, "ts" => "2030-01-01T00:00:00"}])

      assert Writer.readable_ndjson?(@engine, path, computed_schema())

      {:ok, segment} =
        Writer.write({:ndjson, [path]}, computed_schema(), store: store(dir), engine: @engine)

      {:ok, result} = Engine.query(@engine, "SELECT ts FROM read_parquet($1)", [segment.path])
      assert result.rows == [[~N[1970-01-01 00:00:00.000000]]]
    end
  end

  test "a TIMESTAMP_NS column keeps every digit, and its bounds round outward to microseconds (T-475)",
       %{tmp_dir: dir} do
    schema = Schema.new!([{"id", :int64}, {"ts", :timestamp_ns}])

    path =
      spool(dir, "ns.ndjson", [
        %{"id" => 1, "ts" => "1969-12-31 23:59:59.999999999"},
        %{"id" => 2, "ts" => "2026-09-14 10:00:00.123456789"}
      ])

    {:ok, segment} = Writer.write({:ndjson, [path]}, schema, store: store(dir), engine: @engine)

    assert segment.stats["ts"].min == ~N[1969-12-31 23:59:59.999999]
    assert segment.stats["ts"].max == ~N[2026-09-14 10:00:00.123457]

    {:ok, result} =
      Engine.query(
        @engine,
        "SELECT CAST(ts AS VARCHAR) FROM read_parquet($1) ORDER BY id",
        [segment.path]
      )

    assert result.rows == [["1969-12-31 23:59:59.999999999"], ["2026-09-14 10:00:00.123456789"]]
  end
end
