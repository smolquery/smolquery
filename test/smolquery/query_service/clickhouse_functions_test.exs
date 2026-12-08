defmodule Smolquery.QueryService.ClickHouseFunctionsTest do
  use ExUnit.Case, async: true

  alias Smolquery.Engine
  alias Smolquery.Engine.Frame
  alias Smolquery.QueryService.ClickHouseFunctions

  setup_all do
    engine = :"clickhouse_functions_#{:erlang.unique_integer([:positive])}"
    start_supervised!({Engine, name: engine})

    Enum.each(ClickHouseFunctions.statements(), &Engine.query!(engine, &1))

    Engine.query!(
      engine,
      "CREATE TABLE logs AS SELECT TIMESTAMP '2026-09-19 10:11:29.123456' + INTERVAL (i) SECOND AS ts, " <>
        "CAST(TIMESTAMP '2026-09-19 10:11:29.123456' AS TIMESTAMP_NS) AS tns, " <>
        "'svc' || (i % 3) AS svc, 'an Error happened, id=' || i AS body, " <>
        "MAP {'k8s.pod.name': 'p' || (i % 2)} AS attrs, i AS n FROM range(200) r(i)"
    )

    %{engine: engine}
  end

  defp rows(engine, sql) do
    {:ok, frame} = Engine.frame(engine, sql)

    Frame.to_rows(frame)
  end

  defp one(engine, expression),
    do: engine |> rows("SELECT #{expression} AS v") |> hd() |> Map.fetch!("v")

  test "every statement defines, twice over, and the names are unique", %{engine: engine} do
    Enum.each(ClickHouseFunctions.statements(), &Engine.query!(engine, &1))

    names = ClickHouseFunctions.names()

    assert names == Enum.uniq(names)
    assert "toStartOfInterval" in names
  end

  describe "HyperDX's Search page" do
    test "the time filter and the histogram's bucket, over both timestamp types", %{
      engine: engine
    } do
      sql =
        "SELECT count(), svc, toStartOfInterval(toDateTime(ts), INTERVAL 1 minute) AS bucket " <>
          "FROM logs WHERE (ts >= fromUnixTimestamp64Milli(1789812689000) AND " <>
          "tns <= fromUnixTimestamp64Milli(1889812689000)) GROUP BY svc, bucket ORDER BY bucket, svc LIMIT 1"

      assert rows(engine, sql) == [
               %{
                 "bucket" => ~N[2026-09-19 10:11:00.000000],
                 "count_star()" => 11,
                 "svc" => "svc0"
               }
             ]

      assert rows(
               engine,
               "SELECT toStartOfInterval(tns, INTERVAL 15 second) AS v FROM logs LIMIT 1"
             ) ==
               [%{"v" => ~N[2026-09-19 10:11:15.000000]}]
    end

    test "the primary-key filter, written with no space around its AND", %{engine: engine} do
      sql =
        "SELECT count() AS c FROM logs WHERE (ts >= fromUnixTimestamp64Milli(0))AND" <>
          "(toStartOfFiveMinutes(ts) >= toStartOfFiveMinutes(fromUnixTimestamp64Milli(0)))"

      assert rows(engine, sql) == [%{"c" => 200}]
    end

    test "a term, a field, an existence and a map-key filter", %{engine: engine} do
      for {predicate, count} <- [
            {"((hasToken(lower(body), lower('ERROR'))))", 200},
            {"((hasToken(lower(body), lower('err'))))", 0},
            {"((NOT hasToken(lower(body), lower('error'))))", 0},
            {"((svc ILIKE '%VC1%'))", 67},
            {"notEmpty(svc) = 1", 200},
            {"notEmpty(svc) != 1", 0},
            {"((attrs['k8s.pod.name'] = 'p1' AND indexHint(mapContains(attrs, 'k8s.pod.name'))))",
             100},
            {"mapContains(attrs, 'absent')", 0}
          ] do
        assert rows(engine, "SELECT count() AS c FROM logs WHERE #{predicate}") == [
                 %{"c" => count}
               ],
               predicate
      end
    end

    test "a row click finds its row by a nanosecond timestamp", %{engine: engine} do
      sql =
        "SELECT count() AS c FROM logs WHERE tns = parseDateTime64BestEffort('2026-09-19T10:11:29.123456000Z', 9)"

      assert rows(engine, sql) == [%{"c" => 200}]
    end
  end

  describe "hasToken answers as the word list it replaced (T-771)" do
    @word_list "list_contains(regexp_split_to_array(h, '[^a-zA-Z0-9]+'), n)"

    test "for the named cases, with the word as a constant and as a column", %{engine: engine} do
      for {text, word, expected} <- [
            {"foo bar", "foo bar", false},
            {"a-b", "a-b", false},
            {"x foo bar", "bar", true},
            {"", "", true},
            {"a", "", false},
            {" a", "", true},
            {"a ", "", true},
            {"a  b", "", false},
            {"", "a", false},
            {nil, "a", nil},
            {"a", nil, nil},
            {nil, nil, nil},
            {nil, "a-b", nil},
            {<<1>>, nil, nil},
            {"abc", "a.c", false},
            {"a.c", "a.c", false},
            {"aaa", "a+", false},
            {"x(y", "(", false},
            {"a\\b", "\\", false},
            {"error: disk", "error", true},
            {"disk error", "error", true},
            {"error", "error", true},
            {"disk\nerror\nfull", "error", true},
            {"error error", "error", true},
            {"errors error", "error", true},
            {"myerror error", "error", true},
            {"errorerror", "error", false},
            {"aaa aa", "aa", true},
            {"aaa", "aa", false},
            {"user_id", "user", true},
            {"Error", "error", false},
            {"error", "Error", false},
            {"café", "caf", true},
            {"café", "café", false},
            {"日error本", "error", true},
            {"日本", "日本", false},
            {<<1>>, "a", false},
            {"b" <> <<1>> <> "c", "a", false},
            {"a" <> <<1>>, "a", true},
            {"ab" <> <<1>>, "a", false},
            {<<1>> <> " ab", "a", false},
            {"a" <> <<0>> <> "b", "b", true}
          ] do
        pair = "#{literal(text)} AS h, #{literal(word)} AS n"

        assert one(engine, "hasToken(#{literal(text)}, #{literal(word)})") == expected,
               "constant #{inspect({text, word})}"

        assert rows(
                 engine,
                 "SELECT hasToken(h, n) AS new, #{@word_list} AS old FROM (SELECT #{pair})"
               ) ==
                 [%{"new" => expected, "old" => expected}],
               "column #{inspect({text, word})}"
      end
    end

    test "for every text of up to four characters and every word of up to two", %{engine: engine} do
      alphabet = Enum.map_join(["a", "B", "1", "_", ".", "\n", "é", <<1>>], ", ", &literal/1)

      sql =
        "WITH RECURSIVE strings(s, size) AS (SELECT '', 0 UNION ALL " <>
          "SELECT s || c, size + 1 FROM strings, unnest([#{alphabet}]) letters(c) WHERE size < 4), " <>
          "pairs AS (SELECT text.s AS h, word.s AS n FROM strings AS text, strings AS word WHERE word.size <= 2) " <>
          "SELECT count(*) AS pairs, count(*) FILTER (WHERE #{@word_list}) AS found, " <>
          "count(*) FILTER (WHERE hasToken(h, n) IS DISTINCT FROM #{@word_list}) AS different FROM pairs"

      assert [%{"pairs" => 341_713, "found" => found, "different" => 0}] = rows(engine, sql)
      assert found > 0
    end

    test "for a word that is not text, which compares by type", %{engine: engine} do
      for {word, expected} <- [
            {"CAST(5 AS VARIANT)", false},
            {"CAST('5' AS VARIANT)", true},
            {"CAST('7' AS JSON)", false},
            {"CAST('5' AS JSON)", true}
          ] do
        assert rows(
                 engine,
                 "SELECT hasToken(h, n) AS new, #{@word_list} AS old FROM (SELECT '5 6' AS h, #{word} AS n)"
               ) == [%{"new" => expected, "old" => expected}],
               word
      end

      assert {:error, _reason} = Engine.frame(engine, "SELECT hasToken('a 5', 5) AS v")
    end

    defp literal(nil), do: "CAST(NULL AS VARCHAR)"

    defp literal(text) do
      bytes = for <<byte <- text>>, into: "", do: "\\x" <> Base.encode16(<<byte>>)

      "decode(CAST('#{bytes}' AS BLOB))"
    end
  end

  describe "buckets" do
    test "count from 1970-01-01, as ClickHouse's do", %{engine: engine} do
      assert one(engine, "toStartOfInterval(TIMESTAMP '2026-09-19 10:11:29', INTERVAL 7 day)") ==
               ~N[2026-09-17 00:00:00.000000]

      assert one(engine, "toStartOfFifteenMinutes(TIMESTAMP '2026-09-19 10:11:29')") ==
               ~N[2026-09-19 10:00:00.000000]

      assert one(engine, "toStartOfHour(TIMESTAMP '2026-09-19 10:11:29')") ==
               ~N[2026-09-19 10:00:00.000000]

      assert one(engine, "toStartOfMonth(TIMESTAMP '2026-09-19 10:11:29')") == ~D[2026-09-01]
    end
  end

  describe "conversions" do
    test "epoch numbers to timestamps and back", %{engine: engine} do
      assert one(engine, "fromUnixTimestamp64Milli(1789812689123)") ==
               ~N[2026-09-19 10:11:29.123000]

      assert one(engine, "fromUnixTimestamp(1789812689)") == ~N[2026-09-19 10:11:29.000000]

      assert one(engine, "toUnixTimestamp64Milli(TIMESTAMP '2026-09-19 10:11:29.123')") ==
               1_789_812_689_123

      assert one(engine, "toUnixTimestamp(TIMESTAMP '2026-09-19 10:11:29.9')") == 1_789_812_689

      assert one(engine, "toDateTime(TIMESTAMP '2026-09-19 10:11:29.9')") ==
               ~N[2026-09-19 10:11:29.000000]

      assert one(engine, "toDate('2026-09-19')") == ~D[2026-09-19]
      assert one(engine, "now64(3) IS NOT NULL AND now64() IS NOT NULL")
    end

    test "casts answer zero, NULL or the value", %{engine: engine} do
      assert one(engine, "toFloat64OrDefault(toString(1.5))") == 1.5
      assert one(engine, "toFloat64OrDefault('abc')") == 0.0
      assert one(engine, "toUInt64OrZero('abc')") == 0
      assert one(engine, "toInt64OrNull('abc')") == nil
      assert one(engine, "toInt64('42')") == 42
      assert one(engine, "toString(42)") == "42"
    end
  end

  describe "aggregates and predicates" do
    test "the -If combinators filter, and uniq counts distinct values", %{engine: engine} do
      assert rows(
               engine,
               "SELECT sumIf(n, svc = 'svc1') AS s, avgIf(n, n < 2) AS a, uniq(svc) AS u FROM logs"
             ) ==
               [%{"s" => Decimal.new("6700"), "a" => 0.5, "u" => 3}]
    end

    test "string and array predicates", %{engine: engine} do
      assert one(
               engine,
               "match('abc', '^a.c$') AND startsWith('abc', 'ab') AND endsWith('abc', 'bc')"
             )

      assert one(engine, "has(['a', 'b'], 'b')")
      assert one(engine, "empty('')") == 1
      assert one(engine, "mapKeys(MAP {'a': 'b'})") == ["a"]
    end
  end

  describe "what HyperDX's filters sidebar asks (T-496)" do
    test "map keys, as the edge writes groupUniqArrayArray(1000)(keys)", %{engine: engine} do
      sql =
        "WITH sampledKeys as (SELECT getSubcolumn(attrs, 'keys') AS keys FROM logs LIMIT 3000000) " <>
          "SELECT groupUniqArrayArray(keys, 1000) as keysArr FROM sampledKeys"

      assert rows(engine, sql) == [%{"keysArr" => ["k8s.pod.name"]}]
    end

    test "a field's values, capped", %{engine: engine} do
      assert [%{"v" => values}] = rows(engine, "SELECT groupUniqArray(svc, 2) AS v FROM logs")
      assert Enum.count(values) == 2

      assert [%{"v" => all}] = rows(engine, "SELECT groupUniqArray(svc) AS v FROM logs")
      assert Enum.sort(all) == ["svc0", "svc1", "svc2"]

      assert rows(engine, "SELECT groupUniqArrayIf(svc, n < 1, 5) AS v FROM logs") == [
               %{"v" => ["svc0"]}
             ]

      assert rows(engine, "SELECT groupArray(n, 3) AS v FROM logs WHERE n < 10") == [
               %{"v" => [0, 1, 2]}
             ]
    end

    test "null checks and a conditional quantile", %{engine: engine} do
      assert one(engine, "clickhouse_isNull(NULL) AND clickhouse_isNotNull(1)")
      assert rows(engine, "SELECT quantileIf(n, n < 11, 0.5) AS q FROM logs") == [%{"q" => 5.0}]
      assert one(engine, "getSubcolumn(MAP {'a': 'b'}, 'values')") == ["b"]
      assert one(engine, "lowCardinalityKeys('x')") == "x"
    end
  end

  describe "what HyperDX's metrics screens call (T-501)" do
    test "sumForEach sums arrays element by element, padding the shorter", %{engine: engine} do
      sql =
        "SELECT g, sumForEach(a) AS s FROM (VALUES (1, [1, 2]), (1, [3, 4, 5]), (2, [7])) t(g, a) GROUP BY g ORDER BY g"

      assert rows(engine, sql) == [%{"g" => 1, "s" => [4, 6, 5]}, %{"g" => 2, "s" => [7]}]
    end

    test "arrayCumSum, arrayZip, arrayZipUnaligned and arrayWithConstant keep ClickHouse's shapes",
         %{engine: engine} do
      assert one(engine, "arrayCumSum([1, 2, 3])") == [1, 3, 6]
      assert one(engine, "arrayCumSum(CAST([] AS BIGINT[]))") == []

      assert one(engine, "arrayZip([1, 2], [10, 20, 30])") ==
               [%{"element1" => 1, "element2" => 10}, %{"element1" => 2, "element2" => 20}]

      assert one(engine, "arrayZipUnaligned([1, 2], [10])") ==
               [%{"element1" => 1, "element2" => 10}, %{"element1" => 2, "element2" => nil}]

      assert one(engine, "arrayZip([1, 2], [10, 20])[2][1]") == 2
      assert one(engine, "arrayWithConstant(3, toInt64(0))") == [0, 0, 0]
    end

    test "the macros the lambda rewrite calls, over the list the lambda answered", %{
      engine: engine
    } do
      assert one(engine, "clickhouse_arrayExists([0, 1, 0])")
      refute one(engine, "clickhouse_arrayExists(CAST([] AS BOOLEAN[]))")
      assert one(engine, "clickhouse_arrayFirstIndex([0, 0, 1, 1])") == 3
      assert one(engine, "clickhouse_arrayFirstIndex([false, false])") == 0
      assert one(engine, "clickhouse_arrayAll([true, 1])")
      assert one(engine, "clickhouse_arrayCount([1, 0, 1])") == 2
      assert one(engine, "clickhouse_arrayMinus([5, 7], [1, 2])") == [4, 5]
      assert one(engine, "clickhouse_arrayMinus([5, 7], CAST(NULL AS BIGINT[]))") == [5, 7]
      assert one(engine, "clickhouse_arrayPlus([1], [2, 3])") == [3, 3]
    end

    test "multiIf, ifNull, tuple, toNullable and assumeNotNull", %{engine: engine} do
      assert one(engine, "multiIf(false, 1, true, 2, 3)") == 2
      assert one(engine, "multiIf(false, 1, false, 2, false, 3, true, 4, 5)") == 4
      assert one(engine, "ifNull(NULL, 'infinity'::DOUBLE)") == :infinity
      assert one(engine, "tuple('a')") == "a"
      assert one(engine, "tuple('a', 1)") == %{"element1" => "a", "element2" => 1}
      assert one(engine, "toNullable(5) + assumeNotNull(1)") == 6
    end

    test "anyLast, anyIf, anyOrNullIf and positionCaseInsensitive", %{engine: engine} do
      assert rows(
               engine,
               "SELECT anyLast(n) AS l, anyIf(n, n = 3) AS i, anyOrNullIf(n, n > 500) AS o FROM logs"
             ) ==
               [%{"l" => 199, "i" => 3, "o" => nil}]

      assert one(engine, "positionCaseInsensitive('node_uptime_seconds', 'UP')") == 6
      assert one(engine, "positionCaseInsensitive('abc', 'z')") == 0
    end

    test "the array functions the exponential histogram names, where the engine has a shape for them",
         %{engine: engine} do
      assert one(engine, "arraySum([1, 2])") == 3
      assert one(engine, "arraySum(CAST([] AS BIGINT[]))") == 0
      assert one(engine, "arrayMin([3, 1]) + arrayMax([3, 1])") == 4
      assert one(engine, "arrayReverse([1, 2])") == [2, 1]
      assert one(engine, "arrayConcat([1], [2])") == [1, 2]
      assert one(engine, "arrayResize([1, 2, 3], 2)") == [1, 2]
      assert one(engine, "arrayResize([1], 3)") == [1, 0, 0]
      assert one(engine, "arraySlice([1, 2, 3, 4], 2, 2)") == [2, 3]
      assert one(engine, "arraySlice([1, 2, 3, 4], 2)") == [2, 3, 4]
      assert one(engine, "arrayResize(['a'], 3, '')") == ["a", "", ""]
      assert one(engine, "emptyArrayInt64()") == []
      assert one(engine, "bitShiftLeft(1, 3) + bitShiftRight(16, 2)") == 12
      assert one(engine, "positiveModulo(-1, 5)") == 4
      assert one(engine, "exp2(3)") == 8.0
    end
  end

  describe "statements_for/1" do
    test "answers the definitions of the functions a statement names, and no others" do
      sql =
        "SELECT count(),SeverityText,toStartOfInterval(toDateTime(Timestamp), INTERVAL 1 minute) AS b " <>
          "FROM t WHERE Timestamp >= fromUnixTimestamp64Milli(1) AND Timestamp <= fromUnixTimestamp64Milli(2)"

      assert [from_unix, to_date_time, to_start] = ClickHouseFunctions.statements_for(sql)

      assert from_unix =~ "MACRO fromUnixTimestamp64Milli(x)"
      assert to_date_time =~ "MACRO toDateTime(x)"
      assert to_start =~ "MACRO toStartOfInterval(x, i)"
    end

    test "a statement in the engine's own dialect defines nothing" do
      assert ClickHouseFunctions.statements_for(
               "SELECT count(*), date_trunc('hour', ts) FROM logs GROUP BY 2"
             ) ==
               []
    end

    test "reads a name in any case, as the engine resolves it, and only before a parenthesis" do
      assert [statement] =
               ClickHouseFunctions.statements_for("SELECT tofloat64ordefault(tostring(x))") --
                 ClickHouseFunctions.statements_for("SELECT toString(x)")

      assert statement =~ "toFloat64OrDefault"

      assert ClickHouseFunctions.statements_for("SELECT has, t.match, \"uniq\" FROM t") == []
      assert ClickHouseFunctions.statements_for("SELECT my_has(x), t.uniq(x)") == []
    end

    test "every definition it can answer is one of statements/0", %{engine: engine} do
      all = ClickHouseFunctions.statements()

      for name <- ClickHouseFunctions.names() do
        assert [statement] = ClickHouseFunctions.statements_for("SELECT #{name}(x)")
        assert statement in all
      end

      Enum.each(
        ClickHouseFunctions.statements_for("SELECT toDate(x), uniq(y)"),
        &Engine.query!(engine, &1)
      )
    end
  end

  describe "what HyperDX's row click calls" do
    test "the hash of a long string matches the MD5 a client computed", %{engine: engine} do
      expected = :crypto.hash(:md5, String.duplicate("x", 1000)) |> Base.encode16(case: :lower)

      assert one(engine, "lower(hex(clickhouse_MD5(leftUTF8(repeat('x', 1200), 1000))))") ==
               expected
    end

    test "toJSONString is compact JSON text", %{engine: engine} do
      assert one(engine, "toJSONString({'a': 1, 'b': 'x'})") == ~s|{"a":1,"b":"x"}|
    end
  end

  describe "every macro is stable (T-504)" do
    test "stable?/1 knows these macros, in any case, and no other name" do
      assert ClickHouseFunctions.stable?("toStartOfInterval")
      assert ClickHouseFunctions.stable?("fromunixtimestamp64milli")
      refute ClickHouseFunctions.stable?("random")
      refute ClickHouseFunctions.stable?("coin")
    end

    test "each body calls only functions the engine's catalog reports consistent", %{
      engine: engine
    } do
      defined = MapSet.new(ClickHouseFunctions.names(), &String.downcase/1)

      called =
        engine
        |> rows(
          "SELECT macro_definition AS body FROM duckdb_functions() WHERE function_type = 'macro' " <>
            "AND NOT internal AND lower(function_name) NOT IN (#{volatile_names()})"
        )
        |> Enum.flat_map(fn %{"body" => body} ->
          Regex.scan(~r/([A-Za-z_][A-Za-z0-9_]*)\s*\(/, body, capture: :all_but_first)
        end)
        |> Enum.map(fn [name] -> String.downcase(name) end)
        |> Enum.uniq()
        |> Enum.reject(&MapSet.member?(defined, &1))

      assert "time_bucket" in called

      names = Enum.map_join(called, ", ", &"'#{&1}'")

      unstable =
        rows(
          engine,
          "SELECT DISTINCT function_name AS name, function_type AS kind, stability FROM duckdb_functions() " <>
            "WHERE lower(function_name) IN (#{names}) AND function_type <> 'macro' " <>
            "AND coalesce(stability, '') NOT IN ('CONSISTENT', 'CONSISTENT_WITHIN_QUERY')"
        )

      assert Enum.sort_by(unstable, & &1["name"]) == [
               %{"name" => "json_tree", "kind" => "table", "stability" => nil},
               %{"name" => "unnest", "kind" => "table", "stability" => nil}
             ],
             "the catalog rates no table function, so json_tree and unnest have no stability to " <>
               "read; each is a pure function of what it is given, which is what " <>
               "JSONDynamicPathsWithTypes and groupUniqArrayMap lean on (T-521). Any other name " <>
               "here is a macro calling something unrated."
    end

    test "rand and its kin are macros stable?/1 does not vouch for, and each really is volatile (T-526)",
         %{engine: engine} do
      assert ClickHouseFunctions.volatile() == ~w(rand rand32 rand64 randCanonical)

      for name <- ClickHouseFunctions.volatile() do
        refute ClickHouseFunctions.stable?(name)
        refute name in ClickHouseFunctions.names()
        assert [_definition] = ClickHouseFunctions.statements_for("SELECT #{name}()")
      end

      called =
        engine
        |> rows(
          "SELECT macro_definition AS body FROM duckdb_functions() WHERE function_type = 'macro' " <>
            "AND lower(function_name) IN (#{volatile_names()})"
        )
        |> Enum.map(& &1["body"])

      assert [_rand, _rand32, _rand64, _canonical] = called
      assert Enum.all?(called, &(&1 =~ "random()"))

      assert [%{"a" => a, "b" => b, "c" => c}] =
               rows(engine, "SELECT rand() AS a, rand() AS b, randCanonical() AS c")

      assert is_integer(a) and a >= 0 and a < 4_294_967_296

      assert [%{"odd" => odd, "high" => high}] =
               rows(
                 engine,
                 "SELECT count(*) FILTER (WHERE rand64() % 2 = 1) AS odd, " <>
                   "count(*) FILTER (WHERE rand64() > 4294967296) AS high FROM range(2000)"
               )

      assert odd > 800 and odd < 1200
      assert high > 1900
      assert a != b
      assert c >= 0.0 and c < 1.0
    end

    test "cityHash64 takes one to four arguments and is the same for the same input (T-526)", %{
      engine: engine
    } do
      assert [%{"same" => true, "one" => one, "four" => four}] =
               rows(
                 engine,
                 "SELECT cityHash64('a', 1) = cityHash64('a', 1) AS same, cityHash64('a') AS one, " <>
                   "cityHash64('a', 1, 2, 3) AS four"
               )

      assert is_integer(one) and is_integer(four)
      assert ClickHouseFunctions.stable?("cityHash64")
    end

    test "no macro shares its name with a function of the engine's own (review of T-504)" do
      engine = :"clickhouse_functions_bare_#{:erlang.unique_integer([:positive])}"
      start_supervised!({Engine, name: engine}, id: engine)

      names =
        Enum.map_join(
          ClickHouseFunctions.names() ++ ClickHouseFunctions.volatile(),
          ", ",
          &"'#{String.downcase(&1)}'"
        )

      builtins =
        rows(
          engine,
          "SELECT DISTINCT function_name AS name FROM duckdb_functions() WHERE lower(function_name) IN (#{names})"
        )

      assert builtins == []
    end

    defp volatile_names,
      do: Enum.map_join(ClickHouseFunctions.volatile(), ", ", &"'#{String.downcase(&1)}'")

    test "the check would catch a macro over a volatile function", %{engine: engine} do
      assert [%{"stability" => "VOLATILE"} | _more] =
               rows(
                 engine,
                 "SELECT stability FROM duckdb_functions() WHERE function_name = 'random'"
               )
    end
  end

  test "aggregate?/1 knows the macros that aggregate, which the engine's catalog calls macros like the rest" do
    for name <- ~w(sumIf avgIf minIf maxIf quantileIf groupArray groupArrayIf groupUniqArray
                   groupUniqArrayIf groupUniqArrayArray groupUniqArrayMap uniq uniqExact UNIQ) do
      assert ClickHouseFunctions.aggregate?(name), name
    end

    for name <-
          ~w(getSubcolumn JSONDynamicPathsWithTypes toStartOfInterval fromUnixTimestamp64Milli
                   toDateTime lower count) do
      refute ClickHouseFunctions.aggregate?(name), name
    end
  end
end
