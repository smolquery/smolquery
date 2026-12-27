defmodule SmolqueryVictoriaMetrics.TablesTest do
  @moduledoc """
  Which sample tables exist, the hours that a label row speaks for, and the
  hot files that a query opens in each table. That each set of tables gives the
  same answers is in `SmolqueryVictoriaMetrics.TablesAnswersTest`.
  """

  use ExUnit.Case, async: false

  alias Smolquery.Catalog
  alias Smolquery.QueryService.Client
  alias Smolquery.Test.VictoriaMetricsStack
  alias SmolqueryVictoriaMetrics.Labels
  alias SmolqueryVictoriaMetrics.MetricsQL
  alias SmolqueryVictoriaMetrics.Samples
  alias SmolqueryVictoriaMetrics.SeriesId
  alias SmolqueryVictoriaMetrics.Tables

  @moduletag :tmp_dir
  @moduletag :capture_log
  @moduletag timeout: 300_000

  @hour 3_600_000
  @day 24 * @hour
  @t0 1_789_812_000
  @t0_ms @t0 * 1_000

  setup_all {Smolquery.Test.ExtensionsCheckedOnce, :start}

  defp selector(text) do
    {:ok, expr} = MetricsQL.parse(text)
    expr
  end

  describe "readable/1" do
    test "names the sources whose tables exist", context do
      for layout <- [:samples, :points, :split] do
        stack = VictoriaMetricsStack.start(context, layout: layout)
        expected = %{samples: [:samples], points: [:points], split: [:samples, :points]}
        assert Tables.readable(stack.runtime) == {:ok, expected[layout]}
      end
    end

    test "labels without their points are not read, and no table at all is the old one",
         context do
      stack = VictoriaMetricsStack.start(context)
      [series, points] = VictoriaMetricsStack.tables(:points)
      :ok = VictoriaMetricsStack.create_table(stack.catalog, series)

      assert Tables.readable(stack.runtime) == {:ok, [:samples]}

      assert Tables.readable(%{stack.runtime | table: {"nowhere", "samples"}}) ==
               {:ok, [:samples]}

      :ok = VictoriaMetricsStack.create_table(stack.catalog, points)
      assert Tables.readable(stack.runtime) == {:ok, [:samples, :points]}
    end

    test "points without their labels are an error, until the label table is back", context do
      for layout <- [:samples, :none] do
        stack = VictoriaMetricsStack.start(context, layout: layout)
        [series, points] = VictoriaMetricsStack.tables(:points)
        if layout == :none, do: :ok = Catalog.create_dataset(stack.catalog, "metrics")
        :ok = VictoriaMetricsStack.create_table(stack.catalog, points)

        for path <- [
              "query?query=up",
              "query?query=sum(rate(up[5m]))",
              "query_range?query=up&start=#{@t0}&end=#{@t0 + 60}&step=15",
              "series?match[]=up",
              "labels",
              "label/job/values"
            ] do
          response = VictoriaMetricsStack.request(stack, :get, "/api/v1/" <> path)
          assert response.status == 503

          assert %{"errorType" => "unavailable", "error" => text} =
                   JSON.decode!(response.resp_body)

          assert text =~ "metrics.samples_series is missing"
        end

        :ok = VictoriaMetricsStack.create_table(stack.catalog, series)
        assert VictoriaMetricsStack.request(stack, :get, "/api/v1/query?query=up").status == 200
      end
    end

    test "a catalog that does not answer is an error, not an empty answer", context do
      stack = VictoriaMetricsStack.start(context, layout: :points)
      silent = %{stack.catalog | config: %{stack.catalog.config | engine: :no_such_engine}}

      assert {:error, {:catalog_unavailable, _reason}} =
               Samples.select(%{stack.runtime | catalog: silent}, selector("up"), {0, 1})
    end
  end

  describe "create/2" do
    test "creates what is missing, as the definitions say, and leaves the rest", context do
      stack = VictoriaMetricsStack.start(context, layout: :none)
      [series, points] = Tables.definitions(stack.runtime, :points)
      :ok = VictoriaMetricsStack.create_table(stack.catalog, series)

      assert Tables.create(stack.runtime, :points) == :ok
      assert Tables.create(stack.runtime, :points) == :ok

      for {table, expected, clustering} <- [series, points] do
        assert {:ok, schema} = Catalog.table_schema(stack.catalog, table)
        assert schema.clustering == clustering
        assert Enum.map(schema.fields, & &1.name) == Enum.map(expected.fields, & &1.name)
        assert Enum.map(schema.fields, & &1.type) == Enum.map(expected.fields, & &1.type)
      end

      assert {:error, _missing} = Catalog.table_schema(stack.catalog, stack.runtime.table)
      assert Tables.readable(stack.runtime) == {:ok, [:points]}
    end
  end

  describe "the hour a label row ends at" do
    setup context do
      stack = VictoriaMetricsStack.start(context, layout: :points)
      labels = %{"job" => "a"}
      id = SeriesId.new("up", Map.to_list(labels))
      boundary = SeriesId.until(id, @t0_ms)
      %{stack: stack, id: id, labels: labels, boundary: boundary}
    end

    defp found(stack, ts) do
      {:ok, series} = Samples.select(stack.runtime, selector("up"), {ts, ts})
      Enum.flat_map(series, & &1.timestamps)
    end

    defp listed(stack, range), do: Labels.values(stack.runtime, "job", nil, range, 10)

    test "a sample exactly at it is found by the row of the next day", context do
      %{stack: stack, id: id, labels: labels, boundary: boundary} = context
      :ok = VictoriaMetricsStack.insert_points(stack, [{id, boundary, 1.0}])
      row = &VictoriaMetricsStack.described(id, "up", labels, &1)

      :ok = VictoriaMetricsStack.write_label_row(stack, row.(boundary))
      assert found(stack, boundary) == []

      :ok = VictoriaMetricsStack.write_label_row(stack, row.(boundary + @day))
      assert found(stack, boundary) == [boundary]
      assert listed(stack, {boundary, boundary}) == {:ok, ["a"]}
    end

    test "a row speaks for the 48 hours before it, for a query and for a list", context do
      %{stack: stack, id: id, labels: labels, boundary: boundary} = context
      row = VictoriaMetricsStack.described(id, "up", labels, boundary)
      :ok = VictoriaMetricsStack.write_label_row(stack, row)
      first = boundary - 2 * @day
      times = [first - 1, first, boundary - @day, boundary - 1, boundary]
      :ok = VictoriaMetricsStack.insert_points(stack, for(ts <- times, do: {id, ts, 1.0}))

      assert Enum.map(times, &found(stack, &1)) == [
               [],
               [first],
               [boundary - @day],
               [boundary - 1],
               []
             ]

      assert Enum.map(times, &listed(stack, {&1, &1})) ==
               [{:ok, []}, {:ok, ["a"]}, {:ok, ["a"]}, {:ok, ["a"]}, {:ok, []}]
    end

    test "a list names a series whose older samples came after the newer ones", context do
      %{stack: stack, boundary: boundary} = context
      up = &[{%{"__name__" => "up", "job" => "late"}, [{&1, 1.0}]}]
      :ok = VictoriaMetricsStack.write(stack, up.(boundary))
      :ok = VictoriaMetricsStack.write(stack, up.(boundary - @day))
      range = {boundary - @day - @hour, boundary - @day + @hour}

      assert {:ok, [_one_series]} = Samples.select(stack.runtime, selector("up"), range)
      assert listed(stack, range) == {:ok, ["late"]}
      assert {:ok, series} = Samples.series(stack.runtime, selector("up"), range)
      assert [%{labels: %{"job" => "late"}}] = Map.values(series)
    end
  end

  test "a query for one metric over one hour opens only its hot files, in each table",
       context do
    stack = VictoriaMetricsStack.start(context, layout: :split)

    for name <- ["up", "down"], day <- 0..2, layout <- [:samples, :points] do
      :ok =
        VictoriaMetricsStack.write(%{stack | layout: layout}, [
          {%{"__name__" => name, "job" => "a"}, [{@t0_ms + 3 * day * @day, 1.0}]}
        ])
    end

    range = {@t0_ms, @t0_ms + @hour}

    for {sources, total, scanned} <- [
          {[:samples], 6, 1},
          {[:points], 12, 2},
          {[:samples, :points], 18, 3}
        ] do
      {:ok, sql, params} = Samples.select_query(stack.runtime, selector("up"), range, sources)
      assert {:ok, %{state: :done} = job, frame} = Client.query(stack.query, sql, params: params)

      assert Explorer.DataFrame.n_rows(frame) == 1
      assert {sources, job.statistics.hot.files_total} == {sources, total}
      assert {sources, job.statistics.hot.files_scanned} == {sources, scanned}
    end
  end
end
