defmodule SmolqueryVictoriaMetrics.TablesTest do
  @moduledoc """
  Which sample tables exist, and one answer from each set of them: the same
  samples in the old table, in the new ones, dealt out between them, and split
  at a moment as a switch does it.

  No two series here are equal at a moment, because `topk` and the like break a
  tie by the order of the ids, and the two layouts have other ids.
  """

  use ExUnit.Case, async: false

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

    test "points without their labels are not read, and no table at all is the old one",
         context do
      stack = VictoriaMetricsStack.start(context)
      [series, points] = VictoriaMetricsStack.tables(:points)
      :ok = VictoriaMetricsStack.create_table(stack.catalog, points)

      assert Tables.readable(stack.runtime) == {:ok, [:samples]}

      assert Tables.readable(%{stack.runtime | table: {"nowhere", "samples"}}) ==
               {:ok, [:samples]}

      :ok = VictoriaMetricsStack.create_table(stack.catalog, series)
      assert Tables.readable(stack.runtime) == {:ok, [:samples, :points]}
    end

    test "a catalog that does not answer is an error, not an empty answer", context do
      stack = VictoriaMetricsStack.start(context, layout: :points)
      silent = %{stack.catalog | config: %{stack.catalog.config | engine: :no_such_engine}}

      assert {:error, {:catalog_unavailable, _reason}} =
               Samples.select(%{stack.runtime | catalog: silent}, selector("up"), {0, 1})
    end
  end

  describe "one answer from every layout" do
    @series [
      {%{"__name__" => "http_requests_total", "job" => "api", "code" => "200", "zone" => "a"}, 1},
      {%{"__name__" => "http_requests_total", "job" => "api", "code" => "500", "zone" => "a"}, 2},
      {%{"__name__" => "http_requests_total", "job" => "web", "code" => "200"}, 3},
      {%{"__name__" => "http_errors_total", "job" => "web", "code" => "500"}, 4},
      {%{"__name__" => "http_errors_total"}, 5}
    ]

    @selectors [
      ~s|http_requests_total|,
      ~s|http_requests_total{job="api"}|,
      ~s|http_requests_total{job!="api"}|,
      ~s|http_requests_total{code=~"2.."}|,
      ~s|http_requests_total{code!~"2.."}|,
      ~s|http_requests_total{zone=""}|,
      ~s|http_requests_total{zone!=""}|,
      ~s|http_requests_total{nope="x"}|,
      ~s|http_requests_total{nope!="x"}|,
      ~s|http_requests_total{code="200",job="web" or code="500"}|,
      ~s|{__name__=~"http_.*_total",job=~"web\|api"}|,
      ~s|{__name__!="http_errors_total",job="web"}|,
      ~s|{job="web"}|,
      ~s|nothing_at_all|
    ]

    @queries for(
               selector <- @selectors,
               wrap <- [
                 {"", ""},
                 {"rate(", "[1m])"},
                 {"sum by (job) (rate(", "[2m]))"},
                 {"sum without (code) (", ")"},
                 {"count by (__name__, zone) (", ")"},
                 {"max(max_over_time(", "[90s]))"}
               ],
               do: elem(wrap, 0) <> selector <> elem(wrap, 1)
             ) ++
               [
                 "http_requests_total offset 1m",
                 "http_requests_total / on (code) group_left http_errors_total{job=\"web\"}",
                 "max_over_time(rate(http_requests_total[1m])[3m:30s])",
                 "quantile(0.5, http_requests_total)",
                 "topk(1, http_requests_total)",
                 "absent(nothing_at_all)",
                 "http_requests_total[2m]"
               ]

    defp samples(step), do: for(i <- 0..40, do: {@t0_ms + i * 15_000, (i + 1) * step})
    defp filled, do: Enum.map(@series, fn {labels, step} -> {labels, samples(step)} end)

    defp switched(stack) do
      {before, later} =
        filled()
        |> Enum.map(fn {labels, samples} ->
          {old, new} = Enum.split_with(samples, fn {ts, _} -> ts < @t0_ms + 5 * 60_000 end)
          {{labels, old}, {labels, new}}
        end)
        |> Enum.unzip()

      :ok = VictoriaMetricsStack.write(%{stack | layout: :samples}, before)
      :ok = VictoriaMetricsStack.write(%{stack | layout: :points}, later)
      stack
    end

    defp duplicated(stack) do
      :ok = VictoriaMetricsStack.write(stack, filled())

      for {labels, step} <- @series, delta <- [-1, 0, 0, 1] do
        {name, others} = Map.pop!(labels, "__name__")
        id = SeriesId.new(name, Map.to_list(others))
        until = SeriesId.until(id, @t0_ms) + delta * @day
        assert step > 0

        :ok =
          VictoriaMetricsStack.write_label_row(
            stack,
            VictoriaMetricsStack.described(id, name, others, until)
          )
      end

      stack
    end

    defp stacks(context) do
      old = VictoriaMetricsStack.start(context, layout: :samples)
      new = VictoriaMetricsStack.start(context, layout: :points)
      split = VictoriaMetricsStack.start(context, layout: :split)
      switched = VictoriaMetricsStack.start(context, layout: :split)
      :ok = VictoriaMetricsStack.write(old, filled())
      :ok = VictoriaMetricsStack.write(split, filled())

      [old: old, new: duplicated(new), split: split, switched: switched(switched)]
    end

    defp answer(stack, path, params) do
      response =
        VictoriaMetricsStack.request(stack, :get, path <> "?" <> URI.encode_query(params))

      assert response.status == 200, "#{inspect(params)}: #{response.resp_body}"
      sorted(JSON.decode!(response.resp_body)["data"])
    end

    defp sorted(%{"result" => result} = data), do: %{data | "result" => Enum.sort(result)}
    defp sorted(data), do: Enum.sort(data)

    test "for instant and range queries, metadata and label lists", context do
      [{:old, old} | others] = stacks(context)

      requests =
        for(query <- @queries, do: {"/api/v1/query", query: query, time: @t0 + 330}) ++
          for query <- @queries, not String.ends_with?(query, "total[2m]") do
            {"/api/v1/query_range", query: query, start: @t0, end: @t0 + 600, step: "20s"}
          end ++
          for selector <- @selectors,
              path <- ["series", "labels", "label/code/values", "label/__name__/values"] do
            {"/api/v1/" <> path, [{"match[]", selector}, {"start", @t0}, {"end", @t0 + 600}]}
          end

      answers = Map.new(requests, &{&1, answer(old, elem(&1, 0), elem(&1, 1))})

      empty? = fn answer -> answer in [[], %{"result" => [], "resultType" => "vector"}] end
      assert Enum.count(answers, fn {_request, answer} -> not empty?.(answer) end) > 150

      for {request, expected} <- answers, {layout, stack} <- others do
        assert {layout, request, answer(stack, elem(request, 0), elem(request, 1))} ==
                 {layout, request, expected}
      end
    end

    test "a series on both sides of the switch is one series", context do
      stack = switched(VictoriaMetricsStack.start(context, layout: :split))
      range = {@t0_ms, @t0_ms + 600_000}
      one = ~s|http_requests_total{job="web"}|

      assert {:ok, [%{labels: labels, values: values}]} =
               Samples.select(stack.runtime, selector(one), range)

      assert labels == %{"__name__" => "http_requests_total", "job" => "web", "code" => "200"}
      assert values == for(i <- 1..41, do: i * 3.0)

      id = SeriesId.new("http_requests_total", [{"job", "web"}, {"code", "200"}])

      assert {:ok, %{^id => %{name: "http_requests_total"}}} =
               Samples.series(stack.runtime, selector(one), range)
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

    test "a row speaks for the 48 hours before it, and is listed for 24", context do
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

      assert listed(stack, {first, first}) == {:ok, []}
      assert listed(stack, {boundary - @day, boundary - @day}) == {:ok, ["a"]}
      assert listed(stack, {boundary - 1, boundary - 1}) == {:ok, ["a"]}
      assert listed(stack, {boundary, boundary}) == {:ok, []}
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
