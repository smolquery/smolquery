defmodule SmolqueryVictoriaMetrics.TablesAnswersTest do
  @moduledoc """
  One answer from each set of sample tables: the same samples in the old table,
  in the new ones with label rows more than once, dealt out between them, and
  split at a moment as a switch does it.

  The four stacks are started once for the module. Each test is one kind of
  query over every selector, so it can run alone and its name says what differs.

  No two series here are equal at a moment, because `topk` and the like break a
  tie by the order of the ids, and the two layouts have other ids.
  """

  use ExUnit.Case, async: false

  alias Smolquery.Test.VictoriaMetricsStack
  alias SmolqueryVictoriaMetrics.MetricsQL
  alias SmolqueryVictoriaMetrics.Samples
  alias SmolqueryVictoriaMetrics.SeriesId

  @moduletag :capture_log
  @moduletag timeout: 300_000

  @day 86_400_000
  @t0 1_789_812_000
  @t0_ms @t0 * 1_000

  @series [
    {%{"__name__" => "http_requests_total", "job" => "api", "code" => "200", "zone" => "a"}, 1},
    {%{"__name__" => "http_requests_total", "job" => "api", "code" => "500", "zone" => "a"}, 2},
    {%{"__name__" => "http_requests_total", "job" => "web", "code" => "200"}, 3},
    {%{"__name__" => "http_errors_total", "job" => "web", "code" => "500"}, 4},
    {%{"__name__" => "http_errors_total"}, 5}
  ]

  @matching [
    ~s|http_requests_total|,
    ~s|http_requests_total{job="api"}|,
    ~s|http_requests_total{job!="api"}|,
    ~s|http_requests_total{code=~"2.."}|,
    ~s|http_requests_total{code!~"2.."}|,
    ~s|http_requests_total{zone=""}|,
    ~s|http_requests_total{zone!=""}|,
    ~s|http_requests_total{nope!="x"}|,
    ~s|http_requests_total{code="200",job="web" or code="500"}|,
    ~s|{__name__=~"http_.*_total",job=~"web\|api"}|,
    ~s|{__name__!="http_errors_total",job="web"}|,
    ~s|{job="web"}|
  ]

  @matching_nothing [~s|http_requests_total{nope="x"}|, ~s|nothing_at_all|]

  @kinds [
    {"a selector", "", ""},
    {"rate", "rate(", "[1m])"},
    {"sum by (job) of a rate", "sum by (job) (rate(", "[2m]))"},
    {"sum without (code)", "sum without (code) (", ")"},
    {"count by (__name__, zone)", "count by (__name__, zone) (", ")"},
    {"max of max_over_time", "max(max_over_time(", "[90s]))"}
  ]

  @expressions [
    "http_requests_total offset 1m",
    "http_requests_total / on (code) group_left http_errors_total{job=\"web\"}",
    "max_over_time(rate(http_requests_total[1m])[3m:30s])",
    "quantile(0.5, http_requests_total)",
    "topk(1, http_requests_total)",
    "absent(nothing_at_all)"
  ]

  @lists ["series", "labels", "label/code/values", "label/__name__/values"]

  setup_all {Smolquery.Test.ExtensionsCheckedOnce, :start}

  setup_all do
    dir = Path.join(System.tmp_dir!(), "vm_tables_answers_#{System.unique_integer([:positive])}")
    File.mkdir_p!(dir)
    on_exit(fn -> File.rm_rf!(dir) end)
    context = %{tmp_dir: dir}

    old = VictoriaMetricsStack.start(context, layout: :samples)
    new = VictoriaMetricsStack.start(context, layout: :points)
    split = VictoriaMetricsStack.start(context, layout: :split)
    switched = VictoriaMetricsStack.start(context, layout: :split)

    for stack <- [old, new, split], do: :ok = VictoriaMetricsStack.write(stack, filled())
    write_label_rows_again(new)
    write_switched(switched)

    %{old: old, others: [new: new, split: split, switched: switched]}
  end

  defp filled do
    for {labels, step} <- @series,
        do: {labels, for(i <- 0..40, do: {@t0_ms + i * 15_000, (i + 1) * step})}
  end

  defp write_label_rows_again(stack) do
    for {labels, _step} <- @series, days <- [-1, 0, 0, 1] do
      {name, others} = Map.pop!(labels, "__name__")
      id = SeriesId.new(name, Map.to_list(others))
      until = SeriesId.until(id, @t0_ms) + days * @day
      row = VictoriaMetricsStack.described(id, name, others, until)
      :ok = VictoriaMetricsStack.write_label_row(stack, row)
    end
  end

  defp write_switched(stack) do
    {before, later} =
      filled()
      |> Enum.map(fn {labels, samples} ->
        {old, new} = Enum.split_with(samples, fn {ts, _} -> ts < @t0_ms + 5 * 60_000 end)
        {{labels, old}, {labels, new}}
      end)
      |> Enum.unzip()

    :ok = VictoriaMetricsStack.write(%{stack | layout: :samples}, before)
    :ok = VictoriaMetricsStack.write(%{stack | layout: :points}, later)
  end

  defp instant(query), do: {"/api/v1/query", query: query, time: @t0 + 330}

  defp ranged(query),
    do: {"/api/v1/query_range", query: query, start: @t0, end: @t0 + 600, step: "20s"}

  defp listed(selector, list),
    do: {"/api/v1/" <> list, [{"match[]", selector}, {"start", @t0}, {"end", @t0 + 600}]}

  defp answer({path, params}, stack) do
    response = VictoriaMetricsStack.request(stack, :get, path <> "?" <> URI.encode_query(params))

    case {response.status, JSON.decode!(response.resp_body)} do
      {200, %{"data" => %{"resultType" => type, "result" => rows}}} -> {type, Enum.sort(rows)}
      {200, %{"data" => rows}} -> {"list", Enum.sort(rows)}
      {status, refusal} -> {status, refusal}
    end
  end

  defp expected_type({"/api/v1/query", [{:query, "http_requests_total[2m]"} | _]}), do: "matrix"
  defp expected_type({"/api/v1/query", _params}), do: "vector"
  defp expected_type({"/api/v1/query_range", _params}), do: "matrix"
  defp expected_type(_list), do: "list"

  defp one_answer(requests, context) do
    stacks = [{:old, context.old} | context.others]

    requests
    |> Task.async_stream(
      fn request ->
        {request, for({layout, stack} <- stacks, do: {layout, answer(request, stack)})}
      end,
      max_concurrency: 4,
      timeout: :infinity
    )
    |> Enum.map(fn {:ok, {request, [{:old, expected} | answers]}} ->
      assert {_request, {type, rows}} = {request, expected}
      assert {request, type, rows} == {request, expected_type(request), rows}

      for {layout, answer} <- answers,
          do: assert({layout, request, answer} == {layout, request, expected})

      {request, rows}
    end)
  end

  defp assert_found(requests, context) do
    for {request, rows} <- one_answer(requests, context),
        do: assert({request, rows} != {request, []})
  end

  defp assert_nothing(requests, context) do
    for {request, rows} <- one_answer(requests, context),
        do: assert({request, rows} == {request, []})
  end

  for {kind, before, later} <- @kinds do
    test "#{kind}, instant and over a range", context do
      wrapped = fn selector -> unquote(before) <> selector <> unquote(later) end
      instants = fn selectors -> Enum.map(selectors, &instant(wrapped.(&1))) end
      ranges = fn selectors -> Enum.map(selectors, &ranged(wrapped.(&1))) end

      assert_found(instants.(@matching) ++ ranges.(@matching), context)
      assert_nothing(instants.(@matching_nothing) ++ ranges.(@matching_nothing), context)
    end
  end

  test "expressions over selectors, instant and over a range", context do
    [instant("http_requests_total[2m]")]
    |> Enum.concat(Enum.map(@expressions, &instant/1))
    |> Enum.concat(Enum.map(@expressions, &ranged/1))
    |> assert_found(context)
  end

  test "series, labels and label values", context do
    assert_found(for(selector <- @matching, list <- @lists, do: listed(selector, list)), context)

    assert_nothing(
      for(selector <- @matching_nothing, list <- @lists, do: listed(selector, list)),
      context
    )
  end

  test "a series on both sides of the switch is one series", context do
    runtime = context.others[:switched].runtime
    range = {@t0_ms, @t0_ms + 600_000}
    {:ok, one} = MetricsQL.parse(~s|http_requests_total{job="web"}|)

    assert {:ok, [%{labels: labels, values: values}]} = Samples.select(runtime, one, range)
    assert labels == %{"__name__" => "http_requests_total", "job" => "web", "code" => "200"}
    assert values == for(i <- 1..41, do: i * 3.0)

    id = SeriesId.new("http_requests_total", [{"job", "web"}, {"code", "200"}])
    assert {:ok, %{^id => %{name: "http_requests_total"}}} = Samples.series(runtime, one, range)
  end
end
