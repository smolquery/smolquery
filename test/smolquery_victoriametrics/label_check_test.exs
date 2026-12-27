defmodule SmolqueryVictoriaMetrics.LabelCheckTest do
  @moduledoc """
  The described set of a node after its label table was dropped, lost a segment
  or did not answer, over the real write and query paths.
  """

  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias Explorer.DataFrame
  alias Smolquery.BufferService
  alias Smolquery.Catalog
  alias Smolquery.Catalog.DuckLake
  alias Smolquery.Engine
  alias Smolquery.Telemetry
  alias Smolquery.Test.VictoriaMetricsStack
  alias SmolqueryVictoriaMetrics.DescribedSeries
  alias SmolqueryVictoriaMetrics.LabelCheck
  alias SmolqueryVictoriaMetrics.RemoteWriteColumns
  alias SmolqueryVictoriaMetrics.Runtime
  alias SmolqueryVictoriaMetrics.Samples
  alias SmolqueryVictoriaMetrics.SeriesId

  @moduletag :tmp_dir
  @moduletag :capture_log
  @moduletag timeout: 120_000

  @day 86_400_000
  @series {"metrics", "samples_series"}

  setup_all {Smolquery.Test.ExtensionsCheckedOnce, :start}

  setup context do
    stack =
      VictoriaMetricsStack.start(context,
        layout: :points,
        verify_columns: true,
        buffer_opts: [retire_grace_ms: 0]
      )

    now_ms = System.os_time(:millisecond)
    %{stack: stack, now_ms: now_ms, memory: DescribedSeries.memory!(stack.columnar)}
  end

  defp write(stack, jobs, time_ms) do
    series = for job <- jobs, do: {%{"__name__" => "up", "job" => job}, [{time_ms, 1.0}]}
    :ok = VictoriaMetricsStack.write(stack, series)
  end

  defp jobs_at(stack, time_ms) do
    params = URI.encode_query(query: "up", time: time_ms / 1_000)
    response = VictoriaMetricsStack.request(stack, :get, "/api/v1/query?" <> params)
    200 = response.status

    response.resp_body
    |> JSON.decode!()
    |> get_in(["data", "result"])
    |> Enum.map(& &1["metric"]["job"])
    |> Enum.sort()
  end

  defp label_rows(stack) do
    {:ok, frame} =
      Samples.run(
        stack.writer,
        "SELECT labels['job'] AS job, count(*) AS rows FROM metrics.samples_series " <>
          "WHERE labels['job'] NOT LIKE 'there-%' GROUP BY job",
        [],
        []
      )

    for %{"job" => job, "rows" => rows} <- DataFrame.to_rows(frame), into: %{}, do: {job, rows}
  end

  defp described(memory), do: RemoteWriteColumns.memory_stats(memory).described

  defp owner(stack),
    do: Process.whereis(Runtime.described_series(stack.columnar))

  defp check_by_timer(stack) do
    owner = owner(stack)
    send(owner, :check)
    assert %{checking: {_monitor, []}} = :sys.get_state(owner)
    await(fn -> :sys.get_state(owner).checking == nil end, 500)
  end

  defp hot_ids(stack) do
    {:ok, entries} = BufferService.Client.hot_manifest(stack.buffer, @series)
    Enum.map(entries, & &1.id)
  end

  defp lose(stack, ids) do
    {:ok, snapshot} = Catalog.current_snapshot(stack.catalog)
    :ok = BufferService.Client.retire(stack.buffer, @series, ids, snapshot)
    await(fn -> not Enum.any?(hot_ids(stack), &(&1 in ids)) end, 500)
  end

  defp await(done?, attempts) when attempts > 0 do
    if done?.() do
      :ok
    else
      Process.sleep(20)
      await(done?, attempts - 1)
    end
  end

  test "a lost segment: known series write their labels again, and nothing stays hidden",
       %{stack: stack, now_ms: now_ms, memory: memory} do
    write(stack, ["a"], now_ms - 180_000)
    lost = hot_ids(stack)
    write(stack, ["b"], now_ms - 180_000)
    lose(stack, lost)

    write(stack, ["a", "b"], now_ms - 90_000)
    assert jobs_at(stack, now_ms - 90_000) == ["b"]
    assert described(memory) == 2

    assert DescribedSeries.check(stack.columnar) == :ok
    assert described(memory) == 1

    write(stack, ["a", "b"], now_ms)
    for ago <- [180_000, 90_000, 0], do: assert(jobs_at(stack, now_ms - ago) == ["a", "b"])
    assert [_b, _a_again] = hot_ids(stack)
  end

  test "a loss on a node that nobody writes to is found before the next sample comes",
       %{stack: stack, now_ms: now_ms, memory: memory} do
    write(stack, ["a", "b"], now_ms - 300_000)
    lose(stack, hot_ids(stack))

    check_by_timer(stack)
    assert described(memory) == 0

    write(stack, ["a", "b"], now_ms)
    for ago <- [300_000, 0], do: assert(jobs_at(stack, now_ms - ago) == ["a", "b"])
  end

  test "a series without samples leaves the set when its label row ends, and an empty set needs no check",
       %{stack: stack, now_ms: now_ms, memory: memory} do
    write(stack, ["a"], now_ms)
    write(stack, ["a"], now_ms - 10 * @day)
    until_ms = SeriesId.until(SeriesId.new("up", [{"job", "a"}]), now_ms)
    assert until_ms - now_ms <= @day

    assert LabelCheck.run(stack.writer, memory, until_ms - 1) == :ok
    assert described(memory) == 1
    check_by_timer(stack)

    assert LabelCheck.run(stack.writer, memory, until_ms) == :ok
    assert %{described: 0, described_past: 0} = RemoteWriteColumns.memory_stats(memory)

    owner = owner(stack)
    before = :sys.get_state(owner)
    send(owner, :check)
    assert %{checking: nil, checked_at: checked_at} = :sys.get_state(owner)
    assert checked_at > before.checked_at
  end

  test "a lost segment with rows of the past: a sender of history writes them again",
       %{stack: stack, now_ms: now_ms, memory: memory} do
    write(stack, ["a"], now_ms)
    write(stack, ["a"], now_ms - 10 * @day)
    [_present, past] = hot_ids(stack)
    write(stack, ["a"], now_ms - 10 * @day + 1_000)
    assert [_, _] = hot_ids(stack)
    lose(stack, [past])
    assert jobs_at(stack, now_ms - 10 * @day) == []

    assert DescribedSeries.check(stack.columnar) == :ok
    assert %{described: 1, described_past: 0} = RemoteWriteColumns.memory_stats(memory)

    write(stack, ["a"], now_ms - 10 * @day + 2_000)
    assert [_, _] = hot_ids(stack)
    assert jobs_at(stack, now_ms - 10 * @day) == ["a"]
  end

  test "a sender of history writes its label rows once, and the set forgets them after it",
       %{stack: stack, now_ms: now_ms, memory: memory} do
    old = now_ms - 40 * @day
    write(stack, ["live", "both"], now_ms)
    write(stack, ["old", "both"], old)
    write(stack, ["clock"], 1_000)
    written = length(hot_ids(stack))

    for index <- 1..3 do
      assert DescribedSeries.check(stack.columnar) == :ok
      write(stack, ["old", "both"], old + index)
      write(stack, ["clock"], 1_000 + index)
      write(stack, ["live"], now_ms + index)
    end

    assert length(hot_ids(stack)) == written
    assert jobs_at(stack, old + 3) == ["both", "old"]

    for _check <- 1..2, do: assert(DescribedSeries.check(stack.columnar) == :ok)
    assert %{described: 2, described_past: 0} = RemoteWriteColumns.memory_stats(memory)
  end

  test "a dropped table: it is created again, and known series write their labels again",
       %{stack: stack, now_ms: now_ms, memory: memory} do
    write(stack, ["a", "b"], now_ms - 180_000)
    lose(stack, hot_ids(stack))
    {:ok, _} = Engine.query(stack.catalog.config.engine, "DROP TABLE lake.metrics.samples_series")
    write(stack, ["a", "b"], now_ms - 90_000)

    assert DescribedSeries.check(stack.columnar) == :ok
    assert described(memory) == 0
    assert {:ok, _schema} = Catalog.table_schema(stack.catalog, @series)

    write(stack, ["a", "b"], now_ms)
    for ago <- [180_000, 90_000, 0], do: assert(jobs_at(stack, now_ms - ago) == ["a", "b"])
  end

  test "a check leaves the series that the present needs, and the others while they are used", %{
    stack: stack,
    now_ms: now_ms,
    memory: memory
  } do
    write(stack, ["a", "b"], now_ms)
    write(stack, ["late"], now_ms - 3 * @day)
    write(stack, ["future"], now_ms + 30 * @day)
    write(stack, ["both"], now_ms + 30 * @day)
    write(stack, ["both"], now_ms)
    assert described(memory) == 5

    assert LabelCheck.run(stack.writer, memory, now_ms) == :ok
    assert %{described: 5, described_past: 1} = RemoteWriteColumns.memory_stats(memory)

    assert LabelCheck.run(stack.writer, memory, now_ms) == :ok
    assert %{described: 3, described_past: 0} = RemoteWriteColumns.memory_stats(memory)

    written = length(hot_ids(stack))
    write(stack, ["a", "b", "both"], now_ms)
    assert length(hot_ids(stack)) == written
  end

  test "each node knows its own series, and writes one label row for each of them",
       %{stack: stack, now_ms: now_ms} do
    small = %{stack.writer | name: :"#{stack.columnar}_small", described_series_entries: 4}
    Runtime.put(small)
    on_exit(fn -> Runtime.delete(small.name) end)
    start_supervised!({DescribedSeries, small}, id: :small)
    here = %{stack | columnar: small.name}

    write(stack, ["shared" | for(index <- 1..8, do: "there-#{index}")], now_ms)
    write(here, ["here"], now_ms)

    for index <- 1..4 do
      assert DescribedSeries.check(small.name) == :ok
      write(here, ["here", "new", "shared"], now_ms + index)
    end

    assert described(DescribedSeries.memory!(small.name)) == 3
    assert label_rows(stack) == %{"here" => 1, "new" => 1, "shared" => 2}
  end

  test "a sender of history writes its rows once, however many other rows the table has for its days",
       %{stack: stack, now_ms: now_ms} do
    small = %{stack.writer | name: :"#{stack.columnar}_small", described_series_entries: 2}
    Runtime.put(small)
    on_exit(fn -> Runtime.delete(small.name) end)
    start_supervised!({DescribedSeries, small}, id: :small)
    here = %{stack | columnar: small.name}
    old = now_ms - 40 * @day

    write(stack, for(index <- 1..1_000, do: "there-#{index}"), old)
    write(here, ["here", "also-here"], old)

    for index <- 1..3 do
      assert DescribedSeries.check(small.name) == :ok
      write(here, ["here", "also-here"], old + index)
    end

    assert label_rows(stack) == %{"here" => 1, "also-here" => 1}
  end

  test "an import with more rows than one query asks for: the check finds all of them",
       %{stack: stack, now_ms: now_ms, memory: memory} do
    import = large_import(now_ms)
    :ok = VictoriaMetricsStack.write(stack, import)
    written = hot_ids(stack)
    assert %{described: 1_000, described_past: 129_000} = RemoteWriteColumns.memory_stats(memory)

    assert DescribedSeries.check(stack.columnar) == :ok
    assert %{described: 1_000, described_past: 129_000} = RemoteWriteColumns.memory_stats(memory)
    :ok = VictoriaMetricsStack.write(stack, import)
    assert hot_ids(stack) == written
  end

  test "a read of other days that fails after its first query keeps what that one found",
       %{stack: stack, now_ms: now_ms, memory: memory} do
    :ok = VictoriaMetricsStack.write(stack, large_import(now_ms))
    :ok = RemoteWriteColumns.describe(memory, past_the_calendar())
    assert %{described: 1_001, described_past: 129_000} = RemoteWriteColumns.memory_stats(memory)

    logged = capture_log(fn -> assert DescribedSeries.check(stack.columnar) == :ok end)

    assert logged =~ "not all label rows for samples of other days were checked"
    assert %{described: 1_000, described_past: 99_000} = RemoteWriteColumns.memory_stats(memory)
  end

  defp large_import(now_ms) do
    days = for ago <- 0..258//2, do: {now_ms - (300 + ago) * @day, 1.0}
    for index <- 1..1_000, do: {%{"__name__" => "up", "job" => "#{index}"}, days}
  end

  defp past_the_calendar do
    %{
      label_rows: %{count: 1, series: <<1::native-64>>, until_ms: <<4_000_000 * @day::native-64>>},
      epoch: 0
    }
  end

  test "a check that fails keeps the set", %{stack: stack, now_ms: now_ms, memory: memory} do
    write(stack, ["a", "b"], now_ms)

    for broken <- [
          %{stack.writer | query_name: :no_such_query_service},
          %{stack.writer | catalog: DuckLake.new(engine: :no_such_engine)},
          %{stack.writer | described_series_entries: 0}
        ] do
      assert {:error, _reason} = LabelCheck.run(broken, memory, now_ms)
      assert described(memory) == 2
    end
  end

  test "a failed read of other days forgets their rows, and still finds what the present lost",
       %{stack: stack, now_ms: now_ms, memory: memory} do
    write(stack, ["lost"], now_ms)
    lost = hot_ids(stack)
    write(stack, ["kept"], now_ms)
    write(stack, ["old"], now_ms - 10 * @day)
    lose(stack, lost)

    :ok = RemoteWriteColumns.describe(memory, past_the_calendar())
    assert described(memory) == 4

    logged = capture_log(fn -> assert DescribedSeries.check(stack.columnar) == :ok end)

    assert logged =~ "not all label rows for samples of other days were checked"
    assert described(memory) == 1
    write(stack, ["lost", "kept", "old"], now_ms)
    assert jobs_at(stack, now_ms) == ["kept", "lost", "old"]
  end

  test "the owner checks as long as the set holds a series, and publishes sizes and age",
       %{stack: stack, now_ms: now_ms} do
    owner = owner(stack)
    started = :sys.get_state(owner)
    write(stack, ["a", "b"], now_ms)

    ages =
      for _tick <- 1..3 do
        check_by_timer(stack)
        :sys.get_state(owner).checked_at
      end

    assert [started.checked_at | ages] == Enum.sort([started.checked_at | ages])
    assert Enum.uniq(ages) == ages

    send(owner, :measure)
    :sys.get_state(owner)
    rendered = Telemetry.render()
    assert rendered =~ "# TYPE smolquery_victoriametrics_label_check_age_seconds gauge"

    for name <- ["described_series", "label_cache_runs", "label_cache_bytes"],
        do: assert(rendered =~ "\nsmolquery_victoriametrics_#{name} ")
  end

  test "the timer starts it", %{stack: stack, now_ms: now_ms} do
    write(stack, ["a"], now_ms)
    often = %{stack.writer | name: :"#{stack.columnar}_often", label_check_interval_ms: 20}
    owner = start_supervised!({DescribedSeries, often}, id: :often)
    memory = DescribedSeries.memory!(often.name)
    body = VictoriaMetricsStack.body([{%{"__name__" => "up", "job" => "b"}, [{now_ms, 1.0}]}])

    {:ok, columns} = RemoteWriteColumns.decode(memory, body, :identity, max_bytes: 1_000)
    :ok = RemoteWriteColumns.describe(memory, columns)
    assert described(memory) == 1

    await(fn -> described(memory) == 0 end, 500)
    assert Process.alive?(owner)
  end

  test "a table with more than ten times the set fails the check, and the log says what to do",
       %{stack: stack, now_ms: now_ms} do
    write(stack, for(index <- 1..11, do: "job-#{index}"), now_ms)
    small = %{stack.writer | name: :"#{stack.columnar}_tiny", described_series_entries: 1}
    start_supervised!({DescribedSeries, small}, id: :tiny)

    logged =
      capture_log(fn ->
        assert {:error, {:job, {:result_too_large, 10}}} = DescribedSeries.check(small.name)
      end)

    assert logged =~ "describes more than 10 series"
    assert logged =~ "SMOLQUERY_VICTORIAMETRICS_DESCRIBED_SERIES_ENTRIES"
  end

  test "a check that fails leaves the age of the last good one", %{stack: stack, now_ms: now_ms} do
    write(stack, ["a"], now_ms)
    broken = %{stack.writer | name: :"#{stack.columnar}_broken", query_name: :no_such_service}
    owner = start_supervised!({DescribedSeries, broken}, id: :broken)
    before = :sys.get_state(owner)

    assert {:error, _reason} = DescribedSeries.check(broken.name)
    assert :sys.get_state(owner) == before
  end
end
