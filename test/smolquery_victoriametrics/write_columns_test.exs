defmodule SmolqueryVictoriaMetrics.WriteColumnsTest do
  @moduledoc """
  Remote write into the points and series tables, read back through PromQL: the
  same answers as from the old table, the labels before the samples whatever
  fails in between, and what a write does when a table is gone.
  """

  use ExUnit.Case, async: false

  alias Explorer.DataFrame
  alias Smolquery.BufferService
  alias Smolquery.Catalog
  alias Smolquery.Engine
  alias Smolquery.IngestService
  alias Smolquery.QueryService
  alias Smolquery.RemoteWriteBodies
  alias Smolquery.Schema
  alias Smolquery.Test.MapCatalog
  alias Smolquery.Test.VictoriaMetricsStack
  alias SmolqueryVictoriaMetrics.DescribedSeries
  alias SmolqueryVictoriaMetrics.Router
  alias SmolqueryVictoriaMetrics.Runtime
  alias SmolqueryVictoriaMetrics.SeriesId
  alias SmolqueryVictoriaMetrics.Tables

  @moduletag :tmp_dir
  @moduletag :capture_log
  @moduletag timeout: 120_000

  @hour 3_600_000
  @day 24 * @hour
  @t0 1_789_812_000
  @t0_ms @t0 * 1_000

  @points {"metrics", "samples_points"}
  @series {"metrics", "samples_series"}

  @load [
    {%{"__name__" => "http_requests_total", "job" => "api", "code" => "200", "zone" => "a"}, 1},
    {%{"__name__" => "http_requests_total", "job" => "api", "code" => "500", "zone" => "a"}, 2},
    {%{"__name__" => "http_requests_total", "job" => "web", "code" => "200"}, 3},
    {%{"__name__" => "http_errors_total", "job" => "wéb \"1\"\\", "code" => "500"}, 4},
    {%{"__name__" => "up"}, 5}
  ]

  setup_all {Smolquery.Test.ExtensionsCheckedOnce, :start}

  defp load(steps), do: Enum.map(@load, fn {labels, step} -> {labels, samples(steps, step)} end)

  defp samples(steps, step),
    do: for(i <- steps, do: {@t0_ms + i * 15_000, (i + 1) * step * 1.0})

  defp up(job, times), do: {%{"__name__" => "up", "job" => job}, Enum.map(times, &{&1, 1.0})}

  defp hot_rows(buffer, table) do
    {:ok, entries} = BufferService.Client.hot_manifest(buffer, table)
    Enum.sum_by(entries, & &1.row_count)
  end

  defp rows(stack, sql) do
    {:ok, %{state: :done}, frame} = QueryService.Client.query(stack.query, sql)
    DataFrame.to_rows(frame)
  end

  defp count(stack, table) do
    [%{"n" => count}] = rows(stack, "SELECT count(*) AS n FROM metrics.#{table}")
    count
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

  describe "over HTTP" do
    defp edge(stack, columnar) do
      name = :"vm_columns_edge_#{:erlang.unique_integer([:positive])}"

      start_supervised!(
        {SmolqueryVictoriaMetrics.Supervisor,
         name: name,
         password: VictoriaMetricsStack.password(),
         port: 0,
         ingest_name: stack.runtime.ingest_name,
         query_name: stack.query,
         catalog: stack.catalog,
         columnar: columnar},
        id: name
      )

      on_exit(fn -> Runtime.delete(name) end)
      {:ok, {_ip, port}} = SmolqueryVictoriaMetrics.Supervisor.bound(name)
      "http://127.0.0.1:#{port}"
    end

    defp encoded(series) do
      series
      |> Enum.map(fn {labels, samples} ->
        RemoteWriteBodies.series([
          for({label, value} <- Enum.sort(labels), do: RemoteWriteBodies.label(label, value)),
          for({time_ms, value} <- samples, do: RemoteWriteBodies.sample(time_ms, value))
        ])
      end)
      |> IO.iodata_to_binary()
      |> RemoteWriteBodies.snappy()
    end

    defp authorization, do: {"authorization", "Bearer " <> VictoriaMetricsStack.password()}

    defp post(edge, body) do
      Req.post!(edge <> "/api/v1/write",
        body: body,
        headers: [
          {"content-type", "application/x-protobuf"},
          {"content-encoding", "snappy"},
          authorization()
        ],
        retry: false
      )
    end

    defp answer(edge, {path, params}) do
      response =
        Req.get!(edge <> path, params: params, headers: [authorization()], retry: false)

      assert response.status == 200, "#{path} #{inspect(params)}: #{inspect(response.body)}"

      case response.body["data"] do
        %{"result" => result} = data -> %{data | "result" => Enum.sort(result)}
        list -> Enum.sort(list)
      end
    end

    defp empty?(%{"result" => result}), do: result == []
    defp empty?(list), do: list == []

    test "a body that is refused gets the answer of the old path", context do
      stack = VictoriaMetricsStack.start(context, layout: :points)
      {old, new} = {edge(stack, false), edge(stack, true)}
      good = RemoteWriteBodies.series([RemoteWriteBodies.label("__name__", "m")])
      unnamed = RemoteWriteBodies.series([RemoteWriteBodies.label("job", "a")])
      not_text = RemoteWriteBodies.series([RemoteWriteBodies.label("job", <<0xFF>>)])

      repeated =
        RemoteWriteBodies.series([
          RemoteWriteBodies.label("job", "b"),
          RemoteWriteBodies.label("__name__", "m"),
          RemoteWriteBodies.label("job", "a \"1\" ü")
        ])

      late =
        RemoteWriteBodies.series([
          RemoteWriteBodies.label("__name__", "m"),
          RemoteWriteBodies.sample(9_223_372_036_854_775_807, 1.0)
        ])

      refused = [unnamed, not_text, repeated, late, <<0x0A, 9>>, <<0x0B>>, <<0x02, 0>>, <<0x80>>]

      blocks =
        Enum.map(refused, &RemoteWriteBodies.snappy(good <> &1)) ++
          [RemoteWriteBodies.snappy(unnamed <> late <> <<0x0A, 9>>), <<0x80>>]

      for block <- blocks do
        expected = post(old, block)
        answered = post(new, block)
        assert expected.status == 400
        assert {answered.status, answered.body} == {400, expected.body}
      end

      for damaged <- [<<9, 0, "a">>, <<9, 1, 1>>] do
        answered = post(new, damaged)
        assert {post(old, damaged).status, answered.status} == {400, 400}

        assert %{"errorType" => "bad_data", "error" => "snappy: corrupt input" <> _} =
                 answered.body
      end
    end

    test "a body with more samples than its size can hold is a 400", context do
      stack = VictoriaMetricsStack.start(context, layout: :points, max_decoded_bytes: 800)
      empty = RemoteWriteBodies.bytes(2, "")

      body = fn count ->
        RemoteWriteBodies.series([
          RemoteWriteBodies.label("__name__", "m"),
          :binary.copy(empty, count)
        ])
      end

      assert VictoriaMetricsStack.remote_write(stack, body.(100)).status == 204
      refused = VictoriaMetricsStack.remote_write(stack, body.(101))
      assert refused.status == 400

      assert %{"errorType" => "bad_data", "error" => "the block holds more than 100 samples" <> _} =
               JSON.decode!(refused.resp_body)

      assert count(stack, "samples_points") == 100
    end

    test "a body with more samples than the buffer ever takes is a 400, not a 429", context do
      stack =
        VictoriaMetricsStack.start(context,
          layout: :points,
          max_buffered_rows: 10,
          buffer_opts: [max_buffered_rows: 10]
        )

      write = fn count ->
        samples = for index <- 1..count, do: {@t0_ms + index, 1.0}
        body = VictoriaMetricsStack.body([{%{"__name__" => "up"}, samples}])
        response = VictoriaMetricsStack.remote_write(stack, body)
        {response.status, response.resp_body}
      end

      assert {204, ""} = write.(10)
      assert {400, text} = write.(11)
      assert text =~ "the block holds more than 10 samples"
    end

    test "a body whose label rows are more than the buffer ever takes is a 400, not a 429",
         context do
      stack =
        VictoriaMetricsStack.start(context,
          layout: :points,
          max_buffered_bytes: 10_000,
          buffer_opts: [max_buffered_bytes: 10_000]
        )

      big = String.duplicate("x", 900)

      write = fn days ->
        samples = for day <- 1..days, do: {@t0_ms - day * @day, 1.0}
        body = VictoriaMetricsStack.body([{%{"__name__" => "up", "big" => big}, samples}])
        response = VictoriaMetricsStack.remote_write(stack, body)
        {response.status, response.resp_body}
      end

      assert {400, text} = write.(30)
      assert text =~ "the labels of the block take more than 10000 bytes"
      assert count(stack, "samples_series") == 0
      assert count(stack, "samples_points") == 0
      assert {204, ""} = write.(9)
    end

    test "a body reads back as it does from the old table", context do
      old = context |> VictoriaMetricsStack.start(layout: :samples) |> edge(false)
      new = context |> VictoriaMetricsStack.start(layout: :points) |> edge(true)

      for body <- [encoded(load(0..19)), encoded(load(20..40))], edge <- [old, new] do
        assert %{status: 204, body: ""} = post(edge, body)
      end

      range = [start: @t0, end: @t0 + 600]
      selectors = [~s|http_requests_total|, ~s|{job="api"}|, ~s|{code=~"5.."}|, ~s|up|]

      requests =
        for(
          query <-
            selectors ++
              [
                ~s|http_requests_total{zone=""}|,
                ~s|rate(http_requests_total[2m])|,
                ~s|sum by (job) (rate(http_requests_total[2m]))|,
                ~s|count by (__name__) ({__name__=~".+"})|
              ],
          request <- [
            {"/api/v1/query", [query: query, time: @t0 + 330]},
            {"/api/v1/query_range", [query: query, step: "30s"] ++ range}
          ],
          do: request
        ) ++
          for path <- ["series", "labels", "label/job/values", "label/__name__/values"],
              selector <- selectors -- [~s|up|],
              do: {"/api/v1/" <> path, ["match[]": selector] ++ range}

      for request <- requests do
        expected = answer(old, request)
        assert not empty?(expected), inspect(request)
        assert {request, answer(new, request)} == {request, expected}
      end

      labels = {"/api/v1/label/job/values", range}
      assert answer(new, labels) == ["api", "web", "wéb \"1\"\\"]
    end
  end

  describe "the label rows of a body" do
    setup context do
      %{stack: VictoriaMetricsStack.start(context, layout: :points)}
    end

    test "are written once for a series, not with every body", %{stack: stack} do
      for i <- 0..4, do: :ok = VictoriaMetricsStack.write(stack, load([i]))

      assert count(stack, "samples_series") == length(@load)
      assert count(stack, "samples_points") == 5 * length(@load)
    end

    test "describe every sample of a body that crosses the hour of a series", %{stack: stack} do
      boundary = SeriesId.until(SeriesId.new("up", [{"job", "a"}]), @t0_ms)
      times = [boundary, boundary - 1, boundary - 9 * @day, boundary + @day, boundary + 1]

      :ok = VictoriaMetricsStack.write(stack, [up("a", times)])

      assert stack
             |> rows("SELECT epoch_ms(until)::BIGINT AS until FROM metrics.samples_series")
             |> Enum.map(& &1["until"])
             |> Enum.sort() ==
               [boundary - 8 * @day, boundary + @day, boundary + 2 * @day]

      for time_ms <- times, do: assert({time_ms, jobs_at(stack, time_ms)} == {time_ms, ["a"]})
    end

    test "are written for samples that are late by days", %{stack: stack} do
      :ok = VictoriaMetricsStack.write(stack, [up("a", [@t0_ms])])
      late = [@t0_ms - 1, @t0_ms - @day, @t0_ms - 3 * @day, @t0_ms - 40 * @day]
      for time_ms <- late, do: :ok = VictoriaMetricsStack.write(stack, [up("a", [time_ms])])

      for time_ms <- [@t0_ms | late], do: assert(jobs_at(stack, time_ms) == ["a"])
    end

    test "are not written for a series that has no sample left", %{stack: stack} do
      nan = 0x7FF8_0000_0000_0001

      body =
        RemoteWriteBodies.series([
          RemoteWriteBodies.label("__name__", "stale"),
          RemoteWriteBodies.sample(@t0_ms, nan)
        ])

      assert VictoriaMetricsStack.remote_write(stack, body).status == 204
      :ok = VictoriaMetricsStack.write(stack, [up("a", [@t0_ms])])
      assert [%{"name" => "up"}] = rows(stack, "SELECT name FROM metrics.samples_series")
    end

    test "take the first and the last time a sample can have", %{stack: stack} do
      times = [-377_705_116_800_000, 253_402_300_799_999, 253_402_300_799_998]

      for time_ms <- times do
        body = VictoriaMetricsStack.body([up("a", [time_ms])])
        response = VictoriaMetricsStack.remote_write(stack, body)
        assert {time_ms, response.status, response.resp_body} == {time_ms, 204, ""}
      end

      assert count(stack, "samples_points") == 3
    end
  end

  describe "a write that fails in the middle" do
    test "after its label rows loses nothing when it is sent again", context do
      stack = VictoriaMetricsStack.start(context, layout: :none)
      [series, {@points, points, clustering}] = VictoriaMetricsStack.tables(:points)
      [value] = Enum.filter(points.fields, &(&1.name == "value"))
      without_value = %{points | fields: points.fields -- [value]}
      :ok = VictoriaMetricsStack.create_table(stack.catalog, series)
      :ok = VictoriaMetricsStack.create_table(stack.catalog, {@points, without_value, clustering})
      body = VictoriaMetricsStack.body(load(0..3))

      response = VictoriaMetricsStack.remote_write(stack, body)
      assert response.status == 500
      assert response.resp_body =~ "columns_mismatch"
      assert hot_rows(stack.buffer, @series) == length(@load)
      assert hot_rows(stack.buffer, @points) == 0

      :ok = Catalog.alter_table(stack.catalog, @points, {:add_column, %{value | nullable: true}})
      :ok = IngestService.Client.invalidate(stack.runtime.ingest_name, @points)
      assert VictoriaMetricsStack.remote_write(stack, body).status == 204
      assert VictoriaMetricsStack.remote_write(stack, body).status == 204

      assert count(stack, "samples_series") == length(@load)
      assert count(stack, "samples_points") == 4 * length(@load)

      assert rows(
               stack,
               "SELECT count(*) AS n FROM metrics.samples_points " <>
                 "ANTI JOIN metrics.samples_series USING (series)"
             ) == [%{"n" => 0}]
    end

    test "at its label rows writes no sample, and lists them again", context do
      stack = VictoriaMetricsStack.start(context, layout: :none)
      [{@series, series, clustering}, points] = VictoriaMetricsStack.tables(:points)
      [until] = Enum.filter(series.fields, &(&1.name == "until"))
      without_until = %{series | fields: series.fields -- [until]}
      :ok = VictoriaMetricsStack.create_table(stack.catalog, points)
      :ok = VictoriaMetricsStack.create_table(stack.catalog, {@series, without_until, clustering})
      body = VictoriaMetricsStack.body(load(0..3))

      response = VictoriaMetricsStack.remote_write(stack, body)
      assert response.status == 500
      assert response.resp_body =~ "its labels were refused: unknown column"
      assert hot_rows(stack.buffer, @series) == 0
      assert hot_rows(stack.buffer, @points) == 0

      :ok = Catalog.alter_table(stack.catalog, @series, {:add_column, %{until | nullable: true}})
      :ok = IngestService.Client.invalidate(stack.runtime.ingest_name, @series)
      assert VictoriaMetricsStack.remote_write(stack, body).status == 204
      assert count(stack, "samples_series") == length(@load)
      assert count(stack, "samples_points") == 4 * length(@load)
    end
  end

  test "a column added to the points table does not stop the writes", context do
    stack = VictoriaMetricsStack.start(context, layout: :points, verify_columns: true)
    :ok = VictoriaMetricsStack.write(stack, [up("a", [@t0_ms])])

    [note] = Schema.new!([{"note", :string}]).fields
    :ok = Catalog.alter_table(stack.catalog, @points, {:add_column, note})
    :ok = IngestService.Client.invalidate(stack.runtime.ingest_name, @points)

    :ok = VictoriaMetricsStack.write(stack, [up("b", [@t0_ms])])
    assert jobs_at(stack, @t0_ms) == ["a", "b"]

    assert rows(stack, "SELECT count(*) AS n, count(note) AS notes FROM metrics.samples_points") ==
             [%{"n" => 2, "notes" => 0}]
  end

  describe "a table that is gone" do
    setup context do
      %{
        stack:
          VictoriaMetricsStack.start(context,
            layout: :points,
            verify_columns: true,
            buffer_opts: [retire_grace_ms: 0]
          )
      }
    end

    defp sealed_and_dropped(stack, {dataset, table} = ref) do
      {:ok, entries} = BufferService.Client.hot_manifest(stack.buffer, ref)
      ids = Enum.map(entries, & &1.id)
      {:ok, snapshot} = Catalog.current_snapshot(stack.catalog)
      :ok = BufferService.Client.retire(stack.buffer, ref, ids, snapshot)
      :ok = await_no_hot_rows(stack.buffer, ref, 500)

      {:ok, _dropped} =
        Engine.query(stack.catalog.config.engine, "DROP TABLE lake.#{dataset}.#{table}")
    end

    defp await_no_hot_rows(buffer, ref, attempts) when attempts > 0 do
      case BufferService.Client.hot_manifest(buffer, ref) do
        {:ok, []} ->
          :ok

        {:ok, _entries} ->
          Process.sleep(20)
          await_no_hot_rows(buffer, ref, attempts - 1)
      end
    end

    test "takes its labels along, and the next body that needs one brings all of them back",
         %{stack: stack} do
      :ok = VictoriaMetricsStack.write(stack, [up("a", [@t0_ms]), up("b", [@t0_ms])])
      assert jobs_at(stack, @t0_ms) == ["a", "b"]

      sealed_and_dropped(stack, @series)
      refute match?({:ok, _schema}, Catalog.table_schema(stack.catalog, @series))

      later = @t0_ms + 60_000
      body = VictoriaMetricsStack.body(for job <- ["a", "b", "c"], do: up(job, [later]))
      assert VictoriaMetricsStack.remote_write(stack, body).status == 204

      assert count(stack, "samples_series") == 3
      assert count(stack, "samples_points") == 5
      assert jobs_at(stack, later) == ["a", "b", "c"]
      assert jobs_at(stack, @t0_ms) == ["a", "b"]
    end

    test "is created again when it held the samples, and the labels are written again",
         %{stack: stack} do
      :ok = VictoriaMetricsStack.write(stack, [up("a", [@t0_ms])])
      sealed_and_dropped(stack, @points)
      Process.sleep(1_100)

      :ok = VictoriaMetricsStack.write(stack, [up("a", [@t0_ms + 60_000])])

      assert count(stack, "samples_points") == 1
      assert count(stack, "samples_series") == 2
      assert jobs_at(stack, @t0_ms + 60_000) == ["a"]
    end
  end

  test "a series with old samples in the old table and new ones here is one series", context do
    stack = VictoriaMetricsStack.start(context, layout: :split)
    :ok = VictoriaMetricsStack.write(%{stack | layout: :samples}, load(0..19))
    :ok = VictoriaMetricsStack.write(%{stack | layout: :points}, load(20..40))

    alone = VictoriaMetricsStack.start(context, layout: :samples)
    :ok = VictoriaMetricsStack.write(alone, load(0..40))

    for query <- [~s|{__name__=~".+"}[10m]|, ~s|sum by (job) (rate(http_requests_total[5m]))|] do
      params = URI.encode_query(query: query, time: @t0 + 600)

      [both, expected] =
        for source <- [stack, alone] do
          response = VictoriaMetricsStack.request(source, :get, "/api/v1/query?" <> params)
          assert response.status == 200
          Enum.sort(JSON.decode!(response.resp_body)["data"]["result"])
        end

      assert both != []
      assert both == expected
    end
  end

  describe "the first write" do
    setup context do
      unique = :erlang.unique_integer([:positive])

      {buffer, ingest, name} =
        {:"vm_c_buffer_#{unique}", :"vm_c_ingest_#{unique}", :"vm_c_#{unique}"}

      catalog = MapCatalog.new()

      start_supervised!(
        {BufferService.Supervisor,
         name: buffer, dir: Path.join(context.tmp_dir, "buffer"), flush_max_rows: 1},
        id: buffer
      )

      start_supervised!(
        {IngestService.Supervisor, name: ingest, catalog: catalog, buffer_name: buffer},
        id: ingest
      )

      runtime =
        Runtime.new(
          name: name,
          password: "p",
          ingest_name: ingest,
          catalog: catalog,
          columnar: true
        )

      Runtime.put(runtime)
      start_supervised!({DescribedSeries, runtime})

      on_exit(fn ->
        BufferService.Runtime.delete(buffer)
        IngestService.Runtime.delete(ingest)
        Runtime.delete(name)
      end)

      %{runtime: runtime, buffer: buffer, catalog: catalog}
    end

    defp first_write(runtime, body) do
      Plug.Test.conn(:post, "/api/v1/write", body)
      |> Plug.Conn.put_req_header("content-type", "application/x-protobuf")
      |> Plug.Conn.put_req_header("authorization", "Bearer p")
      |> Router.call(runtime.name)
    end

    test "creates the tables the queries read, for all writers that miss them", context do
      %{runtime: runtime, buffer: buffer, catalog: catalog} = context

      statuses =
        1..16
        |> Enum.map(fn job ->
          body = VictoriaMetricsStack.body([up("shared", [@t0_ms + job]), up("#{job}", [@t0_ms])])
          Task.async(fn -> first_write(runtime, body).status end)
        end)
        |> Task.await_many(60_000)

      assert Enum.uniq(statuses) == [204]
      assert hot_rows(buffer, @points) == 32

      for {table, expected, clustering} <- Tables.definitions(runtime, :points) do
        assert {:ok, %Schema{} = schema} = Catalog.table_schema(catalog, table)
        assert schema.clustering == clustering

        assert Enum.map(schema.fields, &{&1.name, &1.type, &1.nullable}) ==
                 Enum.map(expected.fields, &{&1.name, &1.type, &1.nullable})
      end

      assert hot_rows(buffer, @series) in 17..32

      write_again = fn after_ms ->
        for job <- 1..16 do
          body = VictoriaMetricsStack.body([up("#{job}", [@t0_ms + after_ms])])
          assert first_write(runtime, body).status == 204
        end

        hot_rows(buffer, @series)
      end

      described = write_again.(1)
      assert described in 17..48
      assert write_again.(2) == described
    end
  end
end
