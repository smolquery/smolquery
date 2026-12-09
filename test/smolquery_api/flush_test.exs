defmodule SmolqueryApi.FlushControllerTest do
  @moduledoc """
  `POST /v1/datasets/:dataset/tables/:table/flush` and `POST /v1/flush`
  (PL-84 D1), over a real buffer service whose seal consumer is
  `Smolquery.Test.SealCollector`: the test retires a claim to seal it.
  """

  use ExUnit.Case, async: false

  import Plug.Conn, only: [put_req_header: 3]
  import Plug.Test

  alias Smolquery.BufferService
  alias Smolquery.Catalog
  alias Smolquery.Schema
  alias Smolquery.Test.ApiEndpoint
  alias Smolquery.Test.MapCatalog
  alias Smolquery.Test.SealCollector
  alias SmolqueryApi.Runtime

  @moduletag :tmp_dir

  @key "flush-test-key"
  @table {"analytics", "events"}

  setup context do
    buffer = :"api_flush_buffer_#{:erlang.unique_integer([:positive])}"

    start_supervised!(
      {BufferService.Supervisor,
       name: buffer,
       dir: Path.join(context.tmp_dir, "buffer"),
       flush_interval_ms: 25,
       maintenance_interval_ms: 20,
       seal_consumer: {SealCollector, self()},
       seal_max_files: 1_000_000,
       seal_max_bytes: 1_000_000_000,
       seal_max_age_ms: 60_000,
       retire_grace_ms: 600_000},
      id: buffer
    )

    on_exit(fn -> BufferService.Runtime.delete(buffer) end)

    catalog = MapCatalog.new()
    :ok = Catalog.create_dataset(catalog, "analytics")
    :ok = Catalog.create_table(catalog, @table, Schema.new!([{"id", :int64}]))

    name = :"api_#{:erlang.unique_integer([:positive])}"
    Runtime.put(Runtime.new(name: name, api_key: @key, catalog: catalog, buffer_name: buffer))
    on_exit(fn -> Runtime.delete(name) end)

    %{name: name, buffer: buffer, catalog: catalog}
  end

  defp write(buffer, range, table_ref \\ @table) do
    batch = %{schema: Schema.new!([{"id", :int64}]), rows: for(i <- range, do: %{"id" => i})}
    {:ok, _ack} = BufferService.Client.write_batch(buffer, table_ref, batch)
  end

  defp post(name, path, body \\ nil) do
    conn =
      case body do
        nil ->
          conn(:post, path)

        body ->
          conn(:post, path, JSON.encode!(body))
          |> put_req_header("content-type", "application/json")
      end

    conn
    |> put_req_header("authorization", "Bearer #{@key}")
    |> then(&ApiEndpoint.request(name, &1))
  end

  defp retire_next(buffer, table_ref \\ @table) do
    assert_receive {:seal_ready, ^table_ref, claim}, 2_000
    :ok = BufferService.Client.retire(buffer, table_ref, claim.ids, 1)
  end

  test "seals the table and answers the depth before and after", %{name: name, buffer: buffer} do
    write(buffer, 1..3)

    flushing = Task.async(fn -> post(name, "/v1/datasets/analytics/tables/events/flush") end)
    retire_next(buffer)
    response = Task.await(flushing)

    assert response.status == 200
    body = JSON.decode!(response.resp_body)
    assert body["dataset"] == "analytics"
    assert body["table"] == "events"
    assert [%{"node" => node, "table" => "events"}] = body["partitions"]
    assert node == Atom.to_string(node())
    assert body["unsealedBefore"]["entries"] == 1
    assert body["unsealedAfter"] == %{"entries" => 0, "bytes" => 0}
    assert is_integer(body["elapsedMs"])
  end

  test "seals every write partition of a partitioned table", %{
    name: name,
    buffer: buffer,
    catalog: catalog
  } do
    :ok = Catalog.put_partitions(catalog, @table, 3)
    refs = [@table, {"analytics", "events__p1"}, {"analytics", "events__p2"}]
    for ref <- refs, do: write(buffer, 1..2, ref)

    flushing = Task.async(fn -> post(name, "/v1/datasets/analytics/tables/events/flush") end)
    for ref <- refs, do: retire_next(buffer, ref)
    response = Task.await(flushing)

    assert response.status == 200
    body = JSON.decode!(response.resp_body)
    assert body["unsealedBefore"]["entries"] == 3
    assert body["unsealedAfter"] == %{"entries" => 0, "bytes" => 0}

    assert Enum.map(body["partitions"], & &1["table"]) == [
             "events",
             "events__p1",
             "events__p2"
           ]
  end

  test "answers 504 with the depth left at the timeout", %{name: name, buffer: buffer} do
    write(buffer, 1..1)

    response = post(name, "/v1/datasets/analytics/tables/events/flush", %{"timeoutMs" => 100})

    assert response.status == 504
    body = JSON.decode!(response.resp_body)
    assert body["error"]["status"] == "DEADLINE_EXCEEDED"
    assert body["flush"]["unsealedAfter"]["entries"] == 1
    assert [%{"unsealedAfter" => %{"entries" => 1}}] = body["flush"]["partitions"]
  end

  test "an unknown table is 404, and a bad timeout is 400", %{name: name} do
    assert post(name, "/v1/datasets/analytics/tables/nope/flush").status == 404

    for bad <- [0, -1, 900_001, "60000"] do
      response = post(name, "/v1/datasets/analytics/tables/events/flush", %{"timeoutMs" => bad})
      assert response.status == 400, "timeoutMs #{inspect(bad)}"
    end
  end

  test "POST /v1/flush seals every table and answers per node", %{name: name, buffer: buffer} do
    write(buffer, 1..2)

    flushing = Task.async(fn -> post(name, "/v1/flush") end)
    retire_next(buffer)
    response = Task.await(flushing)

    assert response.status == 200

    assert [%{"node" => node, "status" => "ok", "sealed" => [sealed], "timedOut" => []}] =
             JSON.decode!(response.resp_body)["nodes"]

    assert node == Atom.to_string(node())
    assert sealed["table"] == "events"
    assert sealed["unsealedAfter"]["entries"] == 0
  end

  test "POST /v1/flush answers 504 when a table times out", %{name: name, buffer: buffer} do
    write(buffer, 1..1)

    response = post(name, "/v1/flush", %{"timeoutMs" => 100})

    assert response.status == 504

    assert [%{"status" => "timeout", "timedOut" => [%{"table" => "events"}]}] =
             JSON.decode!(response.resp_body)["nodes"]
  end

  test "the flush routes need the API key", %{name: name} do
    for path <- ["/v1/flush", "/v1/datasets/analytics/tables/events/flush"] do
      assert ApiEndpoint.request(name, conn(:post, path)).status == 401
    end
  end
end
