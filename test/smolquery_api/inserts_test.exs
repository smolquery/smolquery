defmodule SmolqueryApi.InsertControllerTest do
  use ExUnit.Case, async: true

  import Plug.Conn, only: [put_req_header: 3]
  import Plug.Test

  alias Smolquery.BufferService
  alias Smolquery.BufferService.Load
  alias Smolquery.Catalog
  alias Smolquery.IngestService
  alias Smolquery.Schema
  alias Smolquery.Test.ApiEndpoint
  alias Smolquery.Test.MapCatalog
  alias SmolqueryApi.Runtime

  @moduletag :tmp_dir

  @key "inserts-test-key"
  @path "/v1/datasets/analytics/tables/events/insert"

  setup context do
    buffer = :"api_insert_buffer_#{:erlang.unique_integer([:positive])}"

    start_supervised!(
      {BufferService.Supervisor,
       name: buffer, dir: Path.join(context.tmp_dir, "buffer"), flush_max_rows: 1},
      id: buffer
    )

    on_exit(fn -> BufferService.Runtime.delete(buffer) end)

    catalog = MapCatalog.new()
    :ok = Catalog.create_dataset(catalog, "analytics")

    :ok =
      Catalog.create_table(
        catalog,
        {"analytics", "events"},
        Schema.new!([{"id", :int64, nullable: false}])
      )

    ingest = :"api_insert_ingest_#{:erlang.unique_integer([:positive])}"

    start_supervised!(
      {IngestService.Supervisor, name: ingest, catalog: catalog, buffer_name: buffer},
      id: ingest
    )

    on_exit(fn -> IngestService.Runtime.delete(ingest) end)

    name = :"api_#{:erlang.unique_integer([:positive])}"
    runtime = Runtime.new(name: name, api_key: @key, catalog: catalog, ingest_name: ingest)
    Runtime.put(runtime)
    on_exit(fn -> Runtime.delete(name) end)

    %{name: name, buffer: buffer}
  end

  # /insert takes ndjson only; the array envelope is a 415 (T-190).
  defp post_rows(name, rows), do: post_ndjson(name, ndjson(rows))

  test "acked rows answer 200 with no insertErrors", %{name: name, buffer: buffer} do
    response = post_rows(name, [%{"id" => 1}, %{"id" => 2}])

    assert response.status == 200

    assert JSON.decode!(response.resp_body) == %{
             "insertedRows" => 2,
             "insertErrors" => []
           }

    {:ok, entries} = BufferService.Client.hot_manifest(buffer, {"analytics", "events"})
    assert Enum.sum(Enum.map(entries, & &1.row_count)) == 2
  end

  test "partial failure is a 200 that names the rejected rows", %{name: name} do
    response = post_rows(name, [%{"id" => 1}, %{"id" => "junk"}])

    assert response.status == 200

    assert %{
             "insertedRows" => 1,
             "insertErrors" => [%{"index" => 1, "errors" => [%{"message" => message}]}]
           } = JSON.decode!(response.resp_body)

    assert message =~ "INT64"
  end

  test "a row without a required column is refused and named, and the others land", %{
    name: name,
    buffer: buffer
  } do
    response = post_rows(name, [%{"id" => 1}, %{}, %{"id" => nil}, %{"id" => 4}])

    assert response.status == 200

    refused = [%{"message" => "column id must not be null"}]

    assert JSON.decode!(response.resp_body) == %{
             "insertedRows" => 2,
             "insertErrors" => [
               %{"index" => 1, "errors" => refused},
               %{"index" => 2, "errors" => refused}
             ]
           }

    {:ok, entries} = BufferService.Client.hot_manifest(buffer, {"analytics", "events"})
    assert Enum.sum(Enum.map(entries, & &1.row_count)) == 2
  end

  test "an unknown table is a 404", %{name: name} do
    response =
      post_ndjson(name, ndjson([%{"id" => 1}]), "/v1/datasets/analytics/tables/nope/insert")

    assert response.status == 404
  end

  test "a body over the configured cap is a 413 naming it (T-329)", %{name: name} do
    {:ok, runtime} = Runtime.fetch(name)
    Runtime.put(%{runtime | max_ndjson_bytes: 10})

    response = post_rows(name, [%{"id" => 1}, %{"id" => 2}])

    assert response.status == 413

    assert %{"error" => %{"status" => "PAYLOAD_TOO_LARGE", "message" => message}} =
             JSON.decode!(response.resp_body)

    assert message =~ "10 bytes"
  end

  test "a JSON array body is a 415 that names the header to send (T-190)", %{name: name} do
    response =
      conn(:post, @path, JSON.encode!(%{"rows" => [%{"id" => 1}]}))
      |> put_req_header("content-type", "application/json")
      |> put_req_header("authorization", "Bearer #{@key}")
      |> then(&ApiEndpoint.request(name, &1))

    assert response.status == 415

    assert %{"error" => %{"status" => "UNSUPPORTED_MEDIA_TYPE", "message" => message}} =
             JSON.decode!(response.resp_body)

    assert message =~ "application/x-ndjson"
  end

  test "an overloaded buffer is a 429 whose retry-after is the prediction", %{
    name: name,
    buffer: buffer
  } do
    rows = for i <- 1..1_000, do: %{"id" => i}
    assert post_rows(name, rows).status == 200

    [{_pid, load}] =
      Registry.lookup(BufferService.Runtime.registry(buffer), {"analytics", "events"})

    for _crush <- 1..80,
        do: Load.sample_rate(load, 1_000, 1_000_000_000)

    response = post_rows(name, for(i <- 1..10, do: %{"id" => i}))

    assert response.status == 429

    assert %{"error" => %{"status" => "RESOURCE_EXHAUSTED", "message" => message}} =
             JSON.decode!(response.resp_body)

    assert message =~ "overloaded"
    assert [retry_after] = Plug.Conn.get_resp_header(response, "retry-after")
    assert String.to_integer(retry_after) >= 1
  end

  test "a buffer node whose unsealed backlog is at its ceiling is a 429 naming the depth (T-457)",
       %{name: name, buffer: buffer} do
    assert post_rows(name, [%{"id" => 1}]).status == 200

    {:ok, runtime} = BufferService.Runtime.fetch(buffer)
    BufferService.Runtime.put(%{runtime | backlog_max_entries: 1})

    response = post_rows(name, [%{"id" => 2}])

    assert response.status == 429

    assert %{"error" => %{"status" => "RESOURCE_EXHAUSTED", "message" => message}} =
             JSON.decode!(response.resp_body)

    assert message =~ "hot tier backlog too deep"
    assert message =~ "analytics.events"
    assert message =~ "ceiling of 1"
    assert Plug.Conn.get_resp_header(response, "retry-after") == ["5"]
  end

  test "a draining buffer is a 503 with retry-after, not a 500", %{name: name, buffer: buffer} do
    assert :ok = BufferService.Drain.handoff(buffer)

    response = post_rows(name, [%{"id" => 1}])

    assert response.status == 503
    assert %{"error" => %{"status" => "UNAVAILABLE"}} = JSON.decode!(response.resp_body)
    assert Plug.Conn.get_resp_header(response, "retry-after") == ["1"]
  end

  test "a buffer that is not running is a 503", %{name: name} do
    {:ok, runtime} = Runtime.fetch(name)
    {:ok, ingest_runtime} = IngestService.Runtime.fetch(runtime.ingest_name)
    IngestService.Runtime.put(%{ingest_runtime | buffer_name: :never_started_buffer})

    response = post_rows(name, [%{"id" => 1}])

    assert response.status == 503
    assert %{"error" => %{"status" => "UNAVAILABLE"}} = JSON.decode!(response.resp_body)
  end

  describe "NDJSON inserts (PL-21)" do
    defp post_ndjson(name, body, path \\ @path) do
      conn(:post, path, body)
      |> put_req_header("content-type", "application/x-ndjson")
      |> put_req_header("authorization", "Bearer #{@key}")
      |> then(&ApiEndpoint.request(name, &1))
    end

    defp ndjson(rows), do: Enum.map_join(rows, "\n", &JSON.encode!/1) <> "\n"

    test "a clean NDJSON body lands as the bytes it was sent", %{name: name, buffer: buffer} do
      response = post_ndjson(name, ndjson([%{"id" => 1}, %{"id" => 2}, %{"id" => 3}]))

      assert response.status == 200

      assert JSON.decode!(response.resp_body) == %{
               "insertedRows" => 3,
               "insertErrors" => []
             }

      {:ok, entries} = BufferService.Client.hot_manifest(buffer, {"analytics", "events"})
      assert Enum.sum(Enum.map(entries, & &1.row_count)) == 3
    end

    test "a body the flush refuses reports per-index errors from the salvage", %{name: name} do
      response = post_ndjson(name, ndjson([%{"id" => 1}, %{"id" => "junk"}, %{"id" => 3}]))

      assert response.status == 200

      assert %{
               "insertedRows" => 2,
               "insertErrors" => [%{"index" => 1, "errors" => [%{"message" => message}]}]
             } = JSON.decode!(response.resp_body)

      assert message =~ "INT64"
    end

    test "a line that is not a JSON object is rejected at its index", %{name: name} do
      body = JSON.encode!(%{"id" => 1}) <> "\nnot json\n" <> JSON.encode!(%{"id" => 2}) <> "\n"
      response = post_ndjson(name, body)

      assert response.status == 200

      assert %{
               "insertedRows" => 2,
               "insertErrors" => [%{"index" => 1, "errors" => [%{"message" => message}]}]
             } = JSON.decode!(response.resp_body)

      assert message =~ "JSON object"
    end

    test "insertId arrives as a query parameter and dedups", %{name: name, buffer: buffer} do
      body = ndjson([%{"id" => 1}, %{"id" => 2}])
      path = @path <> "?insertId=nd-req-1"

      assert post_ndjson(name, body, path).status == 200
      retried = post_ndjson(name, body, path)

      assert retried.status == 200
      assert JSON.decode!(retried.resp_body)["insertedRows"] == 2

      {:ok, entries} = BufferService.Client.hot_manifest(buffer, {"analytics", "events"})
      assert Enum.sum(Enum.map(entries, & &1.row_count)) == 2
    end

    test "an unknown table is still a 404", %{name: name} do
      response =
        post_ndjson(name, ndjson([%{"id" => 1}]), "/v1/datasets/analytics/tables/nope/insert")

      assert response.status == 404
    end
  end

  describe "insertId (T-41)" do
    # insertId is a query parameter on the ndjson path: there is no envelope
    # to carry it (T-190).
    defp post_body(name, %{"rows" => rows} = body) do
      path =
        case Map.fetch(body, "insertId") do
          {:ok, id} -> @path <> "?insertId=" <> URI.encode_www_form(to_string(id))
          :error -> @path
        end

      post_ndjson(name, ndjson(rows), path)
    end

    defp hot_rows(buffer) do
      {:ok, entries} =
        Smolquery.BufferService.Client.hot_manifest(buffer, {"analytics", "events"})

      Enum.sum_by(entries, & &1.row_count)
    end

    test "a retried request with the same insertId cannot double-count", %{
      name: name,
      buffer: buffer
    } do
      body = %{"rows" => [%{"id" => 1}, %{"id" => 2}], "insertId" => "req-1"}

      assert post_body(name, body).status == 200
      retried = post_body(name, body)

      assert retried.status == 200
      assert JSON.decode!(retried.resp_body)["insertedRows"] == 2
      assert hot_rows(buffer) == 2
    end

    test "requests with different insertIds write separately", %{name: name, buffer: buffer} do
      assert post_body(name, %{"rows" => [%{"id" => 1}], "insertId" => "req-a"}).status == 200
      assert post_body(name, %{"rows" => [%{"id" => 2}], "insertId" => "req-b"}).status == 200
      assert hot_rows(buffer) == 2
    end

    # A non-string insertId is no longer expressible: the id is a query
    # parameter now, and everything in a query string is a string (T-190).
    test "a malformed insertId is a 400", %{name: name} do
      assert post_body(name, %{"rows" => [%{"id" => 1}], "insertId" => ""}).status == 400

      oversized = String.duplicate("x", 129)
      assert post_body(name, %{"rows" => [%{"id" => 1}], "insertId" => oversized}).status == 400
    end
  end

  describe "a buffer node still on the Polars writer (rollout window, PL-57)" do
    test "stale column ids after the one retry are a 409 that says to retry; an unreachable catalog a 503" do
      stale =
        SmolqueryApi.InsertController.insert_error(
          conn(:post, "/"),
          {:stale_schema, {"analytics", "events"}, ["ts"]}
        )

      assert stale.status == 409
      assert JSON.decode!(stale.resp_body)["error"]["message"] =~ "(ts); retry"

      unavailable =
        SmolqueryApi.InsertController.insert_error(
          conn(:post, "/"),
          {:catalog_unavailable, :boom}
        )

      assert unavailable.status == 503
      assert Plug.Conn.get_resp_header(unavailable, "retry-after") == ["1"]
    end

    test "is a 503 that names the rollout order, not an internal error" do
      response = SmolqueryApi.InsertController.insert_error(conn(:post, "/"), :ndjson_unsupported)

      assert response.status == 503
      assert JSON.decode!(response.resp_body)["error"]["message"] =~ "buffer nodes first"
    end
  end

  describe "skipInvalidRows (T-474)" do
    test "false writes none of a body with a refused row", %{name: name, buffer: buffer} do
      body = ndjson([%{"id" => 1}, %{"id" => "junk"}, %{"id" => 3}])
      response = post_ndjson(name, body, @path <> "?skipInvalidRows=false")

      assert response.status == 200

      assert %{"insertedRows" => 0, "insertErrors" => [%{"index" => 1}]} =
               JSON.decode!(response.resp_body)

      assert {:ok, []} = BufferService.Client.hot_manifest(buffer, {"analytics", "events"})
    end

    test "false writes none of a body whose row lacks a required column", %{
      name: name,
      buffer: buffer
    } do
      body = ndjson([%{"id" => 1}, %{}, %{"id" => 3}])
      response = post_ndjson(name, body, @path <> "?skipInvalidRows=false")

      assert response.status == 200

      assert %{"insertedRows" => 0, "insertErrors" => [%{"index" => 1, "errors" => [error]}]} =
               JSON.decode!(response.resp_body)

      assert error["message"] =~ "must not be null"
      assert {:ok, []} = BufferService.Client.hot_manifest(buffer, {"analytics", "events"})
    end

    test "takes only true or false", %{name: name} do
      response = post_ndjson(name, ndjson([%{"id" => 1}]), @path <> "?skipInvalidRows=maybe")

      assert response.status == 400
    end

    test "a buffer node that cannot refuse a whole request answers 503 with retry-after" do
      conn =
        SmolqueryApi.InsertController.insert_error(conn(:post, @path), :whole_request_unsupported)

      assert conn.status == 503
      assert Plug.Conn.get_resp_header(conn, "retry-after") == ["5"]
    end
  end
end
