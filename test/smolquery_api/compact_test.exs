defmodule SmolqueryApi.CompactControllerTest do
  @moduledoc """
  `POST /v1/datasets/:dataset/tables/:table/compact` (PL-84 D2).

  The full pass runs against a real DuckLake catalog and a real scheduler,
  tagged `:integration` as `scheduler_test.exs` is. The refusals need
  neither, and run in the fast suite.
  """

  use ExUnit.Case, async: false

  import Plug.Conn, only: [put_req_header: 3]
  import Plug.Test

  alias Smolquery.Catalog
  alias Smolquery.Catalog.DuckLake
  alias Smolquery.Engine
  alias Smolquery.Schema
  alias Smolquery.Segments.Id
  alias Smolquery.Segments.Store
  alias Smolquery.StorageService.Runtime, as: StorageRuntime
  alias Smolquery.StorageService.Scheduler
  alias Smolquery.Test.ApiEndpoint
  alias Smolquery.Test.MapCatalog
  alias Smolquery.Test.SegmentFixture
  alias SmolqueryApi.Runtime

  @moduletag :tmp_dir

  @key "compact-test-key"
  @table {"analytics", "events"}
  @path "/v1/datasets/analytics/tables/events/compact"

  defp schema, do: Schema.new!([{"id", :int64}])

  defp put_api(catalog, storage) do
    name = :"api_#{:erlang.unique_integer([:positive])}"
    Runtime.put(Runtime.new(name: name, api_key: @key, catalog: catalog, storage_name: storage))
    on_exit(fn -> Runtime.delete(name) end)
    name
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

  describe "refusals" do
    setup do
      catalog = MapCatalog.new()
      :ok = Catalog.create_dataset(catalog, "analytics")
      :ok = Catalog.create_table(catalog, @table, schema())
      storage = :"no_storage_#{:erlang.unique_integer([:positive])}"
      %{name: put_api(catalog, storage), storage: storage}
    end

    test "an unknown table is 404, and a bad timeout is 400", %{name: name} do
      assert post(name, "/v1/datasets/analytics/tables/nope/compact").status == 404

      for bad <- [0, 900_001, "1"] do
        assert post(name, @path, %{"timeoutMs" => bad}).status == 400, inspect(bad)
      end
    end

    test "a storage node with no scheduler answers 503, named", %{name: name} do
      response = post(name, @path)

      assert response.status == 503

      assert %{"nodes" => [%{"node" => node, "status" => "unavailable"}], "more" => false} =
               JSON.decode!(response.resp_body)

      assert node == Atom.to_string(node())
    end

    test "a pass that raised on a node answers 503 with status error and the reason", %{
      name: name,
      storage: storage
    } do
      :ets.new(Module.concat(StorageRuntime.scheduler(storage), "Forced"), [:named_table])

      response = post(name, @path)

      assert response.status == 503

      assert %{"nodes" => [%{"status" => "error", "reason" => reason}]} =
               JSON.decode!(response.resp_body)

      assert reason == ":badarg"
    end

    test "the route needs the API key", %{name: name} do
      assert ApiEndpoint.request(name, conn(:post, @path)).status == 401
    end
  end

  describe "a pass" do
    @describetag :integration

    setup context do
      storage = :"api_compact_#{:erlang.unique_integer([:positive])}"
      storage_runtime = Smolquery.StorageService.Runtime

      start_supervised!(
        {DuckLake,
         name: storage_runtime.catalog_engine(storage),
         metadata: "sqlite:#{Path.join(context.tmp_dir, "catalog.sqlite")}",
         data_path: Path.join(context.tmp_dir, "ducklake"),
         connections: storage_runtime.catalog_connections()},
        id: storage_runtime.catalog_engine(storage)
      )

      for engine <- [storage_runtime.engine(storage), storage_runtime.compact_engine(storage)] do
        start_supervised!({Engine, name: engine}, id: engine)
      end

      catalog = DuckLake.new(engine: storage_runtime.catalog_engine(storage))
      :ok = Catalog.create_dataset(catalog, "analytics")
      :ok = Catalog.create_table(catalog, @table, schema())

      runtime =
        storage_runtime.new(
          name: storage,
          dir: Path.join(context.tmp_dir, "sealed"),
          catalog: catalog,
          engine_extensions: [],
          compact_min_inputs: 2,
          compact_below_bytes: 1_048_576,
          compact_max_bytes: 16_777_216,
          compact_interval_ms: 3_600_000,
          compact_backoff_base_ms: 0,
          compact_target_bytes: nil,
          compact_fresh_interval_ms: 0
        )

      start_supervised!({Scheduler, runtime}, id: {:scheduler, storage})
      storage_runtime.put(runtime)
      on_exit(fn -> storage_runtime.delete(storage) end)

      {:ok, prefix} = Store.prefix(@table)

      for index <- 1..3 do
        {:ok, segment} =
          SegmentFixture.write([%{"id" => index}], schema(),
            store: runtime.store,
            prefix: prefix,
            id: Id.generate(index * 1_000)
          )

        {:ok, _snapshot} = Catalog.register_segments(catalog, @table, [segment])
      end

      %{name: put_api(catalog, storage)}
    end

    test "compacts now and says when no work is left", %{name: name} do
      first = post(name, @path)

      assert first.status == 200

      assert %{
               "more" => true,
               "nodes" => [%{"status" => "ok", "compacted" => [swap], "failed" => []}]
             } = JSON.decode!(first.resp_body)

      assert swap["replaced"] == 3
      assert swap["rows"] == 3
      assert swap["level"] == "hour"

      second = post(name, @path, %{"timeoutMs" => 60_000})

      assert second.status == 200

      assert %{"more" => false, "nodes" => [%{"compacted" => [], "more" => false}]} =
               JSON.decode!(second.resp_body)
    end
  end
end
