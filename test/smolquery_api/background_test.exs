defmodule SmolqueryApi.BackgroundControllerTest do
  @moduledoc """
  `GET /v1/datasets/:dataset/tables/:table/background` (PL-84 D3), over a
  real buffer service and the storage settle facts written straight into
  `Smolquery.StorageService.Settle`, as a scheduler and a sealer write them.
  """

  use ExUnit.Case, async: false

  import Plug.Conn, only: [put_req_header: 3]
  import Plug.Test

  alias Smolquery.BufferService
  alias Smolquery.Catalog
  alias Smolquery.Schema
  alias Smolquery.StorageService.Runtime, as: StorageRuntime
  alias Smolquery.StorageService.Settle
  alias Smolquery.Test.ApiEndpoint
  alias Smolquery.Test.MapCatalog
  alias Smolquery.Test.SealCollector
  alias SmolqueryApi.Runtime

  @moduletag :tmp_dir

  @key "background-test-key"
  @table {"analytics", "events"}
  @path "/v1/datasets/analytics/tables/events/background"

  setup context do
    buffer = :"api_background_buffer_#{:erlang.unique_integer([:positive])}"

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

    storage = :"api_background_storage_#{:erlang.unique_integer([:positive])}"
    name = :"api_#{:erlang.unique_integer([:positive])}"

    Runtime.put(
      Runtime.new(
        name: name,
        api_key: @key,
        catalog: catalog,
        buffer_name: buffer,
        storage_name: storage
      )
    )

    on_exit(fn -> Runtime.delete(name) end)

    %{name: name, buffer: buffer, storage: storage, catalog: catalog}
  end

  defp background(name) do
    response =
      conn(:get, @path)
      |> put_req_header("authorization", "Bearer #{@key}")
      |> then(&ApiEndpoint.request(name, &1))

    assert response.status == 200
    JSON.decode!(response.resp_body)
  end

  test "is not settled while a node has not passed over the table", %{name: name} do
    body = background(name)

    refute body["settled"]
    assert body["buffer"]["unsealedEntries"] == 0
    assert [%{"status" => "unknown", "lastPassAt" => nil}] = body["compaction"]["nodes"]
  end

  test "is settled once a quiet pass began after the last change", %{
    name: name,
    storage: storage
  } do
    :ok = Settle.new(storage)
    :ok = Settle.changed(storage, @table)
    changed_at = Settle.read(storage, @table).last_change_at

    :ok = Settle.passed(storage, [@table], changed_at - 1, MapSet.new())
    refute background(name)["settled"]

    :ok = Settle.passed(storage, [@table], changed_at + 1, MapSet.new([@table]))
    refute background(name)["settled"]

    :ok = Settle.passed(storage, [@table], changed_at + 2, MapSet.new())
    body = background(name)

    assert body["settled"]
    assert body["compaction"]["lastChangeAt"] == changed_at

    assert [%{"status" => "ok", "lastPassAt" => last_pass_at, "workLeft" => false}] =
             body["compaction"]["nodes"]

    assert last_pass_at == changed_at + 2
  end

  test "is not settled while the buffer holds unsealed rows", %{
    name: name,
    buffer: buffer,
    storage: storage
  } do
    :ok = Settle.new(storage)
    :ok = Settle.passed(storage, [@table], Settle.now(), MapSet.new())
    assert background(name)["settled"]

    batch = %{schema: Schema.new!([{"id", :int64}]), rows: [%{"id" => 1}]}
    {:ok, _ack} = BufferService.Client.write_batch(buffer, @table, batch)

    body = background(name)
    refute body["settled"]
    assert body["buffer"]["unsealedEntries"] == 1
    assert body["buffer"]["heldEntries"] == 0

    assert [%{"node" => node, "status" => "ok", "unsealedEntries" => 1}] =
             body["buffer"]["nodes"]

    assert node == Atom.to_string(node())
  end

  test "counts rows on every write partition of the table", %{
    name: name,
    buffer: buffer,
    storage: storage,
    catalog: catalog
  } do
    :ok = Catalog.put_partitions(catalog, @table, 3)
    :ok = Settle.new(storage)
    :ok = Settle.passed(storage, [@table], Settle.now(), MapSet.new())
    assert background(name)["settled"]

    batch = %{schema: Schema.new!([{"id", :int64}]), rows: [%{"id" => 1}]}
    {:ok, _ack} = BufferService.Client.write_batch(buffer, {"analytics", "events__p2"}, batch)

    body = background(name)
    refute body["settled"]
    assert body["buffer"]["unsealedEntries"] == 1
  end

  test "a storage node whose read raised says error, and the table is not settled", %{
    name: name,
    storage: storage
  } do
    :ets.new(Module.concat(StorageRuntime.scheduler(storage), "Settle"), [:named_table, :private])

    body = background(name)

    refute body["settled"]
    assert [%{"status" => "error", "reason" => ":badarg"}] = body["compaction"]["nodes"]
  end

  test "an unknown table is 404", %{name: name} do
    response =
      conn(:get, "/v1/datasets/analytics/tables/nope/background")
      |> put_req_header("authorization", "Bearer #{@key}")
      |> then(&ApiEndpoint.request(name, &1))

    assert response.status == 404
  end
end
