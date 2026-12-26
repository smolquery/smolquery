defmodule Smolquery.IngestService.SchemaCacheTest do
  use ExUnit.Case, async: true

  alias Smolquery.Catalog
  alias Smolquery.IngestService.Runtime
  alias Smolquery.IngestService.SchemaCache
  alias Smolquery.Schema
  alias Smolquery.Test.Eventually
  alias Smolquery.Test.StubCatalog

  defmodule WaitingCatalog do
    @moduledoc """
    A catalog that answers a schema read only when the test tells it to.
    """

    @spec table_schema(pid(), Smolquery.Catalog.table_ref()) :: term()
    def table_schema(owner, _table) do
      send(owner, {:reading, self()})

      receive do
        {:answer, answer} -> answer
      end
    end
  end

  @table {"analytics", "events"}
  @changed Schema.new!([{"id", :int64}, {"label", :string}])

  defp start_cache(opts \\ []) do
    name = :"ingest_cache_#{:erlang.unique_integer([:positive])}"

    runtime =
      Runtime.new(
        Keyword.merge([name: name, catalog: StubCatalog.new(self()), buffer_name: :none], opts)
      )

    start_supervised!({SchemaCache, runtime})

    runtime
  end

  test "a hit costs the catalog nothing" do
    runtime = start_cache()

    assert {:ok, schema} = SchemaCache.fetch(runtime, @table)
    assert schema == StubCatalog.schema()
    assert_received {:called, :table_schema, [@table]}

    assert {:ok, ^schema} = SchemaCache.fetch(runtime, @table)
    refute_received {:called, :table_schema, _args}
  end

  test "an expired entry reads through again" do
    runtime = start_cache(schema_cache_ttl_ms: 1)

    {:ok, _schema} = SchemaCache.fetch(runtime, @table)
    Process.sleep(5)
    {:ok, _schema} = SchemaCache.fetch(runtime, @table)

    assert_received {:called, :table_schema, [@table]}
    assert_received {:called, :table_schema, [@table]}
  end

  describe "past half of the TTL" do
    test "one caller reads the catalog, the others keep the schema they have" do
      runtime = start_cache_past_half_life()

      reader = Task.async(fn -> SchemaCache.fetch(runtime, @table) end)
      assert_receive {:reading, catalog}

      assert SchemaCache.fetch(runtime, @table) == {:ok, StubCatalog.schema()}
      refute_received {:reading, _catalog}

      send(catalog, {:answer, {:ok, @changed}})
      assert Task.await(reader) == {:ok, @changed}
      assert SchemaCache.fetch(runtime, @table) == {:ok, @changed}
      refute_received {:reading, _catalog}
    end

    test "a read that fails keeps the schema and is not repeated at once" do
      runtime = start_cache_past_half_life()

      reader = Task.async(fn -> SchemaCache.fetch(runtime, @table) end)
      assert_receive {:reading, catalog}
      send(catalog, {:answer, {:error, :catalog_unavailable}})

      assert Task.await(reader) == {:ok, StubCatalog.schema()}
      assert SchemaCache.fetch(runtime, @table) == {:ok, StubCatalog.schema()}
      refute_received {:reading, _catalog}
    end

    test "a read that began before an invalidation does not bring the old schema back" do
      runtime = start_cache_past_half_life()

      early = Task.async(fn -> SchemaCache.fetch(runtime, @table) end)
      assert_receive {:reading, early_catalog}

      :ok = SchemaCache.invalidate(runtime, @table)
      late = Task.async(fn -> SchemaCache.fetch(runtime, @table) end)
      assert_receive {:reading, late_catalog}
      send(late_catalog, {:answer, {:ok, @changed}})
      assert Task.await(late) == {:ok, @changed}

      send(early_catalog, {:answer, {:ok, StubCatalog.schema()}})
      assert {:ok, _schema} = Task.await(early)

      assert SchemaCache.fetch(runtime, @table) == {:ok, @changed}
      refute_received {:reading, _catalog}
    end
  end

  defp start_cache_past_half_life do
    runtime = start_cache(catalog: %Catalog{impl: WaitingCatalog, config: self()})
    first = Task.async(fn -> SchemaCache.fetch(runtime, @table) end)
    assert_receive {:reading, catalog}
    send(catalog, {:answer, {:ok, StubCatalog.schema()}})
    assert {:ok, _schema} = Task.await(first)

    past = System.monotonic_time(:millisecond) - 1
    true = :ets.update_element(Runtime.cache(runtime.name), @table, {3, past})

    runtime
  end

  test "a schema change broadcast drops the entry, another table's does not (PL-61 L3)" do
    runtime = start_cache()

    {:ok, _schema} = SchemaCache.fetch(runtime, @table)
    assert_received {:called, :table_schema, [@table]}

    :telemetry.execute(
      [:smolquery, :catalog, :schema_change],
      %{count: 1},
      %{result: :ok, table_ref: {"analytics", "other"}, change: :add_column, column: "x"}
    )

    :telemetry.execute(
      [:smolquery, :catalog, :schema_change],
      %{count: 1},
      %{result: :ok, table_ref: @table, change: :add_column, column: "label"}
    )

    assert Eventually.until(
             fn ->
               {:ok, _schema} = SchemaCache.fetch(runtime, @table)
               received_read_through?()
             end,
             100,
             10
           )
  end

  defp received_read_through? do
    receive do
      {:called, :table_schema, [@table]} -> true
    after
      0 -> false
    end
  end

  test "before the cache has made its table, a fetch is unavailable and an invalidation a no-op (T-767)" do
    name = :"ingest_cache_#{:erlang.unique_integer([:positive])}"
    runtime = Runtime.new(name: name, catalog: StubCatalog.new(self()), buffer_name: :none)

    assert SchemaCache.fetch(runtime, @table) == {:error, :ingest_service_unavailable}
    assert SchemaCache.invalidate(runtime, @table) == :ok
    refute_received {:called, :table_schema, _args}
  end

  test "while the cache restarts, a fetch is unavailable and an invalidation a no-op (T-767)" do
    runtime = start_cache()
    {:ok, _schema} = SchemaCache.fetch(runtime, @table)
    assert_received {:called, :table_schema, [@table]}

    :ok = stop_supervised(SchemaCache)

    assert SchemaCache.fetch(runtime, @table) == {:error, :ingest_service_unavailable}
    assert SchemaCache.invalidate(runtime, @table) == :ok
    refute_received {:called, :table_schema, _args}
  end

  test "invalidation drops the entry" do
    runtime = start_cache()

    {:ok, _schema} = SchemaCache.fetch(runtime, @table)
    :ok = SchemaCache.invalidate(runtime, @table)
    {:ok, _schema} = SchemaCache.fetch(runtime, @table)

    assert_received {:called, :table_schema, [@table]}
    assert_received {:called, :table_schema, [@table]}
  end
end
