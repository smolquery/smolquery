defmodule SmolqueryVictoriaMetrics.DescribedSeriesTest do
  @moduledoc """
  The owner of a node's series memory: when it runs, and what it does with a
  missing table.
  """

  use ExUnit.Case, async: true

  import Smolquery.RemoteWriteBodies

  alias Smolquery.Catalog
  alias Smolquery.Catalog.DuckLake
  alias Smolquery.Test.MapCatalog
  alias SmolqueryVictoriaMetrics.DescribedSeries
  alias SmolqueryVictoriaMetrics.RemoteWriteColumns
  alias SmolqueryVictoriaMetrics.Runtime
  alias SmolqueryVictoriaMetrics.Tables

  defp runtime(opts) do
    name = :"described_series_#{:erlang.unique_integer([:positive])}"

    Runtime.new(
      Keyword.merge(
        [name: name, password: "p", catalog: MapCatalog.new(), columnar: true, ingest_name: name],
        opts
      )
    )
  end

  defp describe_one(memory) do
    body = series([label("__name__", "up"), sample(1_767_225_600_000, 1.0)])
    {:ok, columns} = RemoteWriteColumns.decode(memory, body, :identity, max_bytes: 1_000)
    :ok = RemoteWriteColumns.describe(memory, columns)
    columns.label_rows.count
  end

  test "runs when writes are columnar only" do
    assert [%{id: DescribedSeries}] = DescribedSeries.children(runtime([]))
    assert DescribedSeries.children(%{runtime([]) | columnar: false}) == []
  end

  test "publishes a memory with the bounds of the runtime" do
    runtime = runtime(described_series_entries: 1)
    start_supervised!({DescribedSeries, runtime})
    memory = DescribedSeries.memory!(runtime.name)

    assert describe_one(memory) == 1
    assert describe_one(memory) == 0
    assert %{described: 1} = RemoteWriteColumns.memory_stats(memory)
  end

  test "a missing table empties the set and creates the tables" do
    runtime = runtime([])
    start_supervised!({DescribedSeries, runtime})
    memory = DescribedSeries.memory!(runtime.name)
    describe_one(memory)

    assert DescribedSeries.tables_missing(runtime.name) == :ok
    assert %{described: 0} = RemoteWriteColumns.memory_stats(memory)

    for {table, _schema, _clustering} <- Tables.definitions(runtime, :points),
        do: assert({:ok, _schema} = Catalog.table_schema(runtime.catalog, table))
  end

  test "a writer that missed the tables before they were created does not empty the set again" do
    runtime = runtime([])
    owner = start_supervised!({DescribedSeries, runtime})
    memory = DescribedSeries.memory!(runtime.name)
    asked_at = System.monotonic_time()

    assert DescribedSeries.tables_missing(runtime.name) == :ok
    describe_one(memory)
    assert GenServer.call(owner, {:tables_missing, asked_at}) == :ok
    assert %{described: 1} = RemoteWriteColumns.memory_stats(memory)

    assert DescribedSeries.tables_missing(runtime.name) == :ok
    assert %{described: 0} = RemoteWriteColumns.memory_stats(memory)
  end

  test "says so when the tables cannot be created, and has emptied the set" do
    runtime = runtime(catalog: DuckLake.new(engine: :no_such_engine))
    start_supervised!({DescribedSeries, runtime})
    memory = DescribedSeries.memory!(runtime.name)
    describe_one(memory)

    assert {:error, _reason} = DescribedSeries.tables_missing(runtime.name)
    assert %{described: 0} = RemoteWriteColumns.memory_stats(memory)
  end
end
