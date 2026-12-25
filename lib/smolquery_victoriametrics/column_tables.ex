defmodule SmolqueryVictoriaMetrics.ColumnTables do
  @moduledoc """
  Creates the two tables of the columnar write path, once.

  The first write finds no tables, and so does every write that arrives with it.
  Creating them takes several catalog transactions, and writers that all try at
  once make each other's conflict and run again: with 32 writers the first
  answer took 1.3 s and 2.8 CPU seconds, against 0.19 s for one writer. So one
  process creates them, one caller after another. A caller that missed the
  tables before they were created is answered without another look at the
  catalog.
  """

  use GenServer

  alias Smolquery.Catalog
  alias Smolquery.IngestService
  alias Smolquery.Schema
  alias SmolqueryVictoriaMetrics.Runtime

  @timeout_ms 60_000

  @points_schema Schema.new!([
                   {"series", :int64, nullable: false},
                   {"ts", :timestamp, nullable: false},
                   {"value", :float64, nullable: false}
                 ])
  @series_schema Schema.new!([
                   {"series", :int64, nullable: false},
                   {"name", :string, nullable: false},
                   {"labels", {:map, :string, :string}}
                 ])

  @doc """
  The child specs of `runtime`: this process when its writes are columnar, and
  nothing otherwise.
  """
  @spec children(Runtime.t()) :: [Supervisor.child_spec()]
  def children(%Runtime{columnar: true} = runtime), do: [child_spec(runtime)]
  def children(%Runtime{}), do: []

  @doc "Starts the process that creates the tables of `runtime`."
  @spec start_link(Runtime.t()) :: GenServer.on_start()
  def start_link(%Runtime{} = runtime),
    do: GenServer.start_link(__MODULE__, runtime, name: Runtime.column_tables(runtime.name))

  @doc "Creates the tables of the instance `name` that are missing."
  @spec create(atom()) :: :ok | {:error, term()}
  def create(name),
    do:
      GenServer.call(Runtime.column_tables(name), {:create, System.monotonic_time()}, @timeout_ms)

  @impl GenServer
  def init(runtime), do: {:ok, %{runtime: runtime, created_at: nil}}

  @impl GenServer
  def handle_call({:create, asked_at}, _from, %{created_at: created_at} = state)
      when is_integer(created_at) and asked_at < created_at,
      do: {:reply, :ok, state}

  def handle_call({:create, _asked_at}, _from, state) do
    case create_missing(state.runtime) do
      :ok -> {:reply, :ok, %{state | created_at: System.monotonic_time()}}
      {:error, reason} -> {:reply, {:error, reason}, state}
    end
  end

  @spec create_missing(Runtime.t()) :: :ok | {:error, term()}
  defp create_missing(%Runtime{table: {dataset, _table}} = runtime) do
    tables = [
      {Runtime.series_table(runtime), @series_schema, ["name", "series"]},
      {Runtime.points_table(runtime), @points_schema, ["series", "ts"]}
    ]

    case Enum.reject(tables, fn {table, _schema, _clustering} -> exists?(runtime, table) end) do
      [] ->
        :ok

      missing ->
        with :ok <- Catalog.create_dataset(runtime.catalog, dataset),
             do: create_each(runtime, missing)
    end
  end

  @spec exists?(Runtime.t(), {String.t(), String.t()}) :: boolean()
  defp exists?(runtime, table),
    do: match?({:ok, _schema}, Catalog.table_schema(runtime.catalog, table))

  @spec create_each(Runtime.t(), [{{String.t(), String.t()}, Schema.t(), [String.t()]}]) ::
          :ok | {:error, term()}
  defp create_each(runtime, missing) do
    Enum.reduce_while(missing, :ok, fn {table, schema, clustering}, :ok ->
      with :ok <- Catalog.create_table(runtime.catalog, table, schema),
           :ok <- Catalog.put_clustering(runtime.catalog, table, clustering) do
        IngestService.Client.invalidate(runtime.ingest_name, table)
        {:cont, :ok}
      else
        {:error, reason} -> {:halt, {:error, reason}}
      end
    end)
  end
end
