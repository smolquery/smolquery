defmodule SmolqueryVictoriaMetrics.Tables do
  @moduledoc """
  The tables an edge's samples can be in, and which of them exist.

  | source | tables | |
  |---|---|---|
  | `:samples` | `metrics.samples` | one row for each sample, with its name and labels |
  | `:points` | `metrics.samples_points`, `metrics.samples_series` | a series id, a time and a value for each sample; the name and the labels once a day for each series |

  An installation can have either, both or none. `metrics.samples` is never
  rewritten, so after the switch to the new tables a query reads both until
  retention has emptied the old one. A statement that names a table which does
  not exist fails, so a query asks `readable/1` first and names only what is
  there. The catalog is asked every time, since a table that another node has
  just created holds samples that are already acknowledged. What is asked is
  its schema version (`Smolquery.Catalog.schema_version/1`), one small read,
  and the tables are listed again only when it has moved.

  `:points` exists when both of its tables do. The writer creates them before
  the first sample, the one with the labels first. So samples without that one
  mean that somebody dropped it, and they are in no answer without it. An answer
  that leaves them out looks like a sender that has stopped, so `readable/1` is
  then an error. A node that writes creates the table again within a minute
  (`SmolqueryVictoriaMetrics.LabelCheck`).

  `definitions/2` is the one place that says what the tables look like. The
  writers create them from it with `create/2`, and the queries rely on it.
  """

  alias Smolquery.Catalog
  alias Smolquery.Identifier
  alias Smolquery.IngestService
  alias Smolquery.Schema
  alias SmolqueryVictoriaMetrics.Runtime

  @samples_schema Schema.new!([
                    {"name", :string, nullable: false},
                    {"series", :int64, nullable: false},
                    {"labels", {:map, :string, :string}},
                    {"ts", :timestamp, nullable: false},
                    {"value", :float64, nullable: false}
                  ])
  @points_schema Schema.new!([
                   {"series", :int64, nullable: false},
                   {"ts", :timestamp, nullable: false},
                   {"value", :float64, nullable: false}
                 ])
  @series_schema Schema.new!([
                   {"until", :timestamp, nullable: false},
                   {"series", :int64, nullable: false},
                   {"name", :string, nullable: false},
                   {"labels", {:map, :string, :string}}
                 ])

  @type source :: :samples | :points

  @typedoc "Why no query can be answered."
  @type unreadable ::
          {:catalog_unavailable, term()} | {:labels_missing, String.t(), String.t()}

  @typedoc "A table, its columns, and the columns it is clustered by."
  @type definition :: {Catalog.table_ref(), Schema.t(), [String.t()]}

  @doc """
  The sources a query of `runtime` reads: those that exist, the old one first,
  and the old one when none does, which the query service then finds missing.
  `{:error, {:labels_missing, series, points}}`, with the names of the two tables,
  when there are samples whose labels are gone.
  """
  @spec readable(Runtime.t()) :: {:ok, [source(), ...]} | {:error, unreadable()}
  def readable(%Runtime{name: name, table: table} = runtime) do
    key = {__MODULE__, name, table}

    with {:ok, version} <- answered(Catalog.schema_version(runtime.catalog)) do
      case :persistent_term.get(key, nil) do
        {^version, sources} -> {:ok, sources}
        _older -> remember(runtime, key, version)
      end
    end
  end

  @spec remember(Runtime.t(), term(), non_neg_integer()) ::
          {:ok, [source(), ...]} | {:error, unreadable()}
  defp remember(%Runtime{table: {dataset, _table}} = runtime, key, version) do
    with {:ok, names} <- answered(Catalog.list_tables(runtime.catalog, dataset)),
         {:ok, sources} <- sources(runtime, names) do
      :persistent_term.put(key, {version, sources})
      {:ok, sources}
    end
  end

  @spec sources(Runtime.t(), [String.t()]) :: {:ok, [source(), ...]} | {:error, unreadable()}
  defp sources(%Runtime{table: {dataset, table}} = runtime, names) do
    {_dataset, points} = Runtime.points_table(runtime)
    {_dataset, series} = Runtime.series_table(runtime)

    case {table in names, points in names, series in names} do
      {_samples?, true, false} ->
        {:error, {:labels_missing, "#{dataset}.#{series}", "#{dataset}.#{points}"}}

      {true, true, true} ->
        {:ok, [:samples, :points]}

      {false, true, true} ->
        {:ok, [:points]}

      {_samples?, false, _series?} ->
        {:ok, [:samples]}
    end
  end

  defp answered({:ok, answer}), do: {:ok, answer}
  defp answered({:error, reason}), do: {:error, {:catalog_unavailable, reason}}

  @doc """
  The tables of a source. Of `:points`, the one with the labels is first.
  """
  @spec definitions(Runtime.t(), source()) :: [definition()]
  def definitions(%Runtime{table: table}, :samples),
    do: [{table, @samples_schema, ["name", "ts"]}]

  def definitions(%Runtime{} = runtime, :points) do
    [
      {Runtime.series_table(runtime), @series_schema, ["name", "series"]},
      {Runtime.points_table(runtime), @points_schema, ["series", "ts"]}
    ]
  end

  @doc """
  Creates the tables of a source that are missing, and their dataset, and has the
  ingest service of this node forget what it knew of them. A table that exists is
  left as it is, whatever its columns and its clustering are.
  """
  @spec create(Runtime.t(), source()) :: :ok | {:error, term()}
  def create(%Runtime{} = runtime, source) do
    definitions = definitions(runtime, source)

    with {:ok, missing} <- missing(runtime, definitions),
         :ok <- create_missing(runtime, missing) do
      Enum.each(definitions, fn {table, _schema, _clustering} ->
        IngestService.Client.invalidate(runtime.ingest_name, table)
      end)
    end
  end

  @spec missing(Runtime.t(), [definition()]) :: {:ok, [definition()]} | {:error, term()}
  defp missing(_runtime, []), do: {:ok, []}

  defp missing(runtime, [{table, _schema, _clustering} = definition | rest]) do
    case Catalog.table_schema(runtime.catalog, table) do
      {:ok, _schema} ->
        missing(runtime, rest)

      {:error, {:unknown_table, _table}} ->
        with {:ok, missing} <- missing(runtime, rest), do: {:ok, [definition | missing]}

      {:error, reason} ->
        {:error, reason}
    end
  end

  @spec create_missing(Runtime.t(), [definition()]) :: :ok | {:error, term()}
  defp create_missing(_runtime, []), do: :ok

  defp create_missing(%Runtime{catalog: catalog, table: {dataset, _table}}, missing) do
    Enum.reduce_while(missing, Catalog.create_dataset(catalog, dataset), fn
      {table, schema, clustering}, :ok ->
        with :ok <- Catalog.create_table(catalog, table, schema),
             :ok <- Catalog.put_clustering(catalog, table, clustering) do
          {:cont, :ok}
        else
          {:error, reason} -> {:halt, {:error, reason}}
        end

      _definition, {:error, reason} ->
        {:halt, {:error, reason}}
    end)
  end

  @doc "The table with one labeled row for each sample, as SQL names it."
  @spec samples(Runtime.t()) :: String.t()
  def samples(%Runtime{table: table}), do: quoted(table)

  @doc "The table with the id, time and value of each sample, as SQL names it."
  @spec points(Runtime.t()) :: String.t()
  def points(%Runtime{} = runtime), do: runtime |> Runtime.points_table() |> quoted()

  @doc "The table with the name and the labels of each series, as SQL names it."
  @spec series(Runtime.t()) :: String.t()
  def series(%Runtime{} = runtime), do: runtime |> Runtime.series_table() |> quoted()

  @spec quoted(Catalog.table_ref()) :: String.t()
  defp quoted({dataset, table}),
    do: Identifier.quote_name!(dataset) <> "." <> Identifier.quote_name!(table)
end
