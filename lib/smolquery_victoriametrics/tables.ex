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
  there. The catalog is asked every time: a table that another node has just
  created holds samples that are already acknowledged.

  `:points` exists when both of its tables do. The writer creates them before
  the first sample.
  """

  alias Smolquery.Catalog
  alias Smolquery.Identifier
  alias SmolqueryVictoriaMetrics.Runtime

  @type source :: :samples | :points

  @doc """
  The sources a query of `runtime` reads: those that exist, the old one first,
  and the old one when none does, which the query service then finds missing.
  """
  @spec readable(Runtime.t()) :: {:ok, [source(), ...]} | {:error, {:catalog_unavailable, term()}}
  def readable(%Runtime{} = runtime) do
    with {:ok, samples?} <- exists?(runtime, runtime.table),
         {:ok, points?} <- exists?(runtime, Runtime.points_table(runtime)),
         {:ok, series?} <- exists?(runtime, Runtime.series_table(runtime)) do
      case {samples?, points? and series?} do
        {true, true} -> {:ok, [:samples, :points]}
        {false, true} -> {:ok, [:points]}
        {_samples?, false} -> {:ok, [:samples]}
      end
    end
  end

  @spec exists?(Runtime.t(), Catalog.table_ref()) ::
          {:ok, boolean()} | {:error, {:catalog_unavailable, term()}}
  defp exists?(runtime, ref) do
    case Catalog.table_schema(runtime.catalog, ref) do
      {:ok, _schema} ->
        {:ok, true}

      {:error, {missing, _name}} when missing in [:unknown_table, :unknown_dataset] ->
        {:ok, false}

      {:error, reason} ->
        {:error, {:catalog_unavailable, reason}}
    end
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
