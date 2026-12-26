defmodule SmolqueryVictoriaMetrics.Labels do
  @moduledoc """
  The SQL behind `/api/v1/labels` and `/api/v1/label/<name>/values`: the
  label names, or one label's values, of the samples in a time range,
  optionally narrowed by a selector (PL-70, T-566).

      SELECT DISTINCT unnest(list_append(map_keys(labels), '__name__')) AS label
      FROM metrics.samples WHERE <predicate> ORDER BY label LIMIT $limit

      SELECT DISTINCT name AS value
      FROM metrics.samples WHERE <predicate> ORDER BY value LIMIT $limit

      SELECT DISTINCT labels[$k] AS value
      FROM metrics.samples WHERE <predicate> AND labels[$k] IS NOT NULL
      ORDER BY value LIMIT $limit

  Every row has a metric name, so `__name__` is a label name exactly when
  any sample matched, which is why it is appended to each row's keys
  rather than asked for separately. `__name__`'s values are the `name`
  column; any other label's are its map entry, and a series without the
  label contributes nothing, as in VictoriaMetrics.

  The predicate is `SmolqueryVictoriaMetrics.Samples.where/3`'s when there
  is a selector, so `name = $1` and `ts BETWEEN $2 AND $3` stay top-level
  conjuncts and prune, and just the `ts BETWEEN $1 AND $2` bound when
  there is none, which prunes by time only.

  ## Labels once a series

  Where the labels are stored once for each series
  (`SmolqueryVictoriaMetrics.Tables`), the same statements read
  `metrics.samples_series` alone, with `until` in the place of `ts`
  (`SmolqueryVictoriaMetrics.SeriesId.described/2`), and a list reads both tables
  while both exist. The rows are those that a query for the same range finds its
  samples by, so a list names every series that the query finds. A row speaks for
  48 hours and does not say when in them the samples are, so the list also names
  a series whose last sample is up to a day older than the range, or whose first
  one is up to two days younger. VictoriaMetrics is no more exact than a day
  either.

  ## Cost and bounds

  Over `metrics.samples` an answer costs a scan of
  every sample in the range the predicate keeps, proportional to the range,
  not to the answer. VictoriaMetrics' own defaults keep that range short: a
  request without `start` reads the 5 minutes before `end`. What comes back
  is bounded by `limit`, which, as VictoriaMetrics'
  `-search.maxTagKeys` and `-search.maxTagValues` have it, is at most
  100,000 and is that ceiling when missing, zero or negative. The rows
  come back sorted, so a limit keeps the first names in order. Each job is
  bounded by the query service, and by the request's `timeout`.
  """

  alias Explorer.DataFrame
  alias SmolqueryVictoriaMetrics.MetricsQL.Ast.MetricExpr
  alias SmolqueryVictoriaMetrics.Runtime
  alias SmolqueryVictoriaMetrics.Samples
  alias SmolqueryVictoriaMetrics.Tables

  @max_limit 100_000

  @typedoc "A time range in milliseconds, both ends included."
  @type range :: {integer(), integer()}

  @doc """
  The rows an answer may hold for the `limit` a client asked for: that
  number, or `#{@max_limit}` when it is not positive or is larger.

      iex> SmolqueryVictoriaMetrics.Labels.limit(0)
      100000
      iex> SmolqueryVictoriaMetrics.Labels.limit(10)
      10
  """
  @spec limit(integer()) :: pos_integer()
  def limit(requested) when requested <= 0 or requested > @max_limit, do: @max_limit
  def limit(requested), do: requested

  @doc """
  The `WHERE` predicate for `selector` over `range`, or for the range alone
  when `selector` is `nil`, with its parameters, numbered after `params`: on
  the samples of the old table, or on the label rows of the new ones.
  """
  @spec where(MetricExpr.t() | nil, range(), Tables.source(), [term()]) ::
          {:ok, String.t(), [term()]} | {:error, Samples.reason()}
  def where(selector, {from_ms, to_ms} = range, source \\ :samples, params \\ []) do
    bounds =
      case source do
        :samples -> Samples.between("ts", from_ms, to_ms)
        :points -> Samples.until(range)
      end

    with {:ok, bounds} <- bounds, do: Samples.matching(selector, params, bounds)
  end

  @doc """
  The label names query and its parameters, over the tables of `sources`.
  """
  @spec names_query(Runtime.t(), MetricExpr.t() | nil, range(), pos_integer(), [Tables.source()]) ::
          {:ok, String.t(), [term()]} | {:error, Samples.reason()}
  def names_query(%Runtime{} = runtime, selector, range, limit, sources \\ [:samples]),
    do: distinct(runtime, :names, selector, range, limit, sources)

  @doc """
  The query for the values of the label `name`, and its parameters, over the
  tables of `sources`.
  """
  @spec values_query(
          Runtime.t(),
          String.t(),
          MetricExpr.t() | nil,
          range(),
          pos_integer(),
          [Tables.source()]
        ) :: {:ok, String.t(), [term()]} | {:error, Samples.reason()}
  def values_query(%Runtime{} = runtime, name, selector, range, limit, sources \\ [:samples]),
    do: distinct(runtime, {:values, name}, selector, range, limit, sources)

  defp distinct(runtime, wanted, selector, range, limit, sources) do
    with {:ok, from, params} <- from(sources, runtime, wanted, selector, range, []) do
      {:ok, "SELECT DISTINCT #{from} ORDER BY #{answered(wanted)} LIMIT #{limit}", params}
    end
  end

  defp from([:samples, :points], runtime, wanted, selector, range, params) do
    with {:ok, old, params} <- from([:samples], runtime, wanted, selector, range, params),
         {:ok, new, params} <- from([:points], runtime, wanted, selector, range, params) do
      {:ok, "* FROM (SELECT #{old} UNION ALL SELECT #{new})", params}
    end
  end

  defp from([source], runtime, wanted, selector, range, params) do
    with {:ok, predicate, params} <- where(selector, range, source, params) do
      {extract, present, params} = extract(wanted, params)

      {:ok,
       "#{extract} AS #{answered(wanted)} FROM #{table(source, runtime)} " <>
         "WHERE #{predicate}#{present}", params}
    end
  end

  defp extract(:names, params),
    do: {"unnest(list_append(map_keys(labels), '__name__'))", "", params}

  defp extract({:values, "__name__"}, params), do: {"name", "", params}

  defp extract({:values, name}, params) do
    value = "labels[$#{length(params) + 1}]"
    {value, " AND #{value} IS NOT NULL", params ++ [name]}
  end

  defp answered(:names), do: "label"
  defp answered({:values, _name}), do: "value"

  defp table(:samples, runtime), do: Tables.samples(runtime)
  defp table(:points, runtime), do: Tables.series(runtime)

  @doc """
  The sorted label names of the samples `selector` matches in `range`, at
  most `limit`.
  """
  @spec names(Runtime.t(), MetricExpr.t() | nil, range(), pos_integer(), keyword()) ::
          {:ok, [String.t()]} | {:error, Samples.reason()}
  def names(%Runtime{} = runtime, selector, range, limit, opts \\ []) do
    column(runtime, &names_query(runtime, selector, range, limit, &1), limit, opts, "label")
  end

  @doc """
  The sorted values of the label `name` among the samples `selector`
  matches in `range`, at most `limit`.
  """
  @spec values(Runtime.t(), String.t(), MetricExpr.t() | nil, range(), pos_integer(), keyword()) ::
          {:ok, [String.t()]} | {:error, Samples.reason()}
  def values(%Runtime{} = runtime, name, selector, range, limit, opts \\ []) do
    column(
      runtime,
      &values_query(runtime, name, selector, range, limit, &1),
      limit,
      opts,
      "value"
    )
  end

  defp column(runtime, build, limit, opts, name) do
    case Samples.query(runtime, build, Keyword.put(opts, :result_max_rows, limit)) do
      {:ok, nil} -> {:ok, []}
      {:ok, frame} -> {:ok, frame |> DataFrame.pull(name) |> Explorer.Series.to_list()}
      {:error, reason} -> {:error, reason}
    end
  end
end
