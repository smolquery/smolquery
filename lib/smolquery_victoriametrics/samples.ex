defmodule SmolqueryVictoriaMetrics.Samples do
  @moduledoc """
  The SQL that reads a MetricsQL selector's series and raw samples from the
  edge's table, through the query service (PL-70, T-564).

  Rollups run in Elixir over raw samples (PL-70 D3), so a selector's series
  and samples are read by one grouped query:

      SELECT series, any_value(name) AS name, any_value(labels) AS labels,
             list(epoch_ms(ts) ORDER BY ts, value) AS timestamps,
             list(value ORDER BY ts, value) AS samples,
             CAST(sum(count(*)) OVER () AS BIGINT) AS total
      FROM metrics.samples WHERE <predicate>
      GROUP BY series LIMIT max_series + 1

  One row per series, its samples already in time order (two samples at
  one timestamp in value order, so the answer does not depend on the scan).
  The job's result budget is raised to `max_series + 1` rows
  (`result_max_rows:`), since the query service's default is sized for a
  page of API results. One row past `max_series` refuses the query with
  `{:too_many_series, max}`, and `total`, every matching sample counted
  before the `LIMIT`, past `max_samples` with `{:too_many_samples, max}`;
  both are read off the frame before a list is copied into the process.
  The job is released as soon as its frame is taken
  (`Smolquery.QueryService.Client.release/2`), so the query service does
  not hold the frame for its result TTL.

  One job, not two: the series query and the samples query this replaced
  cost two jobs of fixed planning each, and the series query, an aggregate
  over a hot tier of eight files or more, was scattered over the query
  service's workers. `list(... ORDER BY ...)` is an ordered aggregate, which
  the decomposer does not scatter. The `MAP` column is no longer a group
  key either. One series among 1,000 over 50 / 200 hot micro-segments: 591
  / 792 ms before, 181 / 301 ms after (T-576).

  ## What it costs in memory

  The lists cross into the process with `Explorer.Series.to_list/1` on
  each list column, the cheapest of the paths measured on 2,000,000
  samples: about 48 bytes a sample held (a list cell and a boxed float for
  a value, a list cell for a timestamp) and about 51 at the peak, against
  64 held and 163 at the peak for the flat frame's `to_columns` and
  regrouping. At the default `max_samples` of 5,000,000 a selector holds
  about 250 MB while its rollup runs, and a query past
  `max_samples_per_query` (`SmolqueryVictoriaMetrics.Runtime`) is refused
  before its selectors hold more than that between them. A query's reads
  start concurrently (`SmolqueryVictoriaMetrics.Prefetch`) and hold their
  frames, columnar and off the process heap, until the query answers; the
  evaluation copies them one at a time with `copy/1`. A frame costs about
  16 bytes a sample, so a query holds at most about 160 MB of frames at
  the default `max_samples_per_query`, charged from each frame (`read/4`,
  `samples/1`) so a read past it is refused before it is copied. Reads
  started together are each held only to what was left when they started,
  so up to `max_concurrent_fetches` x `max_samples` samples of frames,
  about 320 MB at the defaults, can be in flight before one is refused.

  `series_query/3` stays for `/api/v1/series`, which reads names and labels
  only.

  ## The predicate, and why it prunes

  A selector `m{job="api", code=~"5.."}` over `[from, to]` is

      name = $1 AND ts BETWEEN $2 AND $3
        AND labels[$4] = $5 AND regexp_full_match(coalesce(labels[$6], ''), $7)

  `name = $1` and `ts BETWEEN $2 AND $3` are top-level conjuncts of the
  `WHERE`, in that order, which is the shape `Smolquery.QueryService.Pruner`
  reads: a hot micro-segment whose `name` range or `ts` range cannot hold a
  match is never opened, so a query for one metric over one hour reads that
  metric's hour. The sealed tier prunes on the same predicate from DuckLake's
  file statistics. The table is clustered by `name, ts` for the same reason.

  Each matcher compiles as PromQL defines it, with a label missing from a
  series read as the empty string:

  | matcher | SQL |
  |---|---|
  | `__name__="m"` | `name = $n` |
  | `__name__!="m"` | `name <> $n` |
  | `__name__=~"re"` | `regexp_full_match(name, $n)` |
  | `__name__!~"re"` | `NOT regexp_full_match(name, $n)` |
  | `k="v"` | `labels[$k] = $v` |
  | `k=""` | `coalesce(labels[$k], '') = $v` |
  | `k!="v"` | `coalesce(labels[$k], '') <> $v` |
  | `k=~"re"` | `regexp_full_match(coalesce(labels[$k], ''), $v)` |
  | `k!~"re"` | `NOT regexp_full_match(coalesce(labels[$k], ''), $v)` |

  `labels[$k]` on a `MAP(VARCHAR, VARCHAR)` is the value, or `NULL` for a
  key the map lacks, in DuckDB 1.5.3. PromQL's regular expressions are RE2
  and anchored at both ends, and so is DuckDB's `regexp_full_match`, so an
  expression passes through unchanged. Every value, label names included, is
  a bound parameter; nothing a client sends is written into the SQL. The
  time bounds are bound as `NaiveDateTime`s at microsecond precision.

  MetricsQL's `{a="1" or b="2"}` is several filter sets, any of which a
  series may match. When every set names the same metric with `=`, that
  `name = $1` stays a top-level conjunct and only the rest is an `OR`, so
  the query still prunes by name. When the sets name different metrics, or
  any of them names none, the name sits inside the `OR`, which the pruner
  does not read: such a query prunes by time only.

  A selector every matcher of which matches the empty string, `{}`
  included, would select every series in the table; it is refused before
  any SQL runs, as Prometheus refuses it.

  ## Labels once a series

  `metrics.samples_points` holds a series id, a time and a value for each
  sample, and `metrics.samples_series` the name and the labels of each
  series, about once a day (`SmolqueryVictoriaMetrics.Tables`,
  `SmolqueryVictoriaMetrics.SeriesId`). `described/5` finds the series first
  and then their samples, with the same matchers:

      described AS (SELECT series, any_value(name) AS name, any_value(labels) AS labels
                    FROM metrics.samples_series
                    WHERE name = $1 AND until > $2 AND until <= $3 AND labels[$4] = $5
                    GROUP BY series),
      points AS (SELECT series, ts, value FROM metrics.samples_points
                 WHERE ts BETWEEN $6 AND $7 AND series BETWEEN $8 AND $9
                   AND series IN (SELECT series FROM described))

  Four things in it matter:

    * a series has several label rows, so they are folded by `GROUP BY series`
      before anything is joined to them. A plain join would count samples twice;
    * the samples of one metric are one range of ids
      (`SmolqueryVictoriaMetrics.SeriesId.range/1`), so a selector that names
      its metric reads that range only. It is a `BETWEEN`: DuckDB expects few
      rows of an equality on an integer column, and then runs the `ASOF` join
      of a `rate` as a nested loop;
    * the ids filter the samples through `IN`, and the labels come in through a
      `LEFT JOIN`. An inner join has the same effect on the plan as the
      equality;
    * both are CTEs of their own, because the planner prunes hot micro-segments
      by the `WHERE` of a CTE and not by that of a subquery beside a join.

  A sample whose series has no label row is in no answer.

  With both the old table and the new ones, each statement reads the two and
  makes one series of the rows of both. The old table holds another id for a
  series, and `SmolqueryVictoriaMetrics.SeriesId.sql/2` turns it into the new
  one once for each series: after the old rows are grouped here, and by a join
  with the ids in `SmolqueryVictoriaMetrics.Pushdown`. Each table is named once,
  since the planner prunes the hot tier of no table that a statement reads
  twice.

  ## A table that does not exist yet

  The edge creates its tables on the first write, so a query can arrive
  before there is one. VictoriaMetrics answers an unknown metric with an
  empty result, and no table is answered the same way: no series. Which tables
  exist is asked before each query (`query/3`). With both layouts there, a
  table that disappears between the question and the job fails the query,
  since the other one alone would be a part of the answer.
  """

  alias Explorer.DataFrame
  alias Explorer.Series, as: ExplorerSeries
  alias Smolquery.Engine.Frame
  alias Smolquery.QueryService.Client
  alias Smolquery.QueryService.Job
  alias SmolqueryVictoriaMetrics.MetricsQL.Ast.LabelFilter
  alias SmolqueryVictoriaMetrics.MetricsQL.Ast.MetricExpr
  alias SmolqueryVictoriaMetrics.Runtime
  alias SmolqueryVictoriaMetrics.SeriesId
  alias SmolqueryVictoriaMetrics.Tables
  alias SmolqueryVictoriaMetrics.Write

  @empty_selector "vector selector must contain at least one non-empty matcher"

  @typedoc "A series' metric name and its other labels."
  @type series_info :: %{name: String.t(), labels: %{String.t() => String.t()}}

  @typedoc "A series as a rollup reads it: every label, `__name__` included, and its samples."
  @type series :: %{
          labels: %{String.t() => String.t()},
          timestamps: [integer()],
          values: [float()]
        }

  @type reason ::
          {:empty_selector, String.t()}
          | {:too_many_series, pos_integer()}
          | {:too_many_samples, pos_integer()}
          | {:invalid_time, integer()}
          | {:job, term()}
          | :cancelled
          | term()

  @doc """
  The `WHERE` predicate and its parameters for `expr` over `[from_ms, to_ms]`,
  numbered from `$1`.
  """
  @spec where(MetricExpr.t(), integer(), integer()) ::
          {:ok, String.t(), [term()]} | {:error, reason()}
  def where(%MetricExpr{} = expr, from_ms, to_ms) do
    with {:ok, bounds} <- between("ts", from_ms, to_ms), do: matching(expr, [], bounds)
  end

  @typedoc "A condition on a column's range: its SQL, given the parameters before its own, and its parameters."
  @type bounds :: {([term()] -> String.t()), [term()]}

  @doc """
  The matchers of `expr` and the range `bounds` as one predicate, with
  parameters numbered after `params`: the shared name first, then the range,
  then the rest. `nil` is no selector, so the range alone.
  """
  @spec matching(MetricExpr.t() | nil, [term()], bounds()) ::
          {:ok, String.t(), [term()]} | {:error, reason()}
  def matching(nil, params, {bounded, values}), do: {:ok, bounded.(params), params ++ values}

  def matching(%MetricExpr{filter_sets: sets}, params, {bounded, values}) do
    with :ok <- selective(sets) do
      {name, sets} = shared_name(sets)
      {conjuncts, params} = name_conjunct(name, params)
      {range, params} = add(params, bounded.(params), values)
      {rest, params} = alternatives(sets, params)
      {:ok, Enum.join(conjuncts ++ [range | rest], " AND "), params}
    end
  end

  @doc """
  `column BETWEEN from AND to`, in milliseconds.
  """
  @spec between(String.t(), integer(), integer()) :: {:ok, bounds()} | {:error, reason()}
  def between(column, from_ms, to_ms) do
    range({from_ms, to_ms}, &"#{column} BETWEEN #{&1} AND #{&2}")
  end

  @doc """
  The bounds on `until` of the label rows for the samples in `[from_ms, to_ms]`:
  `:described` finds every row that speaks for one of them, `:listed` the rows
  written for them (`SmolqueryVictoriaMetrics.SeriesId`).
  """
  @spec until(:described | :listed, {integer(), integer()}) ::
          {:ok, bounds()} | {:error, reason()}
  def until(:described, {from_ms, to_ms}), do: until(SeriesId.described(from_ms, to_ms))
  def until(:listed, {from_ms, to_ms}), do: until(SeriesId.listed(from_ms, to_ms))

  defp until(range), do: range(range, &"until > #{&1} AND until <= #{&2}")

  defp range({from_ms, to_ms}, sql) do
    with {:ok, from} <- time(max(from_ms, 0)),
         {:ok, to} <- time(max(to_ms, 0)) do
      {:ok, {fn params -> sql.(param(params, 1), param(params, 2)) end, [from, to]}}
    end
  end

  @doc """
  The two CTEs that read `metrics.samples_series` and `metrics.samples_points`
  for `expr` over `[from_ms, to_ms]`, with parameters numbered after `params`.
  `described` holds each matching series once, with `columns`, SQL over its
  label rows such as `any_value(name) AS name`, and `points` holds its samples.
  """
  @spec described(Runtime.t(), MetricExpr.t(), {integer(), integer()}, [String.t()], [term()]) ::
          {:ok, String.t(), [term()]} | {:error, reason()}
  def described(%Runtime{} = runtime, %MetricExpr{} = expr, {from_ms, to_ms}, columns, params) do
    with {:ok, until} <- until(:described, {from_ms, to_ms}),
         {:ok, between} <- between("ts", from_ms, to_ms),
         {:ok, labels, params} <- matching(expr, params, until),
         {:ok, times, params} <- matching(nil, params, between) do
      {ids, params} = ids(expr, params)

      folded = Enum.join(["series" | columns], ", ")

      {:ok,
       "described AS (SELECT #{folded} " <>
         "FROM #{Tables.series(runtime)} WHERE #{labels} GROUP BY series), " <>
         "points AS (SELECT series, ts, value FROM #{Tables.points(runtime)} " <>
         "WHERE #{times}#{ids} AND series IN (SELECT series FROM described))", params}
    end
  end

  defp ids(%MetricExpr{filter_sets: sets}, params) do
    case shared_name(sets) do
      {nil, _sets} ->
        {"", params}

      {name, _sets} ->
        {low, high} = SeriesId.range(name)

        add(params, " AND series BETWEEN #{param(params, 1)} AND #{param(params, 2)}", [low, high])
    end
  end

  @series_columns "any_value(name) AS name, any_value(labels) AS labels"
  @sample_lists "list(epoch_ms(ts) ORDER BY ts, value) AS timestamps, " <>
                  "list(value ORDER BY ts, value) AS samples"

  @doc """
  The series query for `expr` over `range`, and its parameters: each
  matching series once, for `/api/v1/series`, from the tables of `sources`.
  """
  @spec series_query(Runtime.t(), MetricExpr.t(), {integer(), integer()}, [Tables.source()]) ::
          {:ok, String.t(), [term()]} | {:error, reason()}
  def series_query(runtime, expr, range, sources \\ [:samples])

  def series_query(%Runtime{} = runtime, %MetricExpr{} = expr, {from_ms, to_ms}, [:samples]) do
    with {:ok, predicate, params} <- where(expr, from_ms, to_ms) do
      {:ok,
       "SELECT series, #{@series_columns} FROM #{Tables.samples(runtime)} " <>
         "WHERE #{predicate} GROUP BY series LIMIT #{runtime.max_series + 1}", params}
    end
  end

  def series_query(%Runtime{} = runtime, %MetricExpr{} = expr, range, [:points]) do
    with {:ok, until} <- until(:listed, range),
         {:ok, predicate, params} <- matching(expr, [], until) do
      {:ok,
       "SELECT series, #{@series_columns} FROM #{Tables.series(runtime)} " <>
         "WHERE #{predicate} GROUP BY series LIMIT #{runtime.max_series + 1}", params}
    end
  end

  def series_query(runtime, expr, {from_ms, to_ms} = range, [:samples, :points]) do
    with {:ok, old, params} <- where(expr, from_ms, to_ms),
         {:ok, until} <- until(:listed, range),
         {:ok, new, params} <- matching(expr, params, until) do
      {:ok,
       "WITH old_series AS (SELECT series AS old, #{@series_columns} " <>
         "FROM #{Tables.samples(runtime)} WHERE #{old} GROUP BY series), " <>
         "both_series AS (SELECT #{SeriesId.sql("name", "old")} AS series, name, labels " <>
         "FROM old_series UNION ALL SELECT series, name, labels " <>
         "FROM #{Tables.series(runtime)} WHERE #{new}) " <>
         "SELECT series, #{@series_columns} FROM both_series GROUP BY series " <>
         "LIMIT #{runtime.max_series + 1}", params}
    end
  end

  @doc """
  The grouped query for `expr` over `range`, and its parameters: one row
  per matching series with its samples as two lists in time order, and the
  samples of every matching series counted beside each row, from the tables
  of `sources`.

  With both sources the samples of a series are grouped in each table alone,
  the id of the old group becomes the new one, and the lists of a series that
  is in both are merged in the same order.
  """
  @spec select_query(Runtime.t(), MetricExpr.t(), {integer(), integer()}, [Tables.source()]) ::
          {:ok, String.t(), [term()]} | {:error, reason()}
  def select_query(runtime, expr, range, sources \\ [:samples])

  def select_query(%Runtime{} = runtime, %MetricExpr{} = expr, {from_ms, to_ms}, [:samples]) do
    with {:ok, predicate, params} <- where(expr, from_ms, to_ms) do
      {:ok,
       "SELECT series, #{@series_columns}, #{@sample_lists}, " <>
         "CAST(sum(count(*)) OVER () AS BIGINT) AS total " <>
         "FROM #{Tables.samples(runtime)} WHERE #{predicate} GROUP BY series " <>
         "LIMIT #{runtime.max_series + 1}", params}
    end
  end

  def select_query(%Runtime{} = runtime, %MetricExpr{} = expr, range, [:points]) do
    with {:ok, described, params} <- described(runtime, expr, range, [@series_columns], []) do
      {:ok,
       "WITH #{described}, grouped AS (SELECT series, #{@sample_lists}, " <>
         "CAST(sum(count(*)) OVER () AS BIGINT) AS total FROM points GROUP BY series " <>
         "LIMIT #{runtime.max_series + 1}) " <>
         "SELECT grouped.series, name, labels, timestamps, samples, total " <>
         "FROM grouped LEFT JOIN described USING (series)", params}
    end
  end

  def select_query(runtime, expr, {from_ms, to_ms} = range, [:samples, :points]) do
    with {:ok, predicate, params} <- where(expr, from_ms, to_ms),
         {:ok, described, params} <- described(runtime, expr, range, [@series_columns], params) do
      {:ok,
       "WITH old_groups AS (SELECT series AS old, #{@series_columns}, #{@sample_lists}, " <>
         "count(*) AS held FROM #{Tables.samples(runtime)} WHERE #{predicate} GROUP BY series), " <>
         "old_side AS (SELECT #{SeriesId.sql("name", "old")} AS series, * EXCLUDE (old) " <>
         "FROM old_groups), #{described}, " <>
         "new_groups AS (SELECT series, #{@sample_lists}, count(*) AS held FROM points " <>
         "GROUP BY series), " <>
         "new_side AS (SELECT new_groups.*, name, labels " <>
         "FROM new_groups LEFT JOIN described USING (series)), " <>
         "sides AS (SELECT coalesce(n.series, o.series) AS series, " <>
         "coalesce(n.name, o.name) AS name, coalesce(n.labels, o.labels) AS labels, " <>
         "coalesce(n.timestamps, o.timestamps) AS timestamps, " <>
         "coalesce(n.samples, o.samples) AS samples, " <>
         "CASE WHEN n.held > 0 AND o.held > 0 THEN list_sort(list_concat(" <>
         "list_zip(o.timestamps, o.samples), list_zip(n.timestamps, n.samples))) END AS merged, " <>
         "coalesce(n.held, 0) + coalesce(o.held, 0) AS held " <>
         "FROM new_side n FULL JOIN old_side o ON n.series = o.series) " <>
         "SELECT series, name, labels, " <>
         "CASE WHEN merged IS NULL THEN timestamps " <>
         "ELSE list_transform(merged, lambda pair: pair[1]) END AS timestamps, " <>
         "CASE WHEN merged IS NULL THEN samples " <>
         "ELSE list_transform(merged, lambda pair: pair[2]) END AS samples, " <>
         "CAST(sum(held) OVER () AS BIGINT) AS total " <>
         "FROM sides LIMIT #{runtime.max_series + 1}", params}
    end
  end

  @doc """
  The series `expr` matches with a sample in `[from_ms, to_ms]`, keyed by
  their `series` fingerprint; `{:error, {:too_many_series, max}}` past the
  runtime's `max_series`.
  """
  @spec series(Runtime.t(), MetricExpr.t(), {integer(), integer()}, keyword()) ::
          {:ok, %{integer() => series_info()}} | {:error, reason()}
  def series(%Runtime{} = runtime, %MetricExpr{} = expr, range, opts \\ []) do
    max = runtime.max_series

    with {:ok, frame} <-
           query(
             runtime,
             &series_query(runtime, expr, range, &1),
             Keyword.put(opts, :result_max_rows, max + 1)
           ) do
      rows = frame_rows(frame)

      if length(rows) > max,
        do: {:error, {:too_many_series, max}},
        else:
          {:ok,
           Map.new(rows, fn row ->
             {row["series"], %{name: row["name"], labels: row["labels"] || %{}}}
           end)}
    end
  end

  @doc """
  The series `expr` matches in `[from_ms, to_ms]` with their samples, in
  fingerprint order, from one grouped query (`select_query/3`).

  `{:error, {:too_many_series, max}}` past the runtime's `max_series`, and
  `{:error, {:too_many_samples, max}}` past `max_samples`: the runtime's,
  or the `max_samples:` option when given, which a caller holding a budget
  across several selectors lowers. Both are checked on the frame before a
  sample is copied into the process. The other `opts` are
  `Smolquery.QueryService.Client.query/3`'s.
  """
  @spec select(Runtime.t(), MetricExpr.t(), {integer(), integer()}, keyword()) ::
          {:ok, [series()]} | {:error, reason()}
  def select(%Runtime{} = runtime, %MetricExpr{} = expr, range, opts \\ []) do
    with {:ok, frame} <- read(runtime, expr, range, opts), do: {:ok, copy(frame)}
  end

  @doc """
  `select/4` up to the frame: the job run and its frame checked against
  `max_series` and `max_samples`, with no sample copied into the process
  yet; `nil` when no table exists. `copy/1` copies it, and
  `samples/1` says how many samples that will be.
  """
  @spec read(Runtime.t(), MetricExpr.t(), {integer(), integer()}, keyword()) ::
          {:ok, DataFrame.t() | nil} | {:error, reason()}
  def read(%Runtime{} = runtime, %MetricExpr{} = expr, range, opts \\ []) do
    {max_samples, opts} = Keyword.pop(opts, :max_samples, runtime.max_samples)
    max_series = runtime.max_series

    with {:ok, frame} <-
           query(
             runtime,
             &select_query(runtime, expr, range, &1),
             Keyword.put(opts, :result_max_rows, max_series + 1)
           ) do
      cond do
        frame == nil -> {:ok, nil}
        DataFrame.n_rows(frame) > max_series -> {:error, {:too_many_series, max_series}}
        total(frame) > max_samples -> {:error, {:too_many_samples, max_samples}}
        true -> {:ok, frame}
      end
    end
  end

  @doc "The samples a frame `read/4` answered holds."
  @spec samples(DataFrame.t() | nil) :: non_neg_integer()
  def samples(nil), do: 0
  def samples(%DataFrame{} = frame), do: total(frame)

  @doc "The series of a frame `read/4` answered, copied into the process in fingerprint order."
  @spec copy(DataFrame.t() | nil) :: [series()]
  def copy(nil), do: []
  def copy(%DataFrame{} = frame), do: grouped(frame)

  defp total(frame) do
    case DataFrame.n_rows(frame) do
      0 -> 0
      _rows -> ExplorerSeries.first(frame["total"])
    end
  end

  defp grouped(frame) do
    infos = frame |> DataFrame.select(["series", "name", "labels"]) |> Frame.to_rows()
    timestamps = ExplorerSeries.to_list(frame["timestamps"])
    values = ExplorerSeries.to_list(frame["samples"])

    [infos, timestamps, values]
    |> Enum.zip_with(fn [info, ts, vs] ->
      {info["series"],
       %{
         labels: Map.put(info["labels"] || %{}, "__name__", info["name"]),
         timestamps: ts,
         values: vs
       }}
    end)
    |> Enum.sort_by(&elem(&1, 0))
    |> Enum.map(&elem(&1, 1))
  end

  defp frame_rows(nil), do: []
  defp frame_rows(frame), do: Frame.to_rows(frame)

  @doc """
  Runs the statement that `build` makes for the sources to read
  (`SmolqueryVictoriaMetrics.Tables.readable/1`): the result frame, or `nil`
  when no table exists yet. `opts` are `run/4`'s.
  """
  @spec query(
          Runtime.t(),
          ([Tables.source()] -> {:ok, String.t(), [term()]} | {:error, reason()}),
          keyword()
        ) :: {:ok, DataFrame.t() | nil} | {:error, reason()}
  def query(%Runtime{} = runtime, build, opts) do
    with {:ok, sources} <- Tables.readable(runtime),
         {:ok, sql, params} <- build.(sources) do
      case {run(runtime, sql, params, opts), sources} do
        {{:error, {:job, {missing, _name}}}, [:samples]}
        when missing in [:unknown_table, :unknown_dataset] ->
          {:ok, nil}

        {result, _sources} ->
          result
      end
    end
  end

  @doc """
  Runs `sql` with `params` through the runtime's query service: the result
  frame, or why the job failed.
  `opts` are `Smolquery.QueryService.Client.query/3`'s. The job is released
  once it has answered: the frame returned is the caller's alone.
  """
  @spec run(Runtime.t(), String.t(), [term()], keyword()) ::
          {:ok, DataFrame.t()} | {:error, reason()}
  def run(%Runtime{} = runtime, sql, params, opts) do
    runtime.query_name
    |> Client.query(sql, [params: params] ++ opts)
    |> released(runtime.query_name)
    |> outcome()
  end

  defp released({:ok, %Job{id: id}, _frame} = result, name) do
    :ok = Client.release(name, id)
    result
  end

  defp released(result, _name), do: result

  defp outcome({:ok, %Job{state: :done}, frame}), do: {:ok, frame}
  defp outcome({:ok, %Job{state: :cancelled, error: :timeout}, _frame}), do: {:error, :timeout}
  defp outcome({:ok, %Job{state: :cancelled}, _frame}), do: {:error, :cancelled}

  defp outcome({:ok, %Job{error: error}, _frame}), do: {:error, {:job, error}}
  defp outcome({:error, reason}), do: {:error, reason}

  @doc """
  A millisecond time as the `ts` bound the SQL binds, or
  `{:error, {:invalid_time, ms}}` past what a timestamp holds.
  """
  @spec time(integer()) :: {:ok, NaiveDateTime.t()} | {:error, {:invalid_time, integer()}}
  def time(ms) do
    case Write.timestamp(ms) do
      {:ok, timestamp} -> {:ok, timestamp}
      :error -> {:error, {:invalid_time, ms}}
    end
  end

  defp selective([]), do: {:error, {:empty_selector, @empty_selector}}

  defp selective(sets) do
    if Enum.all?(sets, fn filters -> Enum.any?(filters, &(not matches_empty?(&1))) end),
      do: :ok,
      else: {:error, {:empty_selector, @empty_selector}}
  end

  defp matches_empty?(%LabelFilter{op: :eq, value: value}), do: value == ""
  defp matches_empty?(%LabelFilter{op: :neq, value: value}), do: value != ""
  defp matches_empty?(%LabelFilter{op: :re, value: value}), do: regex_matches_empty?(value)
  defp matches_empty?(%LabelFilter{op: :nre, value: value}), do: not regex_matches_empty?(value)

  defp regex_matches_empty?(value) do
    case Regex.compile("\\A(?:" <> value <> ")\\z") do
      {:ok, regex} -> Regex.match?(regex, "")
      {:error, _reason} -> false
    end
  end

  defp shared_name(
         [[%LabelFilter{name: "__name__", op: :eq, value: name} | _rest] | _more] = sets
       ) do
    if Enum.all?(sets, &(name_of(&1) == name)),
      do: {name, Enum.map(sets, &tl/1)},
      else: {nil, sets}
  end

  defp shared_name(sets), do: {nil, sets}

  defp name_of([%LabelFilter{name: "__name__", op: :eq, value: name} | _rest]), do: name
  defp name_of(_filters), do: nil

  defp name_conjunct(nil, params), do: {[], params}

  defp name_conjunct(name, params),
    do: {["name = #{param(params, 1)}"], params ++ [name]}

  defp alternatives([filters], params), do: conjuncts(filters, params)

  defp alternatives(sets, params) do
    if Enum.any?(sets, &(&1 == [])) do
      {[], params}
    else
      {groups, params} =
        Enum.map_reduce(sets, params, fn filters, params ->
          {conjuncts, params} = conjuncts(filters, params)
          {["(", Enum.intersperse(conjuncts, " AND "), ")"], params}
        end)

      {[IO.iodata_to_binary(["(", Enum.intersperse(groups, " OR "), ")"])], params}
    end
  end

  defp conjuncts(filters, params), do: Enum.map_reduce(filters, params, &matcher/2)

  defp matcher(%LabelFilter{name: "__name__", op: op, value: value}, params),
    do: add(params, compare(op, "name", param(params, 1)), [value])

  defp matcher(%LabelFilter{name: label, op: :eq, value: value}, params) when value != "",
    do: add(params, "labels[#{param(params, 1)}] = #{param(params, 2)}", [label, value])

  defp matcher(%LabelFilter{name: label, op: op, value: value}, params) do
    extract = "coalesce(labels[#{param(params, 1)}], '')"
    add(params, compare(op, extract, param(params, 2)), [label, value])
  end

  defp compare(:eq, left, right), do: "#{left} = #{right}"
  defp compare(:neq, left, right), do: "#{left} <> #{right}"
  defp compare(:re, left, right), do: "regexp_full_match(#{left}, #{right})"
  defp compare(:nre, left, right), do: "NOT regexp_full_match(#{left}, #{right})"

  defp param(params, offset), do: "$#{length(params) + offset}"

  defp add(params, sql, values), do: {sql, params ++ values}
end
