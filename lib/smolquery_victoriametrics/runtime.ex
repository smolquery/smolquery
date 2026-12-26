defmodule SmolqueryVictoriaMetrics.Runtime do
  @moduledoc """
  A running VictoriaMetrics edge's resolved configuration (PL-70, T-562).

  The same shape as `SmolqueryClickHouse.Runtime`: configuration becomes a
  struct once at boot and lands in `:persistent_term`, so every request reads
  the password, the table and the service names for free. Naming derives from
  one instance name, so a test can run an isolated edge beside the
  application's own.

  ## Configuration

      config :smolquery, SmolqueryVictoriaMetrics,
        password: "...",
        ip: {127, 0, 0, 1},
        port: 8428,
        table: "metrics.samples",
        lookback_ms: 300_000,
        max_series: 10_000,
        max_samples: 5_000_000,
        max_samples_per_query: 10_000_000,
        max_points_per_series: 30_000,
        max_query_duration_ms: 30_000,
        max_concurrent_fetches: 4,
        max_decoded_bytes: 33_554_432,
        max_query_bytes: 16_384

  `password` is what every client must present, as a `Bearer` token or HTTP
  basic auth (`SmolqueryVictoriaMetrics.Auth`). It defaults to the API key
  (`config :smolquery, SmolqueryApi, api_key: ...`), so one credential opens
  every front door. `SMOLQUERY_VICTORIAMETRICS_PASSWORD` sets a separate one.
  There is no fallback past that: a node holding the `:victoriametrics` role
  with neither configured refuses to boot rather than serve an open listener.

  The listener binds loopback by default and speaks plain HTTP. Binding it
  beyond the node belongs behind a TLS terminator.

  `table` is where every sample lands, `{dataset, table}`, given as that
  tuple or as the text `dataset.table` (`SMOLQUERY_VICTORIAMETRICS_TABLE`,
  `metrics.samples`). Both names must be identifiers
  (`Smolquery.Identifier`); anything else fails the boot. The edge creates the
  dataset and the table on its first write when they are missing
  (`SmolqueryVictoriaMetrics.Write`).

  `lookback_ms` is how far back an instant selector looks for a sample
  (`SMOLQUERY_VICTORIAMETRICS_LOOKBACK_MS`, `300_000`): the lookback of
  MetricsQL's `default_rollup`, used as `max(step, lookback_ms)`.

  `max_series`, `max_samples`, `max_samples_per_query` and
  `max_points_per_series` are the ceilings on one query
  (`SMOLQUERY_VICTORIAMETRICS_MAX_SERIES`, `_MAX_SAMPLES`,
  `_MAX_SAMPLES_PER_QUERY`, `_MAX_POINTS_PER_SERIES`; `10_000`,
  `5_000_000`, `10_000_000`, `30_000`): the series one selector may match,
  the raw samples one selector may read into the BEAM, the raw samples all
  of a query's selectors may read between them (`a / b + c` reads three,
  `a / a` one), and the points of one query's step grid, which is
  VictoriaMetrics' `-search.maxPointsPerTimeseries`. A query past any of
  them is refused rather than run (`SmolqueryVictoriaMetrics.Query`). A
  sample read costs about 50 bytes in the process that evaluates the query
  (`SmolqueryVictoriaMetrics.Samples`), so the defaults hold one query to
  about 500 MB.

  `max_query_duration_ms` is the longest a query may run
  (`SMOLQUERY_VICTORIAMETRICS_MAX_QUERY_DURATION_MS`, `30_000`),
  VictoriaMetrics' `-search.maxQueryDuration`: a request's `timeout` is held
  to it, and one past it answers 503 `timeout`.

  `max_concurrent_fetches` is how many of one query's reads run at once
  (`SMOLQUERY_VICTORIAMETRICS_MAX_CONCURRENT_FETCHES`, `4`): the selectors
  and pushed aggregates of `a / b` or `a or b or c` run together, each a
  query service job (`SmolqueryVictoriaMetrics.Prefetch`). The query
  service refuses a job past its `max_concurrent_jobs`, `8` by default, so
  the default leaves room for a second query at its widest; a read refused
  that way starts again when the evaluation reaches it, once the query's
  other reads are done. A query holds no more job-time than before, over a
  shorter span, so dashboards that refresh many panels at once see higher
  peaks of jobs in flight.

  `max_query_bytes` is the longest MetricsQL text a request may carry, in
  `query` or in each `match[]` (`SMOLQUERY_VICTORIAMETRICS_MAX_QUERY_BYTES`,
  `16_384`), VictoriaMetrics' `-search.maxQueryLen`. A longer one is a 400
  before it is parsed.

  `max_ndjson_bytes` and `insert_max_in_flight_bytes` default to the API's
  (`SMOLQUERY_INSERT_MAX_NDJSON_BYTES`, `SMOLQUERY_INSERT_MAX_IN_FLIGHT_BYTES`):
  the largest body a write reads, compressed or not, and the bytes this edge's
  own `SmolqueryApi.Admission` counter admits at once, derived as
  `SmolqueryApi.Runtime.insert_max_in_flight_bytes/2` derives the API's.

  `max_decoded_bytes` is the most a remote write block may inflate to
  (`SMOLQUERY_VICTORIAMETRICS_MAX_DECODED_BYTES`, `33_554_432`, 32 MiB): four
  times vmagent v1.152.0's largest block, `-remoteWrite.maxBlockSize` 8 MiB of
  uncompressed protobuf, so its default blocks are always read. A block past it is
  a 400, which vmagent drops rather than retries (`SmolqueryVictoriaMetrics.Write`).

  With `columnar` a block has two more limits, both answered the same way: its
  samples, an eighth of `max_decoded_bytes` and `max_buffered_rows` at most, and
  the bytes of the label rows it needs, four times `max_decoded_bytes` and
  `max_buffered_bytes` at most. Those two are the buffer service's, `500_000` and
  `64_000_000` (`SMOLQUERY_MAX_BUFFERED_BYTES`): a table's buffer never takes more
  at once, so a block past them could only be sent again forever. They are read
  from the configuration of this node, whether or not it holds a buffer.

  `columnar` sends every write through `SmolqueryVictoriaMetrics.WriteColumns`
  (`SMOLQUERY_VICTORIAMETRICS_COLUMNAR`, `false`): packed columns into two
  tables named after `table`, `points_table/1` and `series_table/1`, instead of
  one row with all labels per sample into `table`. Queries read every one of
  them that exists (`SmolqueryVictoriaMetrics.Tables`). `series_cache_entries`
  and `series_cache_bytes` bound the cache of label sets it decodes with. The
  first is `1_000_000`. The second (`SMOLQUERY_VICTORIAMETRICS_SERIES_CACHE_BYTES`)
  derives from the memory limit of the container when it is not set
  (`series_cache_bytes/2`). `described_series_entries` bounds the series it knows
  to have a durable label row (`SMOLQUERY_VICTORIAMETRICS_DESCRIBED_SERIES_ENTRIES`,
  `1_000_000`, about 40 MB). A series past that bound writes its labels with every
  body. As many rows again are remembered for samples that the latest row of their
  series does not describe, which only a sender of history fills. `label_check_interval_ms` is how often
  a node that writes compares what it knows with the label table
  (`SMOLQUERY_VICTORIAMETRICS_LABEL_CHECK_INTERVAL_MS`, `60_000`,
  `SmolqueryVictoriaMetrics.LabelCheck`).

  `catalog` is what the edge creates its table through: a `Smolquery.Catalog`
  given outright, or the options of a lake the edge reads through its own
  engine, as the ClickHouse edge's is.

  `ingest_name` is the `Smolquery.IngestService` instance every write goes
  through, and `query_name` the `Smolquery.QueryService` instance every query
  runs through.
  """

  alias Smolquery.Catalog
  alias Smolquery.Identifier

  @enforce_keys [:name, :password]
  @derive {Inspect, except: [:password]}
  defstruct [
    :name,
    :password,
    :catalog,
    :catalog_opts,
    table: {"metrics", "samples"},
    ingest_name: Smolquery.IngestService,
    query_name: Smolquery.QueryService,
    max_ndjson_bytes: 8_000_000,
    max_decoded_bytes: 33_554_432,
    max_query_bytes: 16_384,
    max_buffered_rows: 500_000,
    max_buffered_bytes: 64_000_000,
    insert_max_in_flight_bytes: nil,
    lookback_ms: 300_000,
    max_series: 10_000,
    max_samples: 5_000_000,
    max_samples_per_query: 10_000_000,
    max_points_per_series: 30_000,
    max_query_duration_ms: 30_000,
    max_concurrent_fetches: 4,
    columnar: false,
    series_cache_entries: 1_000_000,
    series_cache_bytes: nil,
    described_series_entries: 1_000_000,
    label_check_interval_ms: 60_000,
    ip: {127, 0, 0, 1},
    port: 8428
  ]

  @type t :: %__MODULE__{
          name: atom(),
          password: String.t(),
          catalog: Catalog.t(),
          catalog_opts: keyword() | nil,
          table: {String.t(), String.t()},
          ingest_name: atom(),
          query_name: atom(),
          max_ndjson_bytes: pos_integer(),
          max_decoded_bytes: pos_integer(),
          max_query_bytes: pos_integer(),
          max_buffered_rows: pos_integer(),
          max_buffered_bytes: pos_integer(),
          insert_max_in_flight_bytes: pos_integer() | nil,
          lookback_ms: pos_integer(),
          max_series: pos_integer(),
          max_samples: pos_integer(),
          max_samples_per_query: pos_integer(),
          max_points_per_series: pos_integer(),
          max_query_duration_ms: pos_integer(),
          max_concurrent_fetches: pos_integer(),
          columnar: boolean(),
          series_cache_entries: pos_integer(),
          series_cache_bytes: pos_integer() | nil,
          described_series_entries: pos_integer(),
          label_check_interval_ms: pos_integer(),
          ip: :inet.ip_address(),
          port: :inet.port_number()
        }

  @api_defaults [:max_ndjson_bytes, :insert_max_in_flight_bytes]
  @buffer_defaults [:max_buffered_rows, :max_buffered_bytes]

  @doc """
  Resolves configuration into a runtime.

  The API's body limits and the buffer's, then application config for
  `SmolqueryVictoriaMetrics`, then `opts`, each overriding the last. Raises if
  no non-empty password is present in either, or as the API key, and if
  `table` does not name a dataset and a table.
  """
  @spec new(keyword()) :: t()
  def new(opts \\ []) do
    api = Application.get_env(:smolquery, SmolqueryApi, [])
    buffer = Application.get_env(:smolquery, Smolquery.BufferService, [])

    config =
      (Keyword.take(api, @api_defaults) ++ Keyword.take(buffer, @buffer_defaults))
      |> Keyword.merge(Application.get_env(:smolquery, SmolqueryVictoriaMetrics, []))
      |> Keyword.merge(opts)
      |> Keyword.put_new_lazy(:password, fn -> Keyword.get(api, :api_key) end)

    name = Keyword.get(config, :name, SmolqueryVictoriaMetrics)

    {catalog, catalog_opts} =
      Catalog.DuckLake.resolve(Keyword.get(config, :catalog), lake_engine(name))

    %__MODULE__{
      name: name,
      catalog: catalog,
      catalog_opts: catalog_opts,
      password:
        Smolquery.Runtime.fetch_required!(config, :password,
          service: "the VictoriaMetrics edge",
          missing: "a password",
          env_var: "SMOLQUERY_VICTORIAMETRICS_PASSWORD (or SMOLQUERY_API_KEY)",
          scope: SmolqueryVictoriaMetrics,
          role: :victoriametrics
        )
    }
    |> struct!(
      Keyword.take(config, [
        :ingest_name,
        :query_name,
        :lookback_ms,
        :max_series,
        :max_samples,
        :max_samples_per_query,
        :max_points_per_series,
        :max_query_duration_ms,
        :max_concurrent_fetches,
        :max_decoded_bytes,
        :max_query_bytes,
        :columnar,
        :series_cache_entries,
        :series_cache_bytes,
        :described_series_entries,
        :label_check_interval_ms,
        :ip,
        :port | @api_defaults ++ @buffer_defaults
      ])
    )
    |> table(Keyword.get(config, :table))
  end

  defp table(runtime, nil), do: runtime

  defp table(runtime, table) do
    case parse_table(table) do
      {:ok, ref} ->
        %{runtime | table: ref}

      {:error, {:invalid_table, given}} ->
        raise ArgumentError,
              "the VictoriaMetrics edge refuses to boot: SMOLQUERY_VICTORIAMETRICS_TABLE " <>
                "(or config :smolquery, SmolqueryVictoriaMetrics, table: ...) must be " <>
                "dataset.table, two identifiers, got: #{inspect(given)}"
    end
  end

  @doc """
  Reads a table setting: `{dataset, table}`, or the text `dataset.table`.
  Both names must be identifiers (`Smolquery.Identifier.valid?/1`).
  """
  @spec parse_table(term()) :: {:ok, {String.t(), String.t()}} | {:error, term()}
  def parse_table({dataset, table}) do
    if Identifier.valid?(dataset) and Identifier.valid?(table),
      do: {:ok, {dataset, table}},
      else: {:error, {:invalid_table, {dataset, table}}}
  end

  def parse_table(text) when is_binary(text) do
    case String.split(text, ".") do
      [dataset, table] -> parse_table({dataset, table})
      _other -> {:error, {:invalid_table, text}}
    end
  end

  def parse_table(other), do: {:error, {:invalid_table, other}}

  use Smolquery.Runtime

  @most_series_cache_bytes 536_870_912

  @doc """
  The most bytes the cache of label sets may hold.

  An explicit `series_cache_bytes` wins. Left `nil` it is an eighth of the
  container's cgroup memory limit, #{@most_series_cache_bytes} bytes at most and
  without a limit. The cache fills up with the series a node writes and stays full,
  beside the engines and the buffers that take their own shares. One that is too
  small loses nothing: the id of a series that it does not hold is computed from its
  labels again.
  """
  @spec series_cache_bytes(t(), {:ok, pos_integer()} | :none) :: pos_integer()
  def series_cache_bytes(runtime, cgroup \\ Smolquery.CgroupMemory.limit_bytes())

  def series_cache_bytes(%__MODULE__{series_cache_bytes: bytes}, _cgroup)
      when is_integer(bytes),
      do: bytes

  def series_cache_bytes(%__MODULE__{}, {:ok, bytes}),
    do: bytes |> div(8) |> min(@most_series_cache_bytes)

  def series_cache_bytes(%__MODULE__{}, :none), do: @most_series_cache_bytes

  @doc """
  The table the columnar write path keeps its samples in: a series id, a
  timestamp and a value.
  """
  @spec points_table(t()) :: {String.t(), String.t()}
  def points_table(%__MODULE__{table: {dataset, table}}), do: {dataset, table <> "_points"}

  @doc """
  The table the columnar write path keeps the name and labels of a series in.
  """
  @spec series_table(t()) :: {String.t(), String.t()}
  def series_table(%__MODULE__{table: {dataset, table}}), do: {dataset, table <> "_series"}

  @doc """
  The process that owns what an instance remembers of the series it writes, and
  creates its columnar tables.
  """
  @spec described_series(atom()) :: atom()
  def described_series(name), do: Module.concat(name, "DescribedSeries")

  @doc """
  The top-level supervisor for an instance, as `Supervisor.start_link/1` names it.
  """
  @spec supervisor(atom()) :: atom()
  def supervisor(name), do: Module.concat(name, "Supervisor")

  @doc """
  The engine a runtime-owned `Smolquery.Catalog.DuckLake` reads through.
  """
  @spec lake_engine(atom()) :: atom()
  def lake_engine(name), do: Module.concat(name, "Lake")

  @doc """
  The `ThousandIsland` server under an instance's Bandit listener.
  """
  @spec listener(atom()) :: atom()
  def listener(name), do: Module.concat(name, "Listener")
end
