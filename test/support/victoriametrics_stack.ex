defmodule Smolquery.Test.VictoriaMetricsStack do
  @moduledoc """
  A VictoriaMetrics edge over a real write and read path, for the query
  tests of PL-70: a DuckLake catalog, a buffer, an ingest service, a query
  service reading the buffer's hot tier over HTTP, and an edge runtime
  wired to them. Samples go in through the edge's own remote-write route,
  as uncompressed protobuf, so each `write/2` is one commit and one hot
  micro-segment.

  The table is created before the query service starts, with the schema
  and clustering `SmolqueryVictoriaMetrics.Write` gives it: a job engine
  attaching the catalog's SQLite file while the edge creates the table on
  its first write can find the file locked. Creating it on the first write
  is `SmolqueryVictoriaMetrics.WriteTest`'s.

  ## Layouts

  `layout` in the context or in `opts` says which tables exist and where
  `write/2` puts samples (`SmolqueryVictoriaMetrics.Tables`):

    * `:samples`, the default: `metrics.samples`, through the remote-write
      route;
    * `:points`: `metrics.samples_points` and `metrics.samples_series` alone,
      as rows through the ingest service, labels first;
    * `:split`: all three, the samples of each series in turn in the old table
      and in the new ones, so every series with two samples is in both.

  A test module takes all three with `parameterize: VictoriaMetricsStack.layouts()`.
  """

  import Bitwise
  import ExUnit.Callbacks, only: [start_supervised!: 2, on_exit: 1]
  import Plug.Conn, only: [put_req_header: 3]
  import Plug.Test, only: [conn: 3]

  alias Smolquery.BufferService
  alias Smolquery.BufferService.HotServer
  alias Smolquery.Catalog
  alias Smolquery.Catalog.DuckLake
  alias Smolquery.IngestService
  alias Smolquery.QueryService
  alias Smolquery.Schema
  alias SmolqueryVictoriaMetrics.Router
  alias SmolqueryVictoriaMetrics.Runtime
  alias SmolqueryVictoriaMetrics.SeriesId
  alias SmolqueryVictoriaMetrics.Write

  @password "victoriametrics-stack-password"
  @table {"metrics", "samples"}
  @schema Schema.new!([
            {"name", :string, nullable: false},
            {"series", :int64, nullable: false},
            {"labels", {:map, :string, :string}},
            {"ts", :timestamp, nullable: false},
            {"value", :float64, nullable: false}
          ])

  @points_table {"metrics", "samples_points"}
  @series_table {"metrics", "samples_series"}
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

  @doc "The layouts as the parameters of a test module."
  def layouts, do: [%{layout: :samples}, %{layout: :points}, %{layout: :split}]

  @doc """
  Starts the stack under the test's supervisor. `opts` are extra
  `SmolqueryVictoriaMetrics.Runtime` options, such as the query ceilings,
  and `query_opts:` extra `Smolquery.QueryService.Supervisor` options.
  """
  def start(context, opts \\ []) do
    {query_opts, opts} = Keyword.pop(opts, :query_opts, [])
    {layout, opts} = Keyword.pop(opts, :layout, Map.get(context, :layout, :samples))
    unique = :erlang.unique_integer([:positive])
    dir = Path.join(context.tmp_dir, "vm_stack_#{unique}")
    lake = :"vm_stack_lake_#{unique}"
    metadata = "sqlite:#{Path.join(dir, "catalog.sqlite")}"
    data_path = Path.join(dir, "data")
    File.mkdir_p!(dir)

    start_supervised!({DuckLake, name: lake, metadata: metadata, data_path: data_path}, id: lake)
    catalog = DuckLake.new(engine: lake)
    :ok = Catalog.create_dataset(catalog, "metrics")
    Enum.each(tables(layout), &create_table(catalog, &1))

    buffer = :"vm_stack_buffer_#{unique}"

    start_supervised!(
      {BufferService.Supervisor, name: buffer, dir: Path.join(dir, "buffer"), flush_max_rows: 1},
      id: buffer
    )

    on_exit(fn -> BufferService.Runtime.delete(buffer) end)

    ingest = :"vm_stack_ingest_#{unique}"

    start_supervised!(
      {IngestService.Supervisor, name: ingest, catalog: catalog, buffer_name: buffer},
      id: ingest
    )

    on_exit(fn -> IngestService.Runtime.delete(ingest) end)

    query = :"vm_stack_query_#{unique}"

    start_supervised!(
      {QueryService.Supervisor,
       name: query,
       catalog: catalog,
       buffer_name: buffer,
       buffer_base_url: HotServer.base_url(buffer),
       engine_extensions: [:httpfs],
       allowed_directories: [context.tmp_dir],
       job_bootstrap: [DuckLake.attach_statement(DuckLake.default_catalog(), metadata, data_path)]}
      |> then(fn {supervisor, base} -> {supervisor, Keyword.merge(base, query_opts)} end),
      id: query
    )

    on_exit(fn -> QueryService.Runtime.delete(query) end)

    name = :"vm_stack_edge_#{unique}"

    runtime =
      Runtime.new(
        [
          name: name,
          password: @password,
          ingest_name: ingest,
          query_name: query,
          catalog: catalog
        ] ++ opts
      )

    Runtime.put(runtime)
    on_exit(fn -> Runtime.delete(name) end)

    %{
      name: name,
      runtime: runtime,
      buffer: buffer,
      query: query,
      catalog: catalog,
      layout: layout
    }
  end

  @doc "Creates one of the three tables, with the clustering the edge gives it."
  def create_table(catalog, {ref, schema, clustering}) do
    :ok = Catalog.create_table(catalog, ref, schema)
    :ok = Catalog.put_clustering(catalog, ref, clustering)
  end

  @doc "The tables of a layout: each one's name, schema and clustering."
  def tables(:samples), do: [{@table, @schema, ["name", "ts"]}]

  def tables(:points) do
    [
      {@series_table, @series_schema, ["name", "series"]},
      {@points_table, @points_schema, ["series", "ts"]}
    ]
  end

  def tables(:split), do: tables(:samples) ++ tables(:points)

  @doc """
  The password every request to the stack's edge presents.
  """
  def password, do: @password

  @doc """
  Writes `series`, each `{labels, samples}` with `__name__` among the
  labels and samples as `{timestamp_ms, value}`: in one remote write to the
  old table, and in one insert of labels and one of samples to the new ones.
  """
  def write(%{layout: :points} = stack, series), do: write_points(stack, series)

  def write(%{layout: :split} = stack, series) do
    {old, new} =
      series
      |> Enum.map(fn {labels, samples} ->
        {even, odd} =
          samples |> Enum.with_index() |> Enum.split_with(&(rem(elem(&1, 1), 2) == 0))

        {{labels, Enum.map(even, &elem(&1, 0))}, {labels, Enum.map(odd, &elem(&1, 0))}}
      end)
      |> Enum.unzip()

    :ok = write(%{stack | layout: :samples}, old)
    write_points(stack, new)
  end

  def write(stack, series) do
    body = Enum.map_join(series, &timeseries/1)

    response =
      conn(:post, "/api/v1/write", body)
      |> put_req_header("content-type", "application/x-protobuf")
      |> put_req_header("authorization", "Bearer " <> @password)
      |> Router.call(stack.name)

    204 = response.status
    :ok
  end

  @doc """
  Sends a request to the stack's edge, with the password.
  """
  def request(stack, method, path, body \\ nil, headers \\ []) do
    headers
    |> Enum.reduce(conn(method, path, body), fn {key, value}, conn ->
      put_req_header(conn, key, value)
    end)
    |> put_req_header("authorization", "Bearer " <> @password)
    |> Router.call(stack.name)
  end

  @doc """
  Writes one series, its labels with `__name__` among them and its samples
  as `{timestamp_ms, value}`, as rows through the ingest service with the
  labels as one Erlang map, as 0.31.0 wrote them. A map of more than 32
  labels is in hash order, not sorted, and DuckDB stores its `MAP` in that
  order.
  """
  def write_rows(%{layout: :points} = stack, labels, samples) do
    {name, others} = Map.pop!(labels, "__name__")
    id = SeriesId.new(name, Map.to_list(others))
    rows = for until <- untils(id, samples), do: described(id, name, others, until)

    {:ok, _result} = IngestService.Client.insert(stack.runtime.ingest_name, @series_table, rows)
    insert_points(stack, for({ts, value} <- samples, do: {id, ts, value}))
  end

  def write_rows(stack, %{"__name__" => name} = labels, samples) do
    others = Map.delete(labels, "__name__")
    series = Write.fingerprint(name, Map.to_list(others))

    rows =
      for {timestamp_ms, value} <- samples do
        {:ok, ts} = Write.timestamp(timestamp_ms)
        %{"name" => name, "series" => series, "labels" => others, "ts" => ts, "value" => value}
      end

    {:ok, _result} = IngestService.Client.insert(stack.runtime.ingest_name, @table, rows)
    :ok
  end

  @doc """
  Writes `series`, as `write/2` takes them, to the new tables: a label row for
  each day that the samples of a series need one, then the samples.
  """
  def write_points(stack, series) do
    described =
      for {labels, [_ | _] = samples} <- series do
        {name, others} = Map.pop!(labels, "__name__")
        others = Map.reject(others, fn {_label, value} -> value == "" end)
        {SeriesId.new(name, Map.to_list(others)), name, others, samples}
      end

    for {id, name, labels, samples} <- described, until <- untils(id, samples) do
      write_label_row(stack, described(id, name, labels, until))
    end

    insert_points(
      stack,
      for({id, _, _, samples} <- described, {ts, v} <- samples, do: {id, ts, v})
    )
  end

  @doc "The rows of `metrics.samples_series` that say the labels of a series until `until_ms`."
  def described(id, name, labels, until_ms),
    do: %{"until" => time(until_ms), "series" => id, "name" => name, "labels" => labels}

  @doc "Writes one row of `metrics.samples_series`, its labels in name order."
  def write_label_row(stack, row) do
    labels =
      Enum.map_intersperse(Enum.sort(row["labels"]), ?,, fn {label, value} ->
        [JSON.encode_to_iodata!(label), ?:, JSON.encode_to_iodata!(value)]
      end)

    line =
      IO.iodata_to_binary([
        ~s({"until":"#{NaiveDateTime.to_iso8601(row["until"])}","series":#{row["series"]},"name":),
        [JSON.encode_to_iodata!(row["name"]), ~s(,"labels":{), labels, "}}\n"]
      ])

    {:ok, %{errors: []}} =
      IngestService.Client.insert_ndjson(stack.runtime.ingest_name, @series_table, line,
        skip_invalid_rows: false,
        row_count: 1
      )

    :ok
  end

  @doc "Writes samples, each `{series id, timestamp_ms, value}`, and no labels."
  def insert_points(_stack, []), do: :ok

  def insert_points(stack, points) do
    rows =
      for {id, ts, value} <- points,
          do: %{"series" => id, "ts" => time(ts), "value" => value * 1.0}

    {:ok, %{errors: []}} =
      IngestService.Client.insert(stack.runtime.ingest_name, @points_table, rows)

    :ok
  end

  defp untils(id, samples),
    do: samples |> Enum.map(fn {ts, _value} -> SeriesId.until(id, ts) end) |> Enum.uniq()

  defp time(ms) do
    {:ok, time} = Write.timestamp(ms)
    time
  end

  defp timeseries({labels, samples}) do
    labels = Enum.map_join(Enum.sort(labels), fn {name, value} -> label(name, value) end)
    bytes(1, labels <> Enum.map_join(samples, fn {ts, value} -> sample(ts, value) end))
  end

  defp varint(n) when n < 0x80, do: <<n>>
  defp varint(n), do: <<1::1, n &&& 0x7F::7, varint(n >>> 7)::binary>>

  defp bytes(field, value), do: varint(field <<< 3 ||| 2) <> varint(byte_size(value)) <> value
  defp label(name, value), do: bytes(1, bytes(1, name) <> bytes(2, value))

  defp sample(timestamp, value),
    do: bytes(2, varint(9) <> <<value * 1.0::float-little-64>> <> varint(16) <> varint(timestamp))
end
