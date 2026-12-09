defmodule SmolqueryApi.Router do
  @moduledoc """
  The HTTP front door — one listener, every external surface (PL-8 D1,
  Phoenix since PL-16).

  A peer of the services, not part of one: routes dispatch only to service
  client modules and `Smolquery.Catalog`, never into a service's internals, so
  the split-out rules hold by construction. Started by the `:api` role.

  One pipeline, and its order is the contract: instance → auth → admission →
  parsers. `SmolqueryApi.Auth` runs before `SmolqueryApi.Parsers`, so an
  unauthenticated body is never read; `SmolqueryApi.Admission` sits between
  them, so an ingest body is counted against the in-flight limit before its
  first byte is read (T-245); the catch-all route at the bottom runs
  *inside* the authed pipeline, so an unauthenticated request is answered 401
  whether its path exists or not — 404 never reveals which routes are real.

  v1 surface so far:

      GET  /healthz                                liveness, no auth
      GET  /v1/docs.json                           the API described as JSON, no auth
      GET  /metrics                                Prometheus text (internal secret)
      GET  /v1/datasets                            list datasets
      POST /v1/datasets                            create a dataset
      GET  /v1/datasets/:ds/tables                 list a dataset's tables
      POST /v1/datasets/:ds/tables                 create a table
      GET  /v1/datasets/:ds/tables/:table          a table's schema + retention
      PATCH /v1/datasets/:ds/tables/:table         set/clear retention policy
      POST /v1/datasets/:ds/tables/:table/columns  add a column
      DELETE /v1/datasets/:ds/tables/:table/columns/:column  drop a column
      DELETE /v1/datasets/:ds/tables/:table/segments  drop segments by path
      POST /v1/datasets/:ds/tables/:table/flush    seal what the buffer holds now
      POST /v1/flush                               the same for every table
      POST /v1/datasets/:ds/tables/:table/compact  one compaction pass now
      GET  /v1/datasets/:ds/tables/:table/background  is background work left?
      POST /v1/datasets/:ds/tables/:table/insert   streaming insert
      GET  /v1/connections                         list federated connections
      POST /v1/connections                         register one (replaces by name)
      GET  /v1/connections/:name                   one connection, never its password
      PATCH /v1/connections/:name                  change fields; an absent password is kept
      DELETE /v1/connections/:name                 remove one
      POST /v1/connections/:name/test              open it and read one row
      POST /v1/queries                             sync query, first page inline
      POST /v1/jobs                                async query job
      GET  /v1/jobs/:id                            job status + stats (history fallback)
      GET  /v1/jobs/:id/results                    page a finished job's rows
      DELETE /v1/jobs/:id                          cancel

  ClickHouse's HTTP insert is not here: the `:clickhouse` role serves it on
  its own listener (`SmolqueryClickHouse.Router`, T-477).

  Failures speak `SmolqueryApi.Errors`' envelope, and nothing else — including
  what body parsing rejects (`SmolqueryApi.Parsers`) and anything a route
  raises (`SmolqueryApi.ErrorJSON`).

  The instance plug fills `conn.private.smolquery_api` only when absent —
  the seam that lets a test publish a uniquely-named runtime, inject its name
  with `put_private/3`, and dispatch through the one endpoint concurrently.
  """

  use Phoenix.Router

  pipeline :api do
    plug :put_instance
    plug SmolqueryApi.Auth
    plug :admit_ingest
    plug SmolqueryApi.Parsers
  end

  scope "/", SmolqueryApi do
    pipe_through :api

    get "/healthz", HealthController, :show
    get "/v1/docs.json", DocsController, :show
    get "/metrics", MetricsController, :show

    get "/v1/datasets", DatasetController, :index
    post "/v1/datasets", DatasetController, :create
    get "/v1/datasets/:dataset/tables", TableController, :index
    post "/v1/datasets/:dataset/tables", TableController, :create
    get "/v1/datasets/:dataset/tables/:table", TableController, :show
    patch "/v1/datasets/:dataset/tables/:table", TableController, :update
    delete "/v1/datasets/:dataset/tables/:table/segments", SegmentController, :delete
    post "/v1/datasets/:dataset/tables/:table/flush", FlushController, :create
    post "/v1/flush", FlushController, :all
    post "/v1/datasets/:dataset/tables/:table/compact", CompactController, :create
    get "/v1/datasets/:dataset/tables/:table/background", BackgroundController, :show
    post "/v1/datasets/:dataset/tables/:table/insert", InsertController, :create
    post "/v1/datasets/:dataset/tables/:table/columns", ColumnController, :create
    delete "/v1/datasets/:dataset/tables/:table/columns/:column", ColumnController, :delete
    get "/v1/connections", ConnectionController, :index
    post "/v1/connections", ConnectionController, :create
    post "/v1/connections/:name/test", ConnectionController, :test
    get "/v1/connections/:name", ConnectionController, :show
    patch "/v1/connections/:name", ConnectionController, :update
    delete "/v1/connections/:name", ConnectionController, :delete
    post "/v1/queries", QueryController, :create
    post "/v1/jobs", JobController, :create
    get "/v1/jobs/:id/results", JobController, :results
    get "/v1/jobs/:id", JobController, :show
    delete "/v1/jobs/:id", JobController, :delete

    match :*, "/*path", NoRouteController, :not_found
  end

  defp put_instance(conn, _opts) do
    case conn.private do
      %{smolquery_api: _name} -> conn
      _absent -> put_private(conn, :smolquery_api, SmolqueryApi)
    end
  end

  defp admit_ingest(conn, _opts), do: SmolqueryApi.Admission.admit_conn(conn)
end
