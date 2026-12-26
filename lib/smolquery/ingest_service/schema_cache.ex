defmodule Smolquery.IngestService.SchemaCache do
  @moduledoc """
  Table schemas, cached so the insert hot path does not pay a catalog query
  per request.

  A public named ETS table owned by a GenServer that does nothing else but
  listen — reads and misses run entirely in the caller, so the cache adds no
  process hop. Entries expire after the runtime's `schema_cache_ttl_ms`; the
  API's CRUD routes invalidate eagerly on the node they run on; and the owner
  subscribes to `Smolquery.Lifecycle.subscribe_schema/0`, so a column added
  or dropped anywhere in the cluster — another node's API, an `ALTER TABLE`
  on the query path — drops the table here as soon as the broadcast lands
  (PL-61 L3). The TTL bounds staleness for whatever no broadcast reaches: a
  node partitioned from the PubSub, an out-of-band catalog change.

  An entry past half of its life is read again in a process of its own. One
  caller starts it, after it claimed the read by moving the entry's
  `refresh_at`, and no caller waits for it: until the entry ends, all of them
  get the schema it holds. Without that, the end of an entry sent every request
  in flight to the catalog at once: 204 reads that answered one after another
  and held 20,000 requests a second for 2 s, once a minute. A read that fails
  leaves the entry alone and is tried again a tenth of the TTL later, so
  staleness stays bounded by the TTL. The answer replaces the entry only while
  the claim still stands, so a read that began before a schema change cannot
  put the old schema back after the change dropped it.

  A miss reads through `Smolquery.Catalog.table_schema/2` and caches only
  success — an unknown table stays a per-request catalog answer rather than a
  cached rejection that would outlive the table's creation.

  The table can be missing while the service's runtime is published: the
  ingest supervisor publishes it before this process starts, and a restart
  under its `rest_for_one` drops the table until the new one is made. Every
  ETS call here treats that as the service not being up yet, so an insert
  answers `:ingest_service_unavailable` (a 503) and an invalidation has
  nothing to drop. A `CREATE TABLE` in that window used to answer 500 after
  the catalog had already created the table (T-767).
  """

  use GenServer

  alias Smolquery.Catalog
  alias Smolquery.IngestService.Runtime
  alias Smolquery.Lifecycle
  alias Smolquery.Schema
  alias Smolquery.Segments.Store

  @typep entry ::
           {Store.table_ref(), Schema.t(), refresh_at :: integer(), expires_at :: integer()}

  @spec start_link(Runtime.t()) :: GenServer.on_start()
  def start_link(%Runtime{} = runtime) do
    GenServer.start_link(__MODULE__, runtime, name: Runtime.cache(runtime.name))
  end

  @doc """
  The table's schema, from cache or through the catalog.

  `{:error, :ingest_service_unavailable}` while the cache has no table yet.
  """
  @spec fetch(Runtime.t(), Store.table_ref()) :: {:ok, Schema.t()} | {:error, term()}
  def fetch(%Runtime{} = runtime, table_ref) do
    table = Runtime.cache(runtime.name)

    case on_table(fn -> :ets.lookup(table, table_ref) end) do
      [{^table_ref, _schema, _refresh_at, _expires_at} = entry] ->
        from_entry(runtime, table, entry, now())

      [] ->
        read_through(runtime, table, table_ref)

      :no_table ->
        {:error, :ingest_service_unavailable}
    end
  end

  @doc """
  Drops a table's cached schema, so the next insert reads the catalog.

  A cache that has no table yet holds nothing to drop.
  """
  @spec invalidate(Runtime.t(), Store.table_ref()) :: :ok
  def invalidate(%Runtime{} = runtime, table_ref) do
    _deleted = on_table(fn -> :ets.delete(Runtime.cache(runtime.name), table_ref) end)

    :ok
  end

  @impl GenServer
  def init(%Runtime{} = runtime) do
    table =
      :ets.new(Runtime.cache(runtime.name), [
        :named_table,
        :public,
        :set,
        read_concurrency: true
      ])

    _subscribed = subscribe_schema()

    {:ok, table}
  end

  @impl GenServer
  def handle_info({:lifecycle, %{kind: :schema_change, table_ref: table_ref}}, table) do
    :ets.delete(table, table_ref)

    {:noreply, table}
  end

  def handle_info(_message, table), do: {:noreply, table}

  defp subscribe_schema do
    Lifecycle.subscribe_schema()
  rescue
    ArgumentError -> {:error, :pubsub_unavailable}
  catch
    :exit, reason -> {:error, {:exit, reason}}
  end

  @spec from_entry(Runtime.t(), atom(), entry(), integer()) ::
          {:ok, Schema.t()} | {:error, term()}
  defp from_entry(_runtime, _table, {_ref, schema, refresh_at, _expires_at}, now)
       when now < refresh_at,
       do: {:ok, schema}

  defp from_entry(runtime, table, {_ref, schema, _refresh_at, expires_at} = entry, now)
       when now < expires_at do
    claimed_until = now + div(runtime.schema_cache_ttl_ms, 10) + 1

    if replace(table, entry, :"$1", claimed_until, expires_at) do
      claimed = put_elem(entry, 2, claimed_until)
      {:ok, _reader} = Task.start(fn -> refresh(runtime, table, claimed) end)
    end

    {:ok, schema}
  end

  defp from_entry(runtime, table, {table_ref, _schema, _refresh_at, _expires_at}, _now),
    do: read_through(runtime, table, table_ref)

  @spec refresh(Runtime.t(), atom(), entry()) :: boolean()
  defp refresh(runtime, table, {table_ref, _schema, _claimed_until, _expires_at} = claimed) do
    case Catalog.table_schema(runtime.catalog, table_ref) do
      {:ok, fresh} ->
        {refresh_at, expires_at} = lifetime(runtime)
        replace(table, claimed, {:const, fresh}, refresh_at, expires_at)

      {:error, _reason} ->
        false
    end
  end

  @spec replace(atom(), entry(), term(), integer(), integer()) :: boolean()
  defp replace(table, {table_ref, _schema, refresh_at, expires_at}, schema, new_refresh, new_end) do
    head = {table_ref, :"$1", refresh_at, expires_at}
    body = {{{:const, table_ref}, schema, new_refresh, new_end}}

    on_table(fn -> :ets.select_replace(table, [{head, [], [body]}]) end) == 1
  end

  @spec read_through(Runtime.t(), atom(), Store.table_ref()) ::
          {:ok, Schema.t()} | {:error, term()}
  defp read_through(runtime, table, table_ref) do
    with {:ok, schema} <- Catalog.table_schema(runtime.catalog, table_ref) do
      {refresh_at, expires_at} = lifetime(runtime)

      _inserted =
        on_table(fn -> :ets.insert(table, {table_ref, schema, refresh_at, expires_at}) end)

      {:ok, schema}
    end
  end

  @spec lifetime(Runtime.t()) :: {integer(), integer()}
  defp lifetime(%Runtime{schema_cache_ttl_ms: ttl_ms}) do
    now = now()

    {now + div(ttl_ms, 2), now + ttl_ms}
  end

  defp on_table(call) do
    call.()
  rescue
    ArgumentError -> :no_table
  end

  defp now, do: System.monotonic_time(:millisecond)
end
