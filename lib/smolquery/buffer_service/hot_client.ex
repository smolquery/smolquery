defmodule Smolquery.BufferService.HotClient do
  @moduledoc """
  The Elixir client of `Smolquery.BufferService.HotServer`'s HTTP API.

  Everything that reads the hot tier from outside the buffer service — the
  sealer pulling a claim's inputs, the query planner unioning micro-segments
  into a plan — reaches it over HTTP, deliberately: the segment *bytes* must
  come that way regardless, because DuckDB reads them through `httpfs`, which
  speaks HTTP and nothing else. Fetching the manifest over the same transport
  means one connection story instead of two, and means a remote buffer node
  needs nothing new when the cluster arrives.

  Callers hold the base URL, not this module. Where the owning node's
  `HotServer` listens is the caller's configuration (`buffer_base_url` on the
  storage and query runtimes) — honest for a single node; a cluster resolves
  it from the ownership ring instead, which arrives with Milestone 8.

  ## Connections to a replaced pod

  Requests go through a pooled connection with `Smolquery.PeerSocket`'s
  keepalive timers and `TCP_USER_TIMEOUT` (T-614). A buffer pod killed
  without closing its sockets leaves pooled connections to its old IP.
  Without those bounds each one stayed in the pool until a request drew it
  and waited out the whole receive timeout, one failed seal per stale
  connection. With them, the kernel closes a dead socket after 15 s, idle or
  in flight, and the pool drops it.
  """

  alias Smolquery.PeerSocket
  alias Smolquery.Segments.Store

  @default_timeout_ms 30_000

  @typedoc """
  One micro-segment as the manifest reports it — string-keyed, straight off JSON.

  `"url"` is what a reader opens; `"claim_keys"` is what says which claim it
  belongs to; `"stats"` carries the flush-time min-max bounds a planner prunes
  on; `"field_ids"` is the column id each of the file's columns was written
  under, by its name in the file, and what every reader projects the file by
  (PL-62) — absent for a file written before ids existed, which is read by
  name.
  """
  @type entry :: %{optional(String.t()) => term()}

  @type option ::
          {:timeout_ms, timeout()}
          | {:ids, [String.t()]}
          | {:stats, boolean()}
          | {:before, String.t() | nil}
          | {:snapshot, non_neg_integer()}

  @next_header "x-smolquery-manifest-next"

  @doc """
  The response header a full newest-first page names its continuation in.
  """
  @spec next_header() :: String.t()
  def next_header, do: @next_header

  @doc """
  Every micro-segment the buffer node at `base_url` holds for `table_ref`.

  An empty list is a real answer: a table whose tail has already been swept has
  an empty manifest, and so does a table that node never wrote to.

  ## Options

    * `:ids` — read only these micro-segments. The whole manifest costs the
      serving node an amount that grows with its unsealed backlog, so a caller
      that already knows what it wants should say so (T-316). An id the node no
      longer holds is absent from the answer, exactly as it is from a full read.
    * `:stats` — `false` leaves out the flush-time bounds. They are most of an
      entry's bytes and only a pruning caller reads them. A whole-manifest
      read without them goes out as `GET …/manifest?stats=false` (T-449); a
      node from before that parameter ignores it and answers with the stats,
      which costs bytes and nothing else.
    * `:snapshot` — the catalog version the caller's plan is pinned at, on a
      whole-manifest read (T-328). An entry whose seal that version holds comes
      back as `id`, `sealed_at` and `claim_keys` alone, with no `url`, so a
      caller must apply the membership rule to it, and read again without the
      option if the rule keeps it. A node from before this parameter ignores
      it and answers every entry whole.
    * `:timeout_ms` — how long to wait for the response.

  A scoped read goes out as a `POST`, because 1,024 ULIDs do not fit in a URL.
  It is still a read.
  """
  @spec manifest(String.t(), Store.table_ref(), [option()]) ::
          {:ok, [entry()]} | {:error, term()}
  def manifest(base_url, table_ref, opts \\ []) do
    with {:ok, entries, _next} <- request(base_url, table_ref, query(opts), scope(opts), opts) do
      {:ok, entries}
    end
  end

  @doc """
  One page of a newest-first read: up to `limit` of the node's entries for
  `table_ref`, newest first, and only those older than `before:` when the
  option is given (T-449).

  `next` is the id to pass as `before:` for the page after this one, or
  `nil` when this page ends the manifest — the server names it in the
  `x-smolquery-manifest-next` header of a full page. A reader that wants the
  newest entries holding n rows asks for n entries (a micro-segment holds at
  least one row), keeps what its membership rule accepts, and reads on only
  while that falls short.

  A node from before this parameter answers the whole manifest, oldest
  first, with no `next`: complete, at the whole read's cost, which is what
  this read replaces. `:stats` and `:timeout_ms` are `manifest/3`'s.
  """
  @spec newest(String.t(), Store.table_ref(), pos_integer(), [option()]) ::
          {:ok, [entry()], String.t() | nil} | {:error, term()}
  def newest(base_url, table_ref, limit, opts \\ []) when is_integer(limit) and limit > 0 do
    params =
      [newest: limit] ++
        List.wrap(if before = Keyword.get(opts, :before), do: {:before, before}) ++
        List.wrap(if Keyword.get(opts, :stats, true) == false, do: {:stats, false})

    request(base_url, table_ref, "?" <> URI.encode_query(params), nil, opts)
  end

  @doc """
  The bytes of the micro-segment at `url`, an entry's `"url"` on a node whose
  hot tier is its own disk.
  """
  @spec segment(String.t(), timeout()) :: {:ok, binary()} | {:error, term()}
  def segment(url, timeout_ms) do
    case Req.request([method: :get, raw: true] ++ connection(url, timeout_ms)) do
      {:ok, %Req.Response{status: 200, body: file}} -> {:ok, file}
      {:ok, %Req.Response{status: status}} -> {:error, {:segment_status, status, url}}
      {:error, reason} -> {:error, {:segment_unreachable, reason, url}}
    end
  end

  defp request(base_url, {dataset, table} = table_ref, query, scope, opts) do
    with {:ok, _prefix} <- Store.prefix(table_ref) do
      base_url
      |> url("/v1/datasets/#{dataset}/tables/#{table}/manifest" <> query)
      |> fetch(scope, Keyword.get(opts, :timeout_ms, @default_timeout_ms))
    end
  end

  defp scope(opts) do
    case Keyword.get(opts, :ids) do
      nil -> nil
      ids -> %{"ids" => ids, "stats" => Keyword.get(opts, :stats, true)}
    end
  end

  defp query(opts) do
    params =
      List.wrap(if Keyword.get(opts, :stats, true) == false, do: {:stats, false}) ++
        List.wrap(if snapshot = Keyword.get(opts, :snapshot), do: {:snapshot, snapshot})

    if is_nil(Keyword.get(opts, :ids)) and params != [],
      do: "?" <> URI.encode_query(params),
      else: ""
  end

  defp url(base, path), do: String.trim_trailing(base, "/") <> path

  @spec connection(String.t(), timeout()) :: keyword()
  defp connection(url, timeout_ms) do
    [
      url: url,
      headers: [{Smolquery.InternalSecret.header(), Smolquery.InternalSecret.value()}],
      receive_timeout: timeout_ms,
      retry: false,
      connect_options: [transport_opts: PeerSocket.tcp_options()]
    ]
  end

  defp fetch(url, scope, timeout_ms) do
    common = connection(url, timeout_ms)

    request =
      if scope, do: [method: :post, json: scope] ++ common, else: [method: :get] ++ common

    case Req.request(request) do
      {:ok, %Req.Response{status: 200, body: entries} = response} when is_list(entries) ->
        {:ok, entries, response |> Req.Response.get_header(@next_header) |> List.first()}

      {:ok, %Req.Response{status: 200, body: body}} ->
        {:error, {:manifest_malformed, body}}

      {:ok, %Req.Response{status: status}} ->
        {:error, {:manifest_status, status}}

      {:error, reason} ->
        {:error, {:manifest_unreachable, reason}}
    end
  end
end
