defmodule SmolqueryApi.FlushController do
  @moduledoc """
  The force-flush routes (PL-84 D1), over
  `Smolquery.BufferService.Client.force_seal/3` and `force_seal_all/2`.

  A flush here is a seal: everything the buffer held at the call goes into
  sealed segments, registered in the catalog, before the answer. An acked
  row is already durable and readable from the hot tier; the call is for an
  operator or a test that wants sealed files now, before a backup, a
  measurement, or a schema change, instead of after `seal_max_age_ms`.

  `timeoutMs` in an optional JSON body bounds the wait (default 60 s, at
  most 15 min). At the timeout the answer is 504 with
  the depth still unsealed, and the seals go on in the background; calling
  again waits on the same claims.
  """

  use SmolqueryApi, :controller

  alias Smolquery.BufferService
  alias Smolquery.Catalog
  alias SmolqueryApi.DatasetController
  alias SmolqueryApi.Errors
  alias SmolqueryApi.Json
  alias SmolqueryApi.Runtime

  @default_timeout_ms 60_000
  @max_timeout_ms 900_000

  @doc """
  Seals one table's buffered rows on its buffer owner, and answers the
  depth before and after.
  """
  @spec create(Plug.Conn.t(), map()) :: Plug.Conn.t()
  def create(conn, %{"dataset" => dataset, "table" => table}) do
    table_ref = {dataset, table}

    with {:ok, timeout_ms} <- timeout_ms(conn.body_params),
         {:ok, _schema} <- Catalog.table_schema(DatasetController.catalog(conn), table_ref) do
      conn
      |> buffer_name()
      |> BufferService.Client.force_seal(table_ref, timeout_ms: timeout_ms)
      |> answer_table(conn)
    else
      {:error, reason} -> Errors.from_reason(conn, reason)
    end
  end

  @doc """
  Seals every table on every buffer node, and answers each node's tables.
  """
  @spec all(Plug.Conn.t(), map()) :: Plug.Conn.t()
  def all(conn, _params) do
    case timeout_ms(conn.body_params) do
      {:ok, timeout_ms} ->
        nodes =
          conn
          |> buffer_name()
          |> BufferService.Client.force_seal_all(timeout_ms: timeout_ms)
          |> Enum.sort()
          |> Enum.map(&node_json/1)

        Json.send_json(conn, all_status(nodes), %{"nodes" => nodes})

      {:error, reason} ->
        Errors.from_reason(conn, reason)
    end
  end

  defp answer_table({:ok, report}, conn), do: Json.send_json(conn, 200, report_json(report))

  defp answer_table({:error, {:seal_timeout, report}}, conn) do
    Json.send_json(conn, 504, %{
      "error" => %{
        "code" => 504,
        "status" => "DEADLINE_EXCEEDED",
        "message" => "the buffer still holds unsealed rows; the seal goes on, call again to wait"
      },
      "flush" => report_json(report)
    })
  end

  defp answer_table({:error, :not_owner}, conn) do
    Errors.send_error(
      conn,
      503,
      "UNAVAILABLE",
      "the table's buffer owner changed during the call; retry the request"
    )
  end

  defp answer_table({:error, reason}, conn) do
    Errors.send_error(conn, 503, "UNAVAILABLE", "the buffer could not seal: #{inspect(reason)}")
  end

  defp node_json({node, {:ok, %{sealed: sealed, timed_out: timed_out}}}) do
    %{
      "node" => Atom.to_string(node),
      "status" => if(timed_out == [], do: "ok", else: "timeout"),
      "sealed" => Enum.map(sealed, &report_json/1),
      "timedOut" => Enum.map(timed_out, &report_json/1)
    }
  end

  defp node_json({node, {:error, reason}}) do
    %{"node" => Atom.to_string(node), "status" => "error", "error" => inspect(reason)}
  end

  defp all_status(nodes) do
    statuses = MapSet.new(nodes, & &1["status"])

    cond do
      MapSet.member?(statuses, "error") -> 503
      MapSet.member?(statuses, "timeout") -> 504
      true -> 200
    end
  end

  defp report_json(%{table_ref: {dataset, table}} = report) do
    %{
      "dataset" => dataset,
      "table" => table,
      "node" => Atom.to_string(report.node),
      "unsealedBefore" => report.before,
      "unsealedAfter" => report.after,
      "elapsedMs" => report.elapsed_ms
    }
  end

  defp timeout_ms(%{"timeoutMs" => ms}) when is_integer(ms) and ms > 0 and ms <= @max_timeout_ms,
    do: {:ok, ms}

  defp timeout_ms(%{"timeoutMs" => _ms}), do: {:error, {:invalid_param, "timeoutMs"}}
  defp timeout_ms(_body), do: {:ok, @default_timeout_ms}

  defp buffer_name(conn) do
    {:ok, runtime} = Runtime.fetch(conn.private.smolquery_api)
    runtime.buffer_name
  end
end
