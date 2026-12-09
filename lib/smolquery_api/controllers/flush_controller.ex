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
  alias Smolquery.IngestService
  alias Smolquery.Partitions
  alias SmolqueryApi.DatasetController
  alias SmolqueryApi.Errors
  alias SmolqueryApi.Json
  alias SmolqueryApi.Runtime

  @default_timeout_ms 60_000
  @max_timeout_ms 900_000

  @doc """
  Seals one table's buffered rows, every write partition on its own buffer
  owner and all at once, and answers the depth before and after: summed,
  and per partition.
  """
  @spec create(Plug.Conn.t(), map()) :: Plug.Conn.t()
  def create(conn, %{"dataset" => dataset, "table" => table}) do
    table_ref = {dataset, table}

    with {:ok, timeout_ms} <- timeout_ms(conn.body_params, @default_timeout_ms),
         {:ok, schema} <- Catalog.table_schema(DatasetController.catalog(conn), table_ref) do
      buffer = buffer_name(conn)

      conn
      |> partition_refs(table_ref, schema)
      |> Task.async_stream(&BufferService.Client.force_seal(buffer, &1, timeout_ms: timeout_ms),
        timeout: :infinity
      )
      |> Enum.map(fn {:ok, result} -> result end)
      |> answer_table(table_ref, conn)
    else
      {:error, reason} -> Errors.from_reason(conn, reason)
    end
  end

  @doc """
  The buffer refs a table's writes go to: its own, and one per extra write
  partition (`Smolquery.Partitions`). The count is the table's catalog count
  or the deployment's `write_partitions`, whichever is higher, as the ingest
  service counts it.
  """
  @spec partition_refs(Plug.Conn.t(), Catalog.table_ref(), Smolquery.Schema.t()) ::
          [Catalog.table_ref()]
  def partition_refs(conn, table_ref, schema) do
    Partitions.refs(table_ref, Partitions.count(schema.partitions, write_partitions(conn)))
  end

  @doc """
  Seals every table on every buffer node, and answers each node's tables.
  """
  @spec all(Plug.Conn.t(), map()) :: Plug.Conn.t()
  def all(conn, _params) do
    case timeout_ms(conn.body_params, @default_timeout_ms) do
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

  defp answer_table(results, table_ref, conn) do
    timed_out = for {:error, {:seal_timeout, report}} <- results, do: report
    sealed = for {:ok, report} <- results, do: report

    failures =
      for {:error, reason} <- results, not match?({:seal_timeout, _report}, reason), do: reason

    cond do
      :not_owner in failures ->
        Errors.send_error(
          conn,
          503,
          "UNAVAILABLE",
          "the table's buffer owner changed during the call; retry the request"
        )

      failures != [] ->
        Errors.send_error(
          conn,
          503,
          "UNAVAILABLE",
          "the buffer could not seal: #{inspect(hd(failures))}"
        )

      timed_out != [] ->
        Json.send_json(conn, 504, %{
          "error" => %{
            "code" => 504,
            "status" => "DEADLINE_EXCEEDED",
            "message" =>
              "the buffer still holds unsealed rows; the seal goes on, call again to wait"
          },
          "flush" => table_json(table_ref, sealed ++ timed_out)
        })

      true ->
        Json.send_json(conn, 200, table_json(table_ref, sealed))
    end
  end

  defp table_json({dataset, table}, reports) do
    %{
      "dataset" => dataset,
      "table" => table,
      "unsealedBefore" => total(reports, :before),
      "unsealedAfter" => total(reports, :after),
      "elapsedMs" => reports |> Enum.map(& &1.elapsed_ms) |> Enum.max(fn -> 0 end),
      "partitions" => reports |> Enum.sort_by(& &1.table_ref) |> Enum.map(&report_json/1)
    }
  end

  defp total(reports, key) do
    Enum.reduce(reports, %{entries: 0, bytes: 0}, fn report, acc ->
      depth = Map.fetch!(report, key)
      %{entries: acc.entries + depth.entries, bytes: acc.bytes + depth.bytes}
    end)
  end

  defp write_partitions(conn) do
    {:ok, runtime} = Runtime.fetch(conn.private.smolquery_api)

    case IngestService.Runtime.fetch(runtime.ingest_name) do
      {:ok, ingest} ->
        ingest.write_partitions

      :error ->
        :smolquery
        |> Application.get_env(Smolquery.IngestService, [])
        |> Keyword.get(:write_partitions, 1)
    end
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

  @doc """
  The `timeoutMs` of an operator route's optional JSON body: `default` when
  the body has none, a positive integer of at most 15 min, or an invalid
  param.
  """
  @spec timeout_ms(map(), pos_integer()) :: {:ok, pos_integer()} | {:error, term()}
  def timeout_ms(%{"timeoutMs" => ms}, _default)
      when is_integer(ms) and ms > 0 and ms <= @max_timeout_ms,
      do: {:ok, ms}

  def timeout_ms(%{"timeoutMs" => _ms}, _default), do: {:error, {:invalid_param, "timeoutMs"}}
  def timeout_ms(_body, default), do: {:ok, default}

  defp buffer_name(conn) do
    {:ok, runtime} = Runtime.fetch(conn.private.smolquery_api)
    runtime.buffer_name
  end
end
