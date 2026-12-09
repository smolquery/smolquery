defmodule SmolqueryApi.CompactController do
  @moduledoc """
  The force-compaction route (PL-84 D2), over
  `Smolquery.StorageService.Client.compact/3`.

  One pass of one table, now, on every storage node, instead of after
  `compact_interval_ms`. A pass is the sweep's pass, under the same caps,
  cooldowns and quarantine, so a force cannot run a merge the sweep would
  not. The answer says per node what was compacted and whether work is left
  (`more`); a caller that wants the table fully compacted calls again until
  no node says `more`.

  `timeoutMs` in an optional JSON body bounds each node's pass (default
  5 min, at most 15 min). A merge cannot be cancelled, so a pass past the
  timeout goes on, and a call while it does answers that node `busy`.
  """

  use SmolqueryApi, :controller

  alias Smolquery.Catalog
  alias Smolquery.StorageService
  alias SmolqueryApi.DatasetController
  alias SmolqueryApi.Errors
  alias SmolqueryApi.FlushController
  alias SmolqueryApi.Json
  alias SmolqueryApi.Runtime

  @default_timeout_ms 300_000

  @doc """
  Runs one compaction pass of the table on every storage node, and answers
  each node's report.
  """
  @spec create(Plug.Conn.t(), map()) :: Plug.Conn.t()
  def create(conn, %{"dataset" => dataset, "table" => table}) do
    table_ref = {dataset, table}

    with {:ok, timeout_ms} <- FlushController.timeout_ms(conn.body_params, @default_timeout_ms),
         {:ok, _schema} <- Catalog.table_schema(DatasetController.catalog(conn), table_ref) do
      nodes =
        conn
        |> storage_name()
        |> StorageService.Client.compact(table_ref, timeout_ms: timeout_ms)
        |> Enum.sort()
        |> Enum.map(&node_json/1)

      Json.send_json(conn, status(nodes), %{
        "nodes" => nodes,
        "more" => Enum.any?(nodes, &(&1["more"] == true))
      })
    else
      {:error, reason} -> Errors.from_reason(conn, reason)
    end
  end

  defp node_json({node, {:ok, report}}) do
    %{
      "node" => Atom.to_string(node),
      "status" => "ok",
      "more" => report.more,
      "compacted" => Enum.map(report.compacted, &swap_json/1),
      "failed" => Enum.map(report.failed, &failure_json/1),
      "quarantinedGroups" => length(report.quarantined),
      "cooling" => report.cooling != [] or report.span_cooling != [],
      "deferred" => report.deferred != [] or report.span_deferred != [],
      "spanWaiting" => report.span_waiting != []
    }
  end

  defp node_json({node, {:error, {:failed, reason}}}) do
    %{"node" => Atom.to_string(node), "status" => "error", "reason" => inspect(reason)}
  end

  defp node_json({node, {:error, reason}}) when reason in [:busy, :timeout, :unavailable] do
    %{"node" => Atom.to_string(node), "status" => Atom.to_string(reason)}
  end

  defp swap_json(swap) do
    %{
      "key" => swap.key,
      "replaced" => swap.replaced,
      "rows" => swap.rows,
      "snapshot" => swap.snapshot,
      "level" => Atom.to_string(swap.level)
    }
  end

  defp failure_json(failure) do
    %{"paths" => length(failure.paths), "reason" => inspect(failure.reason)}
  end

  defp status([]), do: 503

  defp status(nodes) do
    statuses = MapSet.new(nodes, & &1["status"])

    cond do
      MapSet.member?(statuses, "unavailable") -> 503
      MapSet.member?(statuses, "error") -> 503
      MapSet.member?(statuses, "timeout") -> 504
      MapSet.member?(statuses, "busy") -> 409
      true -> 200
    end
  end

  defp storage_name(conn) do
    {:ok, runtime} = Runtime.fetch(conn.private.smolquery_api)
    runtime.storage_name
  end
end
