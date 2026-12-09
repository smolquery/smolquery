defmodule SmolqueryApi.BackgroundController do
  @moduledoc """
  The settle signal (PL-84 D3): `GET .../background` answers whether any
  background work is left for a table, without reading its data.

  It reads two things. The buffer part is the unsealed depth on the table's
  buffer owner, one counter lookup
  (`Smolquery.BufferService.Client.depth/2`). The compaction part is each
  storage node's last pass over the table and its last seal or compaction
  commit (`Smolquery.StorageService.Client.background/2`), ETS reads that
  never wait on a merge.

  `settled` is true when the buffer holds nothing unsealed, every storage
  node answered and has passed over the table, no node's last pass left
  work, and every node's last pass began after the newest change on any
  node. It turns true up to one `compact_interval_ms` after the last change,
  because it waits for a real pass; `POST .../compact` makes that sooner.
  Retention and GC are not counted.
  """

  use SmolqueryApi, :controller

  alias Smolquery.BufferService
  alias Smolquery.Catalog
  alias Smolquery.StorageService
  alias SmolqueryApi.DatasetController
  alias SmolqueryApi.Errors
  alias SmolqueryApi.Json
  alias SmolqueryApi.Runtime

  @doc """
  Answers the table's background state and whether it is settled.
  """
  @spec show(Plug.Conn.t(), map()) :: Plug.Conn.t()
  def show(conn, %{"dataset" => dataset, "table" => table}) do
    table_ref = {dataset, table}

    case Catalog.table_schema(DatasetController.catalog(conn), table_ref) do
      {:ok, _schema} ->
        {:ok, runtime} = Runtime.fetch(conn.private.smolquery_api)
        buffer = runtime.buffer_name |> BufferService.Client.depth(table_ref) |> buffer_json()

        nodes =
          runtime.storage_name
          |> StorageService.Client.background(table_ref)
          |> Enum.sort()
          |> Enum.map(&node_json/1)

        last_change_at =
          nodes |> Enum.map(& &1["lastChangeAt"]) |> Enum.reject(&is_nil/1) |> newest()

        Json.send_json(conn, 200, %{
          "settled" => settled?(buffer, nodes, last_change_at),
          "buffer" => buffer,
          "compaction" => %{"lastChangeAt" => last_change_at, "nodes" => nodes}
        })

      {:error, reason} ->
        Errors.from_reason(conn, reason)
    end
  end

  defp buffer_json({:ok, owner, depth}) do
    %{
      "status" => "ok",
      "node" => Atom.to_string(owner),
      "unsealedEntries" => depth.entries,
      "unsealedBytes" => depth.bytes
    }
  end

  defp buffer_json({:error, reason}), do: %{"status" => "unavailable", "error" => inspect(reason)}

  defp node_json({node, {:ok, facts}}) do
    %{
      "node" => Atom.to_string(node),
      "status" => if(facts.last_pass_at, do: "ok", else: "unknown"),
      "lastPassAt" => facts.last_pass_at,
      "workLeft" => facts.work_left,
      "lastChangeAt" => facts.last_change_at
    }
  end

  defp node_json({node, {:error, :unavailable}}) do
    %{"node" => Atom.to_string(node), "status" => "unavailable"}
  end

  defp newest([]), do: nil
  defp newest(times), do: Enum.max(times)

  defp settled?(%{"status" => "ok", "unsealedEntries" => 0}, [_ | _] = nodes, last_change_at) do
    Enum.all?(nodes, &idle_since?(&1, last_change_at))
  end

  defp settled?(_buffer, _nodes, _last_change_at), do: false

  defp idle_since?(%{"status" => "ok", "workLeft" => false, "lastPassAt" => began_at}, nil),
    do: is_integer(began_at)

  defp idle_since?(
         %{"status" => "ok", "workLeft" => false, "lastPassAt" => began_at},
         changed_at
       ),
       do: began_at > changed_at

  defp idle_since?(_node, _last_change_at), do: false
end
