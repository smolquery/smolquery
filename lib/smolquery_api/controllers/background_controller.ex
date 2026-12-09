defmodule SmolqueryApi.BackgroundController do
  @moduledoc """
  The settle signal (PL-84 D3): `GET .../background` answers whether any
  background work is left for a table, without reading its data.

  It reads two things. The buffer part asks every buffer node for the
  unsealed depth of every write partition of the table, one counter lookup
  per partition (`Smolquery.BufferService.Client.depths/2`). Each node
  splits it into what it owns (`unsealedEntries`, `unsealedBytes`) and what
  it holds for refs it does not own (`heldEntries`, `heldBytes`): a
  follower's copies, or a tail a former owner adopted after a ring change.
  The compaction part is each storage node's last pass over the table and
  its last seal or compaction commit
  (`Smolquery.StorageService.Client.background/2`), ETS reads that never
  wait on a merge.

  `settled` is true when every buffer node answered and holds nothing
  unsealed, owned or held, every storage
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
  alias SmolqueryApi.FlushController
  alias SmolqueryApi.Json
  alias SmolqueryApi.Runtime

  @doc """
  Answers the table's background state and whether it is settled.
  """
  @spec show(Plug.Conn.t(), map()) :: Plug.Conn.t()
  def show(conn, %{"dataset" => dataset, "table" => table}) do
    table_ref = {dataset, table}

    case Catalog.table_schema(DatasetController.catalog(conn), table_ref) do
      {:ok, schema} ->
        {:ok, runtime} = Runtime.fetch(conn.private.smolquery_api)

        buffer =
          runtime.buffer_name
          |> BufferService.Client.depths(FlushController.partition_refs(conn, table_ref, schema))
          |> buffer_json()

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

  defp buffer_json(by_node) do
    nodes = by_node |> Enum.sort() |> Enum.map(&buffer_node_json/1)
    answered = Enum.filter(nodes, &(&1["status"] == "ok"))

    %{
      "status" => if(nodes != [] and answered == nodes, do: "ok", else: "unavailable"),
      "unsealedEntries" => sum(answered, "unsealedEntries"),
      "unsealedBytes" => sum(answered, "unsealedBytes"),
      "heldEntries" => sum(answered, "heldEntries"),
      "heldBytes" => sum(answered, "heldBytes"),
      "nodes" => nodes
    }
  end

  defp buffer_node_json({node, {:ok, %{owned: owned, held: held}}}) do
    %{
      "node" => Atom.to_string(node),
      "status" => "ok",
      "unsealedEntries" => owned.entries,
      "unsealedBytes" => owned.bytes,
      "heldEntries" => held.entries,
      "heldBytes" => held.bytes
    }
  end

  defp buffer_node_json({node, {:error, reason}}) do
    %{"node" => Atom.to_string(node), "status" => "unavailable", "error" => inspect(reason)}
  end

  defp sum(nodes, key), do: Enum.sum_by(nodes, &Map.fetch!(&1, key))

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

  defp node_json({node, {:error, {:failed, reason}}}) do
    %{"node" => Atom.to_string(node), "status" => "error", "reason" => inspect(reason)}
  end

  defp newest([]), do: nil
  defp newest(times), do: Enum.max(times)

  defp settled?(
         %{"status" => "ok", "unsealedEntries" => 0, "heldEntries" => 0},
         [_ | _] = nodes,
         last_change_at
       ) do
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
