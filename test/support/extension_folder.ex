defmodule Smolquery.Test.ExtensionFolder do
  @moduledoc """
  A DuckDB extension folder with one extension as DuckDB published it and
  one whose signature is wrong by a single bit.

  `build!/1` copies both from the folder the machine's engines install into,
  so a test may change its copies.
  """

  alias Smolquery.DuckDB
  alias Smolquery.Engine.Connection

  @good "sqlite"
  @wrong "httpfs"

  @type t :: %{
          directory: Path.t(),
          good: String.t(),
          good_path: Path.t(),
          wrong: String.t(),
          wrong_path: Path.t()
        }

  @doc """
  Builds the folder under `root`.
  """
  @spec build!(Path.t()) :: t()
  def build!(root) do
    directory = Path.join(root, "extensions")
    good_path = copy!(@good, directory)
    wrong_path = copy!(@wrong, directory)
    flip_last_bit!(wrong_path)

    %{
      directory: directory,
      good: @good,
      good_path: good_path,
      wrong: @wrong,
      wrong_path: wrong_path
    }
  end

  @doc """
  Replaces `path` with the same bytes but the last bit of its signature, the
  way an install replaces a file: a new one under the old name.
  """
  @spec flip_last_bit!(Path.t()) :: :ok
  def flip_last_bit!(path) do
    bytes = File.read!(path)
    kept = byte_size(bytes) - 1
    <<head::binary-size(^kept), last>> = bytes
    replacement = path <> ".new"
    File.write!(replacement, [head, Bitwise.bxor(last, 1)])
    File.rename!(replacement, path)
  end

  defp copy!(name, directory) do
    installed = installed!(name)
    target = Path.join([directory | installed |> Path.split() |> Enum.take(-3)])
    File.mkdir_p!(Path.dirname(target))

    for suffix <- ["", ".info"], do: File.cp!(installed <> suffix, target <> suffix)

    target
  end

  defp installed!(name) do
    {:ok, database} = DuckDB.start_link()
    {:ok, connection} = Connection.start_link(database: database, extensions: [name])

    {:ok, %{rows: [[path]]}} =
      Connection.query(
        connection,
        "SELECT install_path FROM duckdb_extensions() " <>
          "WHERE extension_name = $1 OR list_contains(aliases, $1)",
        [name]
      )

    for process <- [connection, database] do
      Process.unlink(process)
      Process.exit(process, :kill)
    end

    path
  end
end
