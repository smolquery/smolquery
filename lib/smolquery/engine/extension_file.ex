defmodule Smolquery.Engine.ExtensionFile do
  @moduledoc """
  What the node knows about an extension's file without reading it (T-775).

  `identity/1` is the file's path, device, inode, size and times. Two equal
  identities are the same, unchanged file if it was `settled?/3` when the first
  was read: a user other than root cannot set the time of the last change
  (`ctime`), but the times are in whole seconds, so two changes in one second
  can look like one.

  `protected?/2` is whether the node's own user is kept from changing the
  file. Not being able to write it is not enough, because an owner can give
  itself that right, and a folder's owner can replace what is in it. So the
  user must neither own nor be able to write the file or any folder above it,
  and no part of the path may be a symbolic link.
  """

  @type identity :: %{
          path: Path.t(),
          device: non_neg_integer(),
          inode: non_neg_integer(),
          size: non_neg_integer(),
          mtime: integer(),
          ctime: integer()
        }

  @doc """
  The identity of the regular file at `path`; a symbolic link is not one.
  """
  @spec identity(Path.t()) :: {:ok, identity()} | {:error, File.posix() | :not_a_file}
  def identity(path) do
    case File.lstat(path, time: :posix) do
      {:ok, %File.Stat{type: :regular} = stat} ->
        {:ok,
         %{
           path: path,
           device: stat.major_device,
           inode: stat.inode,
           size: stat.size,
           mtime: stat.mtime,
           ctime: stat.ctime
         }}

      {:ok, _other_type} ->
        {:error, :not_a_file}

      {:error, reason} ->
        {:error, reason}
    end
  end

  @doc """
  Whether the file had been unchanged for `seconds` at `now`, a time in seconds
  from before its identity was read. Any later change then shows in `ctime`.
  """
  @spec settled?(identity(), integer(), non_neg_integer()) :: boolean()
  def settled?(identity, now, seconds), do: now - identity.ctime >= seconds

  @doc """
  Whether the user `uid` this node runs as can change neither the file at
  `path` nor any folder above it. A relative path is never protected.
  """
  @spec protected?(Path.t(), non_neg_integer()) :: boolean()
  def protected?(path, uid) do
    Path.type(path) == :absolute and
      kept_from?(path, :regular, uid) and
      path |> folders() |> Enum.all?(&kept_from?(&1, :directory, uid))
  end

  @doc """
  The id of the user this node runs as, or `:error` when the system does not
  say.
  """
  @spec node_user() :: {:ok, non_neg_integer()} | :error
  def node_user do
    with id when is_binary(id) <- System.find_executable("id"),
         {printed, 0} <- System.cmd(id, ["-u"]),
         {uid, "\n"} <- Integer.parse(printed) do
      {:ok, uid}
    else
      _unknown -> :error
    end
  end

  defp folders(path) do
    path
    |> Path.dirname()
    |> Path.split()
    |> Enum.scan(&Path.join(&2, &1))
  end

  defp kept_from?(path, type, uid) do
    case File.lstat(path) do
      {:ok, %File.Stat{type: ^type, uid: owner, access: access}} ->
        owner != uid and access not in [:write, :read_write]

      _other_type_or_error ->
        false
    end
  end
end
