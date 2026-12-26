defmodule Smolquery.Test.OpenFiles do
  @moduledoc "The files that this node holds open, also those that lost their name."

  @doc "The paths of the open files whose path contains `part`."
  @spec containing(String.t()) :: [String.t()]
  def containing(part), do: Enum.filter(paths(), &String.contains?(&1, part))

  @spec paths() :: [String.t()]
  defp paths do
    case File.ls("/proc/self/fd") do
      {:ok, descriptors} ->
        for descriptor <- descriptors,
            {:ok, path} <- [File.read_link("/proc/self/fd/#{descriptor}")],
            do: path

      {:error, :enoent} ->
        {listed, _status} = System.cmd("lsof", ["-p", System.pid(), "-Fn"])
        for "n" <> path <- String.split(listed, "\n"), do: path
    end
  end
end
