defmodule Smolquery.Test.ExtensionsCheckedOnce do
  @moduledoc """
  Has DuckDB check the signature of each extension file once for a test module,
  not for each engine.

  A query job gets an engine of its own, and the check hashes every file that
  engine loads. In a module that asks some hundred small queries the hashing is
  most of the CPU time. `Smolquery.Engine.ExtensionLoader` has a mode for this,
  `check: :once` (T-775), and
  `Smolquery.QueryService.JobEngineExtensionsTest` holds that such an engine
  refuses what any other engine refuses.

      setup_all {Smolquery.Test.ExtensionsCheckedOnce, :start}

  The loader is the node's, so the module must be `async: false`. The node's own
  one is back after the last test.
  """

  import ExUnit.Callbacks, only: [on_exit: 1, start_supervised!: 1]

  alias Smolquery.Engine.ExtensionLoader

  @doc """
  Replaces the node's loader until the module is done.

  The user who runs the tests can change the files in their own DuckDB folder,
  so the loader is told to take that folder as protected.
  """
  @spec start(map()) :: :ok
  def start(%{async: false}) do
    Application.put_env(:smolquery, :extension_directory, Path.expand("~/.duckdb/extensions"))
    :ok = Supervisor.terminate_child(Smolquery.Supervisor, ExtensionLoader)

    on_exit(fn ->
      Application.delete_env(:smolquery, :extension_directory)
      {:ok, _pid} = Supervisor.restart_child(Smolquery.Supervisor, ExtensionLoader)
    end)

    start_supervised!(
      {ExtensionLoader, check: :once, protected?: fn _path -> true end, settled_after: 0}
    )

    :ok
  end
end
