defmodule Smolquery.QueryService.JobEngineExtensionsTest do
  @moduledoc """
  An engine that runs a user's SQL loads no extension whose signature is
  wrong (T-775).

  The folder the engine loads from holds `sqlite`, which the engine lists,
  and `httpfs` with one wrong bit in its signature, which it does not. Every
  test asks for `httpfs` in another way and ends with `assert_checked/2`: the
  engine's check is on and `httpfs` is not loaded. The refusals are DuckDB's,
  so what the tests hold is the engine `Smolquery.QueryService.JobEngine`
  hands out.

  Every test runs twice: on engines that check each file themselves, and on
  engines whose list DuckDB checked before, `check: :once`. The second kind
  replaces the node's `Smolquery.Engine.ExtensionLoader` with one that takes
  the test's folder as protected, since the user who runs the tests owns it.
  `assert_loaded_by/1` holds that the engine came the way the run is about.
  """

  use ExUnit.Case,
    async: false,
    parameterize: [%{check: :every_load, label: :full}, %{check: :once, label: :once}]

  alias Smolquery.Engine.Connection
  alias Smolquery.Engine.ExtensionLoader
  alias Smolquery.QueryService
  alias Smolquery.QueryService.Client
  alias Smolquery.QueryService.JobEngine
  alias Smolquery.QueryService.Lockdown
  alias Smolquery.QueryService.Runtime
  alias Smolquery.Test.Eventually
  alias Smolquery.Test.ExtensionFolder
  alias Smolquery.Test.FixedCatalog

  @moduletag :tmp_dir

  @load [:smolquery, :engine, :extension_load]

  setup %{tmp_dir: tmp_dir, check: check, label: label} do
    folder = tmp_dir |> ExtensionFolder.build!() |> Map.put(:loaded_by, label)
    Application.put_env(:smolquery, :extension_directory, folder.directory)
    on_exit(fn -> Application.delete_env(:smolquery, :extension_directory) end)

    replace_loader!(check, fn _path -> true end)
    if check == :once, do: check_files!(folder)
    :telemetry_test.attach_event_handlers(self(), [@load])

    %{folder: folder}
  end

  defp replace_loader!(check, protected?) do
    :ok = Supervisor.terminate_child(Smolquery.Supervisor, ExtensionLoader)

    on_exit(fn ->
      {:ok, _pid} = Supervisor.restart_child(Smolquery.Supervisor, ExtensionLoader)
    end)

    start_supervised!({ExtensionLoader, check: check, protected?: protected?, settled_after: 0})
  end

  defp check_files!(folder) do
    {:ok, engine} = JobEngine.start(extensions: [folder.good])
    JobEngine.stop(engine)
  end

  defp assert_loaded_by(label) do
    assert_receive {@load, _ref, %{extensions: 1}, %{check: ^label, result: :ok}}
  end

  defp engine!(folder) do
    {:ok, engine} = JobEngine.start(extensions: [folder.good], max_rows: :infinity)
    on_exit(fn -> JobEngine.stop(engine) end)
    assert_loaded_by(folder.loaded_by)

    engine
  end

  defp connections!(engine) do
    {:ok, second} = Connection.start_link([{:database, engine.database} | engine.bootstrap])

    [engine.connection, second]
  end

  defp refused(connection, sql) do
    assert {:error, error} = Connection.query(connection, sql)

    Exception.message(error)
  end

  defp assert_checked(connection, folder) do
    assert {:ok, %{rows: [[unsigned, wrong_loaded, good_loaded]]}} =
             Connection.query(
               connection,
               "SELECT current_setting('allow_unsigned_extensions'), " <>
                 "bool_or(loaded) FILTER (extension_name = $1), " <>
                 "bool_or(loaded) FILTER (list_contains(aliases, $2)) FROM duckdb_extensions()",
               [folder.wrong, folder.good]
             )

    assert %{unsigned: unsigned, wrong: wrong_loaded, good: good_loaded} ==
             %{unsigned: false, wrong: false, good: true}
  end

  describe "an engine before its lockdown" do
    test "refuses LOAD, by name and by path, on every connection", %{folder: folder} do
      for connection <- folder |> engine!() |> connections!() do
        assert refused(connection, "LOAD #{folder.wrong}") =~ "signature"
        assert refused(connection, "LOAD '#{folder.wrong_path}'") =~ "signature"
        assert_checked(connection, folder)
      end
    end

    test "refuses to install the file again", %{folder: folder} do
      for connection <- folder |> engine!() |> connections!() do
        assert refused(connection, "FORCE INSTALL '#{folder.wrong_path}'") =~ "signature"
        assert_checked(connection, folder)
      end
    end

    test "cannot turn its check off", %{folder: folder} do
      for connection <- folder |> engine!() |> connections!() do
        assert_checked(connection, folder)

        for statement <- [
              "SET allow_unsigned_extensions = true",
              "SET GLOBAL allow_unsigned_extensions = true",
              "PRAGMA allow_unsigned_extensions = true"
            ] do
          assert refused(connection, statement) =~ "while database is running"
        end

        for statement <- [
              "RESET allow_unsigned_extensions",
              "RESET GLOBAL allow_unsigned_extensions"
            ] do
          assert {:ok, _result} = Connection.query(connection, statement)
        end

        assert_checked(connection, folder)
        assert refused(connection, "LOAD #{folder.wrong}") =~ "signature"
      end
    end

    test "autoloads nothing with a wrong signature", %{folder: folder} do
      %{connection: connection} = engine!(folder)

      assert {:ok, %{rows: [[true, true]]}} =
               Connection.query(
                 connection,
                 "SELECT current_setting('autoload_known_extensions'), " <>
                   "current_setting('autoinstall_known_extensions')"
               )

      assert refused(connection, "SELECT * FROM read_parquet('https://127.0.0.1:1/a.parquet')") =~
               "signature"

      assert_checked(connection, folder)
    end

    test "loads nothing more from another folder", %{folder: folder, tmp_dir: tmp_dir} do
      %{connection: connection} = engine!(folder)
      elsewhere = Path.join(tmp_dir, "elsewhere")
      File.cp_r!(folder.directory, elsewhere)

      assert {:ok, _result} =
               Connection.query(connection, "SET extension_directory = '#{elsewhere}'")

      assert refused(connection, "LOAD #{folder.wrong}") =~ "signature"
      assert_checked(connection, folder)
    end

    test "writes no extension file", %{folder: folder} do
      %{connection: connection} = engine!(folder)
      target = Path.join(Path.dirname(folder.wrong_path), "mine.duckdb_extension")

      for path <- [target, target <> ".info"] do
        assert refused(connection, "COPY (SELECT 1) TO '#{path}' (FORMAT csv)") =~
                 "cannot be opened for writing"

        refute File.exists?(path)
      end

      assert_checked(connection, folder)
    end

    test "refuses the extension of a federated query", %{folder: folder} do
      %{connection: connection} = engine!(folder)

      assert {:error, {:extension_failed, wrong, error}} =
               Connection.load_extensions(connection, [folder.wrong])

      assert wrong == folder.wrong
      assert Exception.message(error) =~ "signature"
      assert_checked(connection, folder)
    end
  end

  describe "an engine after its lockdown" do
    test "has its check on and loads nothing at all", %{folder: folder, tmp_dir: tmp_dir} do
      %{connection: connection} = engine!(folder)
      :ok = Connection.query_each(connection, Lockdown.statements([tmp_dir], []))

      for statement <- [
            "LOAD #{folder.wrong}",
            "LOAD '#{folder.wrong_path}'",
            "FORCE INSTALL '#{folder.wrong_path}'",
            "SET allow_unsigned_extensions = true"
          ] do
        assert refused(connection, statement) =~ ~r/disabled through|signature|locked/
      end

      assert_checked(connection, folder)
    end
  end

  describe "files that change" do
    test "a replaced file is checked, and refused when its signature is wrong", %{folder: folder} do
      engine!(folder)
      Process.flag(:trap_exit, true)
      ExtensionFolder.flip_last_bit!(folder.good_path)

      assert {:error, {:extension_failed, good, error}} =
               JobEngine.start(extensions: [folder.good])

      assert good == folder.good
      assert Exception.message(error) =~ "signature"
      assert_receive {@load, _ref, %{extensions: 1}, %{check: :full, result: :error}}
    end

    test "a file that stops being protected while the engine opens is checked", ctx do
      %{folder: folder, check: check} = ctx
      asked = :counters.new(1, [])

      stop_supervised!(ExtensionLoader)

      start_supervised!(
        {ExtensionLoader,
         check: check,
         settled_after: 0,
         protected?: fn _path ->
           :counters.add(asked, 1, 1)
           :counters.get(asked, 1) <= 2
         end}
      )

      check_files!(folder)
      assert_loaded_by(:full)

      engine = engine!(%{folder | loaded_by: :full})

      assert_checked(engine.connection, folder)
      assert :counters.get(asked, 1) == if(check == :once, do: 4, else: 0)
    end
  end

  describe "every way to an engine" do
    test "warm from the pool, cold and standalone all have the check on", %{folder: folder} do
      name = :"job_engine_extensions_#{System.unique_integer([:positive])}"
      start_service!(name, folder, warm_engines: 1)
      {:ok, runtime} = Runtime.fetch(name)

      assert Eventually.until(fn -> QueryService.EnginePool.size(name) == 1 end)

      engines =
        for source <- [:warm, :cold] do
          runtime = if source == :warm, do: runtime, else: %{runtime | warm_engines: 0}
          assert {:ok, engine, ^source} = JobEngine.acquire(runtime)

          engine
        end

      {:ok, standalone} = JobEngine.start_standalone(JobEngine.options(runtime))

      for _warm_cold_standalone <- 1..3, do: assert_loaded_by(folder.loaded_by)

      for engine <- [standalone | engines] do
        assert_checked(engine.connection, folder)
        JobEngine.stop(engine)
      end
    end

    test "a user's SQL sees the check on and cannot load", %{folder: folder} do
      name = :"job_engine_extensions_#{System.unique_integer([:positive])}"
      start_service!(name, folder, warm_engines: 0)

      assert {:ok, %{state: :done}, frame} =
               Client.query(
                 name,
                 "SELECT current_setting('allow_unsigned_extensions') AS unsigned"
               )

      assert Explorer.DataFrame.to_rows(frame) == [%{"unsigned" => false}]

      for sql <- ["LOAD #{folder.wrong}", "SET allow_unsigned_extensions = true"] do
        assert {:ok, %{state: :error}, nil} = Client.query(name, sql)
      end
    end
  end

  defp start_service!(name, folder, opts) do
    start_supervised!(
      {QueryService.Supervisor,
       [
         name: name,
         catalog: FixedCatalog.new(%{snapshot: 1, schemas: %{}, segments: %{}}),
         engine_extensions: [folder.good]
       ] ++ opts},
      id: name
    )

    on_exit(fn -> Runtime.delete(name) end)
  end
end
