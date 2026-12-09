defmodule Smolquery.Engine.ExtensionLoaderTest do
  use ExUnit.Case, async: false

  alias Smolquery.DuckDB
  alias Smolquery.Engine.Connection
  alias Smolquery.Engine.ExtensionLoader
  alias Smolquery.Test.Eventually
  alias Smolquery.Test.ExtensionFolder

  @database __MODULE__.Database

  setup do
    start_supervised!({DuckDB, process_options: [name: @database]})
    {:ok, adbc} = Adbc.Connection.start_link(database: @database)
    %{adbc: adbc}
  end

  describe "load/3" do
    test "installs and loads an extension through the loader", %{adbc: adbc} do
      loader = start_supervised!({ExtensionLoader, name: __MODULE__.Loader})

      assert ExtensionLoader.load(loader, adbc, [:sqlite]) == :ok

      assert {:ok, %Adbc.Result{}} =
               Adbc.Connection.query(
                 adbc,
                 "SELECT 1 FROM duckdb_extensions() WHERE extension_name = 'sqlite' AND loaded"
               )
    end

    test "loads inline when no loader is running, as a script does", %{adbc: adbc} do
      assert ExtensionLoader.load(__MODULE__.Absent, adbc, [:sqlite]) == :ok
    end

    test "keeps nothing of an engine it loaded, so the engine's threads go with it (T-724)" do
      loader = start_supervised!({ExtensionLoader, name: __MODULE__.Keeping})
      threads = fn -> length(File.ls!("/proc/self/task")) end
      before = threads.()

      {:ok, database} = DuckDB.start_link(process_options: [name: __MODULE__.Kept])
      {:ok, adbc} = Adbc.Connection.start_link(database: database)

      warm =
        Task.async(fn ->
          {:ok, _set} = Adbc.Connection.query(adbc, "SET threads = 64")
          {:ok, _ran} = Adbc.Connection.query(adbc, "SELECT count(*) FROM range(1000000)")
          :ok
        end)

      assert Task.await(warm) == :ok

      assert ExtensionLoader.load(loader, adbc, [:sqlite]) == :ok
      assert threads.() >= before + 64

      Process.unlink(adbc)
      Process.unlink(database)
      Process.exit(adbc, :kill)
      Process.exit(database, :kill)

      assert Eventually.until(fn -> threads.() < before + 64 end)
    end

    test "reports each load: how long, how many, and that DuckDB checked each file", %{adbc: adbc} do
      loader = start_supervised!({ExtensionLoader, name: __MODULE__.Reporting})
      event = [:smolquery, :engine, :extension_load]
      ref = :telemetry_test.attach_event_handlers(self(), [event])

      assert ExtensionLoader.load(loader, adbc, [:sqlite]) == :ok

      assert_receive {^event, ^ref, %{duration_us: us, extensions: 1},
                      %{check: :full, result: :ok}}

      assert us > 0

      assert {:error, _reason} = ExtensionLoader.load(loader, adbc, ["no such extension"])
      assert_receive {^event, ^ref, %{extensions: 1}, %{check: :full, result: :error}}
    end

    test "nothing to load returns at once", %{adbc: adbc} do
      assert ExtensionLoader.load(__MODULE__.Absent, adbc, []) == :ok
    end

    test "a connection that dies under the loader is an error, not a crash" do
      loader = start_supervised!({ExtensionLoader, name: __MODULE__.Dying})
      {:ok, database} = DuckDB.start_link(process_options: [name: __MODULE__.DyingDatabase])
      {:ok, adbc} = Adbc.Connection.start_link(database: database)
      Process.unlink(adbc)
      Process.exit(adbc, :kill)

      assert {:error, {:extension_failed, "sqlite", {:connection_exited, _reason}}} =
               ExtensionLoader.load(loader, adbc, [:sqlite])

      assert Process.alive?(loader)
    end
  end

  describe "through Smolquery.Engine.Connection (T-415)" do
    test "a burst of connections loading the same extension all start" do
      starts =
        for _slot <- 1..6 do
          Task.async(fn -> Connection.start_link(database: @database, extensions: [:sqlite]) end)
        end

      for start <- starts do
        assert {:ok, conn} = Task.await(start, 30_000)
        assert {:ok, _answered} = Connection.query(conn, "SELECT 1")
      end
    end

    test "load_extensions/2 loads on a running connection, for a federated query" do
      {:ok, conn} = Connection.start_link(database: @database)

      assert Connection.load_extensions(conn, [:sqlite]) == :ok
      assert {:ok, _answered} = Connection.query(conn, "SELECT 1")
    end

    @tag :integration
    test "load_extensions/2 names the extension that does not exist" do
      {:ok, conn} = Connection.start_link(database: @database)

      assert {:error, {:extension_failed, "definitely_not_an_extension", _}} =
               Connection.load_extensions(conn, [:definitely_not_an_extension])
    end
  end

  describe "checked?/3" do
    @describetag :tmp_dir

    setup %{tmp_dir: tmp_dir} do
      %{folder: ExtensionFolder.build!(tmp_dir)}
    end

    test "is false until a load with the check on, then true for that list and folder", %{
      folder: folder
    } do
      loader = once!()
      refute ExtensionLoader.checked?(loader, folder.directory, [folder.good])

      assert ExtensionLoader.load(loader, fresh!(folder), [folder.good]) == :ok

      assert ExtensionLoader.checked?(loader, folder.directory, [folder.good])
      refute ExtensionLoader.checked?(loader, folder.directory, [folder.good, folder.wrong])
      refute ExtensionLoader.checked?(loader, folder.directory <> "/", [folder.good])
      refute ExtensionLoader.checked?(loader, nil, [folder.good])
    end

    test "is false with every_load, the default, and without a loader", %{folder: folder} do
      loader =
        start_supervised!({ExtensionLoader, name: __MODULE__.EveryLoad, protected?: &any/1})

      assert ExtensionLoader.load(loader, fresh!(folder), [folder.good]) == :ok

      refute ExtensionLoader.checked?(loader, folder.directory, [folder.good])
      refute ExtensionLoader.checked?(__MODULE__.Absent, folder.directory, [folder.good])
    end

    test "is false for a file that DuckDB refused", %{folder: folder} do
      loader = once!()

      assert {:error, {:extension_failed, _name, _reason}} =
               ExtensionLoader.load(loader, fresh!(folder), [folder.wrong])

      refute ExtensionLoader.checked?(loader, folder.directory, [folder.wrong])
    end

    test "is false after a load that had the check off", %{folder: folder} do
      loader = once!()
      adbc = fresh!(folder, allow_unsigned_extensions: "true")

      assert ExtensionLoader.load(loader, adbc, [folder.wrong]) == :ok

      refute ExtensionLoader.checked?(loader, folder.directory, [folder.wrong])
    end

    test "is false after a load of what was loaded already", %{folder: folder} do
      adbc = fresh!(folder)
      assert ExtensionLoader.load(__MODULE__.Absent, adbc, [folder.good]) == :ok
      loader = once!()

      assert ExtensionLoader.load(loader, adbc, [folder.good]) == :ok

      refute ExtensionLoader.checked?(loader, folder.directory, [folder.good])
    end

    test "is false once the file is replaced, until DuckDB has checked the new one", %{
      folder: folder
    } do
      loader = once!()
      assert ExtensionLoader.load(loader, fresh!(folder), [folder.good]) == :ok

      File.cp!(folder.good_path, folder.good_path <> ".same")
      File.rename!(folder.good_path <> ".same", folder.good_path)
      refute ExtensionLoader.checked?(loader, folder.directory, [folder.good])

      assert ExtensionLoader.load(loader, fresh!(folder), [folder.good]) == :ok
      assert ExtensionLoader.checked?(loader, folder.directory, [folder.good])
    end

    test "is false for a file that changed while DuckDB checked it", %{folder: folder} do
      touched = fn path ->
        File.touch!(path, 1_000_000_000)
        true
      end

      loader = once!(touched)
      assert ExtensionLoader.load(loader, fresh!(folder), [folder.good]) == :ok

      refute ExtensionLoader.checked?(loader, folder.directory, [folder.good])
    end

    test "is false for a file the node can change, by default and from then on", %{folder: folder} do
      by_default =
        start_supervised!(
          {ExtensionLoader, name: __MODULE__.ByDefault, check: :once, settled_after: 0},
          id: :by_default
        )

      assert ExtensionLoader.load(by_default, fresh!(folder), [folder.good]) == :ok
      refute ExtensionLoader.checked?(by_default, folder.directory, [folder.good])

      {:ok, protected} = Agent.start_link(fn -> true end)
      loader = once!(fn _path -> Agent.get(protected, & &1) end)
      assert ExtensionLoader.load(loader, fresh!(folder), [folder.good]) == :ok
      assert ExtensionLoader.checked?(loader, folder.directory, [folder.good])

      Agent.update(protected, fn _ -> false end)
      refute ExtensionLoader.checked?(loader, folder.directory, [folder.good])
    end

    test "is false when the loader exits before it answers", %{folder: folder} do
      {:ok, loader} = GenServer.start(ExtensionLoader, check: :once, protected?: &any/1)
      :sys.suspend(loader)

      asked =
        Task.async(fn -> ExtensionLoader.checked?(loader, folder.directory, [folder.good]) end)

      assert Eventually.until(fn ->
               Process.info(loader, :message_queue_len) == {:message_queue_len, 1}
             end)

      Process.exit(loader, :kill)

      refute Task.await(asked)
    end

    test "is false for a file that changed in the two seconds before the load", %{folder: folder} do
      loader =
        start_supervised!(
          {ExtensionLoader, name: __MODULE__.Settling, check: :once, protected?: &any/1},
          id: :settling
        )

      assert ExtensionLoader.load(loader, fresh!(folder), [folder.good]) == :ok

      refute ExtensionLoader.checked?(loader, folder.directory, [folder.good])
    end

    test "is false after the loader starts again", %{folder: folder} do
      loader = once!()
      assert ExtensionLoader.load(loader, fresh!(folder), [folder.good]) == :ok
      assert ExtensionLoader.checked?(loader, folder.directory, [folder.good])

      stop_supervised!(ExtensionLoader)

      refute ExtensionLoader.checked?(once!(), folder.directory, [folder.good])
    end
  end

  describe "open_checked/3" do
    @describetag :tmp_dir

    setup %{tmp_dir: tmp_dir} do
      folder = ExtensionFolder.build!(tmp_dir)
      Application.put_env(:smolquery, :extension_directory, folder.directory)
      on_exit(fn -> Application.delete_env(:smolquery, :extension_directory) end)

      %{folder: folder}
    end

    test "answers a database with the list loaded, its check on and autoload as ever", %{
      folder: folder
    } do
      loader = once!()
      assert ExtensionLoader.load(loader, fresh!(folder), [folder.good]) == :ok

      ref =
        :telemetry_test.attach_event_handlers(self(), [[:smolquery, :engine, :extension_load]])

      assert {:ok, database} = ExtensionLoader.open_checked(loader, [folder.good])

      assert_receive {_event, ^ref, %{extensions: 1}, %{check: :once, result: :ok}}
      {:ok, opened} = Adbc.Connection.start_link(database: database)
      assert state(opened) == %{state(fresh!(folder)) | "loaded" => [[folder.good_path]]}
    end

    test "loads with autoload and autoinstall off while the check is off", %{folder: folder} do
      caller = self()
      {:ok, known} = Agent.start_link(fn -> nil end)

      watching = fn _path ->
        with links when is_list(links) <- Agent.get(known, & &1) do
          for database <- links(caller) -- links, do: send(caller, {:opened, opened(database)})
        end

        true
      end

      loader = once!(watching)
      assert ExtensionLoader.load(loader, fresh!(folder), [folder.good]) == :ok
      Agent.update(known, fn _ -> links(caller) end)

      assert {:ok, _database} = ExtensionLoader.open_checked(loader, [folder.good])

      assert_received {:opened,
                       %{"unsigned" => [true], "autoload" => [false], "autoinstall" => [false]}}
    end

    test "opens nothing for a list that was never checked, or with every_load", %{folder: folder} do
      every_load =
        start_supervised!({ExtensionLoader, name: __MODULE__.EveryLoad, protected?: &any/1},
          id: :every_load
        )

      assert ExtensionLoader.load(every_load, fresh!(folder), [folder.good]) == :ok

      for loader <- [every_load, once!(), __MODULE__.Absent], list <- [[folder.good], []] do
        assert ExtensionLoader.open_checked(loader, list) == {:error, :unchecked}
      end
    end

    test "a database that cannot turn its check on is killed, and its caller is not", %{
      folder: folder
    } do
      loader = once!()
      assert ExtensionLoader.load(loader, fresh!(folder), [folder.good]) == :ok
      links = links()

      assert {:error, %Adbc.Error{message: message}} =
               ExtensionLoader.open_checked(loader, [folder.good], lock_configuration: "true")

      assert message =~ "locked"
      assert links() == links
    end
  end

  defp links(pid \\ self()), do: pid |> Process.info(:links) |> elem(1) |> Enum.sort()

  defp opened(database) do
    Task.async(fn ->
      {:ok, adbc} = Adbc.Connection.start_link(database: database)
      opened = Map.take(state(adbc), ["unsigned", "autoload", "autoinstall"])
      GenServer.stop(adbc)

      opened
    end)
    |> Task.await()
  end

  defp state(adbc) do
    {:ok, result} =
      Adbc.Connection.query(
        adbc,
        "SELECT current_setting('allow_unsigned_extensions') AS unsigned, " <>
          "current_setting('autoload_known_extensions') AS autoload, " <>
          "current_setting('autoinstall_known_extensions') AS autoinstall, " <>
          "current_setting('extension_directory') AS directory, " <>
          "list(install_path) FILTER (loaded AND install_mode <> 'STATICALLY_LINKED') AS loaded " <>
          "FROM duckdb_extensions()"
      )

    Adbc.Result.to_map(result)
  end

  defp any(_path), do: true

  defp once!(protected? \\ &any/1) do
    start_supervised!(
      {ExtensionLoader,
       name: __MODULE__.Once, check: :once, protected?: protected?, settled_after: 0}
    )
  end

  defp fresh!(folder, opts \\ []) do
    database = start_supervised!({DuckDB, opts}, id: make_ref())
    {:ok, adbc} = Adbc.Connection.start_link(database: database)
    {:ok, _set} = Adbc.Connection.query(adbc, "SET extension_directory = '#{folder.directory}'")

    adbc
  end
end
