defmodule Smolquery.Engine.ExtensionLoader do
  @moduledoc """
  Loads DuckDB extensions one connection at a time on this node.

  `LOAD` checks an extension's signature, which hashes the whole file. Before
  2.0.1 DuckDB hashed it on threads it started for each load, and a burst of
  job engines starting together ended in `std::terminate`, which took the
  whole VM down, every job with it (T-415). 2.0.1 hashes on the threads the
  instance already has. The queue stays: a burst of checks still takes every
  core, and one at a time each of them finishes sooner.

  Every `INSTALL` and `LOAD` a `Smolquery.Engine.Connection` runs, at its
  start and for a federated query's extension later, goes through this
  process, whose mailbox is the queue: loads run in the order asked, one at
  a time, and the next waiter runs the moment the one before it finishes.
  A polled lock would not do: `:global`'s sleeps up to eight seconds
  between attempts, so a burst of starts would wait on a free lock. A load
  is milliseconds once the extension is on disk. A cold `INSTALL` downloads
  under the queue, which every other engine was waiting on anyway.

  What the queue does not cover is an extension DuckDB autoloads at first
  use, such as `json` for a `read_json` on an engine that did not list it.
  An engine that lists everything it uses never autoloads, which is why a
  query job's engine lists its lake's metadata driver beside `ducklake`.

  A VM without the application started, such as a script, has no loader
  and loads inline.

  The answers to an `INSTALL` and a `LOAD` refer to the connection that ran
  them, and through it to the whole DuckDB instance. Left as garbage on
  this long-lived, quiet process's heap, they kept the last engine it loaded
  alive, threads and all, until it next collected garbage (T-724). So each
  load runs in a process of its own that the loader waits on, and the answers
  go with that process's heap when it exits.

  `[:smolquery, :engine, :extension_load]` reports each load, timed from when
  it leaves the queue.

  ## The files DuckDB has checked

  With `check: :once` the loader remembers which files passed DuckDB's check,
  and `checked?/3` says whether a list of extensions would load exactly those
  files again (T-775). Nothing is remembered by default, `:every_load`, and
  nothing outlives this process, so each start of the node checks every file
  at least once.

  A list is remembered by what one load of it did, as DuckDB reports it:

    * the database had its check on, and no extension from a file was loaded
      before. A `LOAD` of a loaded extension checks nothing, so a second
      connection to a database proves nothing;
    * the files that are loaded after it, those an extension loaded by itself
      included, each have the identity they had before it
      (`Smolquery.Engine.ExtensionFile`). A file the load installed had none,
      so the next load is the one remembered;
    * the node's user can change none of them;
    * none of them changed in the last two seconds before it. File times are in
      whole seconds, so a second change in the same second would not show. The
      next load is the one remembered.

  `checked?/3` reads each identity and each right again. The list is kept per
  folder and per list of extensions, and both come from the node's
  configuration, so there are as many entries as engines of a different kind.

  ## A database that skips the check

  DuckDB checks a file on every `LOAD` and keeps no result, about 100 to 300 ms
  of CPU for each extension of each job's engine. `open_checked/3` opens a
  database that loads a checked list without it:

    1. the database opens with `allow_unsigned_extensions` on, and with autoload
       and autoinstall off, so nothing but the list is loaded and nothing is
       downloaded;
    2. the loader compares the files once more and runs a `LOAD` for each
       extension, and no `INSTALL`;
    3. it turns `allow_unsigned_extensions` off and reads it back. DuckDB never
       turns it on again in a running database;
    4. autoload and autoinstall go back to what DuckDB sets by itself.

  Only then does the caller get the database, so no database with its check off
  leaves this module. If a step fails the database is killed, and the caller
  opens one that checks every file.
  """

  use GenServer

  alias Smolquery.DuckDB
  alias Smolquery.Engine.ExtensionFile
  alias Smolquery.Telemetry

  @settled_after 2

  @files "SELECT current_setting('extension_directory') AS directory, " <>
           "current_setting('allow_unsigned_extensions') AS unsigned, " <>
           "coalesce(list(install_path), []) AS present, " <>
           "coalesce(list(install_path) FILTER (loaded), []) AS loaded " <>
           "FROM duckdb_extensions() " <>
           "WHERE (installed OR loaded) AND install_mode IS DISTINCT FROM 'STATICALLY_LINKED'"

  @check_off [
    allow_unsigned_extensions: "true",
    autoload_known_extensions: "false",
    autoinstall_known_extensions: "false"
  ]

  @typedoc """
  A DuckDB extension: a core one by name, or `{name, :community}` for one
  from the community repository.
  """
  @type extension :: atom() | String.t() | {atom() | String.t(), :community}

  @doc """
  Starts the loader.

  ## Options

    * `:name` — the name to register under, this module's by default
    * `:check` — `:every_load`, or `:once` to remember the files DuckDB
      checked; the application key `:extension_check` by default, and
      `:every_load` without it
    * `:protected?` — whether the node's user is kept from changing the file
      at a path, `Smolquery.Engine.ExtensionFile.protected?/2` by default
    * `:settled_after` — how many seconds a file must be unchanged before a load
      of it is remembered, 2 by default
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    {name, opts} = Keyword.pop(opts, :name, __MODULE__)
    GenServer.start_link(__MODULE__, opts, name: name)
  end

  @doc """
  Installs and loads `extensions` on the ADBC connection `adbc`, in order,
  after every load queued before it: `:ok`, or
  `{:error, {:extension_failed, name, reason}}` for the first that fails.
  Nothing to load returns at once without queueing.
  """
  @spec load(GenServer.server(), GenServer.server(), [extension()]) :: :ok | {:error, term()}
  def load(loader \\ __MODULE__, adbc, extensions)

  def load(_loader, _adbc, []), do: :ok

  def load(loader, adbc, extensions) do
    case GenServer.whereis(loader) do
      nil -> timed(adbc, extensions)
      pid -> GenServer.call(pid, {:load, adbc, extensions}, :infinity)
    end
  end

  @doc """
  Whether DuckDB has checked every file that loading `extensions` from the
  folder `directory` loads, and none of them has changed or can be changed by
  the node's user. False without a loader, and when the loader exits before it
  answers.
  """
  @spec checked?(GenServer.server(), Path.t() | nil, [extension()]) :: boolean()
  def checked?(loader \\ __MODULE__, directory, extensions)

  def checked?(_loader, _directory, []), do: false

  def checked?(loader, directory, extensions) do
    case GenServer.whereis(loader) do
      nil -> false
      pid -> GenServer.call(pid, {:checked?, directory, extensions}, :infinity)
    end
  catch
    :exit, _loader_exited -> false
  end

  @doc """
  Opens a database with `extensions` loaded from the node's extension folder
  and its check on, without checking files DuckDB has checked already.

  `{:error, :unchecked}` when `checked?/3` says no, which is every time with
  `:every_load`; any other error when a step failed. Either way no database is
  left, and the caller is not linked to one. `database_options` go to
  `Smolquery.DuckDB.start_link/1`.
  """
  @spec open_checked(GenServer.server(), [extension()], keyword()) ::
          {:ok, pid()} | {:error, term()}
  def open_checked(loader \\ __MODULE__, extensions, database_options \\ []) do
    directory = Application.get_env(:smolquery, :extension_directory)

    if checked?(loader, directory, extensions),
      do: open_without_check(loader, directory, extensions, database_options),
      else: {:error, :unchecked}
  end

  defp open_without_check(loader, directory, extensions, database_options) do
    options = [{:extension_directory, directory} | @check_off] ++ database_options

    with {:ok, database} <- DuckDB.start_link(options) do
      case load_checked(loader, database, directory, extensions) do
        :ok ->
          {:ok, database}

        {:error, reason} ->
          Process.unlink(database)
          Process.exit(database, :kill)

          {:error, reason}
      end
    end
  end

  defp load_checked(loader, database, directory, extensions) do
    GenServer.call(loader, {:load_checked, database, directory, extensions}, :infinity)
  catch
    :exit, reason -> {:error, {:loader_exited, reason}}
  end

  @impl true
  def init(opts) do
    check = Keyword.get_lazy(opts, :check, &configured_check/0)
    protected? = Keyword.get_lazy(opts, :protected?, fn -> protected_by_default(check) end)

    {:ok,
     %{
       check: check,
       protected?: protected?,
       settled_after: Keyword.get(opts, :settled_after, @settled_after),
       checked: %{}
     }}
  end

  @impl true
  def handle_call({:load, adbc, extensions}, _from, %{check: :every_load} = state),
    do: {:reply, apart(fn -> timed(adbc, extensions) end), state}

  def handle_call({:load, adbc, extensions}, _from, %{check: :once} = state) do
    asked = System.os_time(:second)

    case apart(fn -> load_and_identify(adbc, extensions) end) do
      {:ok, directory, identities} ->
        {:reply, :ok, remember(state, {directory, extensions}, identities, asked)}

      other ->
        {:reply, other, state}
    end
  end

  def handle_call({:checked?, directory, extensions}, _from, state),
    do: {:reply, still_checked?(state, {directory, extensions}), state}

  def handle_call({:load_checked, database, directory, extensions}, _from, state) do
    if still_checked?(state, {directory, extensions}),
      do: {:reply, apart(fn -> timed_without_check(database, extensions) end), state},
      else: {:reply, {:error, :unchecked}, state}
  end

  defp still_checked?(state, key) do
    case state.checked do
      %{^key => identities} -> Enum.all?(identities, &unchanged?(&1, state.protected?))
      _never_checked -> false
    end
  end

  defp configured_check, do: Application.get_env(:smolquery, :extension_check, :every_load)

  defp protected_by_default(:every_load), do: fn _path -> false end

  defp protected_by_default(:once) do
    case ExtensionFile.node_user() do
      {:ok, uid} -> &ExtensionFile.protected?(&1, uid)
      :error -> fn _path -> false end
    end
  end

  defp remember(state, key, identities, asked) do
    settled? = &ExtensionFile.settled?(&1, asked, state.settled_after)

    if Enum.all?(identities, &(settled?.(&1) and unchanged?(&1, state.protected?))),
      do: put_in(state.checked[key], identities),
      else: state
  end

  defp unchanged?(identity, protected?) do
    protected?.(identity.path) and ExtensionFile.identity(identity.path) == {:ok, identity}
  end

  defp load_and_identify(adbc, extensions) do
    before = files(adbc)

    with :ok <- timed(adbc, extensions) do
      checked_files(before, files(adbc))
    end
  end

  defp checked_files(
         {:ok, %{unsigned: false, loaded: [], identities: before}},
         {:ok, %{unsigned: false, loaded: [_ | _] = loaded, directory: directory}}
       ) do
    if Enum.all?(loaded, &is_map_key(before, &1)),
      do: {:ok, directory, Enum.map(loaded, &before[&1])},
      else: :ok
  end

  defp checked_files(_before, _after), do: :ok

  defp files(adbc) do
    with {:ok, result} <- Adbc.Connection.query(adbc, @files) do
      %{
        "directory" => [directory],
        "unsigned" => [unsigned],
        "present" => [present],
        "loaded" => [loaded]
      } = Adbc.Result.to_map(result)

      {:ok,
       %{
         directory: directory,
         unsigned: unsigned,
         loaded: loaded,
         identities: identities(present)
       }}
    end
  catch
    :exit, reason -> {:error, {:connection_exited, reason}}
  end

  defp identities(paths) do
    for path <- paths, {:ok, identity} <- [ExtensionFile.identity(path)], into: %{} do
      {path, identity}
    end
  end

  defp apart(fun) do
    {pid, monitor} = spawn_monitor(fn -> exit({:loaded, fun.()}) end)

    receive do
      {:DOWN, ^monitor, :process, ^pid, {:loaded, result}} -> result
      {:DOWN, ^monitor, :process, ^pid, reason} -> {:error, {:loader_crashed, reason}}
    end
  end

  defp timed(adbc, extensions),
    do: reported(:full, extensions, fn -> load_each(adbc, extensions, &install_and_load/3) end)

  defp timed_without_check(database, extensions),
    do: reported(:once, extensions, fn -> load_without_check(database, extensions) end)

  defp reported(check, extensions, fun) do
    Telemetry.span(
      [:smolquery, :engine, :extension_load],
      &{%{extensions: length(extensions)}, %{check: check, result: result(&1)}},
      fun
    )
  end

  defp load_without_check(database, extensions) do
    with {:ok, adbc} <- Adbc.Connection.start_link(database: database),
         :ok <- load_each(adbc, extensions, &load_only/3),
         {:ok, _off} <- Adbc.Connection.query(adbc, "SET allow_unsigned_extensions = false"),
         :ok <- check_on(adbc),
         {:ok, _set} <- Adbc.Connection.query(adbc, "RESET autoload_known_extensions"),
         {:ok, _set} <- Adbc.Connection.query(adbc, "RESET autoinstall_known_extensions") do
      :ok
    end
  end

  defp check_on(adbc) do
    with {:ok, result} <-
           Adbc.Connection.query(
             adbc,
             "SELECT current_setting('allow_unsigned_extensions') AS unsigned"
           ) do
      case Adbc.Result.to_map(result) do
        %{"unsigned" => [false]} -> :ok
        _still_off -> {:error, :check_still_off}
      end
    end
  end

  defp result(:ok), do: :ok
  defp result(_failed_or_raised), do: :error

  defp load_each(adbc, extensions, load) do
    Enum.reduce_while(extensions, :ok, fn extension, :ok ->
      {name, source} = source(extension)

      case load.(adbc, name, source) do
        :ok -> {:cont, :ok}
        {:error, reason} -> {:halt, {:error, {:extension_failed, name, reason}}}
      end
    end)
  end

  defp source({extension, :community}), do: {to_string(extension), " FROM community"}
  defp source(extension), do: {to_string(extension), ""}

  defp install_and_load(adbc, name, source) do
    with {:ok, _installed} <- Adbc.Connection.query(adbc, "INSTALL #{name}#{source}") do
      load_only(adbc, name, source)
    end
  catch
    :exit, reason -> {:error, {:connection_exited, reason}}
  end

  defp load_only(adbc, name, _source) do
    with {:ok, _loaded} <- Adbc.Connection.query(adbc, "LOAD #{name}"), do: :ok
  end
end
