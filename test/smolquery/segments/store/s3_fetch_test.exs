defmodule Smolquery.Segments.Store.S3FetchTest do
  @moduledoc """
  `Store.fetch/3` over a stub bucket: the copy on disk is the object, whole,
  or there is an error and no file. The stub speaks HTTP by hand, because a
  bucket whose connection breaks in the middle of an object is the case to
  test, and a well-behaved server cannot play it.
  """

  use ExUnit.Case, async: false

  alias Smolquery.Segments.Store
  alias Smolquery.Segments.Store.S3

  @moduletag :tmp_dir
  @object :binary.copy("sixteen bytes...", 200_000)
  @size byte_size(@object)
  @location "s3://sealed/table/one.parquet"

  setup context do
    test = self()
    handler = "s3-fetch-#{System.unique_integer([:positive])}"

    :telemetry.attach(
      handler,
      [:smolquery, :s3, :request],
      fn _event, %{bytes: bytes}, meta, _config ->
        send(test, {:s3, meta.op, meta.status, bytes})
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler) end)
    %{into: Path.join(context.tmp_dir, "copy.parquet")}
  end

  test "copies the whole object to the file it is given", context do
    store = bucket(context, [whole()])

    assert Store.fetch(store, @location, context.into) == {:ok, context.into}
    assert File.read!(context.into) == @object
    assert_receive {:requested, "GET /sealed/table/one.parquet HTTP/1.1"}
    assert_receive {:s3, :get, 200, @size}
  end

  test "starts over after a connection that broke in the middle", context do
    longer = @object <> "more"
    broken = {"200 OK", "content-length: #{byte_size(longer)}", binary_part(longer, 0, 900_000)}
    store = bucket(context, [broken, whole()])

    assert Store.fetch(store, @location, context.into) == {:ok, context.into}
    assert File.read!(context.into) == @object
    assert_receive {:s3, :get, 200, @size}
  end

  @tag timeout: 30_000
  test "a connection that breaks every time is an error and leaves no file", context do
    broken = {"200 OK", "content-length: #{@size}", binary_part(@object, 0, 900_000)}
    store = bucket(context, List.duplicate(broken, 4))

    assert {:error, {:fetch_failed, @location, %{reason: :closed}}} =
             Store.fetch(store, @location, context.into)

    refute File.exists?(context.into)
    assert_receive {:s3, :get, nil, 0}
  end

  test "a body that does not say how long it is cannot be known to be whole", context do
    store = bucket(context, [{"200 OK", "connection: close", binary_part(@object, 0, 900_000)}])

    assert Store.fetch(store, @location, context.into) ==
             {:error, {:fetch_failed, @location, {:incomplete_object, :unknown, 900_000}}}

    refute File.exists?(context.into)
  end

  test "an object that is not there is an error with what the bucket said", context do
    store = bucket(context, [{"404 Not Found", "content-length: 9", "NoSuchKey"}])

    assert Store.fetch(store, @location, context.into) ==
             {:error, {:fetch_failed, @location, {:s3_status, 404, "NoSuchKey"}}}

    refute File.exists?(context.into)
  end

  test "a directory that is not there is an error before any request", context do
    store = bucket(context, [])
    into = Path.join(context.tmp_dir, "missing/copy.parquet")

    assert Store.fetch(store, @location, into) ==
             {:error, {:fetch_failed, @location, :enoent}}

    refute_received {:requested, _line}
  end

  test "a location that is a path is on this disk already", context do
    store = bucket(context, [])

    assert Store.fetch(store, "/old/sealed/one.parquet", context.into) ==
             {:ok, "/old/sealed/one.parquet"}

    refute File.exists?(context.into)
  end

  defp whole, do: {"200 OK", "content-length: #{@size}", @object}

  defp bucket(context, answers) do
    {:ok, listener} = :gen_tcp.listen(0, [:binary, active: false, reuseaddr: true])
    {:ok, port} = :inet.port(listener)
    test = self()
    start_supervised!({Task, fn -> Enum.each(answers, &answer(listener, test, &1)) end})

    S3.new(
      bucket: "sealed",
      access_key_id: "test",
      secret_access_key: "test-secret",
      staging_dir: Path.join(context.tmp_dir, "staging"),
      endpoint: "http://127.0.0.1:#{port}"
    )
  end

  defp answer(listener, test, {status, header, body}) do
    {:ok, socket} = :gen_tcp.accept(listener)
    {:ok, request} = :gen_tcp.recv(socket, 0)
    send(test, {:requested, request |> String.split("\r\n") |> hd()})
    :ok = :gen_tcp.send(socket, ["HTTP/1.1 ", status, "\r\n", header, "\r\n\r\n", body])
    :gen_tcp.shutdown(socket, :write)
    :gen_tcp.recv(socket, 0, 1_000)
    :gen_tcp.close(socket)
  end
end
