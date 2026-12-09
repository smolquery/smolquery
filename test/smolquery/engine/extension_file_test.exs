defmodule Smolquery.Engine.ExtensionFileTest do
  use ExUnit.Case, async: true

  alias Smolquery.Engine.ExtensionFile

  @moduletag :tmp_dir

  @roots_file "/etc/passwd"
  @another_user 4_000_000

  setup %{tmp_dir: tmp_dir} do
    path = Path.join(tmp_dir, "a.duckdb_extension")
    File.write!(path, "one")

    %{path: path}
  end

  describe "identity/1" do
    test "is the same for an unchanged file", %{path: path} do
      assert {:ok, identity} = ExtensionFile.identity(path)
      assert identity.path == path
      assert identity.size == 3
      assert ExtensionFile.identity(path) == {:ok, identity}
    end

    test "differs for another size, another time and another file of the same name", %{path: path} do
      {:ok, identity} = ExtensionFile.identity(path)

      File.write!(path, "longer")
      {:ok, resized} = ExtensionFile.identity(path)
      refute resized.size == identity.size

      File.touch!(path, 1_000_000_000)
      {:ok, touched} = ExtensionFile.identity(path)
      refute touched.mtime == resized.mtime

      File.write!(path <> ".new", "longer")
      File.rename!(path <> ".new", path)
      {:ok, replaced} = ExtensionFile.identity(path)
      refute replaced.inode == touched.inode
    end

    test "is refused for a missing file, a folder and a symbolic link", ctx do
      link = Path.join(ctx.tmp_dir, "link")
      File.ln_s!(ctx.path, link)

      assert ExtensionFile.identity(ctx.path <> ".missing") == {:error, :enoent}
      assert ExtensionFile.identity(ctx.tmp_dir) == {:error, :not_a_file}
      assert ExtensionFile.identity(link) == {:error, :not_a_file}
    end
  end

  describe "settled?/3" do
    test "holds once the last change is the given seconds old", %{path: path} do
      {:ok, identity} = ExtensionFile.identity(path)

      refute ExtensionFile.settled?(identity, identity.ctime + 1, 2)
      assert ExtensionFile.settled?(identity, identity.ctime + 2, 2)
      refute ExtensionFile.settled?(identity, identity.ctime - 1, 0)
    end
  end

  describe "protected?/2" do
    setup do
      {:ok, uid} = ExtensionFile.node_user()
      %{uid: uid}
    end

    test "a file of root in folders of root is protected from another user", %{uid: uid} do
      assert ExtensionFile.protected?(@roots_file, uid) == (uid != 0)
    end

    test "a file the user owns is not, also with no right to write it", %{path: path, uid: uid} do
      refute ExtensionFile.protected?(path, uid)

      File.chmod!(path, 0o444)
      refute ExtensionFile.protected?(path, uid)
    end

    test "a file the node can write is not, whoever owns it", %{path: path} do
      refute ExtensionFile.protected?(path, @another_user)
    end

    test "a file in a folder the node can write is not", %{path: path} do
      File.chmod!(path, 0o444)

      refute ExtensionFile.protected?(path, @another_user)
    end

    test "a path with a symbolic link, a relative one and a missing one are not", ctx do
      link = Path.join(ctx.tmp_dir, "etc")
      File.ln_s!("/etc", link)

      refute ExtensionFile.protected?(Path.join(link, "passwd"), @another_user)
      refute ExtensionFile.protected?("etc/passwd", @another_user)
      refute ExtensionFile.protected?(@roots_file <> ".missing", @another_user)
    end
  end

  test "node_user/0 is the owner of what the node writes", %{path: path} do
    assert ExtensionFile.node_user() == {:ok, File.stat!(path).uid}
  end
end
