defmodule Gateway.UsageTest do
  use ExUnit.Case, async: false
  alias Gateway.Usage
  # Every Usage.incr syncs DETS to disk: a few hundred of them take tens of seconds
  # on a loaded runner, beyond ExUnit's default 60 s.
  @moduletag timeout: 180_000

  setup do
    original_path = Application.fetch_env!(:gateway, :usage_store_path)

    path =
      Path.join(
        Path.dirname(original_path),
        "usage-test-#{System.unique_integer([:positive])}.dets"
      )

    :ok = Supervisor.terminate_child(Gateway.Supervisor, Usage)
    Application.put_env(:gateway, :usage_store_path, path)
    {:ok, _} = Supervisor.restart_child(Gateway.Supervisor, Usage)

    on_exit(fn ->
      :ok = Supervisor.terminate_child(Gateway.Supervisor, Usage)
      Application.put_env(:gateway, :usage_store_path, original_path)
      {:ok, _} = Supervisor.restart_child(Gateway.Supervisor, Usage)
      File.rm!(path)
    end)
  end

  test "a lost HTTP response retries the same cumulative report after restart" do
    parent = self()
    old_options = Application.get_env(:gateway, :usage_req_options)
    old_url = Application.get_env(:gateway, :convex_site_url)
    old_secret = Application.get_env(:gateway, :gateway_sync_secret)
    Application.put_env(:gateway, :convex_site_url, "http://localhost")
    Application.put_env(:gateway, :gateway_sync_secret, String.duplicate("x", 32))

    Application.put_env(:gateway, :usage_req_options,
      plug: fn conn ->
        {:ok, body, conn} = Plug.Conn.read_body(conn)
        send(parent, {:report, Jason.decode!(body)})
        raise "response lost after commit"
        conn
      end
    )

    on_exit(fn ->
      for {key, value} <- [
            usage_req_options: old_options,
            convex_site_url: old_url,
            gateway_sync_secret: old_secret
          ] do
        if value == nil,
          do: Application.delete_env(:gateway, key),
          else: Application.put_env(:gateway, key, value)
      end
    end)

    id = Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)
    Usage.incr(id, :requests, 3)
    send(Usage, :flush)
    assert_receive {:report, first}, 10_000
    :ok = Supervisor.terminate_child(Gateway.Supervisor, Usage)
    {:ok, _} = Supervisor.restart_child(Gateway.Supervisor, Usage)
    send(Usage, :flush)
    assert_receive {:report, second}, 10_000
    assert first["sessionId"] == second["sessionId"]

    assert Enum.find(first["reports"], &(&1["keyId"] == id)) ==
             Enum.find(second["reports"], &(&1["keyId"] == id))
  end

  test "acknowledged counters remain cumulative across late increments and restart" do
    assert_eventually(fn -> :sys.get_state(Usage).flushing == nil end, 100)
    parent = self()
    old_options = Application.get_env(:gateway, :usage_req_options)
    old_url = Application.get_env(:gateway, :convex_site_url)
    old_secret = Application.get_env(:gateway, :gateway_sync_secret)
    Application.put_env(:gateway, :convex_site_url, "http://localhost")
    Application.put_env(:gateway, :gateway_sync_secret, String.duplicate("x", 32))

    Application.put_env(:gateway, :usage_req_options,
      plug: fn conn ->
        {:ok, body, conn} = Plug.Conn.read_body(conn)
        send(parent, {:ack_report, Jason.decode!(body)})
        Plug.Conn.resp(conn, 200, "{}")
      end
    )

    on_exit(fn ->
      for {key, value} <- [
            usage_req_options: old_options,
            convex_site_url: old_url,
            gateway_sync_secret: old_secret
          ] do
        if value == nil,
          do: Application.delete_env(:gateway, key),
          else: Application.put_env(:gateway, key, value)
      end
    end)

    id = Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)
    yesterday = Date.utc_today() |> Date.add(-1) |> Date.to_iso8601()
    oldest = Date.utc_today() |> Date.add(-30) |> Date.to_iso8601()
    closed = Date.utc_today() |> Date.add(-31) |> Date.to_iso8601()
    Usage.incr(id, :requests, 5, yesterday)
    Usage.incr(id, :requests, 2, oldest)
    Usage.incr(id, :requests, 4, closed)
    send(Usage, :flush)
    assert_receive {:ack_report, first}, 10_000
    wait_for_ack(id, yesterday, 5)
    assert Usage.today(id, :requests, oldest) == 2
    assert Usage.today(id, :requests, closed) == 0
    assert Usage.incr(id, :requests, 1, yesterday) == 6
    :ok = Supervisor.terminate_child(Gateway.Supervisor, Usage)
    {:ok, _} = Supervisor.restart_child(Gateway.Supervisor, Usage)
    assert Usage.today(id, :requests, yesterday) == 6
    send(Usage, :flush)
    assert_receive {:ack_report, second}, 10_000
    assert first["sessionId"] == second["sessionId"]

    assert Enum.find(second["reports"], &(&1["keyId"] == id and &1["day"] == yesterday))["count"] ==
             6
  end

  defp wait_for_ack(id, day, count),
    do:
      assert_eventually(
        fn -> Map.get(:sys.get_state(Usage).acknowledged, {id, day, :requests}) == count end,
        100
      )

  test "one periodic flush drains every pending batch, then stops" do
    assert_eventually(fn -> :sys.get_state(Usage).flushing == nil end, 100)
    parent = self()

    saved =
      for k <- [:usage_req_options, :convex_site_url, :gateway_sync_secret],
          do: {k, Application.get_env(:gateway, k)}

    Application.put_env(:gateway, :convex_site_url, "http://localhost")
    Application.put_env(:gateway, :gateway_sync_secret, String.duplicate("x", 32))

    Application.put_env(:gateway, :usage_req_options,
      plug: fn conn ->
        {:ok, body, conn} = Plug.Conn.read_body(conn)
        send(parent, {:batch, Jason.decode!(body)["reports"]})
        Req.Test.json(conn, %{ok: true})
      end
    )

    on_exit(fn ->
      for {k, v} <- saved,
          do:
            if(v == nil,
              do: Application.delete_env(:gateway, k),
              else: Application.put_env(:gateway, k, v)
            )
    end)

    ids = for _ <- 1..250, do: Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)
    for id <- ids, do: Usage.incr(id, :requests, 1)
    send(Usage, :flush)

    reported = collect_batches(MapSet.new())
    assert MapSet.subset?(MapSet.new(ids), reported)
    assert_eventually(fn -> :sys.get_state(Usage).flushing == nil end, 100)
    assert %{batches: []} = :sys.get_state(Usage)
    refute_receive {:batch, _}, 100
  end

  test "a drain keeps its original rows while new counters arrive" do
    parent = self()

    saved =
      for key <- [:usage_req_options, :convex_site_url, :gateway_sync_secret],
          do: {key, Application.get_env(:gateway, key)}

    Application.put_env(:gateway, :convex_site_url, "http://localhost")
    Application.put_env(:gateway, :gateway_sync_secret, String.duplicate("x", 32))

    Application.put_env(:gateway, :usage_req_options,
      plug: fn conn ->
        {:ok, body, conn} = Plug.Conn.read_body(conn)
        send(parent, {:held_batch, self(), Jason.decode!(body)["reports"]})

        receive do
          :release -> Req.Test.json(conn, %{ok: true})
        after
          # The test performs ~100 disk-synced increments before releasing.
          60_000 -> raise "batch was not released"
        end
      end
    )

    on_exit(fn ->
      for {key, value} <- saved do
        if value == nil,
          do: Application.delete_env(:gateway, key),
          else: Application.put_env(:gateway, key, value)
      end
    end)

    for i <- 1..100, do: Usage.incr("a#{String.pad_leading(to_string(i), 3, "0")}", :requests)
    Usage.incr("z", :requests)
    send(Usage, :flush)
    assert_receive {:held_batch, first_worker, first}, 2_000
    assert length(first) == 100

    for i <- 1..100, do: Usage.incr("m#{i}", :requests)
    Usage.incr("a001", :requests)
    send(first_worker, :release)
    assert_receive {:held_batch, second_worker, second}, 2_000
    send(second_worker, :release)
    assert [%{"keyId" => "z", "count" => 1}] = second
    assert_eventually(fn -> :sys.get_state(Usage).flushing == nil end, 100)
    refute_receive {:held_batch, _, _}, 100
    assert Usage.today("a001", :requests) == 2
    assert Map.fetch!(:sys.get_state(Usage).acknowledged, {"a001", Usage.day(), :requests}) == 1
  end

  defp collect_batches(acc) do
    receive do
      {:batch, reports} ->
        assert length(reports) <= 100
        collect_batches(Enum.reduce(reports, acc, &MapSet.put(&2, &1["keyId"])))
    after
      2_000 -> acc
    end
  end

  # Polls until fun returns true, for up to 10 s whatever the attempts count says: a
  # fixed count of 10 ms sleeps was too short when the runner was loaded.
  defp assert_eventually(fun, _attempts) do
    deadline = System.monotonic_time(:millisecond) + 10_000
    poll(fun, deadline)
  end

  defp poll(fun, deadline) do
    if fun.() do
      :ok
    else
      assert System.monotonic_time(:millisecond) < deadline
      Process.sleep(10)
      poll(fun, deadline)
    end
  end
end
