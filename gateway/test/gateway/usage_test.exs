defmodule Gateway.UsageTest do
  use ExUnit.Case, async: false
  alias Gateway.Usage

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

  defp on_disk(path, key) do
    {:ok, t} = :dets.open_file(make_ref(), file: String.to_charlist(path), access: :read)

    try do
      case :dets.lookup(t, key) do
        [{_, n}] -> n
        [] -> 0
      end
    after
      :dets.close(t)
    end
  end

  test "a crash loses at most the counts since the last batch write" do
    # No timer write between the two counts below (the 1 s timer made the
    # test flaky): only `persist/0` writes.
    interval = Application.fetch_env!(:gateway, :usage_persist_interval_ms)
    on_exit(fn -> Application.put_env(:gateway, :usage_persist_interval_ms, interval) end)
    Application.put_env(:gateway, :usage_persist_interval_ms, 3_600_000)
    :ok = Supervisor.terminate_child(Gateway.Supervisor, Usage)
    {:ok, _} = Supervisor.restart_child(Gateway.Supervisor, Usage)
    id = "crash-#{System.unique_integer([:positive])}"
    Usage.incr(id, :requests, 7)
    :ok = Usage.persist()
    Usage.incr(id, :requests, 2)
    old = Process.whereis(Usage)
    Process.exit(old, :kill)

    assert_eventually(
      fn -> (pid = Process.whereis(Usage)) && pid != old && :sys.get_state(pid) end,
      100
    )

    assert Usage.today(id, :requests) == 7
  end

  test "the batch timer writes counters without any request waiting for disk" do
    id = "timer-#{System.unique_integer([:positive])}"
    for _ <- 1..1_000, do: Usage.incr(id, :requests)
    interval = Application.fetch_env!(:gateway, :usage_persist_interval_ms)
    Process.sleep(interval + 200)
    :sys.get_state(Usage)
    assert [{_, 1_000}] = :dets.lookup(:gateway_usage_store, {id, Usage.day(), :requests})
  end

  test "a batch write reads only the rows of today and yesterday" do
    id = "days-#{System.unique_integer([:positive])}"
    old_day = Date.utc_today() |> Date.add(-5) |> Date.to_iso8601()
    # A row of an old day changed in ETS only (never happens: old days are
    # never bumped): the batch does not even look at it.
    :ets.insert(:gateway_usage, {{id, old_day, :requests}, 9})
    Usage.incr(id, :requests, 3)
    :ok = Usage.persist()
    assert [{_, 3}] = :dets.lookup(:gateway_usage_store, {id, Usage.day(), :requests})
    assert [] = :dets.lookup(:gateway_usage_store, {id, old_day, :requests})
    :ets.delete(:gateway_usage, {id, old_day, :requests})
  end

  test "requests count per key only; old account rows are never reported to Convex" do
    key = %{"keyId" => "acct-key-1", "accountId" => "acct-#{System.unique_integer([:positive])}"}
    Usage.incr_request(key, 2)
    Usage.incr_request(%{key | "keyId" => "acct-key-2"}, 3)
    assert Usage.today({:account, key["accountId"]}, :requests) == 0
    assert Usage.today("acct-key-1", :requests) >= 2
    # An account row as older versions wrote it (the daily quota's).
    Usage.incr({:account, key["accountId"]}, :requests, 5)
    parent = self()

    saved =
      for k <- [:usage_req_options, :convex_site_url, :gateway_sync_secret],
          do: {k, Application.get_env(:gateway, k)}

    on_exit(fn ->
      for {k, v} <- saved,
          do:
            if(v,
              do: Application.put_env(:gateway, k, v),
              else: Application.delete_env(:gateway, k)
            )
    end)

    Application.put_env(:gateway, :convex_site_url, "http://localhost")
    Application.put_env(:gateway, :gateway_sync_secret, String.duplicate("x", 32))

    Application.put_env(:gateway, :usage_req_options,
      plug: fn conn ->
        {:ok, body, conn} = Plug.Conn.read_body(conn)
        send(parent, {:report, Jason.decode!(body)})

        conn
        |> Plug.Conn.put_resp_content_type("application/json")
        |> Plug.Conn.send_resp(200, ~s({"expiredDays":[]}))
      end
    )

    send(Usage, :flush)
    assert_receive {:report, %{"reports" => reports}}, 2_000
    assert Enum.all?(reports, &is_binary(&1["keyId"]))
    refute Enum.any?(reports, &(&1["keyId"] == key["accountId"]))
  end

  test "shutdown writes the last counts" do
    id = "stop-#{System.unique_integer([:positive])}"
    path = Application.fetch_env!(:gateway, :usage_store_path)
    Usage.incr(id, :ws_messages, 4)
    :ok = Supervisor.terminate_child(Gateway.Supervisor, Usage)
    assert on_disk(path, {id, Usage.day(), :ws_messages}) == 4
    {:ok, _} = Supervisor.restart_child(Gateway.Supervisor, Usage)
    assert Usage.today(id, :ws_messages) == 4
  end

  test "concurrent increments reach Convex exactly" do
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
        send(parent, {:exact, Jason.decode!(body)["reports"]})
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

    id = "exact-#{System.unique_integer([:positive])}"

    1..50
    |> Task.async_stream(fn _ -> for _ <- 1..200, do: Usage.incr(id, :requests) end,
      max_concurrency: 50
    )
    |> Stream.run()

    send(Usage, :flush)
    assert_receive {:exact, reports}, 10_000
    assert %{"count" => 10_000} = Enum.find(reports, &(&1["keyId"] == id))
    # Disk and Convex agree after a restart: nothing reported was lost.
    :ok = Supervisor.terminate_child(Gateway.Supervisor, Usage)
    {:ok, _} = Supervisor.restart_child(Gateway.Supervisor, Usage)
    assert Usage.today(id, :requests) == 10_000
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
