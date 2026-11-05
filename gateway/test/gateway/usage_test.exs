defmodule Gateway.UsageTest do
  use ExUnit.Case, async: false
  alias Gateway.Usage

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

  defp assert_eventually(fun, attempts) do
    if fun.() do
      :ok
    else
      assert attempts > 0
      Process.sleep(10)
      assert_eventually(fun, attempts - 1)
    end
  end
end
