defmodule Gateway.ConnectionsTest do
  use ExUnit.Case, async: false
  alias Gateway.Connections

  test "subscriptions share a connection limit and release when owners exit" do
    transport = spawn(fn -> Process.sleep(:infinity) end)
    first = spawn(fn -> Process.sleep(:infinity) end)
    second = spawn(fn -> Process.sleep(:infinity) end)
    assert :ok = Connections.subscribe(transport, first, 1)
    assert {:error, :too_many_subscriptions} = Connections.subscribe(transport, second, 1)
    Process.exit(first, :kill)
    ref = Process.monitor(first)
    assert_receive {:DOWN, ^ref, :process, ^first, _}
    assert :ok = eventually_subscribe(transport, second)
    assert :ok = Connections.release(transport, second)
    assert :ok = Connections.subscribe(transport, second, 1)
    Process.exit(second, :kill)
    Process.exit(transport, :kill)
  end

  test "releasing the last subscription removes its monitor" do
    owner = spawn(fn -> Process.sleep(:infinity) end)
    transport = self()
    tracker = Process.whereis(Connections)
    {:monitors, before} = Process.info(tracker, :monitors)

    for _ <- 1..20 do
      assert :ok = Connections.subscribe(transport, owner, 1)
      assert :ok = Connections.release(transport, owner)
    end

    {:monitors, after_release} = Process.info(tracker, :monitors)
    assert after_release == before
    Process.exit(owner, :kill)
  end

  test "duplicate opens do not leak monitors and transport death releases all resources" do
    tracker = Process.whereis(Connections)
    {:monitors, before} = Process.info(tracker, :monitors)
    transport = spawn(fn -> Process.sleep(:infinity) end)
    owner = spawn(fn -> Process.sleep(:infinity) end)
    assert :ok = Connections.open("transport-test", transport, 2)
    assert {:error, :too_many_connections} = Connections.open("transport-test", transport, 2)
    assert :ok = Connections.subscribe(transport, owner, 2)
    Process.exit(transport, :kill)
    ref = Process.monitor(transport)
    assert_receive {:DOWN, ^ref, :process, ^transport, _}
    assert eventually_clean(tracker, before)
    Process.exit(owner, :kill)
  end

  defp eventually_clean(tracker, expected, attempts \\ 1_000)

  defp eventually_clean(tracker, expected, attempts) do
    {:monitors, monitors} = Process.info(tracker, :monitors)

    cond do
      monitors == expected ->
        true

      attempts == 0 ->
        false

      true ->
        Process.sleep(5)
        eventually_clean(tracker, expected, attempts - 1)
    end
  end

  defp eventually_subscribe(transport, owner, attempts \\ 1_000)

  defp eventually_subscribe(transport, owner, attempts) do
    case Connections.subscribe(transport, owner, 1) do
      :ok ->
        :ok

      error when attempts == 0 ->
        error

      _ ->
        Process.sleep(5)
        eventually_subscribe(transport, owner, attempts - 1)
    end
  end
end
