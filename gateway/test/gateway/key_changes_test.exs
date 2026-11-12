defmodule Gateway.KeyChangesTest do
  @moduledoc "What a key sync does to the open sockets of a key whose rights change."
  use ExUnit.Case, async: false
  import Phoenix.ChannelTest
  alias Gateway.Keys
  @endpoint GatewayWeb.Endpoint
  @mint "78oUjGKTgHiFGqsKE4BiVdK6CPqB6nm7kZvWdpd2ka7E"

  @a "aaaaaaaaaaaaaaa1"
  @b "aaaaaaaaaaaaaaa2"

  defp raw(id), do: "thk_" <> id <> "_" <> String.duplicate("f", 64)

  defp row(id, changes \\ %{}) do
    Map.merge(
      %{
        "keyId" => id,
        "hash" => Keys.hash(raw(id)),
        "status" => "active",
        "accountStatus" => "active",
        "accountId" => "acct-1",
        "functionsEnabled" => true,
        "limits" => %{"rpm" => 100, "daily" => 1000, "ws" => 3, "subs" => 5},
        "usageDay" => "2026-11-12",
        "usageToday" => 0,
        "accountUsageToday" => 0
      },
      changes
    )
  end

  defp limits(changes), do: %{"limits" => Map.merge(row(@a)["limits"], changes)}

  setup do
    Keys.put_all([row(@a), row(@b)])
    :ok
  end

  # A real `StreamSocket` transport, driven as the WebSocket process drives it.
  defp connect(id) do
    parent = self()

    pid =
      spawn(fn ->
        {:ok, state} =
          GatewayWeb.StreamSocket.connect(%{
            endpoint: GatewayWeb.Endpoint,
            transport: :websocket,
            options: [serializer: [{Phoenix.Socket.V2.JSONSerializer, "~> 2.0.0"}]],
            params: %{"api_key" => raw(id), "vsn" => "2.0.0"},
            connect_info: %{}
          })

        {:ok, state} = GatewayWeb.StreamSocket.init(state)
        send(parent, {:connected, self()})
        loop(parent, state)
      end)

    assert_receive {:connected, ^pid}
    pid
  end

  defp loop(parent, state) do
    receive do
      message ->
        case GatewayWeb.StreamSocket.handle_info(message, state) do
          {:stop, reason, _} -> send(parent, {:closed, self(), reason})
          {:ok, state} -> loop(parent, state)
          {:push, _, state} -> loop(parent, state)
        end
    end
  end

  test "a re-sync that changes no right closes nobody" do
    sockets = [connect(@a), connect(@a), connect(@b)]

    # Identical data, then usage counters, raised limits and Functions access:
    # none of them refuses or narrows a new connection.
    Keys.put_all([row(@a), row(@b)])
    Keys.put_all([row(@a, %{"usageToday" => 7, "accountUsageToday" => 9}), row(@b)])
    raised = limits(%{"ws" => 9, "subs" => 9, "rpm" => 1, "daily" => 1})
    Keys.put_all([row(@a, raised), row(@b)])
    Keys.put_all([row(@a, Map.put(raised, "functionsEnabled", false)), row(@b)])
    Keys.put_all([row(@a, raised), row(@b)])

    refute_receive {:closed, _, _}, 300
    for pid <- sockets, do: Process.exit(pid, :kill)
  end

  test "every change that would refuse a new connection closes the key's sockets only" do
    changes = [
      moved: row(@a, %{"accountId" => "acct-2"}),
      revoked: row(@a, %{"status" => "revoked"}),
      new_secret: row(@a, %{"hash" => String.duplicate("0", 64)}),
      account_suspended: row(@a, %{"accountStatus" => "suspended"}),
      # Convex leaves out revoked keys and the keys of disabled or deleted accounts.
      removed: nil
    ]

    for {change, new} <- changes do
      Keys.put_all([row(@a), row(@b)])
      a = connect(@a)
      b = connect(@b)
      Keys.put_all(Enum.reject([new, row(@b)], &is_nil/1))
      assert_receive {:closed, ^a, {:shutdown, :disconnected}}, 1_000, "#{change}"
      refute_receive {:closed, ^b, _}, 100, "#{change}"
      Process.exit(b, :kill)
    end
  end

  # The change lands between the socket's key check and its subscription to
  # the key's topic (or the broadcast is lost): its joins see it.
  test "a socket whose key changed since it connected cannot join, and is closed" do
    {:ok, key} = Keys.verify(raw(@a))
    socket = socket(GatewayWeb.StreamSocket, "key:" <> @a, %{key: key})

    for {change, new} <- [moved: row(@a, %{"accountId" => "acct-2"}), removed: nil] do
      Keys.put_all(Enum.reject([new, row(@b)], &is_nil/1))

      assert {:error, %{reason: "unauthorized"}} =
               subscribe_and_join(socket, GatewayWeb.TradesChannel, "trades:" <> @mint)

      assert {:error, %{reason: "unauthorized"}} =
               subscribe_and_join(socket, GatewayWeb.SignalsChannel, "signals")

      assert {:error, %{reason: "unauthorized"}} =
               subscribe_and_join(socket, GatewayWeb.FunctionsChannel, "functions")

      for _ <- 1..3,
          do:
            assert_receive(
              %Phoenix.Socket.Broadcast{event: "disconnect", topic: "key:" <> @a},
              1_000,
              "#{change}"
            )
    end
  end

  test "joins use the key's current rights" do
    {:ok, key} = Keys.verify(raw(@a))
    socket = socket(GatewayWeb.StreamSocket, "key:" <> @a, %{key: key})

    # Functions is a right of the key (as on the HTTP routes), even while
    # another key keeps it for the account.
    Keys.put_all([row(@a, %{"functionsEnabled" => false}), row(@b)])
    assert Keys.functions_enabled("acct-1") == {:ok, true}

    assert {:error, %{reason: "functions_disabled"}} =
             subscribe_and_join(socket, GatewayWeb.FunctionsChannel, "functions")

    # Raised limits apply to joins without a reconnect.
    Keys.put_all([row(@a, limits(%{"subs" => 6})), row(@b)])

    channels =
      for _ <- 1..6 do
        assert {:ok, _, channel} =
                 subscribe_and_join(socket, GatewayWeb.TradesChannel, "trades:" <> @mint)

        channel
      end

    assert {:error, %{reason: "too_many_subscriptions"}} =
             subscribe_and_join(socket, GatewayWeb.TradesChannel, "trades:" <> @mint)

    refute_received %Phoenix.Socket.Broadcast{}

    for channel <- channels do
      Process.unlink(channel.channel_pid)
      close(channel)
    end
  end

  # Holds `n` subscriptions on the connection `transport` (as `n` joins).
  defp hold(transport, n) do
    for _ <- 1..n//1 do
      owner = spawn(fn -> Process.sleep(:infinity) end)
      assert :ok = Gateway.Connections.subscribe(transport, owner, 100)
      owner
    end
  end

  test "a lowered ws limit closes only the newest connections beyond it" do
    Keys.put_all([row(@a, limits(%{"ws" => 5})), row(@b)])
    single = connect(@a)
    # 5 -> 4 with one connection: nothing to close.
    Keys.put_all([row(@a, limits(%{"ws" => 4})), row(@b)])
    refute_receive {:closed, ^single, _}, 200

    second = connect(@a)
    third = connect(@a)
    other = connect(@b)
    # 4 -> 1: the two newest go, the oldest stays and the other key is untouched.
    Keys.put_all([row(@a, limits(%{"ws" => 1})), row(@b)])
    assert_receive {:closed, ^third, {:shutdown, :disconnected}}, 1_000
    assert_receive {:closed, ^second, {:shutdown, :disconnected}}, 1_000
    refute_receive {:closed, _, _}, 200
    gone(second)
    gone(third)

    # The one left counts against the new limit: a new connection is refused
    # until it is gone.
    assert :error == try_connect(@a)
    Process.exit(single, :kill)
    gone(single)
    pid = connect(@a)
    for p <- [pid, other], do: Process.exit(p, :kill)
  end

  test "a lowered subs limit closes only the connections holding more than it" do
    within = connect(@a)
    hold(within, 5)
    # 5 -> 9: a connection takes 6; back to 5: the one opened under 5 and
    # holding 5 stays, the one holding 6 goes.
    Keys.put_all([row(@a, limits(%{"subs" => 9})), row(@b)])
    beyond = connect(@a)
    hold(beyond, 6)
    Keys.put_all([row(@a, limits(%{"subs" => 5})), row(@b)])
    assert_receive {:closed, ^beyond, {:shutdown, :disconnected}}, 1_000
    refute_receive {:closed, ^within, _}, 200

    # It goes on under the new limit: at 5, its next subscription is refused.
    assert {:error, :too_many_subscriptions} =
             Gateway.Connections.subscribe(within, spawn(fn -> :ok end), 100)

    # Lowered to what it holds: still within.
    Keys.put_all([row(@a, limits(%{"subs" => 5, "ws" => 2})), row(@b)])
    refute_receive {:closed, ^within, _}, 200
    Process.exit(within, :kill)
  end

  test "the limits of an admission are the key's current ones, even if the caller's are older" do
    pid = connect(@a)
    Keys.put_all([row(@a, limits(%{"subs" => 1})), row(@b)])
    # The caller read 100 (an older entry): the table's 1 applies.
    hold(pid, 1)

    assert {:error, :too_many_subscriptions} =
             Gateway.Connections.subscribe(pid, spawn(fn -> :ok end), 100)

    Process.exit(pid, :kill)
  end

  defp try_connect(id) do
    GatewayWeb.StreamSocket.connect(%{
      endpoint: GatewayWeb.Endpoint,
      transport: :websocket,
      options: [serializer: [{Phoenix.Socket.V2.JSONSerializer, "~> 2.0.0"}]],
      params: %{"api_key" => raw(id), "vsn" => "2.0.0"},
      connect_info: %{}
    })
    |> case do
      {:ok, _} -> :ok
      :error -> :error
    end
  end

  # The race: the socket checked its key, then a sync moved the key before
  # the socket was registered. Gateway.Connections is held so that the
  # connect stops right after its key check.
  test "a key changed during a socket's connect closes it, freeing the key's slot" do
    Keys.put_all([row(@a, limits(%{"ws" => 1})), row(@b)])
    parent = self()
    # No socket of the key left from an earlier test (its one slot).
    wait_until(fn -> :sys.get_state(Gateway.Connections).by_key[@a] == nil end)
    tracker = Process.whereis(Gateway.Connections)
    :sys.suspend(tracker)
    # Whatever happens below, the tracker is not left suspended for the
    # tests that follow.
    on_exit(fn -> :sys.resume(tracker) end)

    pid =
      spawn(fn ->
        {:ok, state} =
          GatewayWeb.StreamSocket.connect(%{
            endpoint: GatewayWeb.Endpoint,
            transport: :websocket,
            options: [serializer: [{Phoenix.Socket.V2.JSONSerializer, "~> 2.0.0"}]],
            params: %{"api_key" => raw(@a), "vsn" => "2.0.0"},
            connect_info: %{}
          })

        {:ok, state} = GatewayWeb.StreamSocket.init(state)
        send(parent, {:connected, self()})
        loop(parent, state)
      end)

    # The connect waits on its registration, after its key check.
    wait_until(fn ->
      {:messages, messages} = Process.info(tracker, :messages)
      Enum.any?(messages, &match?({:"$gen_call", {^pid, _}, {:open, @a, ^pid, _}}, &1))
    end)

    Keys.put_all([row(@a, Map.put(limits(%{"ws" => 1}), "accountId", "acct-2")), row(@b)])
    :sys.resume(tracker)
    assert_receive {:connected, ^pid}
    assert_receive {:closed, ^pid, {:shutdown, :disconnected}}, 1_000

    # Its slot is free: the key's own reconnection (ws = 1) gets in.
    gone(pid)
    other = connect(@a)
    Process.exit(other, :kill)
  end

  defp gone(pid) do
    ref = Process.monitor(pid)
    assert_receive {:DOWN, ^ref, _, _, _}
    # Gateway.Connections saw the same exit before this call.
    :sys.get_state(Gateway.Connections)
  end

  defp wait_until(fun, attempts \\ 400) do
    cond do
      fun.() -> :ok
      attempts == 0 -> flunk("condition not reached")
      true -> Process.sleep(5) && wait_until(fun, attempts - 1)
    end
  end

  test "a refused connect leaves no subscription and no registration" do
    for {change, rows} <- [
          revoked: [row(@a, %{"status" => "revoked"}), row(@b)],
          ws_full: [row(@a, limits(%{"ws" => 0})), row(@b)]
        ] do
      Keys.put_all(rows)
      assert :error == try_connect(@a), "#{change}"
      assert Registry.keys(Gateway.PubSub, self()) == [], "#{change}"
      refute Map.has_key?(:sys.get_state(Gateway.Connections).connections, self())
      # A broadcast between the subscription and the refusal is not left behind.
      Keys.put_all([row(@a), row(@b)])
      refute_received %Phoenix.Socket.Broadcast{}
    end

    assert :error == try_connect("not-a-key")
    assert Registry.keys(Gateway.PubSub, self()) == []
  end

  defmodule SeeTable do
    @moduledoc """
    A fastlane serializer: Phoenix calls `fastlane!/1` in the broadcasting
    process, at the broadcast, so it sees the key table as it is at that
    moment.
    """
    def fastlane!(%Phoenix.Socket.Broadcast{topic: "key:" <> id}) do
      {:table_at_cut, :ets.lookup(:gateway_keys, {:key, id})}
    end
  end

  test "the key table is written before the cut messages go out" do
    for {change, rows, expected} <- [
          {:moved, [row(@a, %{"accountId" => "acct-2"}), row(@b)], "acct-2"},
          {:removed, [row(@b)], nil}
        ] do
      Keys.put_all([row(@a), row(@b)])

      :ok =
        Phoenix.PubSub.subscribe(Gateway.PubSub, "key:" <> @a,
          metadata: {:fastlane, self(), SeeTable, []}
        )

      Keys.put_all(rows)
      assert_receive {:table_at_cut, seen}, 1_000, "#{change}"
      Phoenix.PubSub.unsubscribe(Gateway.PubSub, "key:" <> @a)

      case expected do
        nil -> assert seen == [], "#{change}"
        account -> assert [{_, %{account_id: ^account}}] = seen
      end
    end
  end

  test "signals subscriptions use the key's current limit" do
    Keys.put_all([row(@a, limits(%{"subs" => 1})), row(@b)])
    {:ok, key} = Keys.verify(raw(@a))
    socket = socket(GatewayWeb.StreamSocket, "key:" <> @a, %{key: key})
    {:ok, _, signals} = subscribe_and_join(socket, GatewayWeb.SignalsChannel, "signals")
    ref = push(signals, "subscribe", %{"scope" => "global", "threshold" => "1"})
    assert_reply(ref, :ok, %{id: _})
    ref = push(signals, "subscribe", %{"scope" => "global", "threshold" => "1"})
    assert_reply(ref, :error, %{reason: :too_many_subscriptions})

    # Raised: applies without a reconnect.
    Keys.put_all([row(@a, limits(%{"subs" => 2})), row(@b)])
    ref = push(signals, "subscribe", %{"scope" => "global", "threshold" => "1"})
    assert_reply(ref, :ok, %{id: _})

    # A key moved meanwhile: refused, and the socket is closed.
    Keys.put_all([row(@a, %{"accountId" => "acct-2"}), row(@b)])
    ref = push(signals, "subscribe", %{"scope" => "global", "threshold" => "1"})
    assert_reply(ref, :error, %{reason: :unauthorized})
    assert_receive %Phoenix.Socket.Broadcast{event: "disconnect"}
    Process.unlink(signals.channel_pid)
    close(signals)
  end
end
