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

  test "every change that would refuse or narrow a new connection closes the key's sockets only" do
    changes = [
      moved: row(@a, %{"accountId" => "acct-2"}),
      revoked: row(@a, %{"status" => "revoked"}),
      new_secret: row(@a, %{"hash" => String.duplicate("0", 64)}),
      account_suspended: row(@a, %{"accountStatus" => "suspended"}),
      ws_lowered: row(@a, limits(%{"ws" => 2})),
      subs_lowered: row(@a, limits(%{"subs" => 4})),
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

      assert {:error, %{reason: "functions_unavailable"}} =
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

    assert {:error, %{reason: "functions_unavailable"}} =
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
end
