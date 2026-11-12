defmodule Gateway.ChannelsTest do
  use ExUnit.Case, async: false
  import Phoenix.ChannelTest
  @endpoint GatewayWeb.Endpoint
  @mint "78oUjGKTgHiFGqsKE4BiVdK6CPqB6nm7kZvWdpd2ka7E"
  @sol "So11111111111111111111111111111111111111112"

  defp socket_with_limit(limit) do
    key = Gateway.TestKeys.key("cccccccccccccccc", %{"subs" => limit})
    socket(GatewayWeb.StreamSocket, "key:" <> key.key_id, %{key: key})
  end

  test "trade joins respect zero and share the transport limit with signals" do
    assert {:error, %{reason: "too_many_subscriptions"}} =
             subscribe_and_join(
               socket_with_limit(0),
               GatewayWeb.TradesChannel,
               "trades:" <> @mint
             )

    socket = socket_with_limit(1)

    assert {:ok, _, trade} =
             subscribe_and_join(socket, GatewayWeb.TradesChannel, "trades:" <> @mint)

    assert {:ok, _, signals} = subscribe_and_join(socket, GatewayWeb.SignalsChannel, "signals")
    ref = push(signals, "subscribe", %{"scope" => "global", "threshold" => "1"})
    assert_reply(ref, :error, %{reason: :too_many_subscriptions})
    Process.unlink(trade.channel_pid)
    close(trade)
    ref = push(signals, "subscribe", %{"scope" => "global", "threshold" => "1"})
    assert_reply(ref, :ok, %{id: id})
    ref = push(signals, "unsubscribe", %{"id" => id})
    assert_reply(ref, :ok)
    ref = push(signals, "subscribe", %{"scope" => "global", "threshold" => "1"})
    assert_reply(ref, :ok, _)
  end

  test "global subscriptions each receive one signal for an event" do
    assert {:ok, _, signals} =
             subscribe_and_join(socket_with_limit(2), GatewayWeb.SignalsChannel, "signals")

    for _ <- 1..2 do
      ref = push(signals, "subscribe", %{"scope" => "global", "threshold" => "1"})
      assert_reply(ref, :ok, _)
    end

    {:ok, event} =
      Gateway.Event.parse(%{
        "publishSeq" => 1,
        "mint" => @mint,
        "quote" => %{"mint" => @sol, "raw" => "1000000000"},
        "cumulativeQuoteRawAfter" => "1000000000",
        "signalEligible" => true,
        "sinceCreationComplete" => true
      })

    Phoenix.PubSub.broadcast(Gateway.PubSub, "ops", {:op, event})
    assert_push("signal", %{"subscription" => first})
    assert_push("signal", %{"subscription" => second})
    assert first != second
    Phoenix.PubSub.broadcast(Gateway.PubSub, "ops", {:op, event})
    refute_push("signal", _, 50)
  end

  test "overlapping token and global subscriptions each fire once" do
    Application.put_env(:gateway, :rust_req_options,
      plug: fn conn ->
        conn
        |> Plug.Conn.put_resp_header("content-type", "application/json")
        |> Plug.Conn.put_resp_header("x-contract-version", "2")
        |> Plug.Conn.resp(
          200,
          Jason.encode!(%{"cumulativeRaw" => "0", "sinceCreation" => %{"complete" => true}})
        )
      end
    )

    Application.put_env(:gateway, :rust_url, "http://stub")
    on_exit(fn -> Application.delete_env(:gateway, :rust_req_options) end)

    assert {:ok, _, signals} =
             subscribe_and_join(socket_with_limit(2), GatewayWeb.SignalsChannel, "signals")

    ref = push(signals, "subscribe", %{"scope" => "token", "mint" => @mint, "threshold" => "1"})
    assert_reply(ref, :ok, %{id: token})
    ref = push(signals, "subscribe", %{"scope" => "global", "threshold" => "1"})
    assert_reply(ref, :ok, %{id: global})

    {:ok, event} =
      Gateway.Event.parse(%{
        "publishSeq" => 1,
        "mint" => @mint,
        "quote" => %{"mint" => @sol, "raw" => "1000000000"},
        "cumulativeQuoteRawAfter" => "1000000000",
        "signalEligible" => true,
        "sinceCreationComplete" => true
      })

    Phoenix.PubSub.broadcast(Gateway.PubSub, "ops", {:op, event})
    assert_push("signal", %{"subscription" => first})
    assert_push("signal", %{"subscription" => second})
    assert MapSet.new([first, second]) == MapSet.new([token, global])
    Phoenix.PubSub.broadcast(Gateway.PubSub, "ops", {:op, event})
    refute_push("signal", _, 50)
  end

  test "transport and channel exits release channel subscription tracking" do
    transport = spawn(fn -> Process.sleep(:infinity) end)
    socket = %{socket_with_limit(2) | transport_pid: transport}
    assert :ok = Gateway.Connections.open("channel-transport", transport, 1)

    assert {:ok, _, trade} =
             subscribe_and_join(socket, GatewayWeb.TradesChannel, "trades:" <> @mint)

    assert {:ok, _, signals} = subscribe_and_join(socket, GatewayWeb.SignalsChannel, "signals")
    assert :ok = Gateway.Connections.subscribe(transport, signals.channel_pid, 2)
    Process.unlink(trade.channel_pid)
    close(trade)
    assert %{subscriptions: %{^transport => subs}} = :sys.get_state(Gateway.Connections)
    refute Map.has_key?(subs, trade.channel_pid)
    assert Map.has_key?(subs, signals.channel_pid)
    Process.unlink(signals.channel_pid)
    Process.exit(transport, :kill)
    assert eventually_transport_removed(transport)
    close(signals)
  end

  defp eventually_transport_removed(transport, attempts \\ 1_000) do
    state = :sys.get_state(Gateway.Connections)

    cond do
      not Map.has_key?(state.connections, transport) and
        not Map.has_key?(state.subscriptions, transport) and
          not Map.has_key?(state.transports, transport) ->
        true

      attempts == 0 ->
        false

      true ->
        Process.sleep(5)
        eventually_transport_removed(transport, attempts - 1)
    end
  end
end
