defmodule Gateway.PriceSignalsTest do
  use ExUnit.Case, async: false
  import Phoenix.ChannelTest
  @endpoint GatewayWeb.Endpoint
  @mint "78oUjGKTgHiFGqsKE4BiVdK6CPqB6nm7kZvWdpd2ka7E"
  @price_rule %{
    "metric" => "price_variation",
    "scope" => "global",
    "mode" => "both",
    "factor" => 2,
    "durationMs" => 15_000
  }

  setup context do
    parent = self()

    server =
      start_supervised!(
        {Agent,
         fn ->
           %{
             head: 10,
             items: [],
             instance: "boot",
             down: false,
             block: false,
             release_fail: false,
             calls: []
           }
         end}
      )

    Application.put_env(:gateway, :rust_url, "http://stub")

    Application.put_env(:gateway, :rust_req_options,
      plug: fn conn ->
        state = Agent.get(server, & &1)

        {code, body} =
          case conn.request_path do
            "/internal/v1/price-signals/events" ->
              if state.down do
                {503, %{}}
              else
                params = Plug.Conn.fetch_query_params(conn).query_params
                after_seq = String.to_integer(params["after_seq"] || "0")

                {200,
                 %{
                   "instance" => state.instance,
                   "headSeq" => state.head,
                   "gap" => false,
                   "items" => Enum.filter(state.items, &(&1["publishSeq"] > after_seq)),
                   "rules" => [%{"ruleId" => "1", "state" => "ready", "epoch" => 0}]
                 }}
              end

            "/internal/v1/price-signals/leases/batch" ->
              {:ok, raw, _} = Plug.Conn.read_body(conn)
              leases = Jason.decode!(raw)["leases"]

              Agent.update(
                server,
                &%{&1 | calls: [Enum.map(leases, fn l -> l["id"] end) | &1.calls]}
              )

              # The binding cursor is fixed before this response is deliberately delayed.
              body = %{
                "results" =>
                  Enum.map(leases, fn l ->
                    %{
                      "id" => l["id"],
                      "status" => 200,
                      "body" => %{
                        "ruleId" => "1",
                        "instance" => state.instance,
                        "afterSeq" => state.head,
                        "leaseMs" => 60_000,
                        "status" => %{"ruleId" => "1", "state" => "warming_up", "epoch" => 0}
                      }
                    }
                  end)
              }

              if state.block do
                send(parent, {:blocked, self(), Enum.map(leases, & &1["id"])})

                receive do
                  :continue -> :ok
                end
              end

              {200, body}

            "/internal/v1/price-signals/leases/release" ->
              {:ok, raw, _} = Plug.Conn.read_body(conn)
              send(parent, {:released, Jason.decode!(raw)["ids"]})
              {if(state.release_fail, do: 503, else: 200), %{"released" => true}}
          end

        conn
        |> Plug.Conn.put_resp_header("content-type", "application/json")
        |> Plug.Conn.put_resp_header("x-contract-version", "2")
        |> Plug.Conn.resp(code, Jason.encode!(body))
      end
    )

    manager =
      start_supervised!({Gateway.PricePoller, round_ms: Map.get(context, :round_ms, 1000)})

    on_exit(fn -> Application.delete_env(:gateway, :rust_req_options) end)
    %{server: server, manager: manager}
  end

  defp event(seq) do
    point = fn t, n, q ->
      %{"timeMs" => t, "operationSeq" => n, "quoteRaw" => q, "tokenRaw" => "1000000"}
    end

    %{
      "type" => "signal",
      "publishSeq" => seq,
      "ruleId" => "1",
      "instance" => "boot",
      "metric" => "price_variation",
      "epoch" => 0,
      "series" => %{"mint" => @mint, "pool" => "pool-a"},
      "legs" => [
        %{
          "direction" => "rise",
          "proof" => %{
            "start" => point.(1000, 1, "1000000"),
            "end" => point.(2000, 2, "2000000"),
            "elapsedMs" => 1000
          }
        }
      ]
    }
  end

  defp socket_with_limit(limit) do
    key = Gateway.TestKeys.key("dddddddddddddddd", %{"subs" => limit})
    socket(GatewayWeb.StreamSocket, "key:" <> key.key_id, %{key: key})
  end

  defp subscribe_price(id) do
    {:ok, sub} = Gateway.PriceSignals.new(id, @price_rule)
    assert {:ok, _} = Gateway.PricePoller.subscribe(self(), sub)
    assert_receive {:price_reply, ^id, {:ok, _}}, 5_000
    assert_receive {:price_delivery, ^id, "status", %{"upstream" => "available"}}, 5_000
  end

  defp renew_now(manager) do
    :sys.replace_state(manager, fn s ->
      %{
        s
        | subs:
            Map.new(s.subs, fn {id, e} ->
              {id, %{e | due: System.monotonic_time(:millisecond)}}
            end)
      }
    end)

    send(manager, :tick)
  end

  defp append(server, items) do
    Agent.update(server, fn s ->
      %{s | head: List.last(items)["publishSeq"], items: s.items ++ items}
    end)
  end

  test "rules reject unsupported semantics instead of silently ignoring them" do
    assert {:ok, _} = Gateway.PriceSignals.new("a", @price_rule)

    for bad <- [
          %{"factor" => 1},
          %{"durationMs" => 14_999},
          %{"windowMs" => 10_000},
          %{"quote" => "USDC"},
          %{"mode" => "ordered"},
          %{"scope" => "token", "mint" => "bad"}
        ] do
      assert {:error, :invalid_price_rule} =
               Gateway.PriceSignals.new("a", Map.merge(@price_rule, bad))
    end
  end

  test "price and volume subscriptions share the connection quota" do
    {:ok, _, s} = subscribe_and_join(socket_with_limit(1), GatewayWeb.SignalsChannel, "signals")
    ref = push(s, "subscribe", @price_rule)
    assert_reply(ref, :ok, %{id: id, state: "warming_up"}, 5_000)
    ref = push(s, "subscribe", %{"scope" => "global", "threshold" => "1"})
    assert_reply(ref, :error, %{reason: :too_many_subscriptions})
    ref = push(s, "unsubscribe", %{"id" => id})
    assert_reply(ref, :ok)
    ref = push(s, "subscribe", %{"scope" => "global", "threshold" => "1"})
    assert_reply(ref, :ok, _)
  end

  # The renewal stays blocked while the test acts; a 1 s round deadline would kill it
  # first on a slow runner. Only the deadline test keeps the short round.
  @tag round_ms: 30_000
  test "slow renewal leaves volume delivery and unsubscribe responsive", %{
    server: server,
    manager: manager
  } do
    {:ok, _, socket} =
      subscribe_and_join(socket_with_limit(2), GatewayWeb.SignalsChannel, "signals")

    ref = push(socket, "subscribe", @price_rule)
    assert_reply(ref, :ok, %{id: price_id}, 5_000)
    ref = push(socket, "subscribe", %{"scope" => "global", "threshold" => "1"})
    assert_reply(ref, :ok, %{id: volume_id})
    Agent.update(server, &%{&1 | block: true})
    renew_now(manager)
    assert_receive {:blocked, worker, [^price_id]}, 5_000

    {:ok, op} =
      Gateway.Event.parse(%{
        "publishSeq" => 1,
        "mint" => @mint,
        "quote" => %{
          "mint" => "So11111111111111111111111111111111111111112",
          "raw" => "1000000000"
        },
        "cumulativeQuoteRawAfter" => "1000000000",
        "signalEligible" => true,
        "sinceCreationComplete" => true
      })

    Phoenix.PubSub.broadcast(Gateway.PubSub, "ops", {:op, op})
    assert_push("signal", %{"subscription" => ^volume_id}, 5_000)
    ref = push(socket, "unsubscribe", %{"id" => price_id})
    assert_reply(ref, :ok, %{}, 5_000)
    assert Process.alive?(worker)
    send(worker, :continue)
    assert_receive {:released, [^price_id]}, 5_000
  end

  # The renewal stays blocked while the test acts; a 1 s round deadline would kill it
  # first on a slow runner. Only the deadline test keeps the short round.
  @tag round_ms: 30_000
  test "regular renewal retains its cursor and delivers intervening events exactly once", %{
    server: server,
    manager: manager
  } do
    subscribe_price("a")
    Agent.update(server, &%{&1 | block: true})
    renew_now(manager)
    assert_receive {:blocked, worker, ["a"]}, 5_000
    append(server, [event(11)])
    send(worker, :continue)
    assert_receive {:price_delivery, "a", "signal", %{"publishSeq" => 11}}, 5_000
    refute_receive {:price_delivery, "a", "signal", _}, 350
    refute_receive {:price_delivery, "a", "status", %{"state" => "gap"}}, 10
  end

  # The renewal stays blocked while the test acts; a 1 s round deadline would kill it
  # first on a slow runner. Only the deadline test keeps the short round.
  @tag round_ms: 30_000
  test "recovery reports skipped interval before availability and preserves post-binding signals",
       %{server: server} do
    subscribe_price("a")
    Agent.update(server, &%{&1 | down: true})
    assert_receive {:price_delivery, "a", "status", %{"upstream" => "unavailable"}}, 5_000
    append(server, [event(11)])
    Agent.update(server, &%{&1 | down: false, block: true})
    assert_receive {:blocked, worker, ["a"]}, 5_000
    # This event is created after the cursor in the delayed renewal response.
    append(server, [event(12)])
    refute_receive {:price_delivery, "a", "status", %{"upstream" => "available"}}, 20
    send(worker, :continue)
    assert_receive {:price_delivery, "a", "status", first}, 5_000
    assert first["state"] == "gap"
    assert first["resumeAfterSeq"] == 11
    assert_receive {:price_delivery, "a", "status", %{"upstream" => "available"}}, 5_000
    assert_receive {:price_delivery, "a", "signal", %{"publishSeq" => 12}}, 5_000
    refute_receive {:price_delivery, "a", "signal", %{"publishSeq" => 11}}, 20
  end

  test "scoped gaps revoke only affected notifications", %{server: server} do
    subscribe_price("a")

    gap = %{
      "type" => "coverage_gap",
      "instance" => "boot",
      "publishSeq" => 12,
      "mint" => @mint,
      "epoch" => 1,
      "coverageSinceMs" => 3000
    }

    append(server, [Map.put(event(11), "invalidated", true), gap, event(13)])

    assert_receive {:price_delivery, "a", "status", %{"state" => "warming_up", "mint" => @mint}},
                   5_000

    assert_receive {:price_delivery, "a", "signal", %{"publishSeq" => 13}}, 5_000
    refute_receive {:price_delivery, "a", "signal", %{"publishSeq" => 11}}, 20
  end

  test "owner death releases leases asynchronously even when cleanup fails", %{
    server: server,
    manager: manager
  } do
    parent = self()

    owner =
      spawn(fn ->
        {:ok, sub} = Gateway.PriceSignals.new("owned", @price_rule)
        Gateway.PricePoller.subscribe(self(), sub)

        receive do
          {:price_reply, _, result} -> send(parent, {:owner_ready, result})
        end

        receive do
          :stop -> :ok
        end
      end)

    assert_receive {:owner_ready, {:ok, _}}, 5_000
    subscribe_price("remaining")
    Agent.update(server, &%{&1 | release_fail: true})
    send(owner, :stop)
    assert_receive {:released, ["owned"]}, 5_000
    append(server, [event(11)])
    assert_receive {:price_delivery, "remaining", "signal", _}, 5_000
    refute Map.has_key?(:sys.get_state(manager).subs, "owned")
  end

  test "round deadline kills slow renewals and cannot resurrect a removed subscription", %{
    server: server,
    manager: manager
  } do
    subscribe_price("a")
    Agent.update(server, &%{&1 | block: true})
    renew_now(manager)
    assert_receive {:blocked, worker, ["a"]}, 5_000
    ref = Process.monitor(worker)
    assert_receive {:price_delivery, "a", "status", %{"upstream" => "unavailable"}}, 5_000
    assert_receive {:DOWN, ^ref, :process, ^worker, _}, 5_000
    Gateway.PricePoller.unsubscribe(self(), "a")
    send(worker, :continue)
    assert_receive {:released, ["a"]}, 5_000
    refute Map.has_key?(:sys.get_state(manager).subs, "a")
    refute_receive {:price_delivery, "a", "status", %{"upstream" => "available"}}, 20
  end

  # The renewal stays blocked while the test acts; a 1 s round deadline would kill it
  # first on a slow runner. Only the deadline test keeps the short round.
  @tag round_ms: 30_000
  test "renewals use bounded concurrent batches", %{server: server, manager: manager} do
    subscribe_price("a")
    # A single burst larger than eight batches proves both the batch size and concurrency cap.
    Agent.update(server, &%{&1 | block: true})
    :sys.suspend(manager)

    for i <- 1..2304 do
      {:ok, sub} = Gateway.PriceSignals.new("batch-#{i}", @price_rule)
      Gateway.PricePoller.subscribe(self(), sub)
    end

    :sys.resume(manager)

    workers =
      for _ <- 1..8 do
        assert_receive {:blocked, worker, ids}, 5_000
        assert length(ids) <= 256
        worker
      end

    refute_receive {:blocked, _, _}, 50
    [first | rest] = workers
    send(first, :continue)
    assert_receive {:blocked, ninth, ids}, 5_000
    assert length(ids) <= 256
    for worker <- [ninth | rest], do: send(worker, :continue)
    assert_receive {:price_reply, "batch-2304", {:ok, _}}, 5_000
  end

  test "Rust restart during renewal causes an explicit recovery before new signals", %{
    server: server,
    manager: manager
  } do
    subscribe_price("a")
    Agent.update(server, &%{&1 | instance: "restarted", head: 0, items: []})
    renew_now(manager)
    assert_receive {:price_delivery, "a", "status", %{"upstream" => "unavailable"}}, 5_000

    assert_receive {:price_delivery, "a", "status",
                    %{"state" => "gap", "toInstance" => "restarted"}},
                   5_000

    assert_receive {:price_delivery, "a", "status", %{"upstream" => "available"}}, 5_000
    append(server, [Map.put(event(1), "instance", "restarted")])

    assert_receive {:price_delivery, "a", "signal",
                    %{"instance" => "restarted", "publishSeq" => 1}},
                   5_000
  end

  test "a restarted manager restores channel subscriptions with an explicit gap", %{
    server: server,
    manager: manager
  } do
    {:ok, _, socket} =
      subscribe_and_join(socket_with_limit(1), GatewayWeb.SignalsChannel, "signals")

    ref = push(socket, "subscribe", @price_rule)
    assert_reply(ref, :ok, %{id: id}, 5_000)
    assert_push("status", %{"upstream" => "available"}, 5_000)
    Process.exit(manager, :kill)
    assert_push("status", %{upstream: "unavailable", reason: "price_manager_restart"}, 5_000)
    assert_push("status", %{state: "gap", reason: "price_manager_restart"}, 5_000)
    assert_push("status", %{"upstream" => "available"}, 5_000)
    append(server, [event(11)])
    assert_push("signal", %{"subscription" => ^id, "publishSeq" => 11}, 5_000)
  end

  test "malformed and discontinuous pages are rejected" do
    body = %{
      "instance" => "boot",
      "headSeq" => 11,
      "gap" => false,
      "items" => [event(11)],
      "rules" => []
    }

    assert {:ok, _, _, _, _, _} = Gateway.PriceEvents.validate(body)
    bad = put_in(body, ["items", Access.at(0), "legs", Access.at(0), "proof", "elapsedMs"], -1)
    assert :error = Gateway.PriceEvents.validate(bad)
    assert Gateway.PriceEvents.valid_order?([event(11)], 10, 11)
    refute Gateway.PriceEvents.valid_order?([event(11), event(11)], 10, 11)
    refute Gateway.PriceEvents.valid_order?([], 10, 11)
    refute Gateway.PriceEvents.valid_order?([event(11)], 10, 12)
  end
end
