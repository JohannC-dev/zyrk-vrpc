defmodule Gateway.ConvexSyncTest do
  use ExUnit.Case, async: false
  alias Gateway.{ConvexSync, Keys}

  @id "0123456789abcdef"
  @raw "thk_" <> @id <> "_" <> String.duplicate("a", 64)

  # Faux backend Convex : chaque connexion WebSocket s'annonce au test, lui
  # relaie les messages du client et pousse ce que le test lui envoie.
  defmodule FakeConvex do
    @behaviour WebSock
    def init(test),
      do:
        (
          send(test, {:server, self()})
          {:ok, test}
        )

    def handle_in({json, opcode: :text}, test),
      do:
        (
          send(test, {:client, Jason.decode!(json)})
          {:ok, test}
        )

    def handle_info({:push, message}, test), do: {:push, {:text, Jason.encode!(message)}, test}
    def handle_info(:close, test), do: {:stop, :normal, {1000, "bye"}, test}
    def terminate(_, _), do: :ok
  end

  defmodule Router do
    def init(test), do: test

    def call(%{request_path: "/api/1.49.0/sync"} = conn, test),
      do: WebSockAdapter.upgrade(conn, FakeConvex, test, timeout: 60_000)

    def call(conn, _), do: Plug.Conn.send_resp(conn, 404, "")
  end

  setup do
    pem = Gateway.ConvexAuthTest.rsa_pem()

    {:ok, server} =
      Bandit.start_link(plug: {Router, self()}, port: 0, ip: :loopback, startup_log: false)

    {:ok, {_, port}} = ThousandIsland.listener_info(server)

    saved =
      for k <- [:convex_url, :gateway_jwt_private_key, :convex_inactivity_ms, :convex_backoff_ms],
          do: {k, Application.get_env(:gateway, k)}

    Application.put_env(:gateway, :convex_url, "http://127.0.0.1:#{port}")
    Application.put_env(:gateway, :gateway_jwt_private_key, pem)
    Application.put_env(:gateway, :convex_backoff_ms, 10)
    Keys.put_all([], System.system_time(:millisecond) - 3_600_000)

    on_exit(fn ->
      for {k, v} <- saved,
          do:
            if(v == nil,
              do: Application.delete_env(:gateway, k),
              else: Application.put_env(:gateway, k, v)
            )
    end)

    %{pem: pem}
  end

  defp snapshot(rpm) do
    %{
      type: "Transition",
      startVersion: %{querySet: 0, ts: "AAAAAAAAAAA=", identity: 0},
      endVersion: %{querySet: 1, ts: "AQAAAAAAAAA=", identity: 1},
      modifications: [
        %{
          type: "QueryUpdated",
          queryId: 0,
          logLines: [],
          journal: nil,
          # Convex sérialise v.number() en flottants.
          value: %{
            "version" => 1.0,
            "keys" => [
              %{
                "keyId" => @id,
                "hash" => Keys.hash(@raw),
                "status" => "active",
                "accountStatus" => "active",
                "limits" => %{"rpm" => rpm, "daily" => 1000.0, "ws" => 1.0, "subs" => 5.0},
                "usageDay" => Gateway.Usage.day(),
                "usageToday" => 0.0,
                "usageSessionToday" => 0.0
              }
            ]
          }
        }
      ]
    }
  end

  defp synced_at, do: :ets.lookup(:gateway_keys, :synced_at)

  test "handshake, snapshot, liveness, failure and reconnect" do
    start_supervised!(ConvexSync)
    assert_receive {:server, server}, 2_000

    assert_receive {:client,
                    %{
                      "type" => "Connect",
                      "connectionCount" => 0,
                      "lastCloseReason" => "InitialConnect"
                    }}

    assert_receive {:client,
                    %{
                      "type" => "Authenticate",
                      "tokenType" => "User",
                      "baseVersion" => 0,
                      "value" => jwt
                    }}

    assert [_, claims, _] = String.split(jwt, ".")
    assert %{"sub" => "gateway"} = claims |> Base.url_decode64!(padding: false) |> Jason.decode!()

    session = Gateway.Usage.session()
    day = Gateway.Usage.day()

    assert_receive {:client,
                    %{
                      "type" => "ModifyQuerySet",
                      "baseVersion" => 0,
                      "newVersion" => 1,
                      "modifications" => [
                        %{
                          "type" => "Add",
                          "queryId" => 0,
                          "udfPath" => "gateway:subscription",
                          "args" => [%{"sessionId" => ^session, "day" => ^day}]
                        }
                      ]
                    }}

    assert {:error, :auth_unavailable} = Keys.verify(@raw)
    send(server, {:push, snapshot(60.0)})
    wait(fn -> match?({:ok, _}, Keys.verify(@raw)) end)
    assert {:ok, %{limits: %{"rpm" => 60}}} = Keys.verify(@raw)
    assert %{live: true, connected: true} = ConvexSync.status()

    # Les pings serveur prolongent la fraîcheur.
    Keys.touch(System.system_time(:millisecond) - 200_000)
    [{_, before}] = synced_at()
    send(server, {:push, %{type: "Ping"}})

    wait(fn ->
      [{_, t}] = synced_at()
      t > before
    end)

    # Requête en échec : plus de preuve de vie.
    send(
      server,
      {:push,
       %{
         snapshot(60.0)
         | modifications: [
             %{type: "QueryFailed", queryId: 0, errorMessage: "unauthorized", logLines: []}
           ]
       }}
    )

    wait(fn -> ConvexSync.status().live == false end)
    [{_, frozen}] = synced_at()
    send(server, {:push, %{type: "Ping"}})
    Process.sleep(50)
    assert [{_, ^frozen}] = synced_at()

    # Fermeture côté serveur : reconnexion avec le compteur incrémenté.
    send(server, :close)
    assert_receive {:server, _}, 2_000

    assert_receive {:client,
                    %{"type" => "Connect", "connectionCount" => 1, "lastCloseReason" => reason}},
                   2_000

    assert is_binary(reason)
  end

  test "an inactive server triggers a reconnect" do
    Application.put_env(:gateway, :convex_inactivity_ms, 100)
    on_exit(fn -> Application.delete_env(:gateway, :convex_inactivity_ms) end)
    start_supervised!(ConvexSync)
    assert_receive {:server, _}, 2_000
    assert_receive {:server, _}, 2_000
    assert_receive {:client, %{"type" => "Connect", "lastCloseReason" => "InactiveServer"}}, 2_000
  end

  test "cancelled timer messages cannot affect the current connection" do
    pid = start_supervised!(ConvexSync)
    assert_receive {:server, server}, 2_000
    wait(fn -> ConvexSync.status().connected end)
    old_timer = :sys.get_state(pid).timers.inactivity
    send(server, {:push, %{type: "Ping"}})
    wait(fn -> :sys.get_state(pid).timers.inactivity != old_timer end)
    current = ConvexSync.status()

    send(pid, {:timeout, old_timer, :inactivity})
    assert ConvexSync.status() == current
    refute_receive {:server, _}, 100
  end

  test "rollover reopens the subscription with the current day and waits for a new snapshot" do
    pid = start_supervised!(ConvexSync)
    assert_receive {:server, server}, 2_000
    day = Gateway.Usage.day()

    assert_receive {:client,
                    %{
                      "type" => "ModifyQuerySet",
                      "modifications" => [%{"args" => [%{"day" => ^day}]}]
                    }},
                   2_000

    send(server, {:push, snapshot(60.0)})
    wait(fn -> ConvexSync.status().live end)
    timers = :sys.get_state(pid).timers

    send(pid, {:timeout, timers.rollover, :rollover})
    assert_receive {:server, next_server}, 2_000

    assert_receive {:client,
                    %{
                      "type" => "Connect",
                      "connectionCount" => 1,
                      "lastCloseReason" => "UsageDayChanged"
                    }},
                   2_000

    assert_receive {:client,
                    %{
                      "type" => "ModifyQuerySet",
                      "modifications" => [%{"args" => [%{"day" => ^day}]}]
                    }},
                   2_000

    refute ConvexSync.status().live

    for {message, ref} <- timers, do: send(pid, {:timeout, ref, message})
    send(next_server, {:push, %{type: "Ping"}})
    refute ConvexSync.status().live
    assert ConvexSync.status().connections == 2
    send(next_server, {:push, snapshot(120.0)})
    wait(fn -> ConvexSync.status().live end)
    assert {:ok, %{limits: %{"rpm" => 120}}} = Keys.verify(@raw)
  end

  defp wait(fun, tries \\ 1_000) do
    cond do
      fun.() -> :ok
      tries == 0 -> flunk("condition not met")
      true -> Process.sleep(10) && wait(fun, tries - 1)
    end
  end
end
