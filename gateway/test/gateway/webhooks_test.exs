defmodule Gateway.WebhooksTest do
  use ExUnit.Case, async: false
  alias Gateway.Webhooks.{Deliver, Guard, Worker}

  defmodule Receiver do
    @behaviour Plug
    import Plug.Conn

    def init(test), do: test

    def call(conn, test) do
      {:ok, body, conn} = read_body(conn)
      send(test, {:received, conn.request_path, conn.req_headers, body})

      case conn.request_path do
        "/ok" ->
          send_resp(conn, 204, "")

        "/redirect" ->
          conn |> put_resp_header("location", "http://169.254.169.254/") |> send_resp(302, "")

        "/fail" ->
          send_resp(conn, 500, "no")

        "/busy" ->
          conn |> put_resp_header("retry-after", "7") |> send_resp(429, "")

        "/slow" ->
          Process.sleep(1_500)
          send_resp(conn, 200, "late")

        "/huge" ->
          conn = send_chunked(conn, 200)
          chunk = String.duplicate("x", 65_536)

          {conn, sent} =
            Enum.reduce_while(1..1_000, {conn, 0}, fn _, {conn, n} ->
              case chunk(conn, chunk) do
                {:ok, conn} -> {:cont, {conn, n + 1}}
                _ -> {:halt, {conn, n}}
              end
            end)

          send(test, {:huge_sent_bytes, sent * 65_536})
          conn
      end
    end
  end

  setup do
    {:ok, server} =
      Bandit.start_link(plug: {Receiver, self()}, port: 0, ip: :loopback, startup_log: false)

    {:ok, {_, port}} = ThousandIsland.listener_info(server)
    on_exit(fn -> Application.delete_env(:gateway, :webhook_blocked_cidrs) end)
    %{base: "http://127.0.0.1:#{port}"}
  end

  defp message(url, extra \\ %{}) do
    Map.merge(
      %{
        "id" => "wh_1",
        "account" => "acct",
        "attempt" => 1,
        "url" => url,
        "timeoutMs" => 1_000,
        "body" => ~s({"id":"wh_1"}),
        "headers" => %{"content-type" => "application/json", "x-zyrk-id" => "wh_1"}
      },
      extra
    )
  end

  # The local receiver is loopback: allowed only in these tests.
  defp local, do: [allow_http: true, allow: [{127, 0, 0, 1}]]

  # A receiver that accepts and never reads: a large body fills the socket
  # buffers, then the send blocks.
  defp deaf_server do
    {:ok, listen} =
      :gen_tcp.listen(0, [
        :binary,
        active: false,
        reuseaddr: true,
        ip: {127, 0, 0, 1},
        recbuf: 4096
      ])

    {:ok, port} = :inet.port(listen)
    test = self()

    pid =
      spawn(fn ->
        {:ok, socket} = :gen_tcp.accept(listen)
        send(test, :accepted)
        Process.sleep(:infinity)
        :gen_tcp.close(socket)
      end)

    on_exit(fn -> Process.exit(pid, :kill) end)
    "http://127.0.0.1:#{port}"
  end

  describe "guard" do
    test "refuses private, loopback, link-local, CGNAT, metadata and Docker addresses" do
      for ip <- [
            {10, 1, 2, 3},
            {127, 0, 0, 1},
            {169, 254, 169, 254},
            {100, 64, 0, 1},
            {172, 17, 0, 2},
            {172, 31, 255, 255},
            {192, 168, 1, 1},
            {0, 0, 0, 0},
            {224, 0, 0, 1},
            {255, 255, 255, 255},
            {0, 0, 0, 0, 0, 0, 0, 1},
            {0, 0, 0, 0, 0, 0, 0, 0},
            {0xFE80, 0, 0, 0, 0, 0, 0, 1},
            {0xFD00, 0xEC2, 0, 0, 0, 0, 0, 0x254},
            {0xFC00, 0, 0, 0, 0, 0, 0, 1},
            # ::ffff:10.0.0.1 and 64:ff9b::7f00:1 (NAT64 of 127.0.0.1)
            {0, 0, 0, 0, 0, 0xFFFF, 0x0A00, 0x0001},
            {0x64, 0xFF9B, 0, 0, 0, 0, 0x7F00, 0x0001},
            {0x2002, 0x0A00, 0x0001, 0, 0, 0, 0, 1},
            # 64:ff9b:1::/48, local-use NAT64 (RFC 8215)
            {0x64, 0xFF9B, 1, 0, 0, 0, 0x0A00, 1},
            {0x64, 0xFF9B, 1, 0xFFFF, 0, 0, 0x5DB8, 0xD822}
          ] do
        assert Guard.blocked?(ip), inspect(ip)
      end
    end

    test "allows public addresses" do
      for ip <- [
            {1, 1, 1, 1},
            {93, 184, 216, 34},
            {172, 32, 0, 1},
            {0x2606, 0x4700, 0, 0, 0, 0, 0, 0x1111}
          ] do
        refute Guard.blocked?(ip), inspect(ip)
      end
    end

    test "extra blocked ranges come from the configuration" do
      Application.put_env(:gateway, :webhook_blocked_cidrs, [{{203, 1, 0, 0}, 16}])
      assert Guard.blocked?({203, 1, 9, 9})
      refute Guard.blocked?({203, 2, 9, 9})
      # WEBHOOK_BLOCKED_CIDRS: our own public addresses, as text.
      Application.put_env(
        :gateway,
        :webhook_blocked_cidrs,
        "93.184.216.34, 198.18.0.0/15,2606:4700::/32"
      )

      assert Guard.blocked?({93, 184, 216, 34})
      refute Guard.blocked?({93, 184, 216, 35})
      assert Guard.blocked?({0x2606, 0x4700, 0, 0, 0, 0, 0, 0x1111})
      assert_raise ArgumentError, fn -> Guard.cidrs!("10.0.0.0/33") end
      assert_raise ArgumentError, fn -> Guard.cidrs!("not-an-ip") end
    end

    test "IPv4-mapped and IPv4-compatible IPv6 are refused even for public IPv4" do
      assert Guard.blocked?({0, 0, 0, 0, 0, 0xFFFF, 0x5DB8, 0xD822})
      assert Guard.blocked?({0, 0, 0, 0, 0, 0, 0x5DB8, 0xD822})
      refute Guard.blocked?({0x64, 0xFF9B, 0, 0, 0, 0, 0x5DB8, 0xD822})
    end

    test "only ports 443 and 8443, as funrun" do
      assert {:ok, %{port: 8443}} = Guard.parse("https://bot.example:8443/h")
      assert {:ok, %{port: 443}} = Guard.parse("https://bot.example:443/h")
      assert {:error, :invalid_url} = Guard.parse("https://bot.example:8080/h")
      assert {:error, :invalid_url} = Guard.parse("https://bot.example:22/h")
    end

    test "a host resolving to any blocked address is refused" do
      resolver = fn ~c"bot.example" -> [{93, 184, 216, 34}, {10, 0, 0, 5}] end
      assert {:error, :blocked_address} = Guard.resolve("bot.example", resolver)

      assert {:ok, {93, 184, 216, 34}} =
               Guard.resolve("bot.example", fn _ -> [{93, 184, 216, 34}] end)

      assert {:error, :dns_error} = Guard.resolve("nowhere.example", fn _ -> [] end)
      assert {:error, :blocked_address} = Guard.resolve("127.0.0.1", fn _ -> flunk("no DNS") end)
      assert {:error, :blocked_address} = Guard.resolve("[::1]", fn _ -> flunk("no DNS") end)
    end

    test "parse: https only, no user info" do
      assert {:ok, %{scheme: :https, host: "bot.example", port: 443, path: "/h?x=1"}} =
               Guard.parse("https://bot.example/h?x=1")

      assert {:error, :invalid_url} = Guard.parse("http://bot.example/h")
      assert {:ok, %{scheme: :http}} = Guard.parse("http://bot.example/h", true)
      assert {:error, :invalid_url} = Guard.parse("https://u:p@bot.example/h")
      assert {:error, :invalid_url} = Guard.parse("ftp://bot.example/h")
      # No IP literal over https (no certificate name for it).
      assert {:error, :invalid_url} = Guard.parse("https://93.184.216.34/h")
      assert {:error, :invalid_url} = Guard.parse("https://[2606:4700::1111]/h")
      assert {:ok, %{host: "127.0.0.1"}} = Guard.parse("http://127.0.0.1:9/h", true)
    end
  end

  describe "delivery" do
    test "posts the signed body and reports the status", %{base: base} do
      report = Deliver.run(message(base <> "/ok"), local())
      assert %{"id" => "wh_1", "attempt" => 1, "status" => 204, "latencyMs" => ms} = report
      assert is_integer(ms)
      assert_received {:received, "/ok", headers, ~s({"id":"wh_1"})}
      assert {"x-zyrk-id", "wh_1"} in headers
      assert {"host", "127.0.0.1:" <> _} = List.keyfind(headers, "host", 0)
    end

    test "loopback is refused without the test exemption", %{base: base} do
      assert %{"error" => "blocked_address"} =
               Deliver.run(message(base <> "/ok"), allow_http: true)

      refute_received {:received, _, _, _}
    end

    test "redirects are not followed", %{base: base} do
      assert %{"status" => 302, "error" => "redirect"} =
               Deliver.run(message(base <> "/redirect"), local())

      assert_received {:received, "/redirect", _, _}
      refute_received {:received, _, _, _}
    end

    test "500, 429 with Retry-After, timeouts", %{base: base} do
      assert %{"status" => 500} = Deliver.run(message(base <> "/fail"), local())

      assert %{"status" => 429, "retryAfterMs" => 7_000} =
               Deliver.run(message(base <> "/busy"), local())

      started = System.monotonic_time(:millisecond)
      assert %{"error" => "timeout"} = Deliver.run(message(base <> "/slow"), local())
      assert System.monotonic_time(:millisecond) - started < 1_400
    end

    test "the response read is capped", %{base: base} do
      assert %{"status" => 200} = Deliver.run(message(base <> "/huge"), local())
      # The connection was closed after the head: the server could not push
      # the 64 MiB, only what socket buffers absorbed.
      assert_receive {:huge_sent_bytes, bytes}, 10_000
      assert bytes < 32 * 1024 * 1024
    end

    test "DNS rebinding: one resolution per delivery, the socket goes to the checked address" do
      calls = :counters.new(1, [])

      resolver = fn ~c"bot.example" ->
        :counters.add(calls, 1, 1)
        if :counters.get(calls, 1) == 1, do: [{93, 184, 216, 34}], else: [{127, 0, 0, 1}]
      end

      test = self()

      connect = fn scheme, address, port, opts ->
        send(test, {:connect, scheme, address, port, opts[:hostname]})
        {:error, %Mint.TransportError{reason: :econnrefused}}
      end

      url = "https://bot.example/h"

      assert %{"error" => "connect_error"} =
               Deliver.run(message(url), resolver: resolver, connect: connect)

      assert_received {:connect, :https, {93, 184, 216, 34}, 443, "bot.example"}
      assert :counters.get(calls, 1) == 1
      # The name now points inside: refused before any connection.
      assert %{"error" => "blocked_address"} =
               Deliver.run(message(url), resolver: resolver, connect: connect)

      refute_received {:connect, _, _, _, _}
    end

    test "a receiver that stops reading cannot hold the send past the deadline" do
      base = deaf_server()
      body = String.duplicate("x", 32 * 1024 * 1024)
      started = System.monotonic_time(:millisecond)

      assert %{"error" => "timeout"} =
               Deliver.run(message(base <> "/h", %{"timeoutMs" => 500, "body" => body}), local())

      assert_received :accepted
      assert System.monotonic_time(:millisecond) - started < 1_500
    end

    test "a slow DNS answer is cut at the deadline" do
      resolver = fn _ ->
        Process.sleep(5_000)
        [{93, 184, 216, 34}]
      end

      started = System.monotonic_time(:millisecond)

      assert %{"error" => "timeout"} =
               Deliver.run(message("https://bot.example/h", %{"timeoutMs" => 300}),
                 resolver: resolver
               )

      assert System.monotonic_time(:millisecond) - started < 1_000
    end

    test "a delivery stuck anywhere is killed past its deadline" do
      test = self()

      connect = fn _, _, _, _ ->
        send(test, {:stuck, self()})
        Process.sleep(:infinity)
      end

      started = System.monotonic_time(:millisecond)

      report =
        Worker.deliver_bounded(
          message("https://bot.example/h", %{"timeoutMs" => 500}),
          resolver: fn _ -> [{93, 184, 216, 34}] end,
          connect: connect,
          kill_margin_ms: 200
        )

      assert %{"error" => "timeout", "id" => "wh_1"} = report
      assert System.monotonic_time(:millisecond) - started < 1_500
      # The connection attempt, when it was reached, is dead too.
      receive do
        {:stuck, pid} -> refute Process.alive?(pid)
      after
        100 -> :ok
      end
    end

    test "errors seen by the user do not tell connection and TLS failures apart" do
      for reason <- [
            :closed,
            :econnrefused,
            {:tls_alert, {:bad_certificate, ~c"x"}},
            {:options, :x}
          ] do
        connect = fn _, _, _, _ -> {:error, %Mint.TransportError{reason: reason}} end

        assert %{"error" => "connect_error"} =
                 Deliver.run(message("https://bot.example/h"),
                   resolver: fn _ -> [{93, 184, 216, 34}] end,
                   connect: connect
                 )
      end
    end

    test "invalid URLs are reported, never fetched" do
      assert %{"error" => "invalid_url"} = Deliver.run(message("http://bot.example/h"))
      assert %{"error" => "invalid_url"} = Deliver.run(message("https://user@bot.example/h"))
    end
  end

  test "per-account rate limit: a local counter per second" do
    Application.put_env(:gateway, :webhook_rate_per_sec, 5)
    on_exit(fn -> Application.delete_env(:gateway, :webhook_rate_per_sec) end)
    now = 1_000_000_250
    account = "rate-#{System.unique_integer([:positive])}"
    results = for _ <- 1..6, do: Worker.admit(account, now)
    assert Enum.count(results, &(&1 == :ok)) == 5
    assert {:error, 750} = List.last(results)
    # Another account is not affected.
    assert :ok = Worker.admit(account <> "-other", now)
    # The next second starts again.
    assert :ok = Worker.admit(account, now + 1_000)
  end

  test "rate rows: one per account or host, idle ones swept" do
    Worker.sweep(System.system_time(:millisecond) + 3_600_000)
    before = Worker.rows()
    account = "rows-#{System.unique_integer([:positive])}"
    # A thousand seconds of traffic: still one row for the account.
    for s <- 0..999, do: Worker.admit(account, 2_000_000_000_000 + s * 1_000)
    assert Worker.rows() == before + 1
    # Idle for a minute: dropped.
    Worker.sweep(2_000_000_000_000 + 999_000 + 61_000)
    assert Worker.rows() == before
  end

  test "per-host limit over all accounts" do
    Application.put_env(:gateway, :webhook_host_rate_per_sec, 3)
    on_exit(fn -> Application.delete_env(:gateway, :webhook_host_rate_per_sec) end)
    host = "victim-#{System.unique_integer([:positive])}.example"
    now = 1_000_000_100
    results = for i <- 1..4, do: Worker.admit_host(host, now + i)
    assert [:ok, :ok, :ok, {:error, _}] = results
    assert :ok = Worker.admit_host(host <> ".other", now)
  end

  defmodule EmptyFunrun do
    @behaviour Plug
    import Plug.Conn
    def init(test), do: test

    def call(conn, test) do
      {:ok, _, conn} = read_body(conn)
      send(test, {:lease, System.monotonic_time(:millisecond)})

      conn
      |> put_resp_content_type("application/json")
      |> send_resp(200, ~s({"messages":[]}))
    end
  end

  test "an empty lease answered at once waits a second before the next" do
    {:ok, funrun} =
      Bandit.start_link(plug: {EmptyFunrun, self()}, port: 0, ip: :loopback, startup_log: false)

    {:ok, {_, port}} = ThousandIsland.listener_info(funrun)
    Application.put_env(:gateway, :functions_url, "http://127.0.0.1:#{port}")
    Application.put_env(:gateway, :functions_token, String.duplicate("t", 32))

    on_exit(fn ->
      Application.delete_env(:gateway, :functions_url)
      Application.delete_env(:gateway, :functions_token)
    end)

    start_supervised!({Worker, local()})
    assert_receive {:lease, t1}, 3_000
    assert_receive {:lease, t2}, 3_000
    assert t2 - t1 >= 900
    # About one a second, never a busy loop.
    Process.sleep(2_000)
    leases = for {:lease, _} <- :erlang.process_info(self(), :messages) |> elem(1), do: 1
    assert length(leases) <= 3
  end

  defmodule FakeFunrun do
    @behaviour Plug
    import Plug.Conn

    def init(state), do: state

    def call(conn, {test, agent}) do
      {:ok, body, conn} = read_body(conn)
      send(test, {:funrun, conn.request_path, get_req_header(conn, "authorization"), body})

      case conn.request_path do
        "/internal/webhooks/lease" ->
          # A long poll, as funrun: answers once messages are queued (or
          # empty after 1.5 s).
          messages =
            Enum.find_value(1..150, [], fn _ ->
              # The test may be over (its agent gone): an empty answer.
              case (try do
                      Agent.get_and_update(agent, fn queue -> {queue, []} end)
                    catch
                      :exit, _ -> []
                    end) do
                [] ->
                  Process.sleep(10)
                  nil

                queue ->
                  queue
              end
            end)

          conn
          |> put_resp_content_type("application/json")
          |> send_resp(200, Jason.encode!(%{messages: messages}))

        "/internal/webhooks/result" ->
          conn
          |> put_resp_content_type("application/json")
          |> send_resp(200, ~s({"recorded":true}))
      end
    end
  end

  test "the worker leases from funrun, delivers and reports", %{base: base} do
    {:ok, agent} = Agent.start_link(fn -> [] end)

    {:ok, funrun} =
      Bandit.start_link(
        plug: {FakeFunrun, {self(), agent}},
        port: 0,
        ip: :loopback,
        startup_log: false
      )

    {:ok, {_, port}} = ThousandIsland.listener_info(funrun)
    Application.put_env(:gateway, :functions_url, "http://127.0.0.1:#{port}")
    Application.put_env(:gateway, :functions_token, String.duplicate("t", 32))

    on_exit(fn ->
      Application.delete_env(:gateway, :functions_url)
      Application.delete_env(:gateway, :functions_token)
    end)

    start_supervised!({Worker, local()})
    assert_receive {:funrun, "/internal/webhooks/lease", ["Bearer " <> _], lease}, 1_000
    assert %{"waitMs" => 10_000, "max" => 256, "maxSlow" => 32} = Jason.decode!(lease)

    latencies =
      for i <- 1..20 do
        sent = System.monotonic_time(:microsecond)
        Agent.update(agent, fn _ -> [message(base <> "/ok", %{"id" => "wh_#{i}"})] end)
        assert_receive {:received, "/ok", _, _}, 2_000
        arrived = System.monotonic_time(:microsecond)
        assert_receive {:funrun, "/internal/webhooks/result", _, result}, 2_000
        assert %{"id" => id, "status" => 204, "attempt" => 1} = Jason.decode!(result)
        assert id == "wh_#{i}"
        arrived - sent
      end

    # The fake answers a waiting lease within 10 ms of a message, as the
    # real funrun does at once.
    median = latencies |> Enum.sort() |> Enum.at(10)
    IO.puts("gateway worker: lease answer to arrival, median #{div(median, 1000)} ms")
    assert median < 200_000
  end

  test "slow accounts are held to their slots; healthy ones keep theirs", %{base: base} do
    {:ok, agent} = Agent.start_link(fn -> [] end)

    {:ok, funrun} =
      Bandit.start_link(
        plug: {FakeFunrun, {self(), agent}},
        port: 0,
        ip: :loopback,
        startup_log: false
      )

    {:ok, {_, port}} = ThousandIsland.listener_info(funrun)
    Application.put_env(:gateway, :functions_url, "http://127.0.0.1:#{port}")
    Application.put_env(:gateway, :functions_token, String.duplicate("t", 32))
    Application.put_env(:gateway, :webhook_slots, 8)
    Application.put_env(:gateway, :webhook_slow_slots, 2)

    on_exit(fn ->
      for k <- [:functions_url, :functions_token, :webhook_slots, :webhook_slow_slots],
          do: Application.delete_env(:gateway, k)
    end)

    start_supervised!({Worker, local()})
    assert_receive {:funrun, "/internal/webhooks/lease", _, first}, 1_000
    assert %{"max" => 8, "maxSlow" => 2} = Jason.decode!(first)

    slow =
      for i <- 1..2,
          do:
            message(base <> "/slow", %{"id" => "s#{i}", "account" => "slow#{i}", "slow" => true})

    Agent.update(agent, fn _ -> slow end)
    # While the two slow deliveries hang, the next lease offers no slow slot
    # and the six others to healthy accounts.
    lease =
      Enum.find_value(1..30, fn _ ->
        receive do
          {:funrun, "/internal/webhooks/lease", _, body} ->
            case Jason.decode!(body) do
              %{"maxSlow" => 0} = b -> b
              _ -> nil
            end
        after
          200 -> nil
        end
      end)

    assert %{"max" => 6, "maxSlow" => 0} = lease
    assert %{in_flight: 2, slow: 2} = GenServer.call(Worker, :stats)
    Agent.update(agent, fn _ -> [message(base <> "/ok", %{"id" => "h1", "account" => "h"})] end)
    assert_receive {:received, "/ok", _, _}, 2_000
    # The slow ones time out: their slots come back.
    for _ <- 1..3, do: assert_receive({:funrun, "/internal/webhooks/result", _, _}, 3_000)
    Process.sleep(100)
    assert %{in_flight: 0, slow: 0} = GenServer.call(Worker, :stats)
  end
end
