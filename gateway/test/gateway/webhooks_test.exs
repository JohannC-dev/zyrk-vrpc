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

          Enum.reduce_while(1..200, conn, fn _, conn ->
            case chunk(conn, chunk) do
              {:ok, conn} -> {:cont, conn}
              _ -> {:halt, conn}
            end
          end)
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
            {0x2002, 0x0A00, 0x0001, 0, 0, 0, 0, 1}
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
      started = System.monotonic_time(:millisecond)
      assert %{"status" => 200} = Deliver.run(message(base <> "/huge"), local())
      assert System.monotonic_time(:millisecond) - started < 1_000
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

    test "invalid URLs are reported, never fetched" do
      assert %{"error" => "invalid_url"} = Deliver.run(message("http://bot.example/h"))
      assert %{"error" => "invalid_url"} = Deliver.run(message("https://user@bot.example/h"))
    end
  end

  test "per-account rate limit" do
    Application.put_env(:gateway, :webhook_rate_per_sec, 5)
    on_exit(fn -> Application.delete_env(:gateway, :webhook_rate_per_sec) end)
    now = 1_000_000
    account = "rate-#{System.unique_integer([:positive])}"
    results = for _ <- 1..11, do: Worker.admit(account, now)
    assert Enum.count(results, &(&1 == :ok)) == 10
    assert {:error, retry} = List.last(results)
    assert retry > 0
    # Another account is not affected.
    assert :ok = Worker.admit(account <> "-other", now)
    # Tokens come back with time.
    assert :ok = Worker.admit(account, now + 1_000)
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
          messages = Agent.get_and_update(agent, fn queue -> {queue, []} end)
          if messages == [], do: Process.sleep(100)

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
    assert %{"waitMs" => 10_000, "max" => 64} = Jason.decode!(lease)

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

    # Bounded by the fake's 100 ms empty-lease sleep: the real funrun answers
    # a waiting lease as soon as a message is queued.
    median = latencies |> Enum.sort() |> Enum.at(10)
    IO.puts("gateway worker: lease answer to arrival, median #{div(median, 1000)} ms")
    assert median < 200_000
  end
end
