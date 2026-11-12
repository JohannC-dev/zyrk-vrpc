defmodule GatewayWeb.FunctionsWaitE2ETest do
  @moduledoc """
  Held reads of executions (`waitMs`) through a real Bandit gateway to a
  fake funrun on a real socket: the opt-in header, their own pool, the
  caps, the client leaving.
  """
  use ExUnit.Case, async: false
  alias Gateway.Keys

  @id "abcd000000000001"
  @raw "thk_" <> @id <> "_" <> String.duplicate("d", 64)
  @token String.duplicate("t", 32)

  defmodule FakeFunrun do
    @moduledoc """
    `GET /v1/executions/:id` and `POST /v1/executions/wait`. With
    `x-functions-wait` and a wait above 0 it holds the request until told
    (`{:release, body}`) or 3 s, and reports when the gateway closes the
    connection meanwhile. Always answers `x-functions-waited` when opted in.
    """
    import Plug.Conn

    def init(opts), do: opts

    def call(conn, _opts) do
      conn = fetch_query_params(conn)
      {:ok, raw, conn} = read_body(conn)
      opted_in = get_req_header(conn, "x-functions-wait") == ["1"]

      wait =
        case conn.method do
          "GET" -> conn.query_params["waitMs"]
          _ -> raw |> Jason.decode!() |> Map.get("waitMs") |> then(&(&1 && to_string(&1)))
        end

      test = :persistent_term.get({__MODULE__, :test})
      send(test, {:funrun, conn.method, conn.request_path, conn.query_params, opted_in, raw})

      body =
        if opted_in and wait not in [nil, "0"] do
          send(test, {:held, self()})
          hold(conn)
        else
          ~s({"id":"e1","status":"running"})
        end

      conn
      |> put_resp_content_type("application/json")
      |> then(&if(opted_in, do: put_resp_header(&1, "x-functions-waited", "1"), else: &1))
      |> send_resp(200, body)
    end

    defp hold(conn, waited \\ 0) do
      receive do
        {:release, body} -> body
      after
        50 ->
          %{transport: %{socket: socket}} = elem(conn.adapter, 1)

          case ThousandIsland.Socket.recv(socket, 0, 0) do
            {:error, :timeout} when waited < 3_000 ->
              hold(conn, waited + 50)

            {:error, :timeout} ->
              ~s({"id":"e1","status":"running"})

            {:error, _} ->
              send(:persistent_term.get({__MODULE__, :test}), :upstream_closed)
              Process.exit(self(), :kill)
          end
      end
    end
  end

  @other "abcd000000000002"

  defp rows(changes \\ %{}) do
    row = %{
      "keyId" => @id,
      "hash" => Keys.hash(@raw),
      "status" => "active",
      "accountStatus" => "active",
      "accountId" => "account-wait",
      "functionsEnabled" => true,
      "limits" => %{"rpm" => 1000, "daily" => 10_000, "ws" => 1, "subs" => 5}
    }

    other = %{row | "keyId" => @other, "accountId" => "account-other"}
    [Map.merge(row, changes), other]
  end

  @changes [
    moved: {%{"accountId" => "account-b"}, 409, "key_changed"},
    revoked: {:removed, 401, "invalid_key"},
    functions_off: {%{"functionsEnabled" => false}, 403, "functions_disabled"}
  ]

  defp change(:removed), do: Keys.put_all(tl(rows()))
  defp change(changes), do: Keys.put_all(rows(changes))

  defp port(server) do
    {:ok, {_ip, port}} = ThousandIsland.listener_info(server)
    port
  end

  setup do
    :persistent_term.put({FakeFunrun, :test}, self())

    Keys.put_all(rows())

    Gateway.RateLimit.forget(@id)

    funrun =
      start_supervised!({Bandit, plug: FakeFunrun, port: 0, ip: :loopback, startup_log: false},
        id: :funrun
      )

    gateway =
      start_supervised!(
        {Bandit, plug: GatewayWeb.Endpoint, port: 0, ip: :loopback, startup_log: false},
        id: :gateway
      )

    Application.put_env(:gateway, :functions_token, @token)
    Application.put_env(:gateway, :functions_url, "http://127.0.0.1:#{port(funrun)}")
    Application.delete_env(:gateway, :functions_req_options)

    on_exit(fn ->
      for key <- [
            :functions_token,
            :functions_url,
            :functions_req_options,
            :functions_wait_max_held,
            :functions_wait_max_held_per_account
          ],
          do: Application.delete_env(:gateway, key)
    end)

    {:ok, base: "http://127.0.0.1:#{port(gateway)}/v1/functions", port: port(gateway)}
  end

  defp call(method, url, body \\ nil) do
    Req.request!(
      [
        method: method,
        url: url,
        headers: [{"authorization", "Bearer " <> @raw}],
        retry: false,
        receive_timeout: 10_000
      ] ++ if(body, do: [json: body], else: [])
    )
  end

  defp async_call(method, url, body \\ nil) do
    Task.async(fn -> call(method, url, body) end)
  end

  defp until_held(n) do
    Enum.reduce_while(1..200, nil, fn _, _ ->
      if Gateway.FunctionsWait.held() == n,
        do: {:halt, :ok},
        else: Process.sleep(5) && {:cont, nil}
    end) || flunk("expected #{n} held, got #{Gateway.FunctionsWait.held()}")
  end

  test "a held read: opted in, waited passed through, one request of the quota", %{base: base} do
    before = Gateway.Usage.today(@id, :requests)
    held = async_call(:get, base <> "/executions/e1?waitMs=5000")
    assert_receive {:funrun, "GET", "/v1/executions/e1", %{"waitMs" => "5000"}, true, _}
    assert_receive {:held, pid}
    assert Gateway.FunctionsWait.held() == 1
    send(pid, {:release, ~s({"id":"e1","status":"succeeded","result":1})})
    response = Task.await(held)
    assert response.status == 200
    assert response.body["status"] == "succeeded"
    assert Req.Response.get_header(response, "x-functions-waited") == ["1"]
    assert Gateway.Usage.today(@id, :requests) == before + 1
    until_held(0)

    # The multi-id read: body forwarded, opted in.
    held = async_call(:post, base <> "/executions/wait", %{ids: ["e1"], waitMs: 5000})
    assert_receive {:funrun, "POST", "/v1/executions/wait", _, true, raw}
    assert Jason.decode!(raw) == %{"ids" => ["e1"], "waitMs" => 5000}
    assert_receive {:held, pid}
    send(pid, {:release, ~s({"executions":[],"waited":true})})
    assert Task.await(held).body == %{"executions" => [], "waited" => true}
  end

  test "without waitMs nothing changes; waitMs=0 opts in without a slot", %{base: base} do
    plain = call(:get, base <> "/executions/e1")
    assert_receive {:funrun, "GET", "/v1/executions/e1", params, false, _}
    assert params == %{}
    assert Req.Response.get_header(plain, "x-functions-waited") == []
    probe = call(:get, base <> "/executions/e1?waitMs=0")
    assert_receive {:funrun, "GET", "/v1/executions/e1", %{"waitMs" => "0"}, true, _}
    assert Req.Response.get_header(probe, "x-functions-waited") == ["1"]
    refute_received {:held, _}
    assert Gateway.FunctionsWait.held() == 0
    # Not a number: an ordinary read, the parameter dropped.
    call(:get, base <> "/executions/e1?waitMs=soon")
    assert_receive {:funrun, "GET", "/v1/executions/e1", params, false, _}
    assert params == %{}
  end

  test "over a cap the read is an ordinary one, answered at once", %{base: base} do
    Application.put_env(:gateway, :functions_wait_max_held_per_account, 1)
    first = async_call(:get, base <> "/executions/e1?waitMs=5000")
    assert_receive {:held, pid}
    started = System.monotonic_time(:millisecond)
    second = call(:get, base <> "/executions/e1?waitMs=5000")
    assert System.monotonic_time(:millisecond) - started < 1_000
    assert second.status == 200
    assert Req.Response.get_header(second, "x-functions-waited") == []
    assert_receive {:funrun, "GET", _, _, true, _}
    assert_receive {:funrun, "GET", _, params, false, _}
    assert params == %{}
    multi = call(:post, base <> "/executions/wait", %{ids: ["e1"], waitMs: 5000})
    assert_receive {:funrun, "POST", _, _, false, _}
    assert Req.Response.get_header(multi, "x-functions-waited") == []
    # Global cap.
    Application.put_env(:gateway, :functions_wait_max_held_per_account, 4)
    Application.put_env(:gateway, :functions_wait_max_held, 1)
    call(:get, base <> "/executions/e1?waitMs=5000")
    assert_receive {:funrun, "GET", _, _, false, _}
    send(pid, {:release, ~s({"id":"e1","status":"succeeded"})})
    assert Task.await(first).status == 200
    until_held(0)
  end

  test "held reads never delay an ordinary proxied call", %{base: base} do
    # Ordinary calls on a pool of 2: held reads on it would block them.
    start_supervised!({Finch, name: __MODULE__.Small, pools: %{default: [size: 2]}})
    Application.put_env(:gateway, :functions_req_options, finch: [name: __MODULE__.Small])

    held =
      for _ <- 1..4 do
        task = async_call(:get, base <> "/executions/e1?waitMs=5000")
        assert_receive {:held, pid}, 2_000
        {task, pid}
      end

    assert Gateway.FunctionsWait.held() == 4

    for _ <- 1..3 do
      started = System.monotonic_time(:millisecond)
      assert call(:get, base <> "/executions/e1").status == 200
      assert System.monotonic_time(:millisecond) - started < 300
    end

    for {task, pid} <- held do
      send(pid, {:release, ~s({"id":"e1","status":"succeeded"})})
      assert Task.await(task).status == 200
    end
  end

  test "a client that leaves closes its held request upstream", %{port: port} do
    {:ok, socket} = :gen_tcp.connect(~c"127.0.0.1", port, [:binary, active: false])

    :ok =
      :gen_tcp.send(
        socket,
        "GET /v1/functions/executions/e1?waitMs=5000 HTTP/1.1\r\nhost: x\r\n" <>
          "authorization: Bearer #{@raw}\r\n\r\n"
      )

    assert_receive {:held, _}, 2_000
    assert Gateway.FunctionsWait.held() == 1
    left = System.monotonic_time(:millisecond)
    :gen_tcp.close(socket)
    assert_receive :upstream_closed, 1_500
    assert System.monotonic_time(:millisecond) - left < 1_000
    until_held(0)
  end

  test "a held read whose key changes ends within a check, refused, its upstream closed",
       %{base: base} do
    for {change, {changes, status, code}} <- @changes do
      Keys.put_all(rows())
      held = async_call(:get, base <> "/executions/e1?waitMs=5000")
      assert_receive {:held, _}
      changed = System.monotonic_time(:millisecond)
      change(changes)
      response = Task.await(held)
      # One client check (200 ms) after the change, not the 5 s wait.
      assert System.monotonic_time(:millisecond) - changed < 1_000, "#{change}"
      assert response.status == status, "#{change}"
      assert response.body == %{"error" => code}
      assert Req.Response.get_header(response, "x-functions-waited") == []
      assert_receive :upstream_closed, 1_500
      until_held(0)
    end
  end

  test "an answer that arrives after the key changed is refused", %{base: base} do
    for {change, {changes, status, code}} <- @changes do
      Keys.put_all(rows())
      held = async_call(:post, base <> "/executions/wait", %{ids: ["e1"], waitMs: 5000})
      assert_receive {:held, pid}
      change(changes)
      # Before the next client check: only the check of the answer sees it.
      send(pid, {:release, ~s({"executions":[{"id":"e1","status":"succeeded"}]})})
      response = Task.await(held)
      assert response.status == status, "#{change}"
      assert response.body == %{"error" => code}
      until_held(0)
    end

    # A plain (not held) call too.
    Keys.put_all(rows())

    Application.put_env(:gateway, :functions_req_options,
      plug: fn conn ->
        Keys.put_all(rows(%{"accountId" => "account-b"}))
        conn |> Plug.Conn.put_resp_content_type("application/json") |> Plug.Conn.resp(200, "{}")
      end
    )

    response = call(:get, base <> "/executions/e1")
    assert response.status == 409
    assert response.body == %{"error" => "key_changed"}
  end

  test "a sync that changes nothing for the key leaves its held read alone", %{base: base} do
    held = async_call(:get, base <> "/executions/e1?waitMs=5000")
    assert_receive {:held, pid}
    Keys.put_all(rows())
    Keys.put_all(rows(%{"usageDay" => "2026-11-12", "usageToday" => 4}))
    # Another key revoked.
    Keys.put_all([hd(rows())])
    # Two client checks go by.
    Process.sleep(450)
    send(pid, {:release, ~s({"id":"e1","status":"succeeded"})})
    response = Task.await(held)
    assert response.status == 200
    assert response.body["status"] == "succeeded"
    refute_received :upstream_closed
  end
end
