defmodule GatewayWeb.FunctionsQueryE2ETest do
  @moduledoc """
  The query of a functions route reaches funrun as the client sent it:
  through a real Bandit gateway to a fake funrun on a real socket, raw
  request lines in, the raw query string funrun received out. Brackets,
  repeated keys, percent-encoding, empty values, a long query, on every
  route that forwards one; a query Plug cannot decode is a 400, never a
  500, and costs nothing.
  """
  use ExUnit.Case, async: false
  alias Gateway.Keys

  @id "abcd000000000002"
  @raw "thk_" <> @id <> "_" <> String.duplicate("e", 64)
  @token String.duplicate("t", 32)
  @mint "3pc8Smp5Cg6xbAPe4NfBhQgE6dJe77DTFBJEJPiRpump"

  defmodule FakeFunrun do
    @moduledoc "Reports the path and the raw query string of each request, answers `{}`."
    import Plug.Conn

    def init(opts), do: opts

    def call(conn, _opts) do
      send(
        :persistent_term.get({__MODULE__, :test}),
        {:funrun, conn.request_path, conn.query_string,
         get_req_header(conn, "x-functions-wait") == ["1"]}
      )

      conn |> put_resp_content_type("application/json") |> send_resp(200, "{}")
    end
  end

  defp port(server) do
    {:ok, {_ip, port}} = ThousandIsland.listener_info(server)
    port
  end

  setup do
    :persistent_term.put({FakeFunrun, :test}, self())

    Keys.put_all([
      %{
        "keyId" => @id,
        "hash" => Keys.hash(@raw),
        "status" => "active",
        "accountStatus" => "active",
        "accountId" => "account-query",
        "functionsEnabled" => true,
        "limits" => %{"ws" => 1, "subs" => 5}
      }
    ])

    Gateway.RateLimit.reset()
    # Many requests in a few ms: not what this test checks (30/s in production).
    Application.put_env(:gateway, :rate_per_second, 100_000)
    on_exit(fn -> Application.delete_env(:gateway, :rate_per_second) end)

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
      for key <- [:functions_token, :functions_url, :functions_req_options],
          do: Application.delete_env(:gateway, key)
    end)

    {:ok, port: port(gateway)}
  end

  # `GET <target>` sent byte for byte; the status of the answer.
  defp get(port, target) do
    {:ok, socket} = :gen_tcp.connect({127, 0, 0, 1}, port, [:binary, active: false])

    :ok =
      :gen_tcp.send(
        socket,
        "GET #{target} HTTP/1.1\r\nhost: x\r\nauthorization: Bearer #{@raw}\r\n" <>
          "connection: close\r\n\r\n"
      )

    answer = read_all(socket, "")
    :gen_tcp.close(socket)
    ["HTTP/1.1 " <> <<status::binary-size(3)>> <> _ | _] = String.split(answer, "\r\n")
    String.to_integer(status)
  end

  defp read_all(socket, acc) do
    case :gen_tcp.recv(socket, 0, 10_000) do
      {:ok, data} -> read_all(socket, acc <> data)
      {:error, _} -> acc
    end
  end

  # Every route that forwards a query: the data routes, exported hours, a
  # plain proxied read, a read of an execution held (`waitMs=0`: forwarded
  # as is) or not.
  @routes [
    {"/v1/functions/totals/#{@mint}", "/v1/totals/#{@mint}"},
    {"/v1/functions/info/#{@mint}", "/v1/info/#{@mint}"},
    {"/v1/functions/volume/search", "/v1/volume/search"},
    {"/v1/functions/history/token/#{@mint}", "/v1/history/token/#{@mint}"},
    {"/v1/functions/executions", "/v1/executions"},
    {"/v1/functions/executions/e1", "/v1/executions/e1"}
  ]

  @queries [
    "x[]=1&a[b]=2&a[c][]=3",
    "k=1&k=2&k=",
    "cursor=a%2Bb%26c+d&since=60&%E2%82%AC=%F0%9F%98%80&s=%25",
    "a=&b&=c&&d=1",
    "x[=1&y]=2&[]=3",
    "since=60&until=3660&pad=" <> String.duplicate("a%2B", 1500)
  ]

  test "the query reaches funrun as the client sent it, on every route", %{port: port} do
    before = Gateway.Usage.today(@id, :requests)

    for {path, upstream} <- @routes, query <- @queries do
      assert get(port, path <> "?" <> query) == 200, "#{path}?#{query}"
      assert_receive {:funrun, ^upstream, ^query, _}, 5_000
    end

    # No query: none.
    for {path, upstream} <- @routes do
      assert get(port, path) == 200
      assert_receive {:funrun, ^upstream, "", _}, 5_000
    end

    assert Gateway.Usage.today(@id, :requests) == before + length(@routes) * 7
  end

  test "bytes no URL may hold are percent-encoded, nothing else changes", %{port: port} do
    get(port, "/v1/functions/volume/search?q={\"a\"}&r=|^`&s=%zz&t=%&u=%4")
    assert_receive {:funrun, "/v1/volume/search", query, _}, 5_000
    assert query == "q=%7B%22a%22%7D&r=%7C%5E%60&s=%25zz&t=%25&u=%254"
  end

  test "held reads: waitMs forwarded with the rest, or dropped from it alone", %{port: port} do
    # A held read with nothing to hold: opted in, the query as sent.
    get(port, "/v1/functions/executions/e1?x[]=1&waitMs=0&k=1&k=2")
    assert_receive {:funrun, "/v1/executions/e1", "x[]=1&waitMs=0&k=1&k=2", true}, 5_000
    # Not a number (the last `waitMs`, as Plug reads keys): an ordinary
    # read, every waitMs dropped, the rest kept.
    get(port, "/v1/functions/executions/e1?x[]=1&waitMs=2&a=&wait%4Ds=soon&waitMsx=3")
    assert_receive {:funrun, "/v1/executions/e1", "x[]=1&a=&waitMsx=3", false}, 5_000
  end

  test "an invalid query is never a 500", %{port: port} do
    for {path, _} <- @routes,
        query <- ["x[]=1", "a=%zz", "%E0=1", "a=%", "a=%C3%28", "a[b]=1&a[]=2&a=3", "[[[=1"] do
      before = Gateway.Usage.today(@id, :requests)
      status = get(port, path <> "?" <> query)
      assert status in [200, 400], "#{path}?#{query}: #{status}"

      if status == 200 do
        assert_receive({:funrun, _, _, _}, 5_000)
      else
        # Refused by Plug before the key is read: funrun never called, the
        # request not counted.
        assert Gateway.Usage.today(@id, :requests) == before
      end
    end

    refute_received {:funrun, _, _, _}
  end
end
