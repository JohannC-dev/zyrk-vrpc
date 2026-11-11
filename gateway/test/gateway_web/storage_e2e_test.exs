defmodule GatewayWeb.StorageE2ETest do
  @moduledoc """
  User storage through a real Bandit gateway (endpoint, parsers, router,
  streaming proxy) to a fake funrun on a real socket.
  """
  use ExUnit.Case, async: false
  alias Gateway.Keys

  @id "e2e0000000000001"
  @raw "thk_" <> @id <> "_" <> String.duplicate("c", 64)
  @token String.duplicate("t", 32)

  defmodule FakeFunrun do
    @moduledoc "Speaks funrun's `/v1/storage/*` on one key, in an ETS table."
    import Plug.Conn

    def init(opts), do: opts

    def call(conn, _opts) do
      account = conn |> get_req_header("x-functions-account") |> List.first()
      key = {account, conn.request_path}

      case {conn.method, :ets.lookup(:fake_funrun_store, key)} do
        {"GET", _} when conn.request_path == "/v1/storage/short/cut" ->
          # Half of the announced object, then the connection drops.
          conn =
            conn
            |> put_resp_header("content-type", "application/octet-stream")
            |> send_chunked(200)

          {:ok, _} = chunk(conn, :binary.copy("x", 300_000))
          Process.exit(self(), :kill)

        {"PUT", _} ->
          {body, conn} = read_all(conn, [])
          :ets.insert(:fake_funrun_store, {key, body, "e" <> Integer.to_string(byte_size(body))})
          send(:storage_e2e_test, {:stored, account, byte_size(body)})

          conn
          |> put_resp_content_type("application/json")
          |> send_resp(201, ~s({"size":#{byte_size(body)}}))

        {_, []} ->
          send_resp(conn, 404, ~s({"error":{"kind":"program","code":"not_found","message":"m"}}))

        {method, [{_, body, etag}]} when method in ["GET", "HEAD"] ->
          conn =
            conn
            |> put_resp_header("content-type", "application/octet-stream")
            |> put_resp_header("etag", ~s("#{etag}"))
            |> put_resp_header("accept-ranges", "bytes")

          quoted = ~s("#{etag}")

          case {get_req_header(conn, "if-none-match"), get_req_header(conn, "range")} do
            {[^quoted], _} ->
              send_resp(conn, 304, "")

            {_, ["bytes=" <> spec]} ->
              [from, to] = spec |> String.split("-") |> Enum.map(&String.to_integer/1)

              conn
              |> put_resp_header("content-range", "bytes #{from}-#{to}/#{byte_size(body)}")
              |> send_resp(206, binary_part(body, from, to - from + 1))

            _ ->
              send_resp(conn, 200, body)
          end
      end
    end

    defp read_all(conn, acc) do
      case read_body(conn, length: 1_048_576) do
        {:ok, data, conn} -> {IO.iodata_to_binary(Enum.reverse([data | acc])), conn}
        {:more, data, conn} -> read_all(conn, [data | acc])
      end
    end
  end

  defp port(server) do
    {:ok, {_ip, port}} = ThousandIsland.listener_info(server)
    port
  end

  setup do
    Process.register(self(), :storage_e2e_test)

    if :ets.whereis(:fake_funrun_store) == :undefined,
      do: :ets.new(:fake_funrun_store, [:named_table, :public])

    :ets.delete_all_objects(:fake_funrun_store)

    Keys.put_all([
      %{
        "keyId" => @id,
        "hash" => Keys.hash(@raw),
        "status" => "active",
        "accountStatus" => "active",
        "accountId" => "account-e2e",
        "functionsEnabled" => true,
        "limits" => %{"rpm" => 1000, "daily" => 10_000, "ws" => 1, "subs" => 5}
      }
    ])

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
      for key <- [:functions_token, :functions_url], do: Application.delete_env(:gateway, key)
    end)

    {:ok, base: "http://127.0.0.1:#{port(gateway)}/v1/functions/storage"}
  end

  defp request(method, url, opts \\ []) do
    Req.request!(
      [
        method: method,
        url: url,
        headers: [{"authorization", "Bearer " <> @raw}] ++ Keyword.get(opts, :headers, []),
        retry: false,
        raw: true,
        decode_body: false
      ] ++ Keyword.take(opts, [:body])
    )
  end

  test "a multi-MB PUT streams through, then GET, Range, HEAD and 304", %{base: base} do
    body = :crypto.strong_rand_bytes(5 * 1_048_576 + 3)
    url = base <> "/long/data/set.bin"

    put = request(:put, url, body: body, headers: [{"content-type", "application/octet-stream"}])
    assert put.status == 201
    size = byte_size(body)
    assert_receive {:stored, "account-e2e", ^size}

    got = request(:get, url)
    assert got.status == 200
    assert got.body == body
    assert Req.Response.get_header(got, "etag") == [~s("e#{size}")]

    part = request(:get, url, headers: [{"range", "bytes=10-19"}])
    assert part.status == 206
    assert part.body == binary_part(body, 10, 10)
    assert Req.Response.get_header(part, "content-range") == ["bytes 10-19/#{size}"]

    head = request(:head, url)
    assert head.status == 200
    assert head.body == ""
    assert Req.Response.get_header(head, "content-length") == [Integer.to_string(size)]

    cached = request(:get, url, headers: [{"if-none-match", ~s("e#{size}")}])
    assert cached.status == 304

    missing = request(:get, base <> "/long/nope")
    assert missing.status == 404
    assert %{"error" => %{"code" => "not_found"}} = Jason.decode!(missing.body)
  end

  test "a download cut by funrun is cut for the client, never a short file that looks whole",
       %{base: base} do
    result =
      Req.request(
        method: :get,
        url: base <> "/short/cut",
        headers: [{"authorization", "Bearer " <> @raw}],
        retry: false,
        raw: true,
        decode_body: false
      )

    # A complete-looking 200 with 300 000 bytes would be the bug.
    assert {:error, _} = result
  end
end
