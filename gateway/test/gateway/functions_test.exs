defmodule Gateway.FunctionsTest do
  use ExUnit.Case, async: false
  import Plug.Test
  import Plug.Conn
  alias Gateway.Keys

  @id "fedcba9876543210"
  @raw "thk_" <> @id <> "_" <> String.duplicate("b", 64)
  @token String.duplicate("t", 32)

  defp snapshot(enabled) do
    [
      %{
        "keyId" => @id,
        "hash" => Keys.hash(@raw),
        "status" => "active",
        "accountStatus" => "active",
        "accountId" => "account1",
        "functionsEnabled" => enabled,
        "limits" => %{"ws" => 1, "subs" => 5}
      }
    ]
  end

  setup do
    Keys.put_all(snapshot(true))
    Gateway.RateLimit.reset()
    Application.put_env(:gateway, :functions_token, @token)
    Application.put_env(:gateway, :functions_url, "http://runtime")

    on_exit(fn ->
      for key <- [:functions_token, :functions_url, :functions_req_options],
          do: Application.delete_env(:gateway, key)
    end)

    :ok
  end

  test "flag changes and stale authorization deny background executions" do
    assert {:ok, true} = Keys.functions_enabled("account1")
    assert {:ok, false} = Keys.functions_enabled("another")
    Keys.put_all(snapshot(false))
    assert {:ok, false} = Keys.functions_enabled("account1")
    Keys.put_all(snapshot(true), System.system_time(:millisecond) - 3_600_000)
    assert {:error, :auth_unavailable} = Keys.functions_enabled("account1")
  end

  test "private account endpoint requires the runtime secret" do
    opts = GatewayWeb.Router.init([])
    denied = conn(:get, "/internal/functions/accounts/account1") |> GatewayWeb.Router.call(opts)
    assert denied.status == 401

    allowed =
      conn(:get, "/internal/functions/accounts/account1")
      |> put_req_header("authorization", "Bearer " <> @token)
      |> GatewayWeb.Router.call(opts)

    assert Jason.decode!(allowed.resp_body) == %{"enabled" => true}
  end

  test "the account endpoint follows the account's keys" do
    other = "0123012301230123"

    second = %{
      hd(snapshot(false))
      | "keyId" => other,
        "hash" => Keys.hash(other),
        "functionsEnabled" => true
    }

    opts = GatewayWeb.Router.init([])

    enabled = fn account ->
      conn(:get, "/internal/functions/accounts/" <> account)
      |> put_req_header("authorization", "Bearer " <> @token)
      |> GatewayWeb.Router.call(opts)
      |> Map.fetch!(:resp_body)
      |> Jason.decode!()
    end

    # Enabled through its second key only, then not at all.
    Keys.put_all(snapshot(false) ++ [second])
    assert enabled.("account1") == %{"enabled" => true}
    assert enabled.("another") == %{"enabled" => false}
    Keys.put_all(snapshot(false))
    assert enabled.("account1") == %{"enabled" => false}
  end

  test "public proxy replaces caller account and authorization headers" do
    Application.put_env(:gateway, :functions_req_options,
      plug: fn req ->
        assert get_req_header(req, "x-functions-account") == ["account1"]
        assert get_req_header(req, "authorization") == ["Bearer " <> @token]
        assert req.request_path == "/v1/programs"
        req |> put_resp_content_type("application/json") |> resp(200, "[]")
      end
    )

    result =
      conn(:get, "/v1/functions/programs")
      |> put_req_header("authorization", "Bearer " <> @raw)
      |> put_req_header("x-functions-account", "someone-else")
      |> GatewayWeb.Router.call(GatewayWeb.Router.init([]))

    assert result.status == 200
    Keys.put_all(snapshot(false))

    denied =
      conn(:get, "/v1/functions/programs")
      |> put_req_header("authorization", "Bearer " <> @raw)
      |> GatewayWeb.Router.call(GatewayWeb.Router.init([]))

    assert denied.status == 403
  end

  test "DELETE of a program is proxied with the key's account, and its 404 passes" do
    parent = self()

    Application.put_env(:gateway, :functions_req_options,
      plug: fn req ->
        send(
          parent,
          {:seen, req.method, req.request_path, get_req_header(req, "x-functions-account")}
        )

        case req.request_path do
          "/v1/programs/old" ->
            req
            |> put_resp_content_type("application/json")
            |> resp(200, ~s({"deleted":true,"program":"old","removed":{"executions":3}}))

          _ ->
            req
            |> put_resp_content_type("application/json")
            |> resp(404, ~s({"error":"program_not_found"}))
        end
      end
    )

    delete = fn path ->
      conn(:delete, path)
      |> put_req_header("authorization", "Bearer " <> @raw)
      |> put_req_header("x-functions-account", "someone-else")
      |> GatewayWeb.Router.call(GatewayWeb.Router.init([]))
    end

    deleted = delete.("/v1/functions/programs/old")
    assert deleted.status == 200

    assert %{"deleted" => true, "removed" => %{"executions" => 3}} =
             Jason.decode!(deleted.resp_body)

    assert_received {:seen, "DELETE", "/v1/programs/old", ["account1"]}

    missing = delete.("/v1/functions/programs/gone")
    assert missing.status == 404
    assert Jason.decode!(missing.resp_body) == %{"error" => "program_not_found"}
    assert_received {:seen, "DELETE", "/v1/programs/gone", ["account1"]}

    # Without the functions flag it never reaches the service.
    Keys.put_all(snapshot(false))
    assert delete.("/v1/functions/programs/old").status == 403
    refute_received {:seen, _, _, _}
  end

  test "the user proxy cannot reach funrun's admin snapshot" do
    parent = self()

    Application.put_env(:gateway, :functions_req_options,
      plug: fn req ->
        send(parent, {:forwarded, req.request_path, get_req_header(req, "x-functions-account")})
        req |> put_resp_content_type("application/json") |> resp(404, ~s({"error":"not_found"}))
      end
    )

    call = fn path ->
      conn(:get, path)
      |> put_req_header("authorization", "Bearer " <> @raw)
      |> GatewayWeb.Router.call(GatewayWeb.Router.init([]))
    end

    # Always under /v1/ and with the caller's account: funrun answers 404.
    assert call.("/v1/functions/admin/snapshot").status == 404
    assert_receive {:forwarded, "/v1/admin/snapshot", ["account1"]}
    # No way out of /v1/.
    assert call.("/v1/functions/..%2Fadmin/snapshot").status == 400
    assert call.("/v1/functions/%2E%2E/admin/snapshot").status == 400
    refute_received {:forwarded, _, _}
  end

  defp storage_call(method, path, body \\ nil, headers \\ []) do
    conn = conn(method, path, body)

    headers
    |> Enum.reduce(conn, fn {k, v}, c -> put_req_header(c, k, v) end)
    |> put_req_header("authorization", "Bearer " <> @raw)
    |> GatewayWeb.Router.call(GatewayWeb.Router.init([]))
  end

  test "storage proxy streams objects with the key's account, never the caller's" do
    parent = self()

    Application.put_env(:gateway, :functions_req_options,
      plug: fn req ->
        {:ok, body, req} = read_body(req)

        send(parent, {
          :funrun,
          req.method,
          req.request_path,
          req.query_string,
          get_req_header(req, "x-functions-account"),
          get_req_header(req, "authorization"),
          get_req_header(req, "x-meta-source"),
          get_req_header(req, "content-type"),
          body
        })

        req
        |> put_resp_header("content-type", "text/csv")
        |> put_resp_header("etag", "\"e1\"")
        |> put_resp_header("x-expires-at", "2026-11-11T00:00:00.000Z")
        |> put_resp_header("x-meta-source", "upload")
        |> put_resp_header("set-cookie", "dropped=1")
        |> resp(if(req.method == "PUT", do: 201, else: 200), "a,b\n1,2\n")
      end
    )

    got =
      storage_call(:get, "/v1/functions/storage/short/bt/run%201.csv", nil, [
        {"x-functions-account", "someone-else"},
        {"accept", "text/csv"}
      ])

    assert got.status == 200
    assert got.resp_body == "a,b\n1,2\n"
    assert get_resp_header(got, "content-type") == ["text/csv"]
    assert get_resp_header(got, "etag") == ["\"e1\""]
    assert get_resp_header(got, "x-expires-at") == ["2026-11-11T00:00:00.000Z"]
    assert get_resp_header(got, "x-meta-source") == ["upload"]
    assert get_resp_header(got, "set-cookie") == []

    assert_received {:funrun, "GET", "/v1/storage/short/bt/run%201.csv", "", ["account1"],
                     ["Bearer " <> @token], [], _, ""}

    data = String.duplicate("x", 3 * 1_048_576 + 7)

    put =
      storage_call(:put, "/v1/functions/storage/long/in/data.bin", data, [
        {"content-type", "application/octet-stream"},
        {"content-length", Integer.to_string(byte_size(data))},
        {"x-meta-source", "upload"}
      ])

    assert put.status == 201

    assert_received {:funrun, "PUT", "/v1/storage/long/in/data.bin", "", ["account1"], _,
                     ["upload"], ["application/octet-stream"], ^data}

    _ = storage_call(:get, "/v1/functions/storage/short?prefix=bt%2F&limit=10")
    assert_received {:funrun, "GET", "/v1/storage/short", "prefix=bt%2F&limit=10", _, _, _, _, _}
  end

  test "storage proxy refuses before calling funrun" do
    Application.put_env(:gateway, :functions_storage_max_bytes, 10)
    on_exit(fn -> Application.delete_env(:gateway, :functions_storage_max_bytes) end)

    Application.put_env(:gateway, :functions_req_options,
      plug: fn _req -> flunk("funrun must not be called") end
    )

    too_large =
      storage_call(:put, "/v1/functions/storage/short/k", String.duplicate("x", 11), [
        {"content-length", "11"}
      ])

    assert too_large.status == 413
    assert %{"error" => %{"code" => "too_large"}} = Jason.decode!(too_large.resp_body)

    no_length = storage_call(:put, "/v1/functions/storage/short/k", "x")
    assert no_length.status == 411

    for path <- [
          "/v1/functions/storage/medium/k",
          "/v1/functions/storage/short/a%00b",
          "/v1/functions/storage/short/a/%2E%2E/b",
          "/v1/functions/storage/short/a/%2E/b",
          "/v1/functions/storage/short/.."
        ] do
      assert storage_call(:get, path).status == 400, path
    end

    assert storage_call(:post, "/v1/functions/storage/short/k").status == 405

    Keys.put_all(snapshot(false))
    denied = storage_call(:get, "/v1/functions/storage/short/k")
    assert denied.status == 403
    assert Jason.decode!(denied.resp_body) == %{"error" => "functions_disabled"}

    anonymous =
      conn(:get, "/v1/functions/storage/short/k")
      |> GatewayWeb.Router.call(GatewayWeb.Router.init([]))

    assert anonymous.status == 401
  end

  test "an encoded storage path skips the JSON parser too, as the router reads it" do
    opts =
      GatewayWeb.Plugs.Parsers.init(
        parsers: [:json],
        pass: ["application/json"],
        json_decoder: Jason
      )

    for path <- ["/v1/functions/%73torage/short/k", "/v1/%66unctions/storage/short/k"] do
      conn =
        conn(:put, path, "<not json>")
        |> put_req_header("content-type", "application/json")

      # Not parsed (a JSON parse would raise Plug.Parsers.ParseError).
      assert %Plug.Conn{body_params: %Plug.Conn.Unfetched{}} =
               GatewayWeb.Plugs.Parsers.call(conn, opts)
    end
  end

  test "storage bodies skip the JSON parser" do
    conn =
      conn(:put, "/v1/functions/storage/short/k", "<not json>")
      |> put_req_header("content-type", "application/json")

    assert GatewayWeb.Plugs.Parsers.call(
             conn,
             GatewayWeb.Plugs.Parsers.init(
               parsers: [:json],
               pass: ["application/json"],
               json_decoder: Jason
             )
           ) ==
             conn
  end

  test "storage proxy forwards the durable area and conditional writes" do
    parent = self()

    Application.put_env(:gateway, :functions_req_options,
      plug: fn req ->
        send(parent, {
          :funrun,
          req.method,
          req.request_path,
          req.query_string,
          get_req_header(req, "if-match"),
          get_req_header(req, "if-none-match")
        })

        {status, body} =
          case {req.method, get_req_header(req, "if-match")} do
            {_, ["\"old\""]} ->
              {412, ~s({"error":{"kind":"program","code":"precondition_failed","message":"m"}})}

            _ ->
              {201, "{}"}
          end

        req |> put_resp_content_type("application/json") |> resp(status, body)
      end
    )

    got = storage_call(:get, "/v1/functions/storage/durable/pos")
    assert got.status == 201
    assert_received {:funrun, "GET", "/v1/storage/durable/pos", "", [], []}

    stale =
      storage_call(:put, "/v1/functions/storage/durable/pos", "{}", [
        {"content-length", "2"},
        {"if-match", "\"old\""}
      ])

    assert stale.status == 412
    assert %{"error" => %{"code" => "precondition_failed"}} = Jason.decode!(stale.resp_body)
    assert_received {:funrun, "PUT", "/v1/storage/durable/pos", "", ["\"old\""], []}

    created =
      storage_call(:put, "/v1/functions/storage/durable/journal", "{}", [
        {"content-length", "2"},
        {"if-none-match", "*"}
      ])

    assert created.status == 201
    assert_received {:funrun, "PUT", "/v1/storage/durable/journal", "", [], ["*"]}

    gone =
      storage_call(:delete, "/v1/functions/storage/durable/pos", nil, [{"if-match", "\"old\""}])

    assert gone.status == 412

    Application.put_env(:gateway, :functions_req_options,
      plug: fn _req -> flunk("funrun must not be called") end
    )

    assert storage_call(:post, "/v1/functions/storage/durable/pos?touch").status == 405
  end

  test "history exports pass through undecoded and cost one request, whatever their size" do
    body = "ZXH1" <> <<0, 0, 0, 0>> <> :binary.copy(<<7>>, 3 * 1_048_576 + 10)

    Application.put_env(:gateway, :functions_req_options,
      plug: fn req ->
        assert req.request_path ==
                 "/v1/history/token/3pc8Smp5Cg6xbAPe4NfBhQgE6dJe77DTFBJEJPiRpump"

        assert req.query_string =~ "since_ms=0"

        req
        |> put_resp_header("content-type", "application/vnd.zyrk.hour")
        |> put_resp_header("x-zyrk-export-usage", "bytes=1")
        |> resp(200, body)
      end
    )

    before = Gateway.Usage.today(@id, :requests)

    result =
      conn(
        :get,
        "/v1/functions/history/token/3pc8Smp5Cg6xbAPe4NfBhQgE6dJe77DTFBJEJPiRpump?since_ms=0&until_ms=1"
      )
      |> put_req_header("authorization", "Bearer " <> @raw)
      |> GatewayWeb.Router.call(GatewayWeb.Router.init([]))

    assert result.status == 200
    assert result.resp_body == body
    assert get_resp_header(result, "content-type") == ["application/vnd.zyrk.hour"]
    assert get_resp_header(result, "x-zyrk-export-usage") == ["bytes=1"]
    # One request: no size surcharge (3 MiB here).
    assert Gateway.Usage.today(@id, :requests) == before + 1
  end

  test "snapshots answers pass through undecoded" do
    # Not a JSON value the gateway could decode (it must not try): the body
    # is relayed byte for byte.
    body = ~s({"length":1,"columns":{"mint":["a"]}} ) <> :binary.copy(" ", 1_048_576)

    Application.put_env(:gateway, :functions_req_options,
      plug: fn req ->
        assert req.request_path == "/v1/snapshots"

        req
        |> put_resp_header("content-type", "application/vnd.zyrk.snapshots")
        |> put_resp_header("x-zyrk-export-usage", "bytes=1")
        |> resp(200, body)
      end
    )

    result =
      conn(:post, "/v1/functions/snapshots", %{"query" => %{"mints" => ["a"]}})
      |> put_req_header("authorization", "Bearer " <> @raw)
      |> GatewayWeb.Router.call(GatewayWeb.Router.init([]))

    assert result.status == 200
    assert result.resp_body == body

    assert get_resp_header(result, "content-type") == [
             "application/vnd.zyrk.snapshots"
           ]
  end

  test "JSON errors of the export route stay JSON" do
    Application.put_env(:gateway, :functions_req_options,
      plug: fn req ->
        req
        |> put_resp_content_type("application/json")
        |> resp(429, ~s({"error":{"code":"export_busy"},"retryAfterMs":1000}))
      end
    )

    result =
      conn(:get, "/v1/functions/history/token/3pc8Smp5Cg6xbAPe4NfBhQgE6dJe77DTFBJEJPiRpump")
      |> put_req_header("authorization", "Bearer " <> @raw)
      |> GatewayWeb.Router.call(GatewayWeb.Router.init([]))

    assert result.status == 429
    assert Jason.decode!(result.resp_body)["error"]["code"] == "export_busy"
  end

  @mint "3pc8Smp5Cg6xbAPe4NfBhQgE6dJe77DTFBJEJPiRpump"

  defp get_data(path) do
    conn(:get, path)
    |> put_req_header("authorization", "Bearer " <> @raw)
    |> GatewayWeb.Router.call(GatewayWeb.Router.init([]))
  end

  test "ctx.data reads for local runs pass through byte for byte, one request each" do
    parent = self()
    # What a decode and encode would change: key order, number spellings.
    body =
      ~s({"z":1,"a":0.1000000000000000055511151231257827,"big":123456789012345678901234567890,"e":1e-7})

    Application.put_env(:gateway, :functions_req_options,
      plug: fn req ->
        req = fetch_query_params(req)

        send(
          parent,
          {:forwarded, req.request_path, req.query_params,
           get_req_header(req, "x-functions-account")}
        )

        req
        |> put_resp_header("content-type", "application/json")
        |> put_resp_header("x-zyrk-export-usage", "bytes=9")
        |> resp(200, body)
      end
    )

    before = Gateway.Usage.today(@id, :requests)

    for {path, upstream, query} <- [
          {"/v1/functions/totals/#{@mint}?quote=So11", "/v1/totals/#{@mint}",
           %{"quote" => "So11"}},
          {"/v1/functions/info/#{@mint}", "/v1/info/#{@mint}", %{}},
          {"/v1/functions/volume/search?since=60&until=120&cursor=a+b%2Bc%26d",
           "/v1/volume/search", %{"since" => "60", "until" => "120", "cursor" => "a b+c&d"}}
        ] do
      result = get_data(path)
      assert result.status == 200, path
      assert result.resp_body == body, path
      assert get_resp_header(result, "content-type") == ["application/json"]
      assert get_resp_header(result, "x-zyrk-export-usage") == ["bytes=9"]
      assert get_resp_header(result, "cache-control") == ["no-store"]
      assert_receive {:forwarded, ^upstream, ^query, ["account1"]}
    end

    # One request each, no size surcharge.
    assert Gateway.Usage.today(@id, :requests) == before + 3
  end

  test "ctx.data reads: functions access required, errors and an older funrun's 404 relayed" do
    Application.put_env(:gateway, :functions_req_options,
      plug: fn req ->
        case req.request_path do
          "/v1/info/" <> _ ->
            req
            |> put_resp_content_type("application/json")
            |> resp(404, ~s({"error":"not_found"}))

          _ ->
            req
            |> put_resp_content_type("application/json")
            |> resp(
              400,
              ~s({"error":{"kind":"program","code":"invalid_limit","message":"invalid_limit"},"retryAfterMs":null})
            )
        end
      end
    )

    old = get_data("/v1/functions/info/#{@mint}")
    assert old.status == 404
    assert Jason.decode!(old.resp_body) == %{"error" => "not_found"}
    bad = get_data("/v1/functions/volume/search?since=60&until=120&limit=1001")
    assert bad.status == 400
    assert Jason.decode!(bad.resp_body)["error"]["code"] == "invalid_limit"
    # Not a mint: refused before funrun.
    assert get_data("/v1/functions/totals/a%2Fb").status == 400

    Keys.put_all(snapshot(false))

    Application.put_env(:gateway, :functions_req_options,
      plug: fn _req -> flunk("funrun must not be called") end
    )

    for path <- [
          "/v1/functions/totals/#{@mint}",
          "/v1/functions/info/#{@mint}",
          "/v1/functions/volume/search?since=60&until=120"
        ] do
      denied = get_data(path)
      assert denied.status == 403, path
      assert Jason.decode!(denied.resp_body) == %{"error" => "functions_disabled"}
    end
  end

  test "ctx.data reads count against the account's rate limit" do
    # 2 a second here (30 in production): a burst of 2, then 429.
    Application.put_env(:gateway, :rate_per_second, 2)
    on_exit(fn -> Application.delete_env(:gateway, :rate_per_second) end)
    [key] = snapshot(true)
    Keys.put_all([key])

    Application.put_env(:gateway, :functions_req_options,
      plug: fn req -> req |> put_resp_content_type("application/json") |> resp(200, "{}") end
    )

    assert get_data("/v1/functions/totals/#{@mint}").status == 200
    assert get_data("/v1/functions/volume/search?since=60&until=120").status == 200
    limited = get_data("/v1/functions/info/#{@mint}")
    assert limited.status == 429
    assert Jason.decode!(limited.resp_body)["error"] == "rate_limited"
    assert get_resp_header(limited, "retry-after") == ["1"]
  end

  test "funrun unreachable: 503, and the request is not counted" do
    Application.put_env(:gateway, :functions_req_options,
      plug: fn conn -> Req.Test.transport_error(conn, :econnrefused) end
    )

    before = Gateway.Usage.today(@id, :requests)

    for path <- [
          "/v1/functions/programs",
          "/v1/functions/history/token/3pc8Smp5Cg6xbAPe4NfBhQgE6dJe77DTFBJEJPiRpump",
          "/v1/functions/totals/3pc8Smp5Cg6xbAPe4NfBhQgE6dJe77DTFBJEJPiRpump",
          "/v1/functions/volume/search",
          "/v1/functions/storage/short/k"
        ] do
      result =
        conn(:get, path)
        |> put_req_header("authorization", "Bearer " <> @raw)
        |> GatewayWeb.Router.call(GatewayWeb.Router.init([]))

      assert result.status == 503, path
    end

    assert Gateway.Usage.today(@id, :requests) == before
  end

  test "storage transfers cost one request, whatever their size" do
    Application.put_env(:gateway, :functions_req_options,
      plug: fn req ->
        case req.method do
          "PUT" ->
            {:ok, _, req} = read_body(req, length: 10_000_000)
            req |> put_resp_content_type("application/json") |> resp(201, "{}")

          "GET" ->
            req
            |> put_resp_header("content-type", "application/octet-stream")
            |> resp(200, :binary.copy("y", 2 * 1_048_576 + 5))
        end
      end
    )

    before = Gateway.Usage.today(@id, :requests)
    body = :binary.copy("x", 3 * 1_048_576 + 1)

    put =
      storage_call(:put, "/v1/functions/storage/short/k", body, [
        {"content-length", Integer.to_string(byte_size(body))}
      ])

    assert put.status == 201
    assert Gateway.Usage.today(@id, :requests) == before + 1
    get = storage_call(:get, "/v1/functions/storage/short/k")
    assert get.status == 200
    assert Gateway.Usage.today(@id, :requests) == before + 2
  end
end
