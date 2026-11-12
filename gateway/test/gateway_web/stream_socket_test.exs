defmodule GatewayWeb.StreamSocketTest do
  @moduledoc """
  What a WebSocket client receives on `/v1/stream` when its key is refused or
  accepted: a real listener and a real client, frames as they go on the wire.
  """
  use ExUnit.Case, async: false
  import Plug.Conn
  alias Gateway.Keys

  @id "abcdefabcdef0001"
  @raw "thk_" <> @id <> "_" <> String.duplicate("d", 64)

  defp row(changes \\ %{}) do
    Map.merge(
      %{
        "keyId" => @id,
        "hash" => Keys.hash(@raw),
        "status" => "active",
        "accountStatus" => "active",
        "accountId" => "acct-socket",
        "functionsEnabled" => true,
        "limits" => %{"rpm" => 100, "daily" => 1000, "ws" => 2, "subs" => 4}
      },
      changes
    )
  end

  setup do
    Keys.put_all([row()])
    Application.put_env(:gateway, :functions_url, "http://functions")
    Application.put_env(:gateway, :functions_token, String.duplicate("s", 32))

    Application.put_env(:gateway, :functions_req_options,
      plug: fn conn ->
        conn
        |> put_resp_content_type("application/json")
        |> resp(200, Jason.encode!(%{items: [], headSeq: 0, resumeAfter: 0, gap: false}))
      end
    )

    server = start_supervised!({Bandit, plug: GatewayWeb.Endpoint, ip: :loopback, port: 0})
    {:ok, {_, port}} = ThousandIsland.listener_info(server)

    on_exit(fn ->
      for key <- [:functions_url, :functions_token, :functions_req_options],
          do: Application.delete_env(:gateway, key)

      Keys.put_all([])
    end)

    %{port: port}
  end

  defp upgrade(port, params) do
    query = URI.encode_query(Map.merge(%{"vsn" => "2.0.0"}, params))
    {:ok, conn} = Mint.HTTP.connect(:http, "127.0.0.1", port, protocols: [:http1])
    {:ok, conn, ref} = Mint.WebSocket.upgrade(:ws, conn, "/v1/stream/websocket?" <> query, [])
    {conn, responses} = until_done(conn, ref, [])

    status =
      Enum.find_value(responses, fn
        {:status, ^ref, s} -> s
        _ -> nil
      end)

    headers =
      Enum.find_value(responses, fn
        {:headers, ^ref, h} -> h
        _ -> nil
      end)

    if status == 101 do
      {:ok, conn, ws} = Mint.WebSocket.new(conn, ref, status, headers)
      # Frames that came with the upgrade's answer (a socket closed at once
      # by the server sends its close frame in the same packet as the 101).
      data = for {:data, ^ref, d} <- responses, into: "", do: d
      {:ok, ws, early} = Mint.WebSocket.decode(ws, data)
      {:open, %{conn: conn, ref: ref, ws: ws, early: early}}
    else
      Mint.HTTP.close(conn)
      {:refused, status}
    end
  end

  defp until_done(conn, ref, acc) do
    receive do
      message ->
        # `:unknown`: a message of an earlier, closed connection.
        case Mint.WebSocket.stream(conn, message) do
          {:ok, conn, responses} ->
            acc = acc ++ responses

            if Enum.any?(acc, &match?({:done, ^ref}, &1)),
              do: {conn, acc},
              else: until_done(conn, ref, acc)

          # Answered, then the TCP connection closed in the same read.
          {:error, conn, _, responses} ->
            {conn, acc ++ responses}

          :unknown ->
            until_done(conn, ref, acc)
        end
    after
      5_000 -> flunk("no answer to the upgrade")
    end
  end

  # The next frames the server sends (at least one).
  defp frames(%{early: [_ | _] = early} = c), do: {early, %{c | early: []}}

  defp frames(%{conn: conn, ref: ref, ws: ws} = c) do
    receive do
      message ->
        case Mint.WebSocket.stream(conn, message) do
          {:ok, conn, responses} ->
            data = for {:data, ^ref, d} <- responses, into: "", do: d
            {:ok, ws, frames} = Mint.WebSocket.decode(ws, data)
            c = %{c | conn: conn, ws: ws}
            if frames == [], do: frames(c), else: {frames, c}

          # The server closed the TCP connection right after its last frames
          # (a fast close): `responses` still holds them (the close frame).
          {:error, conn, _, responses} ->
            data = for {:data, ^ref, d} <- responses, into: "", do: d
            {:ok, ws, frames} = Mint.WebSocket.decode(ws, data)
            {frames ++ [:closed], %{c | conn: conn, ws: ws}}

          :unknown ->
            frames(c)
        end
    after
      5_000 -> flunk("no frame from the server")
    end
  end

  # Frames until the server's close frame (included).
  defp until_close(c, acc) do
    {frames, c} = frames(c)
    acc = acc ++ frames
    if Enum.any?(acc, &match?({:close, _, _}, &1)), do: acc, else: until_close(c, acc)
  end

  defp send_text(%{conn: conn, ref: ref, ws: ws} = c, frame) do
    {:ok, ws, data} = Mint.WebSocket.encode(ws, {:text, Jason.encode!(frame)})
    {:ok, conn} = Mint.WebSocket.stream_request_body(conn, ref, data)
    %{c | conn: conn, ws: ws}
  end

  test "without on_refusal a refused key is an HTTP 403 on the upgrade, as before", %{port: port} do
    for raw <- [
          @raw <> "0",
          "thk_" <> String.duplicate("0", 16) <> "_" <> String.duplicate("d", 64)
        ] do
      assert upgrade(port, %{"api_key" => raw}) == {:refused, 403}
    end

    Keys.put_all([row(%{"status" => "revoked"})])
    assert upgrade(port, %{"api_key" => @raw}) == {:refused, 403}
  end

  test "with on_refusal=close an invalid key is closed at once with 4401", %{port: port} do
    for {change, rows} <- [
          unknown: [],
          revoked: [row(%{"status" => "revoked"})],
          new_secret: [row(%{"hash" => String.duplicate("0", 64)})],
          malformed: :malformed
        ] do
      raw = if rows == :malformed, do: "thk_nope", else: @raw
      if is_list(rows), do: Keys.put_all(rows)

      assert {:open, c} = upgrade(port, %{"api_key" => raw, "on_refusal" => "close"}),
             "#{change}"

      assert {[{:close, 4401, _} | _], _} = frames(c), "#{change}"
    end
  end

  # The snapshot holds active accounts' keys only (a suspended or pending
  # account's key is absent: `unknown` above); a row that says `suspended`
  # gets the same 4401, the one refusal close a client has to handle.
  test "with on_refusal=close a suspended account is closed with the same 4401", %{port: port} do
    Keys.put_all([row(%{"accountStatus" => "suspended"})])
    assert {:open, c} = upgrade(port, %{"api_key" => @raw, "on_refusal" => "close"})
    assert {[{:close, 4401, _} | _], _} = frames(c)
  end

  # What a gateway answers while it starts (no key table yet) or when its
  # table is stale: never the invalid-key close, so that a client following
  # the rule keeps reconnecting.
  test "a key table not loaded or stale is still a 403, even with on_refusal=close", %{port: port} do
    params = %{"api_key" => @raw, "on_refusal" => "close"}
    unknown = %{params | "api_key" => @raw <> "0"}

    :ets.delete(:gateway_keys, :synced_at)
    assert upgrade(port, params) == {:refused, 403}
    assert upgrade(port, unknown) == {:refused, 403}

    stale = System.system_time(:millisecond) - 3_600_000
    Keys.put_all([row()], stale)
    assert upgrade(port, params) == {:refused, 403}
    assert upgrade(port, unknown) == {:refused, 403}
  end

  test "the ws limit is still a 403 with on_refusal=close; a refused socket holds no slot", %{
    port: port
  } do
    Keys.put_all([row(%{"limits" => %{"rpm" => 100, "daily" => 1000, "ws" => 1, "subs" => 4}})])
    params = %{"api_key" => @raw, "on_refusal" => "close"}
    assert {:open, held} = upgrade(port, params)
    assert upgrade(port, params) == {:refused, 403}
    Mint.HTTP.close(held.conn)

    # The slot comes back once the first connection is gone; refused
    # connections in between took none.
    Process.sleep(100)
    Keys.put_all([row(%{"status" => "revoked"})])
    assert {:open, c} = upgrade(port, params)
    assert {[{:close, 4401, _} | _], _} = frames(c)
    Keys.put_all([row(%{"limits" => %{"rpm" => 100, "daily" => 1000, "ws" => 1, "subs" => 4}})])
    assert {:open, _} = upgrade(port, params)
  end

  test "the functions join reply names the key's account", %{port: port} do
    assert {:open, c} = upgrade(port, %{"api_key" => @raw, "on_refusal" => "close"})
    c = send_text(c, ["1", "1", "functions", "phx_join", %{"after_seq" => 0}])
    assert {[{:text, reply} | _], _} = frames(c)

    assert Jason.decode!(reply) == [
             "1",
             "1",
             "functions",
             "phx_reply",
             %{"status" => "ok", "response" => %{"replay" => true, "account" => "acct-socket"}}
           ]
  end

  # The key table goes stale between the connect and the join: the join is
  # refused `unauthorized` and the socket closed (1000), the same answer as a
  # revoked key's; the SDK takes both as a suspicion, never as final.
  test "a key table stale between connect and join: join refused unauthorized, socket closed 1000",
       %{port: port} do
    assert {:open, c} = upgrade(port, %{"api_key" => @raw, "on_refusal" => "close"})
    :ets.insert(:gateway_keys, {:synced_at, System.system_time(:millisecond) - 3_600_000})
    c = send_text(c, ["1", "1", "functions", "phx_join", %{}])
    assert [{:text, reply} | rest] = until_close(c, [])

    assert ["1", "1", "functions", "phx_reply", %{"status" => "error", "response" => response}] =
             Jason.decode!(reply)

    assert response == %{"reason" => "unauthorized"}
    assert Enum.any?(rest, &match?({:close, 1000, _}, &1)), inspect(rest)
  end

  # What the SDK sees when the key moves: the socket closed (1000), then a new
  # connection whose join names the other account.
  test "a key moved to another account: socket closed with 1000, the next join names the new account",
       %{port: port} do
    assert {:open, c} = upgrade(port, %{"api_key" => @raw, "on_refusal" => "close"})
    c = send_text(c, ["1", "1", "functions", "phx_join", %{}])
    assert {[{:text, _} | _], c} = frames(c)

    Keys.put_all([row(%{"accountId" => "acct-other"})])
    assert {[{:close, 1000, _} | _], _} = frames(c)

    assert {:open, c} = upgrade(port, %{"api_key" => @raw, "on_refusal" => "close"})
    c = send_text(c, ["1", "1", "functions", "phx_join", %{"after_seq" => 5}])
    assert {[{:text, reply} | _], _} = frames(c)
    assert %{"response" => %{"account" => "acct-other"}} = Enum.at(Jason.decode!(reply), 4)
  end
end
