defmodule Gateway.FunctionsChannelTest do
  use ExUnit.Case, async: false
  import Phoenix.ChannelTest
  import Plug.Conn
  @endpoint GatewayWeb.Endpoint
  @id "abcdefabcdefabcd"
  @raw "thk_" <> @id <> "_" <> String.duplicate("c", 64)

  setup do
    row = %{
      "keyId" => @id,
      "hash" => Gateway.Keys.hash(@raw),
      "status" => "active",
      "accountStatus" => "active",
      "accountId" => "stream-account",
      "functionsEnabled" => true,
      "limits" => %{"rpm" => 100, "daily" => 1000, "ws" => 2, "subs" => 4}
    }

    Gateway.Keys.put_all([row])
    {:ok, key} = Gateway.Keys.verify(@raw)
    Application.put_env(:gateway, :functions_url, "http://functions")
    Application.put_env(:gateway, :functions_token, String.duplicate("s", 32))

    Application.put_env(:gateway, :functions_req_options,
      plug: fn conn ->
        conn
        |> put_resp_content_type("application/json")
        |> resp(200, Jason.encode!(%{items: [], headSeq: 0, resumeAfter: 0, gap: false}))
      end
    )

    on_exit(fn ->
      for key <- [:functions_url, :functions_token, :functions_req_options],
          do: Application.delete_env(:gateway, key)
    end)

    %{key: key, row: row}
  end

  test "private stream ignores supplied accounts and resumes from the cursor", %{key: key} do
    Application.put_env(:gateway, :functions_req_options,
      plug: fn conn ->
        conn = fetch_query_params(conn)
        assert get_req_header(conn, "x-functions-account") == ["stream-account"]

        items =
          if conn.query_params["after_seq"] == "0",
            do: [%{seq: 1, kind: "emitted", data: %{progress: 50}}],
            else: []

        conn
        |> put_resp_content_type("application/json")
        |> resp(200, Jason.encode!(%{items: items, headSeq: 1, resumeAfter: 0, gap: false}))
      end
    )

    socket = socket(GatewayWeb.StreamSocket, "key:" <> @id, %{key: key})

    assert {:ok, _, channel} =
             subscribe_and_join(socket, GatewayWeb.FunctionsChannel, "functions", %{
               "after_seq" => 0,
               "account" => "victim"
             })

    assert_push("execution", %{"seq" => 1, "data" => %{"progress" => 50}}, 5_000)
    Process.unlink(channel.channel_pid)
    close(channel)
  end

  test "disabled account cannot join and disabling an active account stops its stream", %{
    key: key,
    row: row
  } do
    socket = socket(GatewayWeb.StreamSocket, "key:" <> @id, %{key: key})

    assert {:ok, _, channel} =
             subscribe_and_join(socket, GatewayWeb.FunctionsChannel, "functions")

    Process.unlink(channel.channel_pid)
    ref = Process.monitor(channel.channel_pid)
    Gateway.Keys.put_all([Map.put(row, "functionsEnabled", false)])
    send(channel.channel_pid, :poll)
    assert_receive {:DOWN, ^ref, :process, _, :normal}, 5_000

    assert {:error, %{reason: "functions_unavailable"}} =
             subscribe_and_join(socket, GatewayWeb.FunctionsChannel, "functions")
  end

  test "enabling an account allows an already open socket to join", %{row: row} do
    Gateway.Keys.put_all([Map.put(row, "functionsEnabled", false)])
    {:ok, key} = Gateway.Keys.verify(@raw)
    socket = socket(GatewayWeb.StreamSocket, "key:" <> @id, %{key: key})

    assert {:error, %{reason: "functions_unavailable"}} =
             subscribe_and_join(socket, GatewayWeb.FunctionsChannel, "functions")

    Gateway.Keys.put_all([row])

    assert {:ok, _, channel} =
             subscribe_and_join(socket, GatewayWeb.FunctionsChannel, "functions")

    Process.unlink(channel.channel_pid)
    close(channel)
  end
end
