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

    # The reply names the key's own account, never a supplied one.
    assert {:ok, %{replay: true, account: "stream-account"}, channel} =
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
    assert_receive {:DOWN, ^ref, :process, _, :normal}, 5_000

    assert {:error, %{reason: "functions_disabled"}} =
             subscribe_and_join(socket, GatewayWeb.FunctionsChannel, "functions")
  end

  test "enabling an account allows an already open socket to join", %{row: row} do
    Gateway.Keys.put_all([Map.put(row, "functionsEnabled", false)])
    {:ok, key} = Gateway.Keys.verify(@raw)
    socket = socket(GatewayWeb.StreamSocket, "key:" <> @id, %{key: key})

    assert {:error, %{reason: "functions_disabled"}} =
             subscribe_and_join(socket, GatewayWeb.FunctionsChannel, "functions")

    Gateway.Keys.put_all([row])

    assert {:ok, _, channel} =
             subscribe_and_join(socket, GatewayWeb.FunctionsChannel, "functions")

    Process.unlink(channel.channel_pid)
    close(channel)
  end

  describe "one upstream poll per account" do
    @id2 "1234123412341234"
    @raw2 "thk_" <> @id2 <> "_" <> String.duplicate("d", 64)
    @id3 "5678567856785678"

    setup %{row: row} do
      other = %{
        row
        | "keyId" => @id2,
          "hash" => Gateway.Keys.hash(@raw2),
          "accountId" => "other-account"
      }

      Gateway.Keys.put_all([row, other])
      {:ok, key} = Gateway.Keys.verify(@raw)
      {:ok, key2} = Gateway.Keys.verify(@raw2)
      table = :ets.new(:fake_funrun, [:public, :set])
      :ets.insert(table, [{:seq, 0}, {:down, false}])
      Application.put_env(:gateway, :functions_req_options, plug: &fake_funrun(table, &1))
      %{key: key, key2: key2, table: table, rows: [row, other]}
    end

    # Same answer as funrun's `stream`: a page of 50 after the cursor (default: the head).
    defp fake_funrun(table, conn) do
      conn = fetch_query_params(conn)
      [account] = get_req_header(conn, "x-functions-account")
      :ets.update_counter(table, {:requests, account}, 1, {{:requests, account}, 0})

      if :ets.lookup_element(table, :down, 2) do
        resp(conn, 500, "down")
      else
        events = events(table, account)
        head = if events == [], do: 0, else: List.last(events)["seq"]

        cursor =
          case conn.query_params["after_seq"] do
            nil -> head
            value -> String.to_integer(value)
          end

        resume = min(cursor, head)
        items = events |> Enum.filter(&(&1["seq"] > resume)) |> Enum.take(50)

        conn
        |> put_resp_content_type("application/json")
        |> resp(
          200,
          Jason.encode!(%{items: items, headSeq: head, resumeAfter: resume, gap: cursor > head})
        )
      end
    end

    defp events(table, account) do
      case :ets.lookup(table, {:events, account}) do
        [{_, events}] -> events
        [] -> []
      end
    end

    # Sequence numbers are global, as funrun's rowid: accounts interleave.
    defp add_events(table, account, n) do
      new =
        for _ <- 1..n do
          seq = :ets.update_counter(table, :seq, 1)
          %{"seq" => seq, "kind" => "emitted", "data" => %{"account" => account}}
        end

      :ets.insert(table, {{:events, account}, events(table, account) ++ new})
      Enum.map(new, & &1["seq"])
    end

    defp requests(table, account) do
      case :ets.lookup(table, {:requests, account}) do
        [{_, n}] -> n
        [] -> 0
      end
    end

    # One process per socket, as one transport per client: pushes come back
    # tagged. Like the socket, it stops on a "disconnect" (`{:closed, name}`);
    # `id_topic: true` subscribes it to its key's topic as the socket is.
    defp open(key, params \\ %{}, opts \\ []) do
      test = self()
      name = make_ref()

      pid =
        spawn_link(fn ->
          receive do
            {:socket, socket} ->
              if opts[:id_topic], do: GatewayWeb.Endpoint.subscribe("key:" <> key.key_id)
              if opts[:open], do: :ok = Gateway.Connections.open(key.key_id, self(), 10)

              {:ok, _, channel} =
                subscribe_and_join(socket, GatewayWeb.FunctionsChannel, "functions", params)

              send(test, {:joined, name, channel.channel_pid})
              forward(test, name)
          end
        end)

      socket = socket(GatewayWeb.StreamSocket, "key:" <> key.key_id, %{key: key})
      send(pid, {:socket, %{socket | transport_pid: pid}})

      assert_receive {:joined, ^name, channel_pid}
      {name, channel_pid}
    end

    defp forward(test, name) do
      receive do
        %Phoenix.Socket.Message{event: event, payload: payload} ->
          send(test, {:push, name, event, payload})
          forward(test, name)

        %Phoenix.Socket.Broadcast{event: "disconnect"} ->
          send(test, {:closed, name})

        _ ->
          forward(test, name)
      end
    end

    defp executions({name, _}, n) do
      for _ <- 1..n//1 do
        assert_receive {:push, ^name, "execution", %{"seq" => seq}}, 5_000
        seq
      end
    end

    defp refute_more({name, _}), do: refute_receive({:push, ^name, "execution", _}, 700)

    test "sockets of one account share one upstream request per round", %{
      key: key,
      table: table
    } do
      sockets = for _ <- 1..5, do: open(key)
      Process.sleep(1_200)
      :ets.insert(table, {{:requests, "stream-account"}, 0})
      seqs = add_events(table, "stream-account", 3)
      Process.sleep(2_000)
      count = requests(table, "stream-account")
      IO.puts("\n5 sockets, one account, 2 s: #{count} upstream requests")
      for s <- sockets, do: assert(executions(s, 3) == seqs)
      for s <- sockets, do: refute_more(s)
      # About 4 rounds of 500 ms, plus the 10 ms re-poll after a page.
      assert count <= 7
    end

    test "accounts never see each other's events", %{key: key, key2: key2, table: table} do
      a = for _ <- 1..2, do: open(key, %{"after_seq" => 0})
      b = open(key2, %{"after_seq" => 0})
      seqs_a = add_events(table, "stream-account", 2)
      seqs_b = add_events(table, "other-account", 2)
      seqs_a = seqs_a ++ add_events(table, "stream-account", 1)

      for s <- a, do: assert(executions(s, 3) == seqs_a)
      assert executions(b, 2) == seqs_b
      for s <- [b | a], do: refute_more(s)
      assert requests(table, "stream-account") > 0 and requests(table, "other-account") > 0
    end

    test "late joiners and resumed cursors get the full sequence", %{key: key, table: table} do
      first = add_events(table, "stream-account", 120)
      a = open(key, %{"after_seq" => 0})
      assert executions(a, 120) == first
      more = add_events(table, "stream-account", 10)
      assert executions(a, 10) == more

      b = open(key, %{"after_seq" => 0})
      c = open(key, %{"after_seq" => Enum.at(first, 99)})
      d = open(key)
      assert executions(b, 130) == first ++ more
      assert executions(c, 30) == Enum.drop(first, 100) ++ more
      refute_more(d)

      last = add_events(table, "stream-account", 1)
      for s <- [a, b, c, d], do: assert(executions(s, 1) == last)
      for s <- [a, b, c, d], do: refute_more(s)
    end

    test "disabling an account stops its sockets only", %{
      key: key,
      key2: key2,
      table: table,
      rows: [row, other]
    } do
      a = for _ <- 1..2, do: open(key)
      b = open(key2, %{"after_seq" => 0})
      refs = for {_, pid} <- a, do: Process.monitor(pid)
      Gateway.Keys.put_all([Map.put(row, "functionsEnabled", false), other])

      for {name, _} <- a,
          do: assert_receive({:push, ^name, "status", %{reason: "functions_disabled"}}, 2_000)

      for ref <- refs, do: assert_receive({:DOWN, ^ref, :process, _, :normal}, 2_000)
      seqs = add_events(table, "other-account", 1)
      assert executions(b, 1) == seqs
    end

    test "funrun down: status, backoff, then resume without loss", %{key: key, table: table} do
      {name, _} = s = open(key, %{"after_seq" => 0})
      :ets.insert(table, {:down, true})
      assert_receive {:push, ^name, "status", %{available: false}}, 2_000
      seqs = add_events(table, "stream-account", 3)
      Process.sleep(2_000)
      # Backoff 1 s, 2 s, ...: a handful of tries, not one per 500 ms.
      assert requests(table, "stream-account") <= 6
      :ets.insert(table, {:down, false})
      assert_receive {:push, ^name, "status", %{available: true}}, 10_000
      assert executions(s, 3) == seqs
      refute_more(s)
    end

    test "a poller crash keeps the sockets and resumes from their cursors", %{
      key: key,
      table: table
    } do
      {_, channel_pid} = s = open(key, %{"after_seq" => 0})
      t = open(key, %{"after_seq" => 0})
      seqs = add_events(table, "stream-account", 2)
      assert executions(s, 2) == seqs
      assert executions(t, 2) == seqs
      poller = Gateway.FunctionsPoller.whereis("stream-account")
      assert is_pid(poller)
      Process.exit(poller, :kill)
      more = add_events(table, "stream-account", 2)
      assert executions(s, 2) == more
      assert executions(t, 2) == more
      refute_more(s)
      assert Process.alive?(channel_pid)
      new = Gateway.FunctionsPoller.whereis("stream-account")
      assert is_pid(new) and new != poller
    end

    # A third key of stream-account, so that the account keeps Functions.
    defp third(row) do
      raw = "thk_" <> @id3 <> "_" <> String.duplicate("e", 64)
      {%{row | "keyId" => @id3, "hash" => Gateway.Keys.hash(raw)}, raw}
    end

    defp verify!(raw) do
      {:ok, key} = Gateway.Keys.verify(raw)
      key
    end

    test "a key moved to another account stops getting the old account's events at once", %{
      key: key,
      table: table,
      rows: [row, other]
    } do
      {row3, raw3} = third(row)
      Gateway.Keys.put_all([row, other, row3])
      # Without its key's topic: the channel's own check, as when a socket
      # missed the broadcast.
      {name, pid} = s = open(key, %{"after_seq" => 0})
      t = open(verify!(raw3), %{"after_seq" => 0}, id_topic: true)
      ref = Process.monitor(pid)
      seqs = add_events(table, "stream-account", 1)
      assert executions(s, 1) == seqs
      assert executions(t, 1) == seqs

      Gateway.Keys.put_all([%{row | "accountId" => "other-account"}, other, row3])
      seqs = add_events(table, "stream-account", 2)
      add_events(table, "other-account", 2)
      assert executions(t, 2) == seqs
      assert_receive {:closed, ^name}, 2_000
      assert_receive {:DOWN, ^ref, :process, _, _}, 2_000
      refute_more(s)
      refute_received {:push, ^name, _, _}
      # It never subscribed to the new account's poller.
      assert Gateway.FunctionsPoller.whereis("other-account") == nil
      refute_received {:closed, _}

      # A new connection with the key (the client's reconnect) streams its
      # new account.
      u = open(verify!(@raw), %{"after_seq" => 0})
      assert length(executions(u, 2)) == 2
      seqs = add_events(table, "other-account", 1)
      assert executions(u, 1) == seqs
      assert executions(t, 0) == []
    end

    test "the key's own Functions access off ends its stream while the account keeps it", %{
      key: key,
      table: table,
      rows: [row, other]
    } do
      {row3, raw3} = third(row)
      Gateway.Keys.put_all([row, other, row3])
      {name, pid} = s = open(key, %{"after_seq" => 0}, id_topic: true)
      t = open(verify!(raw3), %{"after_seq" => 0}, id_topic: true)
      ref = Process.monitor(pid)

      Gateway.Keys.put_all([%{row | "functionsEnabled" => false}, other, row3])
      assert Gateway.Keys.functions_enabled("stream-account") == {:ok, true}
      assert_receive {:push, ^name, "status", %{reason: "functions_disabled"}}, 2_000
      assert_receive {:DOWN, ^ref, :process, _, :normal}, 2_000
      seqs = add_events(table, "stream-account", 2)
      assert executions(t, 2) == seqs
      refute_more(s)
      # The socket stays open (live data needs no Functions access): no close.
      refute_received {:closed, _}

      socket = socket(GatewayWeb.StreamSocket, "key:" <> @id, %{key: verify!(@raw)})

      assert {:error, %{reason: "functions_disabled"}} =
               subscribe_and_join(socket, GatewayWeb.FunctionsChannel, "functions")
    end

    test "nothing reaches a socket after a change that cuts its key", %{
      key: key,
      table: table,
      rows: [row, other]
    } do
      {row3, raw3} = third(row)
      Gateway.Keys.put_all([row, other, row3])
      key3 = verify!(raw3)

      changes = [
        revoked: [other, row3],
        status_revoked: [%{row | "status" => "revoked"}, other, row3],
        account_suspended: [
          %{row | "accountStatus" => "suspended"},
          other,
          %{row3 | "accountStatus" => "suspended"}
        ],
        # Below the one subscription the socket holds.
        subs_lowered: [%{row | "limits" => %{row["limits"] | "subs" => 0}}, other, row3]
      ]

      for {change, rows} <- changes, id_topic <- [true, false] do
        Gateway.Keys.put_all([row, other, row3])
        head = %{"after_seq" => :ets.lookup_element(table, :seq, 2)}
        {name, pid} = s = open(key, head, id_topic: id_topic, open: true)
        {tname, _} = t = open(key3, head, id_topic: true)
        ref = Process.monitor(pid)
        seqs = add_events(table, "stream-account", 1)
        assert executions(s, 1) == seqs
        assert executions(t, 1) == seqs

        Gateway.Keys.put_all(rows)
        seqs = add_events(table, "stream-account", 1)
        assert_receive {:closed, ^name}, 2_000, "#{change}"
        assert_receive {:DOWN, ^ref, :process, _, _}, 2_000
        refute_received {:push, ^name, "execution", _}

        if change == :account_suspended do
          assert_receive {:closed, ^tname}, 2_000
        else
          assert executions(t, 1) == seqs
          refute_received {:closed, ^tname}
        end
      end
    end

    test "an identical re-sync or new usage counts leave streams alone", %{
      key: key,
      table: table,
      rows: [row, other]
    } do
      {name, pid} = s = open(key, %{"after_seq" => 0}, id_topic: true)
      seqs = add_events(table, "stream-account", 1)
      assert executions(s, 1) == seqs
      Gateway.Keys.put_all([row, other])

      Gateway.Keys.put_all([
        Map.merge(row, %{"usageDay" => "2026-11-12", "usageToday" => 3}),
        other
      ])

      seqs = add_events(table, "stream-account", 2)
      assert executions(s, 2) == seqs
      refute_more(s)
      refute_received {:closed, ^name}
      refute_received {:push, ^name, "status", _}
      assert Process.alive?(pid)
    end
  end
end
