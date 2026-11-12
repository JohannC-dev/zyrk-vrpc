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
        {"GET", _}
        when conn.request_path == "/v1/storage/short/paced" or
               binary_part(conn.request_path, 0, min(byte_size(conn.request_path), 12)) ==
                 "/v1/history/" ->
          # Sends each chunk the test gives it, then ends when told.
          conn =
            conn
            |> put_resp_header("content-type", "application/octet-stream")
            |> send_chunked(200)

          send(:storage_e2e_test, {:paced, self(), account})
          paced(conn)

        {"PUT", _} when conn.request_path == "/v1/storage/short/slow" ->
          # Reports what it read as it reads it; stores only a whole body.
          case read_reporting(conn, account, 0, []) do
            {:ok, body, conn} ->
              :ets.insert(:fake_funrun_store, {key, body, "e"})
              send(:storage_e2e_test, {:stored, account, byte_size(body)})
              send_resp(conn, 201, ~s({"size":#{byte_size(body)}}))

            {:aborted, total} ->
              send(:storage_e2e_test, {:upload_aborted, account, total})
              Process.exit(self(), :kill)
          end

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

    defp paced(conn) do
      receive do
        {:chunk, data} ->
          case chunk(conn, data) do
            {:ok, conn} -> paced(conn)
            {:error, _} -> Process.exit(self(), :kill)
          end

        :finish ->
          conn
      end
    end

    defp read_reporting(conn, account, total, acc) do
      case read_body(conn, length: 65_536, read_length: 65_536) do
        {:ok, data, conn} ->
          send(:storage_e2e_test, {:upload_read, account, total + byte_size(data)})
          {:ok, IO.iodata_to_binary(Enum.reverse([data | acc])), conn}

        {:more, data, conn} ->
          send(:storage_e2e_test, {:upload_read, account, total + byte_size(data)})
          read_reporting(conn, account, total + byte_size(data), [data | acc])

        {:error, _} ->
          {:aborted, total}
      end
    rescue
      _ -> {:aborted, total}
    catch
      _, _ -> {:aborted, total}
    end

    defp read_all(conn, acc) do
      case read_body(conn, length: 1_048_576) do
        {:ok, data, conn} -> {IO.iodata_to_binary(Enum.reverse([data | acc])), conn}
        {:more, data, conn} -> read_all(conn, [data | acc])
      end
    end
  end

  # A second key, of another account, whose rights never change below.
  @other "e2e0000000000002"
  @other_raw "thk_" <> @other <> "_" <> String.duplicate("c", 64)

  defp row(id, raw, account, changes \\ %{}) do
    Map.merge(
      %{
        "keyId" => id,
        "hash" => Keys.hash(raw),
        "status" => "active",
        "accountStatus" => "active",
        "accountId" => account,
        "functionsEnabled" => true,
        "limits" => %{"rpm" => 1000, "daily" => 10_000, "ws" => 1, "subs" => 5}
      },
      changes
    )
  end

  defp rows(changes \\ %{}),
    do: [row(@id, @raw, "account-e2e", changes), row(@other, @other_raw, "account-other")]

  # The changes that make a new request of the key be refused or served for
  # another account, with what the request in progress is then told.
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
    Process.register(self(), :storage_e2e_test)

    if :ets.whereis(:fake_funrun_store) == :undefined,
      do: :ets.new(:fake_funrun_store, [:named_table, :public])

    :ets.delete_all_objects(:fake_funrun_store)

    Keys.put_all(rows())
    Gateway.RateLimit.forget(@id)
    Gateway.RateLimit.forget(@other)

    funrun =
      start_supervised!(
        {Bandit,
         plug: FakeFunrun,
         port: 0,
         ip: :loopback,
         startup_log: false,
         thousand_island_options: [shutdown_timeout: 100]},
        id: :funrun
      )

    gateway =
      start_supervised!(
        {Bandit,
         plug: GatewayWeb.Endpoint,
         port: 0,
         ip: :loopback,
         startup_log: false,
         thousand_island_options: [shutdown_timeout: 100]},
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

  # ---- a key that changes while a transfer is in progress ------------------

  # A GET whose body chunks are reported to the test as the client gets them.
  defp download(url, raw) do
    test = self()

    Task.async(fn ->
      Req.request(
        method: :get,
        url: url,
        headers: [{"authorization", "Bearer " <> raw}],
        retry: false,
        raw: true,
        decode_body: false,
        receive_timeout: 10_000,
        into: fn {:data, data}, {req, resp} ->
          send(test, {:got, raw, byte_size(data)})
          {:cont, {req, %{resp | body: resp.body <> data}}}
        end
      )
    end)
  end

  defp received(raw, expected, total \\ 0) do
    if total >= expected do
      total
    else
      assert_receive {:got, ^raw, n}, 5_000
      received(raw, expected, total + n)
    end
  end

  @mint "3pc8Smp5Cg6xbAPe4NfBhQgE6dJe77DTFBJEJPiRpump"

  for {route, path} <- [
        storage: "/short/paced",
        export: "/../history/token/" <> @mint
      ] do
    test "a #{route} download is cut at the next chunk when its key changes", %{base: base} do
      url = URI.merge(base <> "/", "." <> unquote(path)) |> to_string()
      first = :crypto.strong_rand_bytes(1_048_576 + 10)

      for {change, {changes, _status, _code}} <- @changes do
        Keys.put_all(rows())
        before = Gateway.Usage.today(@id, :requests)
        mine = download(url, @raw)
        assert_receive {:paced, upstream, "account-e2e"}
        theirs = download(url, @other_raw)
        assert_receive {:paced, other_upstream, "account-other"}

        for pid <- [upstream, other_upstream], do: send(pid, {:chunk, first})
        assert received(@raw, byte_size(first)) == byte_size(first)
        assert received(@other_raw, byte_size(first)) == byte_size(first)

        change(changes)
        cut_at = System.monotonic_time(:millisecond)
        for pid <- [upstream, other_upstream], do: send(pid, {:chunk, "after the change"})

        # Cut at once, nothing of the next chunk delivered, and a broken
        # transfer rather than a complete-looking short one.
        assert {:error, _} = Task.await(mine), "#{change}"
        assert System.monotonic_time(:millisecond) - cut_at < 1_000
        refute_received {:got, @raw, _}

        # What was relayed is charged as before: the request and its MiB.
        assert Gateway.Usage.today(@id, :requests) == before + 2, "#{change}"

        # The other key's transfer goes on to its end, whole.
        assert received(@other_raw, 16) == 16
        send(other_upstream, :finish)
        assert {:ok, %{status: 200, body: body}} = Task.await(theirs)
        assert body == first <> "after the change"
      end
    end
  end

  test "a download of a key whose rights did not change is untouched by syncs", %{base: base} do
    mine = download(base <> "/short/paced", @raw)
    assert_receive {:paced, upstream, "account-e2e"}
    chunk = :crypto.strong_rand_bytes(65_536)

    for n <- 1..20 do
      # Identical data, usage counters, raised limits, another key revoked.
      case rem(n, 4) do
        0 ->
          Keys.put_all(rows())

        1 ->
          Keys.put_all(rows(%{"usageDay" => "2026-11-12", "usageToday" => n}))

        2 ->
          Keys.put_all(
            rows(%{"limits" => %{"rpm" => 2000, "daily" => 1, "ws" => 9, "subs" => 9}})
          )

        3 ->
          Keys.put_all([hd(rows())])
      end

      send(upstream, {:chunk, chunk})
      assert received(@raw, byte_size(chunk)) == byte_size(chunk)
    end

    send(upstream, :finish)
    assert {:ok, %{status: 200, body: body}} = Task.await(mine)
    assert byte_size(body) == 20 * byte_size(chunk)
  end

  # A PUT sent in two steps over a raw socket: `first` bytes, then (after
  # `between.()`) `second` bytes, of a declared `total`.
  defp upload_in_two(port, raw, total, first, second, between, extra \\ "") do
    {:ok, socket} = :gen_tcp.connect(~c"127.0.0.1", port, [:binary, active: false])

    :ok =
      :gen_tcp.send(socket, [
        "PUT /v1/functions/storage/short/slow HTTP/1.1\r\nhost: x\r\n#{extra}",
        "authorization: Bearer #{raw}\r\ncontent-type: application/octet-stream\r\n",
        "content-length: #{total}\r\n\r\n",
        :binary.copy("a", first)
      ])

    between.()
    _ = :gen_tcp.send(socket, :binary.copy("b", second))
    response = read_response(socket, "")
    :gen_tcp.close(socket)
    response
  end

  defp read_response(socket, acc) do
    case :gen_tcp.recv(socket, 0, 5_000) do
      {:ok, data} -> read_response(socket, acc <> data)
      {:error, _} -> acc
    end
  end

  defp read_upstream(account, expected) do
    assert_receive {:upload_read, ^account, n}, 5_000
    if n < expected, do: read_upstream(account, expected), else: n
  end

  test "an upload is cut at the next chunk when its key changes, and nothing is stored",
       %{base: base} do
    port = URI.parse(base).port
    mib = 1_048_576

    for {change, {changes, status, code}} <- @changes do
      Keys.put_all(rows())
      before = Gateway.Usage.today(@id, :requests)

      response =
        upload_in_two(port, @raw, 3 * mib, mib, mib, fn ->
          # funrun has the first MiB, then the key changes.
          assert read_upstream("account-e2e", mib) == mib
          change(changes)
        end)

      # The refusal a new request would get, and the connection closed.
      assert response =~ ~r/^HTTP\/1.1 #{status} /, "#{change}: #{inspect(response)}"
      assert response =~ ~s({"error":"#{code}"})
      assert response =~ ~r/connection: close/i

      # funrun saw the body interrupted after the first MiB: nothing of the
      # chunk read after the change reached it, nothing was committed.
      assert_receive {:upload_aborted, "account-e2e", ^mib}, 5_000
      refute_received {:upload_read, "account-e2e", _}
      refute_received {:stored, _, _}
      assert :ets.tab2list(:fake_funrun_store) == []

      # Charged what crossed: the request and the one MiB sent to funrun.
      assert Gateway.Usage.today(@id, :requests) == before + 2, "#{change}"
    end

    # A key whose rights did not change: a sync in the middle (another key
    # revoked) changes nothing, the upload is stored whole.
    Keys.put_all(rows())

    response =
      upload_in_two(
        port,
        @raw,
        2 * mib,
        mib,
        mib,
        fn ->
          assert read_upstream("account-e2e", mib) == mib
          Keys.put_all([hd(rows())])
        end,
        "connection: close\r\n"
      )

    assert response =~ ~r/^HTTP\/1.1 201 /
    assert_receive {:stored, "account-e2e", size}
    assert size == 2 * mib
  end
end
