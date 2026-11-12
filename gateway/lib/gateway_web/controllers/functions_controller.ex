defmodule GatewayWeb.FunctionsController do
  use Phoenix.Controller, formats: [:json]
  import Plug.Conn
  alias GatewayWeb.Plugs.ApiKey

  # Every answer of these routes is decided against the key table as it is
  # when it goes out (`GatewayWeb.Plugs.ApiKey.recheck/1`): before its head
  # (all routes), before each chunk of a streamed body (exports, storage
  # downloads), after each chunk read from an upload, and every
  # @client_check_ms while a read is held. A request whose key was revoked,
  # moved to another account or lost Functions meanwhile gets the refusal a
  # new request would get (see `ApiKey.refuse/2`) if nothing was sent yet;
  # a body already started is cut (the connection is reset, see `cut/3`).

  def account(conn, %{"account" => account}) do
    secret = Application.get_env(:gateway, :functions_token)
    supplied = List.first(get_req_header(conn, "authorization")) || ""

    if is_binary(secret) and byte_size(secret) >= 32 and
         Plug.Crypto.secure_compare(supplied, "Bearer " <> secret) do
      case Gateway.Keys.functions_enabled(account) do
        {:ok, enabled} ->
          json(conn, %{enabled: enabled})

        {:error, :auth_unavailable} ->
          conn |> put_status(503) |> json(%{error: "auth_unavailable"})
      end
    else
      conn |> put_status(401) |> json(%{error: "unauthorized"})
    end
  end

  def proxy(conn, %{"path" => segments}) do
    conn = conn |> fetch_query_params() |> ApiKey.functions_route()
    key = conn.assigns.api_key
    base = Application.get_env(:gateway, :functions_url)
    secret = Application.get_env(:gateway, :functions_token)

    cond do
      key.functions_enabled != true or not is_binary(key.account_id) ->
        conn |> put_status(403) |> json(%{error: "functions_disabled"})

      not is_binary(base) or not is_binary(secret) ->
        conn |> put_status(503) |> json(%{error: "functions_unavailable"})

      Enum.any?(segments, &(not Regex.match?(~r/^[A-Za-z0-9_:-]{1,128}$/, &1))) ->
        conn |> put_status(400) |> json(%{error: "invalid_path"})

      conn.method == "GET" and export_read?(segments) ->
        export(conn, key, segments, base, secret)

      held_read?(conn, segments) ->
        held_read(conn, key, segments, base, secret)

      true ->
        conn
        |> request_options(key, segments, base, secret, conn.query_string)
        |> Req.request()
        |> answer(conn, key, segments, false)
    end
  end

  # The query is passed on as the client sent it (`conn.query_string`), never
  # decoded and encoded again: Phoenix decodes `a[b]=1` to a map and `x[]=1`
  # to a list, which the HTTP client cannot encode (it raised: a 500, funrun
  # never called), and repeated keys or empty values would not survive the
  # trip. Funrun decodes it (the data routes' parameters are
  # `ctx.data.volumeSearch`'s, any key). Only bytes no URL may hold are
  # percent-encoded, and a `%` that starts no escape (`%zz`: the HTTP client
  # refuses it), so that funrun decodes the text Plug read.
  defp upstream_url(base, segments, query) do
    path = base <> "/v1/" <> Enum.join(segments, "/")

    if query == "" do
      path
    else
      escaped = Regex.replace(~r/%(?![0-9A-Fa-f]{2})/, query, "%25")
      path <> "?" <> URI.encode(escaped, &url_char?/1)
    end
  end

  defp url_char?(c), do: URI.char_unreserved?(c) or URI.char_reserved?(c) or c == ?%

  defp request_options(conn, key, segments, base, secret, query) do
    request = [
      method: conn.method,
      url: upstream_url(base, segments, query),
      auth: {:bearer, secret},
      headers: [{"x-functions-account", key.account_id}],
      receive_timeout: 30_000,
      retry: false,
      redirect: false
    ]

    request =
      if conn.method in ["POST", "PUT", "PATCH"],
        do: Keyword.put(request, :json, conn.body_params),
        else: request

    Keyword.merge(request, Application.get_env(:gateway, :functions_req_options, []))
  end

  # ---- held reads of executions ----------------------------------------------
  #
  # `GET executions/{id}?waitMs=N` and `POST executions/wait`: funrun holds
  # them until an execution settles (at most 10 s), only when this gateway
  # sends `x-functions-wait` (an older gateway never does, so funrun never
  # holds a request on the shared pool). With a slot (Gateway.FunctionsWait)
  # they run on their own pool, so they never take the connections of the
  # other calls; without one, the wait is dropped and the call is an
  # ordinary one, answered at once. `waitMs=0` holds nothing: it only asks
  # funrun to say it supports waiting (`x-functions-waited`). One request
  # against the quota, like any other.

  @wait_header "x-functions-wait"
  @waited_header "x-functions-waited"
  # Above funrun's longest hold (10 s), under its 15 s request limit.
  @held_timeout 15_000
  # How often a held request checks that its client is still there.
  @client_check_ms 200

  defp held_read?(conn, segments) do
    (conn.method == "GET" and match?(["executions", _], segments) and
       Map.has_key?(conn.query_params, "waitMs")) or
      (conn.method == "POST" and segments == ["executions", "wait"])
  end

  defp requested_wait(%{method: "GET", query_params: params}), do: parse_wait(params["waitMs"])
  defp requested_wait(%{body_params: %{"waitMs" => ms}}) when is_integer(ms) and ms >= 0, do: ms
  defp requested_wait(_), do: nil

  defp parse_wait(text) when is_binary(text) do
    case Integer.parse(text) do
      {ms, ""} when ms >= 0 -> ms
      _ -> nil
    end
  end

  defp parse_wait(_), do: nil

  defp held_read(conn, key, segments, base, secret) do
    wait = requested_wait(conn)
    opt_in = {@wait_header, "1"}

    cond do
      wait == 0 ->
        # Nothing held: the ordinary pool, funrun only signals support.
        conn
        |> held_options(key, segments, base, secret, conn.query_string, [opt_in])
        |> Req.request()
        |> answer(conn, key, segments, true)

      is_integer(wait) and Gateway.FunctionsWait.acquire(key.account_id) == :ok ->
        try do
          request =
            conn
            |> held_options(key, segments, base, secret, conn.query_string, [opt_in])
            |> Keyword.merge(
              receive_timeout: @held_timeout,
              finch: [name: Gateway.FunctionsWait.finch()]
            )

          case await_held(conn, Task.async(fn -> Req.request(request) end)) do
            {conn, :client_gone} -> client_gone(conn)
            {conn, {:refused, code}} -> conn |> ApiKey.refuse(code) |> send_resp()
            {conn, result} -> answer(result, conn, key, segments, true)
          end
        after
          Gateway.FunctionsWait.release()
        end

      true ->
        # Over a cap (or a wait that is no number): today's request.
        conn
        |> held_options(key, segments, base, secret, without_wait(conn.query_string), [])
        |> Req.request()
        |> answer(conn, key, segments, false)
    end
  end

  defp held_options(conn, key, segments, base, secret, query, headers) do
    request = request_options(conn, key, segments, base, secret, query)
    Keyword.update!(request, :headers, &(&1 ++ headers))
  end

  # The raw query without its `waitMs` pairs (keys read as Plug reads them),
  # the other pairs as they were sent.
  defp without_wait(query) do
    query
    |> String.split("&")
    |> Enum.reject(fn pair ->
      [name | _] = String.split(pair, "=", parts: 2)

      try do
        URI.decode_www_form(name) == "waitMs"
      rescue
        ArgumentError -> false
      end
    end)
    |> Enum.join("&")
  end

  # Waits for the held request while watching the client and the key: when
  # the client leaves, or the key no longer grants the request, the request
  # is killed, which closes its connection to funrun (funrun then drops its
  # waiter). The key is read from the table at each check (a lookup every
  # @client_check_ms) rather than told by the key's `disconnect` broadcast:
  # a request process serves many requests of a keep-alive connection, and
  # a subscription would have to be undone after each, while the check
  # costs nothing next to the wait. Nothing reaches the client during the
  # wait; the answer itself is checked again before it goes out.
  defp await_held(conn, task) do
    case Task.yield(task, @client_check_ms) do
      {:ok, result} ->
        {conn, result}

      {:exit, _} ->
        {conn, {:error, :held_request_failed}}

      nil ->
        with :ok <- ApiKey.recheck(conn),
             {:open, conn} <- client(conn) do
          await_held(conn, task)
        else
          {:refused, _} = refused ->
            Task.shutdown(task, :brutal_kill)
            {conn, refused}

          :gone ->
            Task.shutdown(task, :brutal_kill)
            {conn, :client_gone}
        end
    end
  end

  # Bandit (HTTP/1): a non-blocking read of the client's socket. Bytes the
  # client already sent (a pipelined request) are kept for Bandit to read.
  defp client(
         %Plug.Conn{adapter: {Bandit.Adapter, %{transport: %Bandit.HTTP1.Socket{} = t} = a}} =
           conn
       ) do
    case ThousandIsland.Socket.recv(t.socket, 0, 0) do
      {:error, :timeout} ->
        {:open, conn}

      {:ok, data} ->
        buffered = IO.iodata_to_binary([t.buffer, data])
        {:open, %{conn | adapter: {Bandit.Adapter, %{a | transport: %{t | buffer: buffered}}}}}

      {:error, _} ->
        :gone
    end
  end

  defp client(conn), do: {:open, conn}

  # Nothing can reach a client that left: its connection is closed without
  # an answer (a write would only fail, and be logged as an error).
  defp client_gone(%Plug.Conn{adapter: {Bandit.Adapter, %{transport: t} = a}} = conn) do
    transport = %{t | keepalive: false}
    %{conn | state: :sent, status: 499, adapter: {Bandit.Adapter, %{a | transport: transport}}}
  end

  defp client_gone(conn), do: send_resp(conn, 499, "")

  defp answer(result, conn, key, segments, opted_in) do
    case result do
      {:ok, %{status: status, body: body} = response} when is_binary(body) ->
        if binary_type?(response) do
          # History exports (`/functions/history/...`): passed through
          # undecoded, and charged by size on top of the request.
          charge_export(key, segments, byte_size(body))

          conn
          |> put_resp_header("cache-control", "no-store")
          |> pass_header(response, "x-zyrk-export-usage")
          |> put_resp_content_type(content_type(response), nil)
          |> send_resp(status, body)
        else
          conn
          |> then(&if(opted_in, do: pass_header(&1, response, @waited_header), else: &1))
          |> put_status(status)
          |> json(decode(body))
        end

      {:ok, %{status: status, body: body} = response} ->
        conn
        |> then(&if(opted_in, do: pass_header(&1, response, @waited_header), else: &1))
        |> put_status(status)
        |> json(body)

      {:error, _} ->
        unavailable(conn, key)
    end
  end

  # funrun answers an export within its 15 s request limit (a read stops
  # between hours after FUNRUN_EXPORT_READ_MS, at most 14 s, and answers
  # `resumeAfterHour`): the gateway waits a little longer, so it never gives
  # up on an answer funrun has already charged to the account's budget.
  @export_timeout 20_000
  @export_response ~w(content-type content-length x-zyrk-export-usage retry-after)

  # Reads for local runs: exported hours (`history/...`), and the JSON of
  # `ctx.data.tokenTotals`, `tokenInfo` and `volumeSearch` (`totals/{mint}`,
  # `info/{mint}`, `volume/search`), relayed byte for byte: the JSON is the
  # text a hosted call parses, never decoded and encoded again here. Only
  # hours are charged by size (`charge_export/3`): a JSON answer is one
  # request, under a MiB anyway (a search page holds at most 1000 items).
  defp export_read?(["history" | _]), do: true
  defp export_read?(["totals", _]), do: true
  defp export_read?(["info", _]), do: true
  defp export_read?(["volume", "search"]), do: true
  defp export_read?(_), do: false

  # `GET /v1/functions/history/*`: streamed to the client as funrun sends it
  # (an hour may weigh 64 MiB: never held whole in memory), then charged by
  # size on top of the request.
  defp export(conn, key, segments, base, secret) do
    request = [
      method: :get,
      url: upstream_url(base, segments, conn.query_string),
      auth: {:bearer, secret},
      headers: [{"x-functions-account", key.account_id}],
      receive_timeout: @export_timeout
    ]

    case stream(conn, request, @export_response) do
      {:done, conn, bytes} ->
        charge_export(key, segments, bytes)
        conn

      {:cut, conn, %{relayed: bytes}, code, started} ->
        charge_export(key, segments, bytes)
        cut(conn, code, started)

      {:not_started, conn, {:ok, response}} ->
        conn |> copy_headers(response, @export_response) |> send_resp(response.status, "")

      {:not_started, conn, {:error, _}} ->
        unavailable(conn, key)
    end
  end

  # funrun could not be reached: the request admitted for it is given back
  # (its key and its account's daily count).
  defp unavailable(conn, key) do
    if is_binary(key["keyId"]), do: Gateway.Usage.incr_request(key, -1)
    conn |> put_status(503) |> json(%{error: "functions_unavailable"})
  end

  # ---- user storage --------------------------------------------------------
  #
  # `/v1/functions/storage/{area}/{key}` and friends, proxied to funrun's
  # `/v1/storage/*` with the key's account in `x-functions-account` (funrun
  # isolates accounts by that header only). Bodies stream both ways in
  # chunks of at most @chunk bytes: an upload is read from the client as it
  # is sent to funrun, a download is sent to the client as it arrives.

  @chunk 1_048_576
  @max_storage_bytes 64 * 1_048_576
  @max_key_bytes 512
  @forwarded_request ~w(content-type content-length range if-none-match if-match)
  @forwarded_response ~w(content-type content-length content-range etag last-modified
                         x-expires-at accept-ranges cache-control x-content-type-options
                         content-security-policy content-disposition)
  @conn_key {__MODULE__, :storage_conn}
  @started_key {__MODULE__, :storage_started}
  @relayed_key {__MODULE__, :storage_relayed}
  @forwarded_key {__MODULE__, :storage_forwarded}
  @client_gone_key {__MODULE__, :client_gone}
  @uploaded_key {__MODULE__, :storage_uploaded}
  @cut_key {__MODULE__, :key_cut}

  def storage(conn, %{"path" => segments}) do
    conn = ApiKey.functions_route(conn)
    key = conn.assigns.api_key
    base = Application.get_env(:gateway, :functions_url)
    secret = Application.get_env(:gateway, :functions_token)
    max = Application.get_env(:gateway, :functions_storage_max_bytes, @max_storage_bytes)
    length = content_length(conn)

    cond do
      key.functions_enabled != true or not is_binary(key.account_id) ->
        conn |> put_status(403) |> json(%{error: "functions_disabled"})

      not is_binary(base) or not is_binary(secret) ->
        conn |> put_status(503) |> json(%{error: "functions_unavailable"})

      not valid_storage_path?(segments) ->
        storage_error(conn, 400, "invalid_request", "Invalid storage path")

      conn.method not in ["GET", "HEAD", "PUT", "DELETE"] ->
        storage_error(conn, 405, "invalid_request", "Use GET, HEAD, PUT or DELETE")

      conn.method == "PUT" and length == nil ->
        storage_error(conn, 411, "invalid_request", "PUT needs a content-length")

      conn.method == "PUT" and length > max ->
        storage_error(conn, 413, "too_large", "An object is limited to #{max} bytes")

      true ->
        forward_storage(conn, segments, key, base, secret)
    end
  end

  defp content_length(conn) do
    with [value] <- get_req_header(conn, "content-length"),
         {n, ""} when n >= 0 <- Integer.parse(value) do
      n
    else
      _ -> nil
    end
  end

  # A key segment is never empty, `.` or `..` (an URL cannot carry them:
  # clients and proxies collapse them), nor a control character.
  defp valid_storage_path?([area | key]) do
    area in ["short", "long", "durable", "usage"] and
      byte_size(Enum.join(key, "/")) <= @max_key_bytes and
      Enum.all?(key, fn segment ->
        segment not in ["", ".", ".."] and String.valid?(segment) and
          not String.match?(segment, ~r/[\x00-\x1f\x7f]/u)
      end)
  end

  defp valid_storage_path?(_), do: false

  defp storage_error(conn, status, code, message) do
    conn
    |> put_status(status)
    |> json(%{error: %{kind: "program", code: code, message: message}})
  end

  defp forward_storage(conn, segments, key, base, secret) do
    account = key.account_id
    path = Enum.map_join(segments, "/", &URI.encode(&1, fn c -> URI.char_unreserved?(c) end))
    query = if conn.query_string == "", do: "", else: "?" <> conn.query_string

    headers =
      [{"x-functions-account", account}] ++
        for {name, value} <- conn.req_headers,
            name in @forwarded_request or String.starts_with?(name, "x-meta-"),
            do: {name, value}

    request = [
      method: conn.method |> String.downcase() |> String.to_existing_atom(),
      url: base <> "/v1/storage/" <> path <> query,
      auth: {:bearer, secret},
      headers: headers,
      receive_timeout: 120_000
    ]

    {request, uploaded} =
      if conn.method == "PUT",
        do: {Keyword.put(request, :body, upload_stream()), content_length(conn) || 0},
        else: {request, 0}

    case stream(conn, request, @forwarded_response) do
      {:done, conn, bytes} ->
        charge_bytes(key, uploaded + bytes)
        conn

      {:cut, conn, %{relayed: bytes, uploaded: sent}, code, started} ->
        # What crossed the gateway before the cut: the bytes funrun was
        # sent (an upload cut midway is never committed: funrun sees its
        # body interrupted) and the bytes relayed to the client.
        charge_bytes(key, sent + bytes)
        cut(conn, code, started)

      {:not_started, conn, {:ok, response}} ->
        if response.status in 200..299, do: charge_bytes(key, uploaded)
        conn |> copy_headers(response, @forwarded_response) |> send_resp(response.status, "")

      {:not_started, conn, {:error, _}} ->
        unavailable(conn, key)
    end
  end

  # Raised when funrun's body is cut after the client's response started: the
  # connection is then closed without the final chunk, so the client sees a
  # broken transfer, never a short file that looks complete.
  defmodule UpstreamCut do
    defexception message: "funrun's answer was cut while relayed"
  end

  # Runs `request` with funrun's body relayed to the client as it arrives.
  # `{:done, conn, bytes}` once relayed whole; `{:not_started, conn, result}`
  # when no body came (the caller answers); `{:cut, conn, %{relayed:,
  # uploaded:}, code, started}` when the key stopped granting the request
  # (`cut/3` answers); raises `UpstreamCut` when the body broke off midway.
  defp stream(conn, request, forwarded) do
    request =
      [
        retry: false,
        redirect: false,
        raw: true,
        decode_body: false,
        into: &relay/2,
        # HTTP/1 only: Finch then runs the request in this process, so the
        # body stream (`upload_stream/0`) and `relay/2` read and write `conn`
        # through this process's dictionary. An HTTP/2 pool would run them in
        # the pool's process, where `read_body/2` and `chunk/2` are not allowed.
        connect_options: [protocols: [:http1]]
      ]
      |> Keyword.merge(request)
      |> Keyword.merge(Application.get_env(:gateway, :functions_req_options, []))

    Process.put(@conn_key, conn)
    Process.put(@relayed_key, 0)
    Process.put(@uploaded_key, 0)
    Process.put(@forwarded_key, forwarded)
    Process.delete(@started_key)
    Process.delete(@cut_key)

    # An upload cut midway throws out of its body stream: Finch then drops
    # (closes) the connection to funrun, which sees the body interrupted and
    # commits nothing.
    result =
      try do
        Req.request(request)
      catch
        :throw, @cut_key -> {:error, :key_cut}
      end

    conn = Process.delete(@conn_key)
    started = Process.delete(@started_key)
    bytes = Process.delete(@relayed_key)
    uploaded = Process.delete(@uploaded_key)
    cut = Process.delete(@cut_key)
    Process.delete(@forwarded_key)

    case {result, started} do
      _ when cut != nil ->
        Process.delete(@client_gone_key)
        {:cut, conn, %{relayed: bytes, uploaded: uploaded}, cut, started == true}

      {{:ok, _}, true} ->
        # Relayed whole, or the client left (then nothing is left to tell it).
        Process.delete(@client_gone_key)
        {:done, conn, bytes}

      {{:error, _}, true} ->
        raise UpstreamCut

      _ ->
        {:not_started, conn, result}
    end
  end

  # The client's body, read in chunks as funrun takes it (the conn read so
  # far lives in the process dictionary: Req consumes the stream in this
  # process). Each chunk is passed on only if the key still grants the
  # request, checked once the chunk is in hand (a client that pauses never
  # sends anything to funrun while paused).
  defp upload_stream do
    Stream.resource(
      fn -> :more end,
      fn
        :done ->
          {:halt, :done}

        :more ->
          conn = Process.get(@conn_key)

          case read_body(conn, length: @chunk, read_length: @chunk, read_timeout: 60_000) do
            {:ok, data, conn} ->
              {[pass_on(conn, data)], :done}

            {:more, data, conn} ->
              {[pass_on(conn, data)], :more}

            {:error, _} ->
              {:halt, :done}
          end
      end,
      fn _ -> :ok end
    )
  end

  defp pass_on(conn, data) do
    Process.put(@conn_key, conn)

    case ApiKey.recheck(conn) do
      :ok ->
        Process.put(@uploaded_key, Process.get(@uploaded_key, 0) + byte_size(data))
        data

      {:refused, code} ->
        Process.put(@cut_key, code)
        throw(@cut_key)
    end
  end

  # funrun's answer, relayed to the client as it arrives (same process as
  # the request: see `connect_options` in `forward_storage/5`), each chunk
  # only if the key still grants the request (one table lookup per chunk).
  defp relay({:data, data}, {req, response}) do
    conn = Process.get(@conn_key)

    case ApiKey.recheck(conn) do
      :ok ->
        relay_chunk(conn, data, req, response)

      {:refused, code} ->
        # Finch drops the connection to funrun: nothing more is read.
        Process.put(@cut_key, code)
        {:halt, {req, response}}
    end
  end

  defp relay_chunk(conn, data, req, response) do
    conn =
      if Process.get(@started_key) do
        conn
      else
        Process.put(@started_key, true)

        forwarded = Process.get(@forwarded_key)

        conn
        |> copy_headers(response, forwarded)
        |> then(
          &if(forwarded == @export_response,
            do: put_resp_header(&1, "cache-control", "no-store"),
            else: &1
          )
        )
        |> send_chunked(response.status)
      end

    case chunk(conn, data) do
      {:ok, conn} ->
        Process.put(@conn_key, conn)
        Process.put(@relayed_key, Process.get(@relayed_key, 0) + byte_size(data))
        {:cont, {req, response}}

      {:error, _} ->
        # The client left: nothing more to relay.
        Process.put(@client_gone_key, true)
        {:halt, {req, response}}
    end
  end

  # The key stopped granting a streamed request. Nothing sent yet: the
  # refusal, and the connection closed after it (an upload's unread rest is
  # not drained). A body already started: the connection is reset, with
  # neither the final chunk nor the bytes still in this side's send buffer
  # (SO_LINGER 0): the client sees a broken transfer, never a complete-
  # looking short file, and gets at most what had already left this
  # machine (nothing is written after the cut).
  defp cut(conn, code, false) do
    conn
    |> ApiKey.refuse(code)
    |> put_resp_header("connection", "close")
    |> send_resp()
  end

  defp cut(
         %Plug.Conn{adapter: {Bandit.Adapter, %{transport: %Bandit.HTTP1.Socket{} = t} = a}} =
           conn,
         _code,
         true
       ) do
    _ = ThousandIsland.Socket.setopts(t.socket, linger: {true, 0})
    _ = ThousandIsland.Socket.close(t.socket)
    transport = %{t | keepalive: false}
    %{conn | state: :sent, adapter: {Bandit.Adapter, %{a | transport: transport}}}
  end

  # Another adapter (HTTP/2, tests): an exception after the head resets the
  # stream.
  defp cut(_conn, _code, true), do: raise(UpstreamCut, "the key changed while relayed")

  defp copy_headers(conn, response, forwarded) do
    Enum.reduce(response.headers, conn, fn {name, values}, conn ->
      if name in forwarded or String.starts_with?(name, "x-meta-"),
        do: put_resp_header(conn, name, Enum.join(List.wrap(values), ", ")),
        else: conn
    end)
  end

  # One extra request per **whole** MiB (rounded down) of an export answer
  # or of a storage transfer (bytes uploaded plus bytes downloaded): an hour
  # of a busy token costs what it weighs, while the many small answers (under
  # 1 MiB) cost just their request. Rounded down rather than "per MiB
  # started": a 10 KiB object would otherwise cost twice a plain request.
  @export_unit 1_048_576

  @doc false
  def export_cost(bytes), do: div(bytes, @export_unit)

  defp charge_export(key, ["history" | _], bytes), do: charge_bytes(key, bytes)
  defp charge_export(_, _, _), do: :ok

  defp charge_bytes(key, bytes) do
    extra = export_cost(bytes)
    if extra > 0 and is_binary(key["keyId"]), do: Gateway.Usage.incr_request(key, extra)
    :ok
  end

  defp content_type(response) do
    case Req.Response.get_header(response, "content-type") do
      [ct | _] -> ct
      _ -> "application/octet-stream"
    end
  end

  defp binary_type?(response) do
    ct = content_type(response)

    String.starts_with?(ct, "application/vnd.zyrk.") or
      String.starts_with?(ct, "application/octet-stream")
  end

  defp pass_header(conn, response, name) do
    case Req.Response.get_header(response, name) do
      [v | _] -> put_resp_header(conn, name, v)
      _ -> conn
    end
  end

  defp decode(body) do
    case Jason.decode(body) do
      {:ok, v} -> v
      _ -> %{error: "upstream_error"}
    end
  end
end
