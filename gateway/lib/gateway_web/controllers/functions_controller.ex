defmodule GatewayWeb.FunctionsController do
  use Phoenix.Controller, formats: [:json]
  import Plug.Conn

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
    conn = fetch_query_params(conn)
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

      conn.method == "GET" and match?(["history" | _], segments) ->
        export(conn, key, segments, base, secret)

      true ->
        request = [
          method: conn.method,
          url: base <> "/v1/" <> Enum.join(segments, "/"),
          auth: {:bearer, secret},
          headers: [{"x-functions-account", key.account_id}],
          params: conn.query_params,
          receive_timeout: 30_000,
          retry: false,
          redirect: false
        ]

        request =
          if conn.method in ["POST", "PUT", "PATCH"],
            do: Keyword.put(request, :json, conn.body_params),
            else: request

        case Req.request(
               Keyword.merge(request, Application.get_env(:gateway, :functions_req_options, []))
             ) do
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
              conn |> put_status(status) |> json(decode(body))
            end

          {:ok, %{status: status, body: body}} ->
            conn |> put_status(status) |> json(body)

          {:error, _} ->
            unavailable(conn, key)
        end
    end
  end

  # funrun answers an export within its 15 s request limit (a read stops
  # between hours after FUNRUN_EXPORT_READ_MS, at most 14 s, and answers
  # `resumeAfterHour`): the gateway waits a little longer, so it never gives
  # up on an answer funrun has already charged to the account's budget.
  @export_timeout 20_000
  @export_response ~w(content-type content-length x-zyrk-export-usage retry-after)

  # `GET /v1/functions/history/*`: streamed to the client as funrun sends it
  # (an hour may weigh 64 MiB: never held whole in memory), then charged by
  # size on top of the request.
  defp export(conn, key, segments, base, secret) do
    request = [
      method: :get,
      url: base <> "/v1/" <> Enum.join(segments, "/"),
      auth: {:bearer, secret},
      headers: [{"x-functions-account", key.account_id}],
      params: conn.query_params,
      receive_timeout: @export_timeout
    ]

    case stream(conn, request, @export_response) do
      {:done, conn, bytes} ->
        charge_export(key, segments, bytes)
        conn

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

  def storage(conn, %{"path" => segments}) do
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
  # when no body came (the caller answers); raises `UpstreamCut` when the
  # body broke off midway.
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
    Process.put(@forwarded_key, forwarded)
    Process.delete(@started_key)
    result = Req.request(request)
    conn = Process.delete(@conn_key)
    started = Process.delete(@started_key)
    bytes = Process.delete(@relayed_key)
    Process.delete(@forwarded_key)

    case {result, started} do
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
  # process).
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
              Process.put(@conn_key, conn)
              {[data], :done}

            {:more, data, conn} ->
              Process.put(@conn_key, conn)
              {[data], :more}

            {:error, _} ->
              {:halt, :done}
          end
      end,
      fn _ -> :ok end
    )
  end

  # funrun's answer, relayed to the client as it arrives (same process as
  # the request: see `connect_options` in `forward_storage/5`).
  defp relay({:data, data}, {req, response}) do
    conn = Process.get(@conn_key)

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
