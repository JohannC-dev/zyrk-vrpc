defmodule Gateway.Webhooks.Deliver do
  @moduledoc """
  One webhook delivery: parse the URL, resolve and check the address
  (`Gateway.Webhooks.Guard`), connect to **that** address (pinned; TLS still
  verifies the certificate against the host name), POST the signed body, read
  the status and at most #{4096} bytes of the response, close.

  No redirects (a 3xx is reported as `redirect`), no proxy (Mint does not read
  proxy variables), one connection per delivery, a hard deadline of
  `timeoutMs` for DNS + connect + send + response (the resolution in a task
  killed at the deadline, `send_timeout` on the socket; the worker kills the
  whole delivery past it).

  Errors reported: `invalid_url`, `blocked_address`, `dns_error`, `timeout`,
  `connect_error` (refused, cut or TLS failure, not told apart), `redirect`.

  Returns the report funrun expects on `POST /internal/webhooks/result`.
  """
  @max_body 4096

  @doc """
  Options (tests): `:resolver`, `:allow` (addresses exempt from the guard),
  `:allow_http`, `:connect` (a 4-arity function like `Mint.HTTP.connect/4`).
  """
  def run(message, opts \\ []) do
    started = System.monotonic_time(:millisecond)
    timeout = min(message["timeoutMs"] || 5_000, 5_000)
    deadline = started + timeout

    outcome =
      with {:ok, target} <-
             Gateway.Webhooks.Guard.parse(
               message["url"],
               Keyword.get(opts, :allow_http, allow_http?())
             ),
           {:ok, ip} <-
             Gateway.Webhooks.Guard.resolve(
               target.host,
               Keyword.get(opts, :resolver, &Gateway.Webhooks.Guard.default_resolver/1),
               Keyword.get(opts, :allow, Application.get_env(:gateway, :webhook_allow, [])),
               deadline - System.monotonic_time(:millisecond)
             ) do
        post(target, ip, message, deadline, Keyword.get(opts, :connect, &Mint.HTTP.connect/4))
      end

    latency = System.monotonic_time(:millisecond) - started
    report(message, outcome, latency)
  end

  defp allow_http?, do: Application.get_env(:gateway, :webhook_allow_http, false)

  defp report(message, outcome, latency) do
    base = %{"id" => message["id"], "attempt" => message["attempt"], "latencyMs" => latency}

    case outcome do
      {:status, status, _headers} when status in 300..399 ->
        Map.merge(base, %{"status" => status, "error" => "redirect"})

      {:status, status, headers} ->
        base
        |> Map.put("status", status)
        |> put_retry_after(status, headers)

      {:error, reason} ->
        Map.put(base, "error", to_string(reason))
    end
  end

  defp put_retry_after(report, status, headers) when status in [429, 503] do
    case List.keyfind(headers, "retry-after", 0) do
      {_, value} ->
        case Integer.parse(value) do
          {seconds, ""} when seconds >= 0 -> Map.put(report, "retryAfterMs", seconds * 1000)
          _ -> report
        end

      nil ->
        report
    end
  end

  defp put_retry_after(report, _, _), do: report

  defp post(target, ip, message, deadline, connect) do
    remaining = max(deadline - System.monotonic_time(:millisecond), 1)

    # `send_timeout`: a receiver that stops reading cannot hold the send
    # past the deadline (the socket is then closed).
    transport_opts =
      [timeout: remaining, send_timeout: remaining, send_timeout_close: true] ++
        if target.scheme == :https,
          do: [
            server_name_indication: String.to_charlist(target.host),
            verify: :verify_peer,
            cacerts: :public_key.cacerts_get(),
            customize_hostname_check: [
              match_fun: :public_key.pkix_verify_hostname_match_fun(:https)
            ]
          ],
          else: []

    # `hostname`: Host header and certificate checks use the name, the
    # socket goes to the checked address.
    case connect.(target.scheme, ip, target.port,
           hostname: target.host,
           transport_opts: transport_opts,
           protocols: [:http1],
           mode: :passive
         ) do
      {:ok, conn} ->
        headers = Enum.map(message["headers"] || %{}, fn {k, v} -> {k, v} end)

        result =
          case Mint.HTTP.request(conn, "POST", target.path, headers, message["body"]) do
            {:ok, conn, ref} -> read(conn, ref, deadline, nil, nil, 0)
            {:error, conn, error} -> {:error, classify(error), conn}
          end

        case result do
          {:status, status, resp_headers, conn} ->
            resp_headers = resp_headers || []
            Mint.HTTP.close(conn)
            {:status, status, resp_headers}

          {:error, reason, conn} ->
            abort(conn)
            {:error, reason}
        end

      {:error, error} ->
        {:error, classify(error)}
    end
  end

  # Reads until the status and headers arrived (the body is never needed;
  # at most one read of it, under the cap) or the deadline passes.
  defp read(conn, ref, deadline, status, headers, bytes) do
    remaining = deadline - System.monotonic_time(:millisecond)

    if remaining <= 0 do
      {:error, :timeout, conn}
    else
      case Mint.HTTP.recv(conn, 0, remaining) do
        {:ok, conn, responses} ->
          {status, headers, bytes, done} =
            Enum.reduce(responses, {status, headers, bytes, false}, fn
              {:status, ^ref, s}, {_, h, b, d} -> {s, h, b, d}
              {:headers, ^ref, h}, {s, _, b, d} -> {s, downcase(h), b, d}
              {:data, ^ref, data}, {s, h, b, d} -> {s, h, b + byte_size(data), d}
              {:done, ^ref}, {s, h, b, _} -> {s, h, b, true}
              _, acc -> acc
            end)

          cond do
            status != nil and (headers != nil or done or bytes >= @max_body) ->
              {:status, status, headers, conn}

            true ->
              read(conn, ref, deadline, status, headers, bytes)
          end

        {:error, conn, error, _} ->
          if status,
            do: {:status, status, headers || [], conn},
            else: {:error, classify(error), conn}
      end
    end
  end

  # Closes at once, unsent data dropped (RST): a plain close waits up to 5 s
  # for a receiver that stopped reading to take what is queued.
  defp abort(conn) do
    try do
      case Mint.HTTP.get_socket(conn) do
        socket when is_port(socket) -> :inet.setopts(socket, linger: {true, 0})
        socket -> :ssl.setopts(socket, linger: {true, 0})
      end
    rescue
      _ -> :ok
    catch
      _, _ -> :ok
    end

    Mint.HTTP.close(conn)
  end

  defp downcase(headers), do: Enum.map(headers, fn {k, v} -> {String.downcase(k), v} end)

  # What the user sees: `timeout` or `connect_error` (connection refused or
  # cut, TLS failure alike: no detail about our side of the network).
  defp classify(%Mint.TransportError{reason: :timeout}), do: :timeout
  defp classify(_), do: :connect_error
end
