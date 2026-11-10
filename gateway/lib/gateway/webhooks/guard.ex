defmodule Gateway.Webhooks.Guard do
  @moduledoc """
  SSRF guard of outbound webhooks. A user URL is parsed, its host resolved
  once per delivery, and the delivery refused if **any** resolved address is
  private, loopback, link-local (cloud metadata included), CGNAT, multicast,
  reserved or in a Docker range. The caller connects to the returned,
  checked address (pinned): a second resolution (DNS rebinding) never
  happens.

  `:webhook_blocked_cidrs` (app env, `WEBHOOK_BLOCKED_CIDRS` in production)
  adds ranges: our own public addresses (a webhook to the gateway or funrun
  from outside), the Docker networks of the host when they are not in the
  usual private ranges.

  Ports: 443 (the default) and 8443 only, as funrun accepts them
  (`crates/funrun/src/webhooks.rs`, `WEBHOOK_PORTS`); any port only with
  `allow_http` (tests and local development).
  """
  import Bitwise

  @v4 [
    {{0, 0, 0, 0}, 8},
    {{10, 0, 0, 0}, 8},
    # CGNAT
    {{100, 64, 0, 0}, 10},
    {{127, 0, 0, 0}, 8},
    # Link-local, 169.254.169.254 (cloud metadata)
    {{169, 254, 0, 0}, 16},
    # Docker's default bridges live here
    {{172, 16, 0, 0}, 12},
    {{192, 0, 0, 0}, 24},
    {{192, 0, 2, 0}, 24},
    {{192, 88, 99, 0}, 24},
    {{192, 168, 0, 0}, 16},
    {{198, 18, 0, 0}, 15},
    {{198, 51, 100, 0}, 24},
    {{203, 0, 113, 0}, 24},
    {{224, 0, 0, 0}, 4},
    {{240, 0, 0, 0}, 4}
  ]

  @v6 [
    {{0, 0, 0, 0, 0, 0, 0, 0}, 128},
    {{0, 0, 0, 0, 0, 0, 0, 1}, 128},
    # IPv4-mapped and IPv4-compatible blocks as a whole (the mapped ones are
    # also judged by their IPv4 address below; never a public destination)
    {{0, 0, 0, 0, 0, 0xFFFF, 0, 0}, 96},
    {{0, 0, 0, 0, 0, 0, 0, 0}, 96},
    # Discard prefix
    {{0x100, 0, 0, 0, 0, 0, 0, 0}, 64},
    {{0x2001, 0xDB8, 0, 0, 0, 0, 0, 0}, 32},
    # Teredo and 6to4 tunnel to arbitrary IPv4 addresses
    {{0x2001, 0, 0, 0, 0, 0, 0, 0}, 32},
    {{0x2002, 0, 0, 0, 0, 0, 0, 0}, 16},
    # Unique local (fd00:ec2::254 is AWS metadata)
    {{0xFC00, 0, 0, 0, 0, 0, 0, 0}, 7},
    {{0xFE80, 0, 0, 0, 0, 0, 0, 0}, 10},
    {{0xFEC0, 0, 0, 0, 0, 0, 0, 0}, 10},
    {{0xFF00, 0, 0, 0, 0, 0, 0, 0}, 8}
  ]

  @type target :: %{
          scheme: :https | :http,
          host: String.t(),
          port: :inet.port_number(),
          path: String.t()
        }

  @ports [443, 8443]

  @doc """
  Parses a webhook URL: https only (http when `allow_http`), no user info,
  over https a host name, never an IP address (no valid SNI or certificate
  name for it), port 443 or 8443 (any with `allow_http`).
  """
  @spec parse(String.t(), boolean()) :: {:ok, target()} | {:error, :invalid_url}
  def parse(url, allow_http \\ false) when is_binary(url) do
    case URI.new(url) do
      {:ok, %URI{scheme: scheme, host: host, userinfo: nil, fragment: nil} = uri}
      when is_binary(host) and host != "" and
             (scheme == "https" or (scheme == "http" and allow_http)) ->
        cond do
          scheme == "https" and ip_literal?(host) -> {:error, :invalid_url}
          not allow_http and (uri.port || 443) not in @ports -> {:error, :invalid_url}
          true -> target(uri, scheme, host)
        end

      _ ->
        {:error, :invalid_url}
    end
  end

  defp ip_literal?(host) do
    bare = host |> String.trim_leading("[") |> String.trim_trailing("]")
    match?({:ok, _}, :inet.parse_strict_address(String.to_charlist(bare)))
  end

  defp target(uri, scheme, host) do
    path = (uri.path || "/") <> if(uri.query, do: "?" <> uri.query, else: "")

    {:ok,
     %{
       scheme: String.to_atom(scheme),
       host: host,
       port: uri.port || if(scheme == "https", do: 443, else: 80),
       path: path
     }}
  end

  @doc """
  Resolves `host` (A and AAAA) with `resolver` and returns the first address
  if none is blocked. An IP literal is checked as is.
  """
  @spec resolve(
          String.t(),
          (charlist() -> [:inet.ip_address()]),
          [:inet.ip_address()],
          timeout()
        ) ::
          {:ok, :inet.ip_address()} | {:error, :blocked_address | :dns_error | :timeout}
  def resolve(host, resolver \\ &default_resolver/1, allow \\ [], timeout \\ 5_000) do
    bare = host |> String.trim_leading("[") |> String.trim_trailing("]")

    addresses =
      case :inet.parse_strict_address(String.to_charlist(bare)) do
        {:ok, ip} -> [ip]
        {:error, _} -> bounded(fn -> resolver.(String.to_charlist(bare)) end, timeout)
      end

    cond do
      addresses == :timeout -> {:error, :timeout}
      addresses == [] -> {:error, :dns_error}
      Enum.any?(addresses, &(blocked?(&1) and &1 not in allow)) -> {:error, :blocked_address}
      true -> {:ok, hd(addresses)}
    end
  end

  # The resolver in a task of its own, killed at the deadline (`:inet`
  # lookups have no timeout of their own).
  defp bounded(fun, timeout) do
    task = Task.async(fun)

    case Task.yield(task, max(timeout, 0)) || Task.shutdown(task, :brutal_kill) do
      {:ok, addresses} -> addresses
      _ -> :timeout
    end
  end

  def default_resolver(host) do
    v4 =
      case :inet.getaddrs(host, :inet) do
        {:ok, list} -> list
        _ -> []
      end

    v6 =
      case :inet.getaddrs(host, :inet6) do
        {:ok, list} -> list
        _ -> []
      end

    v4 ++ v6
  end

  @doc "Whether a delivery to this address is refused."
  @spec blocked?(:inet.ip_address()) :: boolean()
  def blocked?({a, b, c, d} = ip)
      when a in 0..255 and b in 0..255 and c in 0..255 and d in 0..255 do
    ip == {255, 255, 255, 255} or Enum.any?(@v4 ++ extra(4), &in_range?(ip, &1))
  end

  # IPv4-mapped (::ffff:a.b.c.d) and IPv4-compatible (::a.b.c.d): always
  # refused (a host answering such an AAAA is either broken or aiming at
  # the IPv4 side of our own stack). NAT64 (64:ff9b::a.b.c.d) is judged by
  # its IPv4 address.
  def blocked?({0, 0, 0, 0, 0, 0xFFFF, _, _}), do: true
  def blocked?({0, 0, 0, 0, 0, 0, _, _}), do: true
  def blocked?({0x64, 0xFF9B, 0, 0, 0, 0, hi, lo}), do: blocked?(v4_of(hi, lo))
  # Local-use NAT64 (RFC 8215): translated by the operator's own gateway.
  def blocked?({0x64, 0xFF9B, 1, _, _, _, _, _}), do: true

  def blocked?({_, _, _, _, _, _, _, _} = ip),
    do: Enum.any?(@v6 ++ extra(8), &in_range?(ip, &1))

  def blocked?(_), do: true

  defp v4_of(hi, lo), do: {hi >>> 8, hi &&& 0xFF, lo >>> 8, lo &&& 0xFF}

  defp extra(size) do
    :gateway
    |> Application.get_env(:webhook_blocked_cidrs, [])
    |> cidrs!()
    |> Enum.filter(fn {ip, _} -> tuple_size(ip) == size end)
  end

  @doc """
  `{address, prefix bits}` ranges from a list of them, or from the text of
  `WEBHOOK_BLOCKED_CIDRS` (`"203.0.113.7, 198.51.100.0/24, 2001:db8::/32"`,
  an address alone is the address only). Raises on an invalid entry (checked
  at startup).
  """
  def cidrs!(list) when is_list(list), do: list

  def cidrs!(text) when is_binary(text) do
    key = {__MODULE__, :cidrs, text}

    case :persistent_term.get(key, nil) do
      nil ->
        parsed =
          text
          |> String.split([",", " ", "\n"], trim: true)
          |> Enum.map(&cidr!/1)

        :persistent_term.put(key, parsed)
        parsed

      parsed ->
        parsed
    end
  end

  defp cidr!(entry) do
    {addr, bits} =
      case String.split(entry, "/") do
        [a] -> {a, nil}
        [a, b] -> {a, String.to_integer(b)}
        _ -> raise ArgumentError, "invalid CIDR #{inspect(entry)}"
      end

    case :inet.parse_strict_address(String.to_charlist(addr)) do
      {:ok, ip} ->
        max = if tuple_size(ip) == 4, do: 32, else: 128
        bits = bits || max
        unless bits in 0..max, do: raise(ArgumentError, "invalid CIDR #{inspect(entry)}")
        {ip, bits}

      _ ->
        raise ArgumentError, "invalid CIDR #{inspect(entry)}"
    end
  end

  defp in_range?(ip, {net, bits}) when tuple_size(ip) == tuple_size(net) do
    width = if tuple_size(ip) == 4, do: 8, else: 16
    total = tuple_size(ip) * width
    mask = (1 <<< total) - (1 <<< (total - bits))
    (to_int(ip, width) &&& mask) == (to_int(net, width) &&& mask)
  end

  defp in_range?(_, _), do: false

  defp to_int(ip, width),
    do: ip |> Tuple.to_list() |> Enum.reduce(0, fn part, acc -> (acc <<< width) + part end)
end
