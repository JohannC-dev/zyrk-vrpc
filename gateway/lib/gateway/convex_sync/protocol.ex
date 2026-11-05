defmodule Gateway.ConvexSync.Protocol do
  @moduledoc """
  Sous-ensemble du protocole de synchronisation Convex (WebSocket
  `/api/<version>/sync`) nécessaire pour s'abonner à une seule requête.

  Référence : `npm-packages/convex/src/browser/sync/protocol.ts` du dépôt
  `get-convex/convex-backend`. Ce protocole est interne à Convex : en cas de
  rupture, la gateway échoue fermée (clés refusées) et peut revenir au mode
  HTTP (`key_source: :poll`).
  """

  @query_id 0

  def query_id, do: @query_id

  def sync_url(convex_url, client_version) do
    uri = URI.parse(convex_url)
    scheme = if uri.scheme == "http", do: "ws", else: "wss"
    "#{scheme}://#{uri.authority}/api/#{client_version}/sync"
  end

  def connect(session_id, connection_count, last_close_reason, now_ms) do
    %{
      type: "Connect",
      sessionId: session_id,
      connectionCount: connection_count,
      lastCloseReason: last_close_reason,
      clientTs: now_ms
    }
  end

  def authenticate(token, base_version),
    do: %{type: "Authenticate", tokenType: "User", value: token, baseVersion: base_version}

  def subscribe(udf_path, args) do
    %{
      type: "ModifyQuerySet",
      baseVersion: 0,
      newVersion: 1,
      modifications: [%{type: "Add", queryId: @query_id, udfPath: udf_path, args: [args]}]
    }
  end

  def session_id do
    # UUID v4, comme `newSessionId()` du client JS.
    <<a::48, _::4, b::12, _::2, c::62>> = :crypto.strong_rand_bytes(16)

    <<p0::binary-4, p1::binary-2, p2::binary-2, p3::binary-2, p4::binary-6>> =
      <<a::48, 4::4, b::12, 2::2, c::62>>

    Enum.map_join([p0, p1, p2, p3, p4], "-", &Base.encode16(&1, case: :lower))
  end

  @doc """
  Décode un message serveur. Les `TransitionChunk` sont assemblés dans
  `chunks` (état opaque, `nil` au départ). Retourne `{events, chunks}` où
  `events` est une liste de :

    * `{:query_updated, value}` (valeur JSON Convex normalisée)
    * `{:query_failed, message}`
    * `{:auth_error, message}`
    * `{:fatal, message}`
    * `:ping` / `:other`
  """
  def decode(json, chunks) do
    case Jason.decode(json) do
      {:ok, %{"type" => "Ping"}} -> {[:ping], chunks}
      {:ok, %{"type" => "TransitionChunk"} = chunk} -> assemble(chunk, chunks)
      {:ok, message} when chunks == nil -> {events(message), nil}
      {:ok, _} -> {[{:fatal, "unexpected message while buffering transition chunks"}], nil}
      {:error, _} -> {[{:fatal, "invalid JSON from server"}], nil}
    end
  end

  defp assemble(
         %{"chunk" => part, "partNumber" => n, "totalParts" => total, "transitionId" => id},
         chunks
       )
       when is_binary(part) and is_integer(n) and is_integer(total) and total > 0 do
    buffer = chunks || %{id: id, total: total, parts: []}

    cond do
      buffer.id != id or buffer.total != total or n != length(buffer.parts) ->
        {[{:fatal, "invalid transition chunk"}], nil}

      n + 1 == total ->
        full = Enum.reverse([part | buffer.parts]) |> IO.iodata_to_binary()

        case Jason.decode(full) do
          {:ok, %{"type" => "Transition"} = message} -> {events(message), nil}
          _ -> {[{:fatal, "invalid assembled transition"}], nil}
        end

      true ->
        {[], %{buffer | parts: [part | buffer.parts]}}
    end
  end

  defp assemble(_, _), do: {[{:fatal, "invalid transition chunk"}], nil}

  defp events(%{"type" => "Transition", "modifications" => mods}) when is_list(mods) do
    Enum.flat_map(mods, fn
      %{"type" => "QueryUpdated", "queryId" => @query_id, "value" => value} ->
        [{:query_updated, normalize(value)}]

      %{"type" => "QueryFailed", "queryId" => @query_id} = m ->
        [{:query_failed, m["errorMessage"] || "query failed"}]

      _ ->
        []
    end)
  end

  defp events(%{"type" => "Ping"}), do: [:ping]
  defp events(%{"type" => "AuthError"} = m), do: [{:auth_error, m["error"] || "auth error"}]
  defp events(%{"type" => "FatalError"} = m), do: [{:fatal, m["error"] || "fatal error"}]
  defp events(_), do: [:other]

  @doc """
  Convertit le JSON Convex vers des termes simples : les nombres `v.number()`
  arrivent en flottants (`100.0`) et sont ramenés en entiers quand ils sont
  entiers ; `{"$integer": base64}` (int64) est décodé.
  """
  def normalize(%{"$integer" => b64}) when is_binary(b64) do
    <<n::little-signed-64>> = Base.decode64!(b64)
    n
  end

  def normalize(map) when is_map(map), do: Map.new(map, fn {k, v} -> {k, normalize(v)} end)
  def normalize(list) when is_list(list), do: Enum.map(list, &normalize/1)

  def normalize(f) when is_float(f) do
    if f == Float.round(f) and abs(f) < 9_007_199_254_740_992, do: trunc(f), else: f
  end

  def normalize(other), do: other
end
