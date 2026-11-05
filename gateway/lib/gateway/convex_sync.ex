defmodule Gateway.ConvexSync do
  @moduledoc """
  Abonnement réactif aux clés via le WebSocket de synchronisation Convex.

  * Convex ne relance la requête `gateway:subscription` que lorsqu'une
    écriture touche ce qu'elle lit. À minuit UTC, l'abonnement est rouvert
    avec le nouveau jour de consommation. Révocation quasi instantanée.
  * Authentification par JWT de la gateway (`Gateway.ConvexAuth`), renouvelé
    sur la même connexion avant expiration.
  * Fail closed : tant que la connexion est vivante et la requête valide,
    chaque message serveur (dont le ping toutes les 15 s) rafraîchit la
    fraîcheur des clés. Sinon, elles expirent après `key_max_staleness_ms`.
  """
  use GenServer
  require Logger
  alias Gateway.{ConvexAuth, Keys}
  alias Gateway.ConvexSync.Protocol

  @udf_path "gateway:subscription"
  @token_ttl_s 3_600
  @token_refresh_margin_s 300
  @max_backoff_ms 30_000

  def start_link(_), do: GenServer.start_link(__MODULE__, nil, name: __MODULE__)

  @doc "État de la connexion (pour la santé et les tests)."
  def status, do: GenServer.call(__MODULE__, :status)

  @impl true
  def init(_) do
    {:ok, key} =
      ConvexAuth.private_key(Application.fetch_env!(:gateway, :gateway_jwt_private_key))

    {:ok,
     %{
       key: key,
       session_id: Protocol.session_id(),
       connection_count: 0,
       last_close_reason: "InitialConnect",
       conn: nil,
       ref: nil,
       ws: nil,
       upgrade: %{},
       chunks: nil,
       identity: 0,
       live: false,
       failures: 0,
       timers: %{}
     }
     |> arm(:connect, 0)}
  end

  @impl true
  def handle_call(:status, _, s),
    do: {:reply, %{connected: s.ws != nil, live: s.live, connections: s.connection_count}, s}

  @impl true
  def handle_info({:timeout, ref, message}, s) do
    if Map.get(s.timers, message) == ref do
      timeout(message, %{s | timers: Map.delete(s.timers, message)})
    else
      {:noreply, s}
    end
  end

  def handle_info(message, %{conn: conn} = s) when conn != nil do
    case Mint.WebSocket.stream(conn, message) do
      {:ok, conn, responses} -> {:noreply, responses(responses, %{s | conn: conn})}
      {:error, conn, reason, _} -> {:noreply, disconnect(%{s | conn: conn}, reason)}
      :unknown -> {:noreply, s}
    end
  end

  def handle_info(_, s), do: {:noreply, s}

  defp timeout(:connect, s) do
    uri = URI.parse(Protocol.sync_url(convex_url(), client_version()))
    {http, ws} = if uri.scheme == "ws", do: {:http, :ws}, else: {:https, :wss}

    with {:ok, conn} <- Mint.HTTP.connect(http, uri.host, uri.port, protocols: [:http1]),
         {:ok, conn, ref} <- upgrade(ws, conn, uri.path) do
      {:noreply, arm(%{s | conn: conn, ref: ref, upgrade: %{}}, :inactivity, inactivity_ms())}
    else
      {:error, reason} -> {:noreply, disconnect(s, reason)}
    end
  end

  defp timeout(:inactivity, s), do: {:noreply, disconnect(s, "InactiveServer")}
  defp timeout(:rollover, s), do: {:noreply, disconnect(s, "UsageDayChanged")}

  defp timeout(:refresh_auth, s) do
    token = ConvexAuth.token(s.key, @token_ttl_s)

    case send_json(s, Protocol.authenticate(token, s.identity)) do
      {:ok, s} -> {:noreply, schedule_refresh(%{s | identity: s.identity + 1})}
      {:error, s, reason} -> {:noreply, disconnect(s, reason)}
    end
  end

  defp upgrade(ws, conn, path) do
    case Mint.WebSocket.upgrade(ws, conn, path, []) do
      {:ok, conn, ref} ->
        {:ok, conn, ref}

      {:error, conn, reason} ->
        Mint.HTTP.close(conn)
        {:error, reason}
    end
  end

  # --- Réponses HTTP / trames WebSocket ---

  defp responses([], s), do: s
  defp responses(_, %{conn: nil} = s), do: s

  defp responses([response | rest], s) do
    ref = s.ref

    case response do
      {:status, ^ref, status} ->
        responses(rest, put_in(s.upgrade[:status], status))

      {:headers, ^ref, headers} ->
        responses(rest, put_in(s.upgrade[:headers], headers))

      {:done, ^ref} when s.ws == nil ->
        case Mint.WebSocket.new(s.conn, ref, s.upgrade[:status], s.upgrade[:headers] || []) do
          {:ok, conn, ws} -> responses(rest, open(%{s | conn: conn, ws: ws}))
          {:error, conn, reason} -> disconnect(%{s | conn: conn}, reason)
        end

      {:data, ^ref, data} when s.ws != nil ->
        case Mint.WebSocket.decode(s.ws, data) do
          {:ok, ws, frames} -> responses(rest, frames(frames, %{s | ws: ws}))
          {:error, ws, reason} -> disconnect(%{s | ws: ws}, reason)
        end

      _ ->
        responses(rest, s)
    end
  end

  defp frames([], s), do: s
  defp frames(_, %{conn: nil} = s), do: s

  defp frames([frame | rest], s) do
    case frame do
      {:text, json} ->
        frames(rest, text(json, s))

      {:ping, data} ->
        case send_frame(s, {:pong, data}) do
          {:ok, s} -> frames(rest, s)
          {:error, s, reason} -> disconnect(s, reason)
        end

      {:close, code, reason} ->
        disconnect(s, "closed with code #{code}: #{reason}")

      _ ->
        frames(rest, s)
    end
  end

  defp text(json, s) do
    {events, chunks} = Protocol.decode(json, s.chunks)
    s = Enum.reduce(events, %{s | chunks: chunks}, &event/2)

    if s.conn do
      if s.live, do: Keys.touch()
      arm(s, :inactivity, inactivity_ms())
    else
      s
    end
  end

  defp event(_, %{conn: nil} = s), do: s

  defp event({:query_updated, %{"keys" => keys}}, s) do
    case Keys.put_all(keys) do
      :ok ->
        if not s.live, do: Logger.info("convex key subscription live")
        %{s | live: true, failures: 0}

      {:error, reason} ->
        Logger.error("convex key snapshot rejected: #{inspect(reason)}")
        %{s | live: false}
    end
  end

  defp event({:query_updated, _}, s) do
    Logger.error("convex key snapshot has an unexpected shape")
    %{s | live: false}
  end

  defp event({:query_failed, message}, s) do
    Logger.error("convex key subscription failed: #{message}")
    %{s | live: false}
  end

  defp event({:auth_error, message}, s), do: disconnect(s, "AuthError: #{message}")
  defp event({:fatal, message}, s), do: disconnect(s, "FatalError: #{message}")
  defp event(_, s), do: s

  # --- Cycle de vie de la connexion ---

  defp open(s) do
    token = ConvexAuth.token(s.key, @token_ttl_s)
    now = System.system_time(:millisecond)
    session = Gateway.Usage.session()

    messages = [
      Protocol.connect(s.session_id, s.connection_count, s.last_close_reason, now),
      Protocol.authenticate(token, 0),
      Protocol.subscribe(@udf_path, %{sessionId: session, day: Gateway.Usage.day(now)})
    ]

    s = %{s | connection_count: s.connection_count + 1, last_close_reason: nil, identity: 1}

    Enum.reduce_while(messages, {:ok, s}, fn message, {:ok, s} ->
      case send_json(s, message) do
        {:ok, s} -> {:cont, {:ok, s}}
        error -> {:halt, error}
      end
    end)
    |> case do
      {:ok, s} ->
        s |> schedule_refresh() |> arm(:rollover, 86_400_000 - rem(now, 86_400_000))

      {:error, s, reason} ->
        disconnect(s, reason)
    end
  end

  defp disconnect(s, reason) do
    if s.conn, do: Mint.HTTP.close(s.conn)
    reconnect(%{s | conn: nil, ref: nil, ws: nil, chunks: nil}, reason)
  end

  defp reconnect(s, reason) do
    reason = if is_binary(reason), do: reason, else: inspect(reason)
    Logger.warning("convex key subscription disconnected: #{reason}")
    s = Enum.reduce(Map.keys(s.timers), s, &cancel(&2, &1))
    delay = backoff(s.failures)

    arm(
      %{s | live: false, failures: s.failures + 1, last_close_reason: reason},
      :connect,
      delay
    )
  end

  defp backoff(failures) do
    base =
      min(
        Application.get_env(:gateway, :convex_backoff_ms, 1_000) * 2 ** min(failures, 10),
        @max_backoff_ms
      )

    base + :rand.uniform(max(div(base, 4), 1))
  end

  defp schedule_refresh(s),
    do: arm(s, :refresh_auth, (@token_ttl_s - @token_refresh_margin_s) * 1_000)

  defp arm(s, message, ms) do
    s = cancel(s, message)
    %{s | timers: Map.put(s.timers, message, :erlang.start_timer(ms, self(), message))}
  end

  defp cancel(s, message) do
    case Map.pop(s.timers, message) do
      {nil, _} ->
        s

      {ref, timers} ->
        Process.cancel_timer(ref)
        %{s | timers: timers}
    end
  end

  defp send_json(s, message), do: send_frame(s, {:text, Jason.encode!(message)})

  defp send_frame(s, frame) do
    with {:ok, ws, data} <- Mint.WebSocket.encode(s.ws, frame),
         {:ok, conn} <- Mint.WebSocket.stream_request_body(s.conn, s.ref, data) do
      {:ok, %{s | ws: ws, conn: conn}}
    else
      {:error, %Mint.WebSocket{} = ws, reason} -> {:error, %{s | ws: ws}, reason}
      {:error, conn, reason} -> {:error, %{s | conn: conn}, reason}
    end
  end

  defp convex_url, do: Application.fetch_env!(:gateway, :convex_url)
  defp client_version, do: Application.get_env(:gateway, :convex_client_version, "1.49.0")
  defp inactivity_ms, do: Application.get_env(:gateway, :convex_inactivity_ms, 60_000)
end
