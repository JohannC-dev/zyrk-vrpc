defmodule GatewayWeb.SignalsChannel do
  @moduledoc """
  Abonnements de signaux de seuil de volume cumulé depuis création.

      push "subscribe", {"scope": "token", "mint": "...", "threshold": "100"}
      push "subscribe", {"scope": "global", "threshold": "500"}
      push "unsubscribe", {"id": "..."}

  Réponse : `{id, state}` avec `state` ∈ `fired` (déjà atteint, ciblé),
  `waiting`, `pending_incomplete` (cumul depuis création non garanti : aucun
  signal ne sera émis pour ce token). Les signaux arrivent en `signal`.
  """
  use Phoenix.Channel
  alias Gateway.Signals

  @impl true
  def join("signals", _p, socket) do
    Phoenix.PubSub.subscribe(Gateway.PubSub, "system")
    Phoenix.PubSub.subscribe(Gateway.PubSub, "ops")
    {:ok, %{replay: false}, assign(socket, subs: %{})}
  end

  @impl true
  def handle_in("subscribe", p, socket) do
    key = socket.assigns.key
    id = Base.url_encode64(:crypto.strong_rand_bytes(9), padding: false)

    with {:ok, sub} <- Signals.new(id, p),
         :ok <-
           Gateway.Connections.subscribe(
             socket.transport_pid,
             self(),
             Gateway.RateLimit.limit(key, "subs")
           ) do
      subscribe(sub, socket)
    else
      {:error, r} -> {:reply, {:error, %{reason: r}}, socket}
    end
  end

  def handle_in("unsubscribe", %{"id" => id}, socket) do
    case Map.pop(socket.assigns.subs, id) do
      {nil, _} ->
        {:reply, {:error, %{reason: :unknown_subscription}}, socket}

      {_sub, rest} ->
        Gateway.Connections.release(socket.transport_pid, self())
        socket = assign(socket, :subs, rest)

        {:reply, :ok, socket}
    end
  end

  def handle_in("unsubscribe", _, socket),
    do: {:reply, {:error, %{reason: :unknown_subscription}}, socket}

  defp subscribe(%{scope: :global} = sub, socket) do
    socket = assign(socket, subs: Map.put(socket.assigns.subs, sub.id, sub))

    {:reply, {:ok, %{id: sub.id, state: "waiting", scope: "global"}}, socket}
  end

  defp subscribe(%{scope: :token, mint: mint} = sub, socket) do
    case Gateway.Rust.get("/internal/v1/tokens/#{mint}/totals", %{quote: sub.quote}) do
      {:ok, 200, %{"cumulativeRaw" => raw, "sinceCreation" => %{"complete" => complete}}}
      when is_boolean(complete) ->
        case Gateway.Event.nonnegative(raw) do
          {:ok, cumulative} ->
            totals = %{cumulative: cumulative, complete: complete}
            {state, sub} = Signals.on_subscribe(sub, totals)

            if state == :fire,
              do:
                push_signal(
                  socket,
                  sub,
                  mint,
                  cumulative,
                  "already_reached_at_subscribe"
                )

            socket = assign(socket, :subs, Map.put(socket.assigns.subs, sub.id, sub))

            {:reply,
             {:ok,
              %{
                id: sub.id,
                state: Atom.to_string(if(state == :fire, do: :fired, else: state)),
                scope: "token"
              }}, socket}

          :error ->
            history_unavailable(socket)
        end

      _ ->
        history_unavailable(socket)
    end
  end

  @impl true
  def handle_info({:op, ev}, socket) do
    subs =
      Map.new(socket.assigns.subs, fn {id, sub} ->
        case Signals.on_event(sub, ev) do
          {:fire, sub} ->
            push_signal(
              socket,
              sub,
              ev.mint,
              ev.cumulative,
              "live_crossing"
            )

            {id, sub}

          {:none, sub} ->
            {id, sub}
        end
      end)

    {:noreply, assign(socket, subs: subs)}
  end

  def handle_info({:upstream, s}, socket) do
    push(socket, "status", %{
      upstream: s,
      note: "no replay: signals during unavailability are not delivered later"
    })

    {:noreply, socket}
  end

  defp push_signal(socket, sub, mint, cum, basis) do
    Gateway.Usage.incr(socket.assigns.key["keyId"], :ws_messages)
    push(socket, "signal", Signals.payload(sub, mint, cum, basis))
  end

  defp history_unavailable(socket) do
    Gateway.Connections.release(socket.transport_pid, self())
    {:reply, {:error, %{reason: :history_unavailable}}, socket}
  end
end
