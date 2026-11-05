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
    {:ok, %{replay: false}, assign(socket, subs: %{}, global: 0)}
  end

  @impl true
  def handle_in("subscribe", p, socket) do
    key = socket.assigns.key
    id = Base.url_encode64(:crypto.strong_rand_bytes(9), padding: false)

    with true <-
           map_size(socket.assigns.subs) < Gateway.RateLimit.limit(key, "subs") ||
             {:error, :too_many_subscriptions},
         {:ok, sub} <- Signals.new(id, p) do
      subscribe(sub, socket)
    else
      {:error, r} -> {:reply, {:error, %{reason: r}}, socket}
    end
  end

  def handle_in("unsubscribe", %{"id" => id}, socket) do
    case Map.pop(socket.assigns.subs, id) do
      {nil, _} ->
        {:reply, {:error, %{reason: :unknown_subscription}}, socket}

      {sub, rest} ->
        socket = assign(socket, :subs, rest)

        socket =
          if sub.scope == :global,
            do: dec_global(socket),
            else: maybe_unsub_token(socket, sub.mint)

        {:reply, :ok, socket}
    end
  end

  defp subscribe(%{scope: :global} = sub, socket) do
    if socket.assigns.global == 0, do: Phoenix.PubSub.subscribe(Gateway.PubSub, "ops")

    socket =
      assign(socket,
        subs: Map.put(socket.assigns.subs, sub.id, sub),
        global: socket.assigns.global + 1
      )

    {:reply, {:ok, %{id: sub.id, state: "waiting", scope: "global"}}, socket}
  end

  defp subscribe(%{scope: :token, mint: mint} = sub, socket) do
    # S'abonner AVANT de lire le cumul : aucun franchissement perdu entre les deux ;
    # `fired` empêche la répétition.
    Phoenix.PubSub.subscribe(Gateway.PubSub, "token:" <> mint)

    case Gateway.Rust.get("/internal/v1/tokens/#{mint}/totals", %{quote: sub.quote}) do
      {:ok, 200, totals} ->
        {state, sub} = Signals.on_subscribe(sub, totals)

        if state == :fire,
          do:
            push_signal(
              socket,
              sub,
              mint,
              String.to_integer(totals["cumulativeRaw"]),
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

      _ ->
        maybe_unsub_token(socket, mint)
        {:reply, {:error, %{reason: :history_unavailable}}, socket}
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
              ev["mint"],
              String.to_integer(ev["cumulativeQuoteRawAfter"]),
              "live_crossing"
            )

            {id, sub}

          {:none, sub} ->
            {id, sub}
        end
      end)

    {:noreply, assign(socket, :subs, subs)}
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

  defp dec_global(socket) do
    n = socket.assigns.global - 1
    if n == 0, do: Phoenix.PubSub.unsubscribe(Gateway.PubSub, "ops")
    assign(socket, :global, n)
  end

  defp maybe_unsub_token(socket, mint) do
    still = Enum.any?(socket.assigns.subs, fn {_, s} -> s.mint == mint end)
    unless still, do: Phoenix.PubSub.unsubscribe(Gateway.PubSub, "token:" <> mint)
    socket
  end
end
