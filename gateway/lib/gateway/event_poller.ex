defmodule Gateway.EventPoller do
  @moduledoc """
  Consomme le flux interne Rust `/internal/v1/events` (numéros de publication
  croissants) et diffuse sur PubSub :

  * `"token:<mint>"` : opérations d'un token (streaming WS ciblé) ;
  * `"ops"` : toutes les opérations, consommées seulement par les abonnements
    de signaux globaux (jamais exposé tel quel aux clients) ;
  * `"system"` : disponibilité de l'amont.

  Au démarrage, la position est la tête courante : aucun replay. Pendant un
  redémarrage Rust, l'état passe à `unavailable` et les clients en sont informés.
  """
  use GenServer
  require Logger

  def status, do: :persistent_term.get({__MODULE__, :status}, %{"upstream" => "unknown"})
  defp put_status(s), do: :persistent_term.put({__MODULE__, :status}, s)

  def start_link(_), do: GenServer.start_link(__MODULE__, nil, name: __MODULE__)

  @impl true
  def init(_) do
    send(self(), :poll)
    {:ok, %{after: nil, failures: 0}}
  end

  @impl true
  def handle_info(:poll, %{after: nil} = s) do
    case events(0, 1) do
      {:ok, 200, %{"headSeq" => head}} when is_integer(head) and head >= 0 ->
        up()
        poll_soon(%{s | after: head, failures: 0}, 0)

      other ->
        down(other)
        poll_soon(%{s | failures: s.failures + 1}, backoff(s.failures))
    end
  end

  def handle_info(:poll, s) do
    case events(s.after, 1000) do
      # Volatile THP2 publication: a restart or an exhausted ring requires resync.
      {:ok, 200, %{"gap" => true, "headSeq" => head}}
      when is_integer(head) and head >= 0 ->
        down(:publication_gap)
        poll_soon(%{s | after: head, failures: 0}, 0)

      # The clock can move backwards across a Rust restart.
      {:ok, 200, %{"items" => [], "headSeq" => head}}
      when is_integer(head) and head >= 0 and head < s.after ->
        Logger.warning(
          "rust publish head moved back (#{s.after} -> #{head}); publisher restarted?"
        )

        poll_soon(%{s | after: head}, 0)

      {:ok, 200, %{"items" => items}} when is_list(items) ->
        case parse_events(items, s.after) do
          {:ok, events} ->
            up()
            Enum.each(events, &broadcast/1)
            last = events |> List.last() |> then(&(&1 && &1.publish_seq)) || s.after

            delay =
              if length(items) >= 1000,
                do: 0,
                else: Application.get_env(:gateway, :event_poll_interval_ms, 250)

            poll_soon(%{s | after: last, failures: 0}, delay)

          :error ->
            down(:invalid_events)
            poll_soon(%{s | failures: s.failures + 1}, backoff(s.failures))
        end

      other ->
        down(other)
        poll_soon(%{s | failures: s.failures + 1}, backoff(s.failures))
    end
  end

  # `market: true`: without it the feed leaves out the pool state of trades,
  # which `trades:` subscribers receive.
  defp events(after_seq, limit) do
    Gateway.Rust.get("/internal/v1/events", %{after_seq: after_seq, limit: limit, market: true})
  end

  defp parse_events(items, after_seq) do
    Enum.reduce_while(items, {:ok, [], after_seq}, fn item, {:ok, acc, previous} ->
      case Gateway.Event.parse(item) do
        {:ok, event} when event.publish_seq > previous ->
          {:cont, {:ok, [event | acc], event.publish_seq}}

        _ ->
          {:halt, :error}
      end
    end)
    |> case do
      {:ok, events, _} -> {:ok, Enum.reverse(events)}
      :error -> :error
    end
  end

  defp broadcast(ev) do
    Phoenix.PubSub.broadcast(Gateway.PubSub, "token:" <> ev.mint, {:op, ev})
    # Global signal subscribers never read `raw`: no copy of it (and of its
    # market block) into each of them.
    Phoenix.PubSub.broadcast(Gateway.PubSub, "ops", {:op, %{ev | raw: nil}})
  end

  defp backoff(n), do: min(30_000, 250 * Integer.pow(2, min(n, 7)))

  defp poll_soon(s, ms),
    do:
      (
        Process.send_after(self(), :poll, ms)
        {:noreply, s}
      )

  defp up do
    if status()["upstream"] != "available" do
      put_status(%{"upstream" => "available"})
      Phoenix.PubSub.broadcast(Gateway.PubSub, "system", {:upstream, "available"})
    end
  end

  defp down(reason) do
    if status()["upstream"] != "unavailable" do
      Logger.warning("rust upstream unavailable: #{inspect(reason)}")
      put_status(%{"upstream" => "unavailable"})
      Phoenix.PubSub.broadcast(Gateway.PubSub, "system", {:upstream, "unavailable"})
    end
  end
end
