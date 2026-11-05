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

  def start_link(_), do: GenServer.start_link(__MODULE__, nil, name: __MODULE__)

  @impl true
  def init(_) do
    send(self(), :poll)
    {:ok, %{after: nil, failures: 0}}
  end

  @impl true
  def handle_info(:poll, %{after: nil} = s) do
    case Gateway.Rust.get("/internal/v1/events", %{after_seq: 0, limit: 1}) do
      {:ok, 200, %{"headSeq" => head}} ->
        up()
        poll_soon(%{s | after: head, failures: 0}, 0)

      other ->
        down(other)
        poll_soon(%{s | failures: s.failures + 1}, backoff(s.failures))
    end
  end

  def handle_info(:poll, s) do
    case Gateway.Rust.get("/internal/v1/events", %{after_seq: s.after, limit: 1000}) do
      # Base restaurée depuis une sauvegarde : la tête recule, on se recale sans replay.
      {:ok, 200, %{"items" => [], "headSeq" => head}} when head < s.after ->
        Logger.warning("rust publish head moved back (#{s.after} -> #{head}); restored data?")
        poll_soon(%{s | after: head}, 0)

      {:ok, 200, %{"items" => items}} ->
        up()
        Enum.each(items, &broadcast/1)
        last = items |> List.last() |> then(&(&1 && &1["publishSeq"])) || s.after

        delay =
          if length(items) >= 1000,
            do: 0,
            else: Application.get_env(:gateway, :event_poll_interval_ms, 250)

        poll_soon(%{s | after: last, failures: 0}, delay)

      other ->
        down(other)
        poll_soon(%{s | failures: s.failures + 1}, backoff(s.failures))
    end
  end

  defp broadcast(ev) do
    Phoenix.PubSub.broadcast(Gateway.PubSub, "token:" <> ev["mint"], {:op, ev})
    Phoenix.PubSub.broadcast(Gateway.PubSub, "ops", {:op, ev})
  end

  defp backoff(n), do: min(30_000, 250 * Integer.pow(2, min(n, 7)))

  defp poll_soon(s, ms),
    do:
      (
        Process.send_after(self(), :poll, ms)
        {:noreply, s}
      )

  defp up do
    if Gateway.Rust.status()["upstream"] != "available" do
      Gateway.Rust.put_status(%{"upstream" => "available"})
      Phoenix.PubSub.broadcast(Gateway.PubSub, "system", {:upstream, "available"})
    end
  end

  defp down(reason) do
    if Gateway.Rust.status()["upstream"] != "unavailable" do
      Logger.warning("rust upstream unavailable: #{inspect(reason)}")
      Gateway.Rust.put_status(%{"upstream" => "unavailable"})
      Phoenix.PubSub.broadcast(Gateway.PubSub, "system", {:upstream, "unavailable"})
    end
  end
end
