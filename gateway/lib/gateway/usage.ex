defmodule Gateway.Usage do
  @moduledoc """
  Consommation agrégée par clé et par jour UTC, en mémoire (ETS), remontée
  vers Convex en deltas toutes les `usage_flush_interval_ms`. Jamais d'écriture
  Convex par requête ou par trade. En cas d'échec, les deltas sont conservés
  et renvoyés au tour suivant ; un crash de Phoenix perd au plus un intervalle
  (compteur approximatif, pas de facturation en V1).
  """
  use GenServer
  require Logger

  @table :gateway_usage
  @kinds [:requests, :ws_messages, :rejected]

  def init_table do
    if :ets.whereis(@table) == :undefined do
      :ets.new(@table, [:named_table, :public, write_concurrency: true])
    end

    :ok
  end

  def day(now_ms \\ System.system_time(:millisecond)),
    do: now_ms |> div(1000) |> DateTime.from_unix!() |> DateTime.to_date() |> Date.to_iso8601()

  def incr(key_id, kind, n \\ 1) when kind in @kinds do
    :ets.update_counter(@table, {key_id, day(), kind}, {2, n}, {{key_id, day(), kind}, 0})
  end

  @doc "Total du jour pour une clé (deltas non remontés + base synchronisée)."
  def today(key_id, kind) do
    case :ets.lookup(@table, {key_id, day(), kind}) do
      [{_, n}] -> n
      _ -> 0
    end
  end

  @doc "Extrait les deltas à remonter et les remet à zéro atomiquement."
  def take_deltas do
    for {{id, d, kind} = k, n} <- :ets.tab2list(@table), n > 0 do
      :ets.update_counter(@table, k, {2, -n})
      %{"keyId" => id, "day" => d, "kind" => Atom.to_string(kind), "count" => n}
    end
  end

  def start_link(_), do: GenServer.start_link(__MODULE__, nil, name: __MODULE__)

  @impl true
  def init(_) do
    Process.flag(:trap_exit, true)
    schedule()
    {:ok, %{unsent: []}}
  end

  @impl true
  def handle_info(:flush, s),
    do:
      (
        schedule()
        {:noreply, flush(s)}
      )

  @impl true
  def terminate(_reason, s), do: flush(s)

  defp schedule,
    do:
      Process.send_after(
        self(),
        :flush,
        Application.get_env(:gateway, :usage_flush_interval_ms, 60_000)
      )

  defp flush(%{unsent: unsent} = s) do
    batch = unsent ++ take_deltas()

    if batch == [] do
      s
    else
      url = Application.fetch_env!(:gateway, :convex_site_url) <> "/gateway/usage"
      secret = Application.fetch_env!(:gateway, :gateway_sync_secret)

      case Req.post(url,
             json: %{"reports" => batch},
             auth: {:bearer, secret},
             receive_timeout: 10_000,
             retry: false
           ) do
        {:ok, %{status: 200}} ->
          %{s | unsent: []}

        other ->
          Logger.warning("usage flush failed: #{inspect(other)}")
          %{s | unsent: Enum.take(batch, 50_000)}
      end
    end
  end
end
