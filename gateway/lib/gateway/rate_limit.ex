defmodule Gateway.RateLimit do
  @moduledoc """
  Quotas appliqués localement d'après les limites synchronisées depuis Convex :
  `rpm` (requêtes par minute, fenêtre fixe), `daily` (requêtes par jour UTC),
  `ws` (connexions WebSocket simultanées par clé), `subs` (abonnements par
  connexion). Comptage par nœud : un seul nœud Phoenix en V1.
  """
  @table :gateway_ratelimit

  def init_table do
    if :ets.whereis(@table) == :undefined do
      :ets.new(@table, [:named_table, :public, write_concurrency: true])
    end

    :ok
  end

  @defaults %{"rpm" => 60, "daily" => 10_000, "ws" => 2, "subs" => 50}

  def limit(key, name), do: get_in(key, ["limits", name]) || @defaults[name]

  @doc "Consomme une requête ; `{:error, :rate_limited | :daily_quota, retry_after_s}` si refus."
  def hit(key, now_ms \\ System.system_time(:millisecond)) do
    id = key["keyId"]
    minute = div(now_ms, 60_000)
    n = :ets.update_counter(@table, {:rpm, id, minute}, {2, 1}, {{:rpm, id, minute}, 0})
    :ets.select_delete(@table, [{{{:rpm, id, :"$1"}, :_}, [{:<, :"$1", minute}], [true]}])

    cond do
      n > limit(key, "rpm") ->
        {:error, :rate_limited, 60 - rem(div(now_ms, 1000), 60)}

      Gateway.Usage.today(id, :requests) + base_daily(key) >= limit(key, "daily") ->
        {:error, :daily_quota, 86_400 - rem(div(now_ms, 1000), 86_400)}

      true ->
        :ok
    end
  end

  # Consommation du jour déjà remontée à Convex (fournie par la synchro).
  defp base_daily(key) do
    if key["usageDay"] == Gateway.Usage.day(), do: key["usageToday"] || 0, else: 0
  end

  def ws_open(key) do
    id = key["keyId"]
    n = :ets.update_counter(@table, {:ws, id}, {2, 1}, {{:ws, id}, 0})

    if n > limit(key, "ws") do
      :ets.update_counter(@table, {:ws, id}, {2, -1})
      {:error, :too_many_connections}
    else
      :ok
    end
  end

  def ws_close(key),
    do: :ets.update_counter(@table, {:ws, key["keyId"]}, {2, -1}, {{:ws, key["keyId"]}, 1})
end
