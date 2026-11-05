defmodule Gateway.Keys do
  @moduledoc """
  Cache local des autorisations, synchronisé depuis Convex (autorité unique des
  comptes et des clés). Aucune requête client ne déclenche d'appel Convex.

  * Format de clé : `thk_<keyId>_<secret>` ; Convex ne stocke que
    `sha256(clé complète)` en hexadécimal. La clé brute n'est montrée qu'à la
    création, côté dashboard.
  * Révocation bornée : effective au plus tard à la synchronisation suivante
    (`key_sync_interval_ms`, 15 s par défaut).
  * Fail closed : sans synchronisation réussie depuis `key_max_staleness_ms`,
    toutes les clés sont refusées (`auth_unavailable`).
  """
  use GenServer
  require Logger

  @table :gateway_keys

  def init_table do
    if :ets.whereis(@table) == :undefined do
      :ets.new(@table, [:named_table, :public, read_concurrency: true])
    end

    :ok
  end

  def start_link(_), do: GenServer.start_link(__MODULE__, nil, name: __MODULE__)

  @doc "Remplace l'ensemble des clés (utilisé par la synchro et les tests)."
  def put_all(keys, now_ms \\ System.system_time(:millisecond)) do
    entries = for k <- keys, do: {{:key, k["keyId"]}, k}
    ids = MapSet.new(keys, & &1["keyId"])

    for {{:key, id}, _} <- :ets.match_object(@table, {{:key, :_}, :_}),
        not MapSet.member?(ids, id),
        do: :ets.delete(@table, {:key, id})

    :ets.insert(@table, entries)
    :ets.insert(@table, {:synced_at, now_ms})
    :ok
  end

  @doc "Vérifie une clé brute ; retourne `{:ok, key}` ou `{:error, code}`."
  def verify(raw, now_ms \\ System.system_time(:millisecond))

  def verify(raw, now_ms) when is_binary(raw) do
    max = Application.get_env(:gateway, :key_max_staleness_ms, 300_000)

    with {:fresh, true} <- {:fresh, fresh?(now_ms, max)},
         ["thk", id, secret] when byte_size(secret) >= 32 <- String.split(raw, "_", parts: 3),
         [{_, key}] <- :ets.lookup(@table, {:key, id}),
         true <- Plug.Crypto.secure_compare(hash(raw), key["hash"] || ""),
         "active" <- key["status"],
         "active" <- key["accountStatus"] do
      {:ok, key}
    else
      {:fresh, false} -> {:error, :auth_unavailable}
      "suspended" -> {:error, :key_suspended}
      _ -> {:error, :invalid_key}
    end
  end

  def verify(_, _), do: {:error, :invalid_key}

  def hash(raw), do: :crypto.hash(:sha256, raw) |> Base.encode16(case: :lower)

  defp fresh?(now, max) do
    case :ets.lookup(@table, :synced_at) do
      [{_, t}] -> now - t <= max
      _ -> false
    end
  end

  @impl true
  def init(_) do
    send(self(), :sync)
    {:ok, %{}}
  end

  @impl true
  def handle_info(:sync, s) do
    case fetch() do
      {:ok, keys} -> put_all(keys)
      {:error, e} -> Logger.warning("key sync failed: #{inspect(e)}")
    end

    Process.send_after(
      self(),
      :sync,
      Application.get_env(:gateway, :key_sync_interval_ms, 15_000)
    )

    {:noreply, s}
  end

  defp fetch do
    url = Application.fetch_env!(:gateway, :convex_site_url) <> "/gateway/keys"
    secret = Application.fetch_env!(:gateway, :gateway_sync_secret)

    case Req.get(url, auth: {:bearer, secret}, receive_timeout: 10_000, retry: false) do
      {:ok, %{status: 200, body: %{"keys" => keys}}} when is_list(keys) -> {:ok, keys}
      {:ok, %{status: s}} -> {:error, {:status, s}}
      {:error, e} -> {:error, e}
    end
  end
end
