defmodule Gateway.Keys do
  @moduledoc """
  Cache local des autorisations, synchronisé depuis Convex (autorité unique des
  comptes et des clés). Aucune requête client ne déclenche d'appel Convex.

  Deux sources (`key_source`) :

  * `:subscription` (défaut si `GATEWAY_JWT_PRIVATE_KEY` est défini) :
    `Gateway.ConvexSync` pousse chaque nouvel instantané et appelle `touch/1`
    tant que la connexion est vivante.
  * `:poll` (secours) : lecture HTTP de `/gateway/keys` toutes les
    `key_sync_interval_ms`.

  * Format de clé : `thk_<keyId>_<secret>` ; Convex ne stocke que
    `sha256(clé complète)` en hexadécimal. La clé brute n'est montrée qu'à la
    création, côté dashboard.
  * Révocation : immédiate en mode abonnement, au plus tard à la
    synchronisation suivante en mode `:poll`.
  * Fail closed : sans synchronisation réussie (ou preuve de vie de
    l'abonnement) depuis `key_max_staleness_ms`, toutes les clés sont refusées
    (`auth_unavailable`).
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
    with {:ok, keys} <- parse_keys(keys) do
      replace(keys, now_ms)
    end
  end

  defp parse_keys(keys) when is_list(keys) do
    Enum.reduce_while(keys, {:ok, []}, fn row, {:ok, acc} ->
      case Gateway.Key.parse(row) do
        {:ok, key} -> {:cont, {:ok, [key | acc]}}
        :error -> {:halt, {:error, :invalid_snapshot}}
      end
    end)
  end

  defp parse_keys(_), do: {:error, :invalid_snapshot}

  defp replace(keys, now_ms) do
    # One keyed lookup per key of the snapshot. `cut`: keys whose open
    # sockets were opened under a grant the new entry no longer gives (all
    # of their sockets close). `trimmed`: keys whose `ws` or `subs` limit
    # went down: only their sockets beyond the new limits close.
    {cut, trimmed} =
      Enum.reduce(keys, {[], []}, fn key, {cut, trimmed} ->
        case :ets.lookup(@table, {:key, key.key_id}) do
          [{_, old}] ->
            cond do
              not same_grant?(key, old) -> {[key.key_id | cut], trimmed}
              lowered?(key, old) -> {cut, [key | trimmed]}
              true -> {cut, trimmed}
            end

          [] ->
            {cut, trimmed}
        end
      end)

    ids = MapSet.new(keys, & &1.key_id)

    removed =
      for id <- :ets.select(@table, [{{{:key, :"$1"}, :_}, [], [:"$1"]}]),
          not MapSet.member?(ids, id),
          do: id

    :ets.insert(@table, for(k <- keys, do: {{:key, k.key_id}, k}))

    for id <- removed do
      :ets.delete(@table, {:key, id})
      Gateway.RateLimit.forget(id)
    end

    # Accounts with Functions: `functions_enabled/2` is a lookup, not a scan.
    enabled =
      MapSet.new(
        for k <- keys,
            k.functions_enabled == true and k.status == "active" and
              k.account_status == "active",
            do: k.account_id
      )

    :ets.insert(@table, for(account <- enabled, do: {{:functions, account}, true}))

    for {{:functions, account}, _} <- :ets.match_object(@table, {{:functions, :_}, :_}),
        not MapSet.member?(enabled, account),
        do: :ets.delete(@table, {:functions, account})

    :ets.insert(@table, {:synced_at, now_ms})

    # Only after the table is written. A socket subscribes to its `key:`
    # topic before it verifies its key (`GatewayWeb.StreamSocket.connect/3`),
    # and its joins and pushes read the table: a change is either broadcast
    # to the socket or seen by its next read.
    for id <- cut ++ removed,
        do: GatewayWeb.Endpoint.broadcast("key:" <> id, "disconnect", %{})

    # The sockets beyond a lowered limit (counted by Gateway.Connections,
    # which reads the limits from this table when it admits a socket or a
    # subscription, so an admission racing this sync is counted here).
    for key <- trimmed,
        do: Gateway.Connections.trim(key.key_id, key.limits["ws"], key.limits["subs"])

    if pid = Process.whereis(__MODULE__), do: send(pid, {:snapshot, now_ms})
    :ok
  end

  # Whether `new` still grants what a request or socket admitted with `old`
  # was given: the same key (hash) of the same account, both active. Usage
  # counters and limits change nothing here: a raised limit applies at the
  # next admission, a lowered one closes only what exceeds it
  # (`Gateway.Connections.trim/3`). Functions access is a rule of each
  # route and channel, checked against the current entry.
  defp same_grant?(new, old) do
    new.hash == old.hash and new.account_id == old.account_id and new.status == "active" and
      new.account_status == "active"
  end

  defp lowered?(new, old),
    do: new.limits["ws"] < old.limits["ws"] or new.limits["subs"] < old.limits["subs"]

  @doc """
  The current entry of a key verified earlier (a socket's or a request's
  key), if it still grants what that key was admitted with (same secret,
  same account, active) and the table is fresh; `:error` otherwise. A keyed
  lookup (about 2 µs).
  """
  def current(key, now_ms \\ System.system_time(:millisecond)) do
    case check(key, now_ms) do
      {:ok, current} -> {:ok, current}
      {:error, _} -> :error
    end
  end

  @doc """
  `current/2` with the reason of a refusal, the code a new request with the
  same key would get, except `:key_changed` (the key now belongs to another
  account: a new request would be served for that account):
  `:auth_unavailable`, `:invalid_key`, `:key_suspended` or `:key_changed`.
  """
  def check(key, now_ms \\ System.system_time(:millisecond)) do
    max = Application.get_env(:gateway, :key_max_staleness_ms, 300_000)

    with {:fresh, true} <- {:fresh, fresh?(now_ms, max)},
         [{_, current}] <- :ets.lookup(@table, {:key, key.key_id}) do
      if same_grant?(current, key),
        do: {:ok, current},
        else: {:error, refusal(current, key)}
    else
      {:fresh, false} -> {:error, :auth_unavailable}
      [] -> {:error, :invalid_key}
    end
  end

  defp refusal(current, key) do
    cond do
      current.hash != key.hash or current.status != "active" -> :invalid_key
      current.account_status == "suspended" -> :key_suspended
      current.account_status != "active" -> :invalid_key
      true -> :key_changed
    end
  end

  @doc "The current `name` limit (`ws`, `subs`) of key `id`, `nil` for an unknown key."
  def limit(id, name) do
    case :ets.lookup(@table, {:key, id}) do
      [{_, key}] -> key.limits[name]
      [] -> nil
    end
  end

  @doc "The key id of a raw key (`thk_<id>_<secret>`), without verifying it."
  def key_id(raw) when is_binary(raw) do
    case Regex.run(~r/^thk_([0-9a-f]{16})_[0-9a-f]{64}$/, raw) do
      [_, id] -> {:ok, id}
      _ -> :error
    end
  end

  def key_id(_), do: :error

  @doc """
  Prolonge la fraîcheur de l'instantané courant sans le modifier (preuve de
  vie de l'abonnement Convex). Sans instantané, ne fait rien.
  """
  def touch(now_ms \\ System.system_time(:millisecond)) do
    if :ets.member(@table, :synced_at) do
      :ets.insert(@table, {:synced_at, now_ms})
      if pid = Process.whereis(__MODULE__), do: send(pid, {:snapshot, now_ms})
    end

    :ok
  end

  @doc "Vérifie une clé brute ; retourne `{:ok, key}` ou `{:error, code}`."
  def verify(raw, now_ms \\ System.system_time(:millisecond))

  def verify(raw, now_ms) when is_binary(raw) do
    max = Application.get_env(:gateway, :key_max_staleness_ms, 300_000)

    with {:fresh, true} <- {:fresh, fresh?(now_ms, max)},
         [_, id, _] <- Regex.run(~r/^thk_([0-9a-f]{16})_([0-9a-f]{64})$/, raw),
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

  def functions_enabled(account_id, now_ms \\ System.system_time(:millisecond)) do
    max = Application.get_env(:gateway, :key_max_staleness_ms, 300_000)

    if fresh?(now_ms, max) do
      {:ok, :ets.member(@table, {:functions, account_id})}
    else
      {:error, :auth_unavailable}
    end
  end

  defp fresh?(now, max) do
    case :ets.lookup(@table, :synced_at) do
      [{_, t}] -> now - t <= max
      _ -> false
    end
  end

  @impl true
  def init(_) do
    if Application.get_env(:gateway, :key_source, :poll) == :poll, do: send(self(), :sync)

    case :ets.lookup(@table, :synced_at) do
      [{:synced_at, timestamp}] -> send(self(), {:snapshot, timestamp})
      _ -> :ok
    end

    {:ok, %{timer: nil, syncing: nil}}
  end

  @impl true
  def handle_info(:sync, %{syncing: nil} = s) do
    parent = self()
    {_pid, ref} = spawn_monitor(fn -> send(parent, {:sync_result, fetch()}) end)
    {:noreply, %{s | syncing: ref}}
  end

  def handle_info(:sync, s), do: {:noreply, s}

  def handle_info({:sync_result, result}, s) do
    Process.demonitor(s.syncing, [:flush])

    case result do
      {:ok, keys} ->
        case put_all(keys) do
          :ok -> :ok
          {:error, reason} -> Logger.warning("key sync failed: #{inspect(reason)}")
        end

      {:error, reason} ->
        Logger.warning("key sync failed: #{inspect(reason)}")
    end

    Process.send_after(
      self(),
      :sync,
      Application.get_env(:gateway, :key_sync_interval_ms, 15_000)
    )

    {:noreply, %{s | syncing: nil}}
  end

  def handle_info({:DOWN, ref, :process, _pid, reason}, %{syncing: ref} = s) do
    Logger.warning("key sync worker exited: #{inspect(reason)}")

    Process.send_after(
      self(),
      :sync,
      Application.get_env(:gateway, :key_sync_interval_ms, 15_000)
    )

    {:noreply, %{s | syncing: nil}}
  end

  def handle_info({:snapshot, timestamp}, s) do
    if :ets.lookup(@table, :synced_at) != [{:synced_at, timestamp}] do
      {:noreply, s}
    else
      if s.timer, do: Process.cancel_timer(s.timer)
      max = Application.get_env(:gateway, :key_max_staleness_ms, 300_000)
      delay = max(timestamp + max + 1 - System.system_time(:millisecond), 0)
      {:noreply, %{s | timer: Process.send_after(self(), {:expire, timestamp}, delay)}}
    end
  end

  def handle_info({:expire, timestamp}, s) do
    if :ets.lookup(@table, :synced_at) == [{:synced_at, timestamp}] do
      for {{:key, id}, _} <- :ets.match_object(@table, {{:key, :_}, :_}) do
        GatewayWeb.Endpoint.broadcast("key:" <> id, "disconnect", %{})
      end
    end

    {:noreply, %{s | timer: nil}}
  end

  defp fetch do
    url = Application.fetch_env!(:gateway, :convex_site_url) <> "/gateway/keys"
    secret = Application.fetch_env!(:gateway, :gateway_sync_secret)

    opts = Application.get_env(:gateway, :key_req_options, [])

    case Req.get(
           url,
           Keyword.merge(
             [
               params: [sessionId: Gateway.Usage.session()],
               auth: {:bearer, secret},
               receive_timeout: 10_000,
               retry: false
             ],
             opts
           )
         ) do
      {:ok, %{status: 200, body: %{"keys" => keys}}} when is_list(keys) -> {:ok, keys}
      {:ok, %{status: s}} -> {:error, {:status, s}}
      {:error, e} -> {:error, e}
    end
  end
end
