defmodule Gateway.Usage do
  @moduledoc """
  Durable cumulative usage for one gateway instance.

  Counters live in ETS and are bumped in place by the caller (`:ets.update_counter`),
  so a request never waits for the disk. This process writes the changed counters to
  the DETS file in one batch every `:usage_persist_interval_ms` (default 1 s) and at
  shutdown: a crash loses at most one interval of counting. Reports to Convex only
  ever send values already on disk.
  """
  use GenServer
  require Logger
  @table :gateway_usage
  @store :gateway_usage_store
  @kinds [:requests, :ws_messages, :rejected]
  @batch_size 100
  @report_window_days 30

  def init_table do
    if :ets.whereis(@table) == :undefined,
      do: :ets.new(@table, [:named_table, :public, write_concurrency: true])

    :ok
  end

  def day(now_ms \\ System.system_time(:millisecond)),
    do: now_ms |> div(1000) |> DateTime.from_unix!() |> DateTime.to_date() |> Date.to_iso8601()

  def incr(id, kind, n \\ 1, d \\ day()) when kind in @kinds do
    key = {id, d, kind}
    # A count on another day than today (late, tests): its day is marked
    # for the next batch write, which otherwise reads today and yesterday.
    if d != day(), do: :ets.insert(@table, {{:dirty_day, d}, true})
    :ets.update_counter(@table, key, n, {key, 0})
  end

  @doc """
  `n` requests of `key` (a `Gateway.Key` or a map with `"keyId"`,
  `"accountId"`): counted on the key (shown per key, reported to Convex) and
  on its account (`{:account, id}`, the daily quota; kept on disk, never
  reported).
  """
  def incr_request(key, n \\ 1, d \\ day()) do
    count = incr(key["keyId"], :requests, n, d)
    if is_binary(key["accountId"]), do: incr({:account, key["accountId"]}, :requests, n, d)
    count
  end

  @doc "Writes the changed counters to disk now (tests, drain)."
  def persist, do: GenServer.call(__MODULE__, :persist, :infinity)

  def today(id, kind, d \\ day()) do
    case :ets.lookup(@table, {id, d, kind}) do
      [{_, n}] -> n
      _ -> 0
    end
  end

  def session, do: GenServer.call(__MODULE__, :session)
  def start_link(_), do: GenServer.start_link(__MODULE__, nil, name: __MODULE__)

  @impl true
  def init(_) do
    Process.flag(:trap_exit, true)
    path = Application.get_env(:gateway, :usage_store_path, "gateway_usage.dets")
    File.mkdir_p!(Path.dirname(path))

    {:ok, @store} =
      :dets.open_file(@store, file: String.to_charlist(path), type: :set, auto_save: :infinity)

    session =
      case :dets.lookup(@store, :session) do
        [{:session, value}] ->
          value

        [] ->
          value = Base.url_encode64(:crypto.strong_rand_bytes(16), padding: false)
          :ok = :dets.insert(@store, {:session, value})
          :ok = :dets.sync(@store)
          value
      end

    :ets.delete_all_objects(@table)

    persisted =
      :dets.foldl(
        fn
          {{_, _, _} = key, n}, acc ->
            :ets.insert(@table, {key, n})
            Map.put(acc, key, n)

          _, acc ->
            acc
        end,
        %{},
        @store
      )

    if Application.get_env(:gateway, :start_workers, true), do: schedule()
    schedule_persist()

    {:ok,
     %{
       session: session,
       persisted: persisted,
       acknowledged: %{},
       flushing: nil,
       cursor: nil,
       batches: [],
       expired_days: MapSet.new()
     }}
  end

  @impl true
  def handle_call(:session, _, s), do: {:reply, s.session, s}

  def handle_call(:persist, _, s), do: {:reply, :ok, persist_now(s)}

  @impl true
  def terminate(_reason, s) do
    persist_now(s)
    :dets.close(@store)
  end

  @impl true
  def handle_info(:persist, s) do
    schedule_persist()
    {:noreply, persist_now(s)}
  end

  # Capture a finite pass once. Traffic arriving during the pass waits for the next one.
  # Only counts already on disk are reported, so Convex never gets ahead of a restart.
  def handle_info(:flush, s) do
    schedule()

    if s.flushing do
      {:noreply, s}
    else
      s = persist_now(s)

      batches =
        s.persisted
        |> Enum.filter(fn {{id, d, _} = k, n} ->
          is_binary(id) and n > Map.get(s.acknowledged, k, 0) and
            not MapSet.member?(s.expired_days, d)
        end)
        |> Enum.sort_by(&elem(&1, 0))
        |> then(fn rows ->
          {before, after_cursor} =
            Enum.split_while(rows, fn {key, _} -> s.cursor != nil and key <= s.cursor end)

          after_cursor ++ before
        end)
        |> Enum.chunk_every(@batch_size)

      {:noreply, next_batch(%{s | batches: batches})}
    end
  end

  def handle_info({:flush_result, rows, {:ok, %{status: 200}}}, s) do
    Process.demonitor(s.flushing, [:flush])
    ack = Enum.reduce(rows, s.acknowledged, fn {k, n}, acc -> Map.put(acc, k, n) end)
    s = prune(%{s | acknowledged: ack, flushing: nil})
    {:noreply, next_batch(s)}
  end

  def handle_info({:flush_result, _, {:ok, %{status: 410, body: %{"expiredDays" => days}}}}, s)
      when is_list(days) do
    Process.demonitor(s.flushing, [:flush])
    Logger.error("usage reports expired and remain on disk for recovery: #{inspect(days)}")

    {:noreply,
     %{
       s
       | flushing: nil,
         batches: [],
         expired_days: Enum.reduce(days, s.expired_days, &MapSet.put(&2, &1))
     }}
  end

  def handle_info({:flush_result, _, error}, s) do
    Process.demonitor(s.flushing, [:flush])
    Logger.warning("usage flush failed: #{inspect(error)}")
    {:noreply, %{s | flushing: nil, batches: []}}
  end

  def handle_info({:DOWN, ref, :process, _pid, reason}, %{flushing: ref} = s) do
    Logger.error("usage flush worker exited: #{inspect(reason)}")
    {:noreply, %{s | flushing: nil, batches: []}}
  end

  defp next_batch(%{batches: []} = s), do: s

  defp next_batch(%{batches: [rows | rest]} = s) do
    parent = self()
    session = s.session

    {_pid, ref} =
      spawn_monitor(fn -> send(parent, {:flush_result, rows, post(session, rows)}) end)

    %{s | flushing: ref, batches: rest, cursor: rows |> List.last() |> elem(0)}
  end

  # Only rows of today, yesterday (around midnight) and days marked by
  # `incr/4` can change: the pass reads those days only (one select per day),
  # not the whole table of 30 days.
  defp persist_now(s) do
    now = System.system_time(:millisecond)

    marked =
      for [d] <- :ets.match(@table, {{:dirty_day, :"$1"}, :_}),
          _ <- :ets.take(@table, {:dirty_day, d}),
          do: d

    days = Enum.uniq([day(now), day(now - 86_400_000) | marked])

    changed =
      days
      |> Enum.flat_map(fn d -> :ets.match_object(@table, {{:_, d, :_}, :_}) end)
      |> Enum.filter(fn {k, n} -> Map.get(s.persisted, k) != n end)

    if changed == [] do
      s
    else
      :ok = :dets.insert(@store, changed)
      :ok = :dets.sync(@store)
      %{s | persisted: Enum.into(changed, s.persisted)}
    end
  end

  defp schedule_persist,
    do:
      Process.send_after(
        self(),
        :persist,
        Application.get_env(:gateway, :usage_persist_interval_ms, 1_000)
      )

  defp schedule,
    do:
      Process.send_after(
        self(),
        :flush,
        Application.get_env(:gateway, :usage_flush_interval_ms, 3_600_000)
      )

  defp post(session, rows) do
    reports =
      Enum.map(rows, fn {{id, d, kind}, n} ->
        %{keyId: id, day: d, kind: Atom.to_string(kind), count: n}
      end)

    url = Application.fetch_env!(:gateway, :convex_site_url) <> "/gateway/usage"
    secret = Application.fetch_env!(:gateway, :gateway_sync_secret)

    Req.post(
      url,
      [
        json: %{sessionId: session, reports: reports},
        auth: {:bearer, secret},
        receive_timeout: 10_000,
        retry: false
      ] ++ Application.get_env(:gateway, :usage_req_options, [])
    )
  rescue
    error -> {:error, error}
  end

  defp prune(s) do
    oldest = Date.utc_today() |> Date.add(-@report_window_days) |> Date.to_iso8601()

    {ack, persisted} =
      Enum.reduce(s.acknowledged, {s.acknowledged, s.persisted}, fn {{_, d, _} = k, n},
                                                                    {acc, persisted} ->
        if d < oldest and :ets.lookup(@table, k) == [{k, n}] do
          :ok = :dets.delete(@store, k)
          :ok = :dets.sync(@store)
          :ets.delete_object(@table, {k, n})
          {Map.delete(acc, k), Map.delete(persisted, k)}
        else
          {acc, persisted}
        end
      end)

    # Account rows (quota only, never reported) of old days.
    persisted =
      Enum.reduce(persisted, persisted, fn
        {{{:account, _}, d, _} = k, n}, acc when d < oldest ->
          :ok = :dets.delete(@store, k)
          :ets.delete_object(@table, {k, n})
          Map.delete(acc, k)

        _, acc ->
          acc
      end)

    %{s | acknowledged: ack, persisted: persisted}
  end
end
