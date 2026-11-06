defmodule Gateway.PricePoller do
  @moduledoc "Owns price leases, recovery cursors and ordered delivery outside client channels."
  use GenServer
  alias Gateway.{PriceEvents, PriceSignals, Rust}

  @round_ms 5_000
  @lease_ms 60_000
  @renew_ms 20_000
  @limit 4096

  def start_link(opts), do: GenServer.start_link(__MODULE__, opts, name: __MODULE__)

  def subscribe(owner, sub) do
    case Process.whereis(__MODULE__) do
      nil ->
        {:error, :price_signals_unavailable}

      pid ->
        GenServer.cast(pid, {:subscribe, owner, sub})
        {:ok, pid}
    end
  end

  def unsubscribe(owner, id), do: GenServer.cast(__MODULE__, {:unsubscribe, owner, id})

  @impl true
  def init(opts) do
    Process.flag(:trap_exit, true)
    send(self(), :tick)

    {:ok,
     %{
       subs: %{},
       owners: %{},
       by_rule: %{},
       garbage: MapSet.new(),
       instance: nil,
       after: nil,
       healthy: false,
       phase: nil,
       next_poll: now(),
       cleanup_due: now(),
       statuses: %{},
       round_ms: Keyword.get(opts, :round_ms, @round_ms)
     }}
  end

  @impl true
  def handle_cast({:subscribe, owner, sub}, s) do
    cond do
      Map.has_key?(s.subs, sub.id) ->
        {:noreply, s}

      map_size(s.subs) >= @limit ->
        send(owner, {:price_reply, sub.id, {:error, :price_lease_limit}})
        {:noreply, s}

      true ->
        owners =
          if Map.has_key?(s.owners, owner),
            do: s.owners,
            else: Map.put(s.owners, owner, Process.monitor(owner))

        entry = %{owner: owner, sub: sub, pending: true, created: now(), due: now(), expires: 0}
        {:noreply, %{s | owners: owners, subs: Map.put(s.subs, sub.id, entry)}}
    end
  end

  def handle_cast({:unsubscribe, owner, id}, s) do
    case s.subs[id] do
      %{owner: ^owner} -> {:noreply, remove(s, id)}
      _ -> {:noreply, s}
    end
  end

  @impl true
  def handle_info(:tick, s) do
    s = expire(s)
    s = if is_nil(s.phase), do: advance(s), else: s
    Process.send_after(self(), :tick, 50)
    {:noreply, s}
  end

  def handle_info({ref, result}, %{phase: %{task: %{ref: ref}} = phase} = s) do
    Process.demonitor(ref, [:flush])
    Process.cancel_timer(phase.timer)
    s = %{s | phase: nil}

    s =
      case phase.kind do
        :poll -> accept_page(s, result)
        :leases -> accept_round(s, phase, result)
      end

    {:noreply, s}
  end

  def handle_info({:deadline, ref}, %{phase: %{task: %{ref: ref}} = phase} = s) do
    Task.shutdown(phase.task, :brutal_kill)
    {:noreply, phase_failed(%{s | phase: nil}, phase)}
  end

  def handle_info({:deadline, _}, s), do: {:noreply, s}

  def handle_info(
        {:DOWN, ref, :process, _pid, _reason},
        %{phase: %{task: %{ref: ref}} = phase} = s
      ) do
    Process.cancel_timer(phase.timer)
    {:noreply, phase_failed(%{s | phase: nil}, phase)}
  end

  def handle_info({:DOWN, ref, :process, owner, _}, s) do
    if s.owners[owner] == ref do
      ids = for {id, e} <- s.subs, e.owner == owner, do: id
      s = Enum.reduce(ids, s, &remove(&2, &1))
      {:noreply, %{s | owners: Map.delete(s.owners, owner)}}
    else
      {:noreply, s}
    end
  end

  # A completed request killed at its deadline has no authority over a later recovery.
  def handle_info({_ref, _late_result}, s), do: {:noreply, s}

  @impl true
  def terminate(_reason, %{phase: nil}), do: :ok

  def terminate(_reason, %{phase: phase}) do
    Task.shutdown(phase.task, :brutal_kill)
    :ok
  end

  defp advance(s) do
    due =
      s.subs
      |> Enum.filter(fn {_, e} -> e.due <= now() end)
      |> Enum.map(fn {id, e} -> {id, e.sub.spec} end)

    cond do
      not s.healthy and now() >= s.next_poll -> start_poll(s)
      not s.healthy -> s
      due != [] or (MapSet.size(s.garbage) > 0 and s.cleanup_due <= now()) -> start_round(s, due)
      now() >= s.next_poll -> start_poll(s)
      true -> s
    end
  end

  defp start_poll(s) do
    cursor = s.after || 0

    start_task(s, :poll, 3_000, %{}, fn ->
      Rust.get("/internal/v1/price-signals/events", %{after_seq: cursor, limit: 1000}, 2_000)
    end)
  end

  defp start_round(s, due) do
    releases = MapSet.to_list(s.garbage)

    jobs =
      Enum.map(Enum.chunk_every(due, 256), &{:renew, &1}) ++
        Enum.map(Enum.chunk_every(releases, 256), &{:release, &1})

    start_task(
      s,
      :leases,
      s.round_ms,
      %{ids: Enum.map(due, &elem(&1, 0)), releases: releases},
      fn ->
        Task.async_stream(
          jobs,
          fn
            {:renew, batch} ->
              body = %{leases: Enum.map(batch, fn {id, spec} -> %{id: id, rule: spec} end)}
              {:renew, Rust.post("/internal/v1/price-signals/leases/batch", body)}

            {:release, ids} ->
              {:release, ids, Rust.post("/internal/v1/price-signals/leases/release", %{ids: ids})}
          end,
          max_concurrency: 8,
          ordered: false,
          timeout: 2_500,
          on_timeout: :kill_task
        )
        |> Enum.to_list()
      end
    )
  end

  defp start_task(s, kind, deadline, extra, fun) do
    task = Task.Supervisor.async_nolink(Gateway.PriceTasks, fun)
    timer = Process.send_after(self(), {:deadline, task.ref}, deadline)
    %{s | phase: Map.merge(extra, %{kind: kind, task: task, timer: timer, started: now()})}
  end

  defp accept_page(s, {:ok, 200, body}) do
    case PriceEvents.validate(body) do
      {:ok, instance, head, gap, items, statuses} ->
        cond do
          not s.healthy or instance != s.instance or gap or is_nil(s.after) or head < s.after ->
            # Fix a recovery baseline, then bind leases before announcing availability.
            s = unavailable(s)
            subs = Map.new(s.subs, fn {id, e} -> {id, %{e | due: now()}} end)

            %{
              s
              | instance: instance,
                after: head,
                healthy: true,
                subs: subs,
                next_poll: now() + 250
            }

          PriceEvents.valid_order?(items, s.after, head) ->
            s = Enum.reduce(items, s, &deliver/2)

            for status <- statuses,
                s.statuses[status["ruleId"]] != status,
                id <- Map.get(s.by_rule, status["ruleId"], []),
                e = s.subs[id],
                e && e.sub.available do
              notify(e, "status", status)
            end

            cursor =
              case List.last(items) do
                nil -> s.after
                item -> item["publishSeq"]
              end

            %{
              s
              | after: cursor,
                statuses: Map.new(statuses, &{&1["ruleId"], &1}),
                next_poll: now() + if(length(items) == 1000, do: 0, else: 250)
            }

          true ->
            unavailable(s)
        end

      :error ->
        unavailable(s)
    end
  end

  defp accept_page(s, _), do: unavailable(s)

  defp accept_round(s, phase, results) do
    bindings =
      for {:ok, {:renew, {:ok, 200, %{"results" => entries}}}} <- results,
          is_list(entries) and length(entries) <= 256,
          entry <- entries,
          is_map(entry) and is_binary(entry["id"]),
          into: %{},
          do: {entry["id"], entry}

    s =
      Enum.reduce(phase.ids, s, fn id, s ->
        case {s.subs[id], bindings[id]} do
          {nil, _} ->
            s

          {e, %{"status" => 200, "body" => body}} ->
            case PriceSignals.binding(body) do
              {:ok, %{instance: instance} = binding, status} when instance == s.instance ->
                bind(s, id, e, binding, status, phase.started)

              _ ->
                lease_failed(s, id)
            end

          _ ->
            lease_failed(s, id)
        end
      end)

    garbage =
      Enum.reduce(results, s.garbage, fn
        {:ok, {:release, ids, {:ok, 200, _}}}, set ->
          Enum.reduce(ids, set, &MapSet.delete(&2, &1))

        _, set ->
          set
      end)

    # No poll ran during this round: events after each binding cursor remain readable.
    index(%{s | garbage: garbage, next_poll: now(), cleanup_due: now() + 1000})
  end

  defp bind(s, id, e, binding, status, started) do
    same = e.sub.available and e.sub.rule == binding.rule and e.sub.instance == binding.instance
    cursor = if same, do: e.sub.after, else: binding.after

    if e.pending do
      send(
        e.owner,
        {:price_reply, id,
         {:ok,
          %{
            id: id,
            state: status["state"],
            metric: "price_variation",
            quoteMint: "So11111111111111111111111111111111111111112",
            minimumQuoteRaw: "1000000"
          }}}
      )
    else
      if not same do
        notify(e, "status", %{
          "state" => "gap",
          "reason" => "lease_recovery",
          "replay" => false,
          "fromInstance" => e.sub.instance,
          "toInstance" => binding.instance,
          "previousAfterSeq" => e.sub.after,
          "resumeAfterSeq" => cursor
        })
      end
    end

    sub = %{
      e.sub
      | rule: binding.rule,
        instance: binding.instance,
        after: cursor,
        available: true
    }

    e = %{e | sub: sub, pending: false, expires: started + @lease_ms, due: started + @renew_ms}
    if not same, do: notify(e, "status", Map.put(status, "upstream", "available"))
    %{s | subs: Map.put(s.subs, id, e)}
  end

  defp lease_failed(s, id) do
    case s.subs[id] do
      nil ->
        s

      %{pending: true} = e ->
        send(e.owner, {:price_reply, id, {:error, :price_signals_unavailable}})
        remove(s, id)

      e ->
        if e.sub.available, do: notify(e, "status", %{"upstream" => "unavailable"})

        %{
          s
          | subs: Map.put(s.subs, id, %{e | sub: %{e.sub | available: false}, due: now() + 1000})
        }
    end
  end

  defp phase_failed(s, %{kind: :poll}), do: unavailable(s)

  defp phase_failed(s, phase) do
    s = Enum.reduce(phase.ids, s, &lease_failed(&2, &1))
    %{s | cleanup_due: now() + 1000, next_poll: now()}
  end

  defp unavailable(s) do
    subs =
      Map.new(s.subs, fn {id, e} ->
        if e.sub.available, do: notify(e, "status", %{"upstream" => "unavailable"})
        {id, %{e | sub: %{e.sub | available: false}}}
      end)

    %{s | subs: subs, healthy: false, next_poll: now() + 500}
  end

  defp expire(s) do
    Enum.reduce(s.subs, s, fn {id, e}, s ->
      cond do
        e.pending and now() - e.created > s.round_ms + 3000 -> lease_failed(s, id)
        e.sub.available and now() >= e.expires -> lease_failed(s, id)
        true -> s
      end
    end)
  end

  defp deliver(%{"type" => "coverage_gap"} = event, s) do
    for {_, e} <- s.subs,
        e.sub.available and e.sub.instance == event["instance"] and
          event["publishSeq"] > e.sub.after,
        e.sub.spec["scope"] == "global" or e.sub.spec["mint"] == event["mint"] do
      notify(e, "status", Map.merge(event, %{"state" => "warming_up", "scope" => "token"}))
    end

    s
  end

  defp deliver(%{"invalidated" => true}, s), do: s

  defp deliver(%{"instance" => instance, "publishSeq" => seq} = event, s) do
    subs =
      Enum.reduce(Map.get(s.by_rule, event["ruleId"], []), s.subs, fn id, subs ->
        case subs[id] do
          %{sub: sub} = e when sub.available and sub.instance == instance and seq > sub.after ->
            notify(e, "signal", event)
            Map.put(subs, id, %{e | sub: %{sub | after: event["publishSeq"]}})

          _ ->
            subs
        end
      end)

    %{s | subs: subs}
  end

  defp remove(s, id) do
    {entry, subs} = Map.pop(s.subs, id)

    owners =
      if entry && not Enum.any?(subs, fn {_, e} -> e.owner == entry.owner end) do
        if ref = s.owners[entry.owner], do: Process.demonitor(ref, [:flush])
        Map.delete(s.owners, entry.owner)
      else
        s.owners
      end

    garbage = if MapSet.size(s.garbage) < @limit, do: MapSet.put(s.garbage, id), else: s.garbage
    index(%{s | subs: subs, owners: owners, garbage: garbage})
  end

  defp index(s) do
    by_rule =
      Enum.reduce(s.subs, %{}, fn {id, e}, acc ->
        if e.sub.rule, do: Map.update(acc, e.sub.rule, [id], &[id | &1]), else: acc
      end)

    %{s | by_rule: by_rule}
  end

  defp notify(e, event, payload),
    do:
      send(
        e.owner,
        {:price_delivery, e.sub.id, event,
         Map.merge(payload, %{"subscription" => e.sub.id, "metric" => "price_variation"})}
      )

  defp now, do: System.monotonic_time(:millisecond)
end
