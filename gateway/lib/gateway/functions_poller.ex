defmodule Gateway.FunctionsPoller do
  @moduledoc """
  Polls funrun's private stream `/v1/events` once per account for all of that
  account's `GatewayWeb.FunctionsChannel` subscribers.

  funrun's answer depends only on `(account, after_seq)`, so subscribers that
  hold the same cursor share one request. Each subscriber keeps its own
  cursor, failure count and due time, with the rules a lone socket had (next
  poll 10 ms after a full page of 50, else 500 ms; backoff 1 s to 30 s on
  failure):

  * a due subscriber joins a request in flight for its cursor if that request
    started after the subscriber's last answer, otherwise a new request is
    sent for its cursor (late joiners and resumed cursors catch up on their
    own, then merge with the others once their cursor matches);
  * a successful page for cursor `c` goes to every subscriber at `c` whose
    last answer is older than the request, due or not: it is a page after
    their own cursor, only earlier. Subscribers at one cursor thus end up on
    the same schedule, one request per round;
  * a failure only reaches the subscribers that were waiting for it.

  The channel holds the authoritative copy of its cursor: if this process
  dies, the channel subscribes again with it (see the channel), nothing is
  skipped or repeated. Pollers are `:temporary` children of
  `Gateway.FunctionsPollerSupervisor`, so a crash loop never escalates to the
  application supervisor; the subscribers restart them.

  Messages sent to subscribers, all tagged with the account:

  * `{:functions_page, account, cursor, page}`
  * `{:functions_failed, account, cursor}`
  * `{:functions_stop, account, :disabled | :overloaded}`
  """
  use GenServer, restart: :temporary

  @registry Gateway.FunctionsPollers
  @supervisor Gateway.FunctionsPollerSupervisor
  @tasks Gateway.FunctionsTasks
  @page 50
  # Longest a request may take: above Req's connect (30 s) and receive (5 s)
  # timeouts, so only a request that would otherwise never end is cut.
  @deadline 40_000

  @doc "The poller of `account`, if running."
  def whereis(account) do
    case Registry.lookup(@registry, account) do
      [{pid, _}] -> pid
      [] -> nil
    end
  end

  @doc """
  Subscribes the calling process with its `cursor` (nil: the head), its
  failure count and the delay before its next poll. Returns the poller's pid,
  which the caller monitors.
  """
  def subscribe(account, transport, cursor, failures \\ 0, due_in \\ 0, tries \\ 5) do
    pid =
      whereis(account) ||
        case DynamicSupervisor.start_child(@supervisor, {__MODULE__, account}) do
          {:ok, pid} -> pid
          {:error, {:already_started, pid}} -> pid
          {:error, reason} -> exit(reason)
        end

    :ok = GenServer.call(pid, {:subscribe, self(), transport, cursor, failures, due_in})
    {:ok, pid}
  catch
    # The poller stopped (its last subscriber left) or died meanwhile.
    :exit, reason ->
      if tries > 1,
        do: subscribe(account, transport, cursor, failures, due_in, tries - 1),
        else: {:error, reason}
  end

  @doc "Next cursor and delay after a page, as funrun's client always did."
  def advance(%{items: items, resume: resume}) do
    next =
      case List.last(items) do
        %{"seq" => seq} -> seq
        _ -> resume
      end

    {next, if(length(items) >= @page, do: 10, else: 500)}
  end

  @doc "Failure count and delay after a failed poll."
  def failed(failures) do
    failures = min(failures + 1, 6)
    {failures, min(30_000, 500 * Integer.pow(2, failures))}
  end

  def start_link(account),
    do: GenServer.start_link(__MODULE__, account, name: {:via, Registry, {@registry, account}})

  @impl true
  def init(account) do
    # Started for a subscriber that never arrived: don't linger.
    Process.send_after(self(), :idle_check, 5_000)
    {:ok, %{account: account, subs: %{}, inflight: %{}, timer: nil}}
  end

  @impl true
  def handle_call({:subscribe, pid, transport, cursor, failures, due_in}, _from, s) do
    now = now()

    s =
      case s.subs do
        %{^pid => old} ->
          Process.demonitor(old.ref, [:flush])
          s

        _ ->
          s
      end

    sub = %{
      ref: Process.monitor(pid),
      transport: transport,
      cursor: cursor,
      failures: failures,
      due: now + due_in,
      # Nothing older than the subscription may answer it.
      seen: now,
      waiting: nil
    }

    {:reply, :ok, schedule(put_in(s.subs[pid], sub))}
  end

  @impl true
  # Only the current timer's tick counts: a cancelled timer's message may
  # already sit in the mailbox, and acting on it would orphan the live timer.
  def handle_info({:tick, token}, %{timer: {_, current}} = s) when token != current,
    do: {:noreply, s}

  def handle_info({:tick, _}, %{timer: nil} = s), do: {:noreply, s}

  def handle_info({:tick, _}, s) do
    now = now()
    due = for {pid, sub} <- s.subs, is_nil(sub.waiting), sub.due <= now, do: pid

    if due == [] do
      {:noreply, schedule(%{s | timer: nil})}
    else
      {overloaded, due} = Enum.split_with(due, &overloaded?(s.subs[&1]))
      s = Enum.reduce(overloaded, s, &drop(&2, &1, :overloaded))

      case Gateway.Keys.functions_enabled(s.account) do
        {:ok, true} ->
          s = Enum.reduce(due, %{s | timer: nil}, &attach(&2, &1, now))
          stop_if_empty(schedule(s))

        _ ->
          s =
            Enum.reduce(Map.keys(s.subs), s, fn pid, s ->
              drop(s, pid, if(overloaded?(s.subs[pid]), do: :overloaded, else: :disabled))
            end)

          stop_if_empty(s)
      end
    end
  end

  def handle_info({ref, result}, s) when is_map_key(s.inflight, ref) do
    Process.demonitor(ref, [:flush])
    {:noreply, schedule(answered(s, ref, result))}
  end

  def handle_info({:DOWN, ref, :process, _, _}, s) when is_map_key(s.inflight, ref),
    do: {:noreply, schedule(answered(s, ref, :error))}

  # A request that never ends (a connection that stalls or trickles) is
  # failed for the subscribers waiting on it, so that it cannot hold them,
  # and the account's checks, forever.
  def handle_info({:deadline, ref}, s) when is_map_key(s.inflight, ref) do
    Process.demonitor(ref, [:flush])
    Task.Supervisor.terminate_child(@tasks, s.inflight[ref].pid)
    {:noreply, schedule(answered(s, ref, :error))}
  end

  def handle_info({:DOWN, ref, :process, pid, _}, s) do
    case s.subs do
      %{^pid => %{ref: ^ref}} -> stop_if_empty(schedule(%{s | subs: Map.delete(s.subs, pid)}))
      _ -> {:noreply, s}
    end
  end

  def handle_info(:idle_check, s), do: stop_if_empty(s)
  def handle_info(_, s), do: {:noreply, s}

  defp attach(s, pid, now) do
    sub = s.subs[pid]

    case Enum.find(s.inflight, fn {_, r} -> r.cursor == sub.cursor and r.started >= sub.seen end) do
      {ref, _} ->
        put_in(s.subs[pid].waiting, ref)

      nil ->
        account = s.account
        cursor = sub.cursor
        task = Task.Supervisor.async_nolink(@tasks, fn -> fetch(account, cursor) end)
        Process.send_after(self(), {:deadline, task.ref}, @deadline)

        %{
          s
          | inflight:
              Map.put(s.inflight, task.ref, %{cursor: cursor, started: now, pid: task.pid}),
            subs: Map.put(s.subs, pid, %{sub | waiting: task.ref})
        }
    end
  end

  defp answered(s, ref, result) do
    {%{cursor: cursor, started: started}, inflight} = Map.pop(s.inflight, ref)
    now = now()

    subs =
      Map.new(s.subs, fn {pid, sub} ->
        case result do
          {:ok, page} when sub.cursor == cursor and sub.seen <= started ->
            send(pid, {:functions_page, s.account, cursor, page})
            {next, delay} = advance(page)

            {pid, %{sub | cursor: next, failures: 0, due: now + delay, seen: now, waiting: nil}}

          :error when sub.waiting == ref ->
            send(pid, {:functions_failed, s.account, cursor})
            {failures, delay} = failed(sub.failures)
            {pid, %{sub | failures: failures, due: now + delay, seen: now, waiting: nil}}

          _ ->
            {pid, sub}
        end
      end)

    %{s | inflight: inflight, subs: subs}
  end

  defp drop(s, pid, reason) do
    Process.demonitor(s.subs[pid].ref, [:flush])
    send(pid, {:functions_stop, s.account, reason})
    %{s | subs: Map.delete(s.subs, pid)}
  end

  defp overloaded?(sub) do
    case Process.info(sub.transport, :message_queue_len) do
      {:message_queue_len, queued} -> queued > 100
      nil -> false
    end
  end

  defp schedule(s) do
    with {timer, _} <- s.timer, do: Process.cancel_timer(timer)

    case for {_, sub} <- s.subs, is_nil(sub.waiting), do: sub.due do
      [] ->
        %{s | timer: nil}

      dues ->
        token = make_ref()
        timer = Process.send_after(self(), {:tick, token}, max(Enum.min(dues) - now(), 0))
        %{s | timer: {timer, token}}
    end
  end

  defp stop_if_empty(s) do
    if map_size(s.subs) == 0 do
      # Unregister first: a new subscriber starts a fresh poller instead of
      # calling this one while it stops.
      Registry.unregister(@registry, s.account)
      {:stop, :normal, s}
    else
      {:noreply, s}
    end
  end

  defp fetch(account, cursor) do
    base = Application.get_env(:gateway, :functions_url)
    token = Application.get_env(:gateway, :functions_token)
    params = if is_nil(cursor), do: [], else: [after_seq: cursor]
    opts = Application.get_env(:gateway, :functions_req_options, [])

    result =
      if is_binary(base) and is_binary(token) do
        Req.get(
          base <> "/v1/events",
          Keyword.merge(
            [
              params: params,
              auth: {:bearer, token},
              headers: [{"x-functions-account", account}],
              receive_timeout: 5000,
              retry: false,
              redirect: false
            ],
            opts
          )
        )
      else
        {:error, :not_configured}
      end

    case result do
      {:ok,
       %{
         status: 200,
         body: %{"items" => items, "headSeq" => head, "resumeAfter" => resume, "gap" => gap}
       }}
      when is_list(items) and is_integer(head) and is_integer(resume) and is_boolean(gap) ->
        {:ok, %{items: items, head: head, resume: resume, gap: gap}}

      _ ->
        :error
    end
  end

  defp now, do: System.monotonic_time(:millisecond)
end
