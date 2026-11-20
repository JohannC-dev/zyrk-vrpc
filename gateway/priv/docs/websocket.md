# Live execution events (WebSocket)

```
wss://zss.nathanc.dev/v1/stream/websocket?api_key=thk_…&vsn=2.0.0
```

Phoenix Channels v2: each frame is `[join_ref, ref, topic, event, payload]`.
Join the topic `functions` with `phx_join`, optionally `{"after_seq": N}` to
resume after event N. The join's reply names the key's account
(`{"replay": true, "account": "…"}`). The join is refused with `{"reason":
"functions_disabled"}` when the key has no Functions access, `{"reason":
"unauthorized"}` when the key is no longer valid (revoked, moved to another
account), and `{"reason": "functions_unavailable"}` for a temporary or
technical problem (`after_seq` is not a non-negative integer, the
connection's 50 subscriptions are taken, the service cannot be reached).
Limits: 2 connections per key, 50 subscriptions per connection.

| Receive | Payload |
| --- | --- |
| `execution` | `{seq, executionId, workflow, program, function, version, attempt, createdAt, kind, data}`; `kind` is an execution status or `emitted` (`data` = the `ctx.emit` value) |
| `gap` | `{resumeAfter, headSeq}`: events up to `resumeAfter` were dropped |
| `status` | `{available: false}` while the service cannot be reached, `{available: true}` when back; `{available: false, reason: "functions_disabled"}` then the channel closes |

```text
→ ["1","1","functions","phx_join",{"after_seq":0}]
← ["1","1","functions","phx_reply",{"status":"ok","response":{"replay":true,"account":"…"}}]
← ["1",null,"functions","execution",{"seq":1,"executionId":"…","kind":"emitted","data":{…},…}]
→ [null,"2","phoenix","heartbeat",{}]     every 30 s
```

- **Heartbeat** at least every 30 s; the server closes after 90 s of silence.
- **Reconnect** with exponential backoff (1 s, 2 s, 4 s … 30 s, with jitter)
  and join again with `after_seq` = the last `seq` you processed: nothing
  is lost unless a `gap` says so. The account keeps its last 1000 events.
- **Key revoked or moved.** The server closes the key's connections (close
  code 1000), and also when its own key data is too old: connect again
  (with backoff), as after any close you did not ask for. A connection whose
  key is refused is refused with an HTTP 403 on the upgrade, which a
  WebSocket client cannot tell from a network failure; add
  `on_refusal=close` to the URL and such a connection is instead accepted
  and closed at once with code **4401** (key revoked, unknown or replaced,
  or its account is not active: suspended, not approved yet). 4401 is not
  final: the server's key data can be up to about 5 minutes behind (a key
  just created, a key briefly missing from a sync), and a join can be
  refused `unauthorized` for the same reasons. Keep reconnecting (with
  backoff, at most every 5 s) and stop only if every attempt is refused
  for more than 6 minutes with no successful join. A server that is
  starting, or whose key data is too old, answers 403 (retry). A key moved
  to another account connects and joins as that account: compare the join
  reply's `account` with the one you followed, and do not resume your
  `after_seq` on another account. This check needs a server that sends
  `account`: a reply without it (an older server) cannot be checked.
- SDK: `executionEvents({url, apiKey, afterSeq})` (Effect stream) or
  `subscribeFunctions({url, apiKey, afterSeq, onEvent, onGap, onError})`
  from `@johannc-dev/zyrk/stream`. It reconnects by itself after a dropped
  or closed connection (network, server restart or deploy) and ends with a
  `NetworkError` whose `reason` says why: `"functions_disabled"` when
  Functions access is removed, `"channel_closed"` when the server closes
  the channel (resume with `afterSeq`), `"invalid_key"` (4401) or
  `"unauthorized"` (refused join) when the server kept refusing the key
  for `keyRefusalWindowMs` (default 360000, 6 min) with no successful join
  (a key that arrives within that time just works; nothing is reported
  meanwhile), and `"account_changed"` when a reconnection joined another
  account (no event of that account is delivered). Any other refused join
  ends it with the server's reason; a transient `{available: false}` does
  not. Against a server that sends no close code a refused key keeps
  retrying, and against one that sends no `account` in the join reply
  (an older server, e.g. during a rollout or rollback) a moved key is not
  detected. Without a WebSocket, poll
  `GET /v1/functions/events?after_seq=N` → `{items, headSeq, resumeAfter, gap}`
  (50 at a time).
