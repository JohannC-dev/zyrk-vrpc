# Jobs, state and programs

- Parallel work: `ctx.jobs.start({function, args, onComplete?})` → id, then
  `ctx.jobs.wait(ids, {timeoutMs?})` → `[{id, status, result | error}]` in id
  order (up to 8 executions at once per account). `ctx.jobs.result(id)`,
  `ctx.jobs.continue(args)`. A retried parent gets the same children back.
- `ctx.state.get/set/delete`, `ctx.subscriptions.set/remove`, `ctx.invoke`,
  `ctx.emit`, `ctx.log`.
- **State migration.** `stateVersion` (default 0) names the shape of the
  program's state. Deploying a different `stateVersion` needs `migration:
  "<function>"` in `defineProgram`, else `migration_required`. At deploy,
  that function receives `{from, to, state}` (the whole state, key → value)
  and returns the new state object; it has no `ctx` access
  (`migration_must_be_pure`), and the result obeys the state limits. While
  executions of the program are queued or running the deploy is refused
  (`migration_requires_idle_program`) unless `force: true` (`zyrk deploy
  --force`), which cancels them; `state_changed_during_migration` if the
  state changed meanwhile (deploy again). An execution or replay started
  under the old `stateVersion` fails with `state_version_changed` when it
  ends. Two deploys of one program at once: `deployment_in_progress` (also
  for a replay started during a deploy).
- **Deleting a program** (`zyrk delete <prog>`, asks first, `--yes` in
  scripts; `client.delete(prog)`; `DELETE programs/{prog}`) removes, at once:
  every version, its `ctx.state` (and its replays' state), its
  subscriptions, its executions (queued and running ones are cancelled, and
  the call returns once they have stopped; nothing they would still write is
  kept), its replays (running ones stop), the `requestId`s of its launches
  and its events on the account stream. Kept: `ctx.storage` (it belongs to
  the account), the account's usage (`GET measurements`) and webhook
  messages already queued by `ctx.webhook.send` (delivered as usual).
  Answer: `200 {deleted: true, program, removed: {versions, stateKeys,
  subscriptions, executions, cancelledExecutions, replays, cancelledReplays,
  streamEvents}}`; `404 program_not_found` when there is no such program,
  also on a retry after it succeeded (treat it as done). The program slot is
  free at once, and deploying the same name again starts fresh (empty state,
  no executions, subscriptions from now). There is no rename: deploy under
  the new name, then delete the old one (its state does not follow).
