# assert_receive/assert_reply/assert_push default to 100 ms: far too short on a loaded
# CI runner. Channel pushes go through Gateway.Usage.incr, which syncs DETS to disk,
# so under load one signal took over a second. A message that arrives earlier still
# returns at once; only a real failure waits the full window.
ExUnit.start(assert_receive_timeout: 5_000)

# config/test.exs may put this file in /dev/shm: don't leave it behind.
System.at_exit(fn _ -> File.rm(Application.fetch_env!(:gateway, :usage_store_path)) end)
