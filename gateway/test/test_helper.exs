# assert_receive/assert_reply/assert_push default to 100 ms: too short on a loaded
# CI runner (a reply arriving after 100 ms failed channels_test.exs). A message that
# arrives earlier still returns at once; only a real failure waits the full second.
ExUnit.start(assert_receive_timeout: 1_000)
