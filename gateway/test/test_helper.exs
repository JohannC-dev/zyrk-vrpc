# assert_receive/assert_reply/assert_push default to 100 ms: far too short on a loaded
# CI runner. A message that arrives earlier still
# returns at once; only a real failure waits the full window.
ExUnit.start(assert_receive_timeout: 5_000)

# config/test.exs may put this file in /dev/shm: don't leave it behind.
System.at_exit(fn _ -> File.rm(Application.fetch_env!(:gateway, :usage_store_path)) end)

defmodule Gateway.TestKeys do
  @moduledoc "Keys in the key table, as a socket's `assigns.key` (channels re-check the table)."

  @doc "Replaces the key table with one active key of id `id` and returns it, verified."
  def key(id, limits) do
    raw = "thk_" <> id <> "_" <> String.duplicate("e", 64)

    :ok =
      Gateway.Keys.put_all([
        %{
          "keyId" => id,
          "hash" => Gateway.Keys.hash(raw),
          "status" => "active",
          "accountStatus" => "active",
          "limits" =>
            Map.merge(%{"rpm" => 100, "daily" => 1000, "ws" => 10, "subs" => 10}, limits)
        }
      ])

    {:ok, key} = Gateway.Keys.verify(raw)
    key
  end
end
