import Config

config :gateway, GatewayWeb.Endpoint,
  http: [port: 4002],
  server: false,
  secret_key_base: String.duplicate("test-only-not-secret", 4)

# Gateway.Usage syncs its DETS file on every increment. On a busy runner disk, each
# sync took ~250 ms and usage tests ran past their timeouts: keep it in RAM when we can.
usage_dir = if File.dir?("/dev/shm"), do: "/dev/shm", else: System.tmp_dir!()

# Les tests démarrent les processus dont ils ont besoin.
config :gateway,
  usage_store_path: Path.join(usage_dir, "gateway-test-#{System.pid()}.dets"),
  start_workers: false,
  internal_token: "test-internal-token-test-internal-token"

config :logger, level: :warning
