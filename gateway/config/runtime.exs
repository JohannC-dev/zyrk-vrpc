import Config

if config_env() == :prod do
  fetch = fn k -> System.get_env(k) || raise "environment variable #{k} is missing" end

  config :gateway, GatewayWeb.Endpoint,
    server: true,
    url: [host: fetch.("PHX_HOST"), port: 443, scheme: "https"],
    http: [
      ip: {0, 0, 0, 0},
      port: String.to_integer(System.get_env("PORT", "4000")),
      # Drainage HTTP borné à l'arrêt.
      thousand_island_options: [shutdown_timeout: 15_000]
    ],
    secret_key_base: fetch.("SECRET_KEY_BASE"),
    check_origin: false

  config :gateway,
    usage_store_path: System.get_env("USAGE_STORE_PATH", "/data/usage.dets"),
    rust_url: System.get_env("RUST_API_URL", "http://token-api:8787"),
    internal_token: fetch.("INTERNAL_TOKEN"),
    convex_site_url: fetch.("CONVEX_SITE_URL"),
    gateway_sync_secret: fetch.("GATEWAY_SYNC_SECRET"),
    # /internal/funrun/snapshot (admin page, via Convex): its own secret.
    funrun_admin_secret: System.get_env("FUNRUN_ADMIN_SECRET")

  if functions_url = System.get_env("FUNCTIONS_URL") do
    config :gateway,
      functions_url: functions_url,
      functions_token: fetch.("FUNCTIONS_TOKEN"),
      # Largest user storage upload (PUT /v1/functions/storage/*), refused
      # before reaching funrun; keep it equal to FUNRUN_STORAGE_MAX_OBJECT_MB.
      functions_storage_max_bytes:
        String.to_integer(System.get_env("FUNCTIONS_STORAGE_MAX_MB", "64")) * 1_048_576,
      # Held reads of executions (`waitMs`): requests held at once, in all
      # and per account, on their own pool; beyond, answered at once.
      functions_wait_max_held: String.to_integer(System.get_env("FUNCTIONS_WAIT_MAX_HELD", "16")),
      functions_wait_max_held_per_account:
        String.to_integer(System.get_env("FUNCTIONS_WAIT_MAX_HELD_PER_ACCOUNT", "4")),
      # Ranges webhooks may never reach beyond the built-in private ones:
      # our own public addresses (Contabo host, Coolify proxy), comma
      # separated, `1.2.3.4` or `1.2.3.0/24` (Gateway.Webhooks.Guard.cidrs!/1).
      webhook_blocked_cidrs: System.get_env("WEBHOOK_BLOCKED_CIDRS", ""),
      webhook_rate_per_sec: String.to_integer(System.get_env("WEBHOOK_RATE_PER_SEC", "20")),
      webhook_host_rate_per_sec:
        String.to_integer(System.get_env("WEBHOOK_HOST_RATE_PER_SEC", "50"))
  end

  # Abonnement réactif aux clés dès qu'une clé de signature est fournie ;
  # sinon lecture HTTP périodique (mode secours).
  if jwt_key = System.get_env("GATEWAY_JWT_PRIVATE_KEY") do
    site = fetch.("CONVEX_SITE_URL")

    config :gateway,
      key_source: :subscription,
      gateway_jwt_private_key: jwt_key,
      convex_url:
        System.get_env("CONVEX_URL") || String.replace(site, ".convex.site", ".convex.cloud")
  end
end
