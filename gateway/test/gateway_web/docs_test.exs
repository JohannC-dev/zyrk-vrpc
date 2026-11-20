defmodule GatewayWeb.DocsTest do
  use ExUnit.Case, async: true
  import Plug.Test

  @doc_md GatewayWeb.DocsController.llms_full()

  # Les routes des fonctions hébergées, relevées une fois dans le routeur du
  # service des fonctions (tout ce que `/v1/functions/*` relaie), puis
  # figées ici : chacune doit rester une ligne du tableau « HTTP routes »
  # (relatif à `/v1/functions/`). Une route ajoutée au service s'ajoute ici.
  @functions_routes [
    "PUT programs/{prog}",
    "GET programs",
    "GET programs/{prog}",
    "POST programs/{prog}/pause",
    "POST programs/{prog}/invoke",
    "GET programs/{prog}/executions",
    "POST programs/{prog}/replay",
    "GET programs/{prog}/replays",
    "GET executions/{id}",
    "POST executions/wait",
    "POST executions/{id}/ack",
    "POST executions/{id}/cancel",
    "GET events",
    "GET measurements",
    "GET replays",
    "GET replays/{id}",
    "GET replays/{id}/emits",
    "GET replays/{id}/executions",
    "POST replays/{id}/cancel",
    "GET history/{token\\|wallet}/{key}",
    "GET totals/{mint}",
    "GET info/{mint}",
    "GET volume/search",
    "POST compute",
    "POST snapshots",
    "GET\\|HEAD\\|PUT\\|DELETE storage/{area}/{key}",
    "GET storage/{area}",
    "GET storage/usage",
    "PUT webhook",
    "GET webhook",
    "DELETE webhook",
    "POST webhook/rotate",
    "POST webhook/test",
    "GET webhook/deliveries"
  ]

  # Les mêmes routes sous leur chemin complet, là où le texte les explique.
  @absolute_routes [
    "POST /v1/functions/programs/{p}/replay",
    "GET /v1/functions/history/{token|wallet}/{key}",
    "GET /v1/functions/totals/{mint}",
    "GET /v1/functions/info/{mint}",
    "GET /v1/functions/volume/search",
    "POST /v1/functions/compute",
    "POST /v1/functions/snapshots",
    "GET|HEAD|PUT|DELETE /v1/functions/storage/{short|long|durable}/{key}",
    "GET /v1/functions/storage/{area}",
    "GET /v1/functions/storage/usage",
    "PUT /v1/functions/webhook",
    "POST /v1/functions/webhook/rotate",
    "POST /v1/functions/webhook/test",
    "GET /v1/functions/webhook/deliveries",
    "GET /v1/functions/events?after_seq=N"
  ]

  # La surface retirée de la doc publique : l'API HTTP de données, le topic
  # `trades:<mint>` et la fonction « Signals » autonome.
  @removed [
    {~r{/v1/(?!functions/|stream/websocket)}, "une route /v1 hors fonctions"},
    {~r/\btokens\/\{/, "une route tokens/{mint}"},
    {~r/\bwallets\/\{/, "une route wallets/{wallet}"},
    {~r{(?<!/v1/functions)/volume/search}, "la recherche de volume de l'API de données"},
    {~r/`(GET|POST) (operations|buys)\b/, "une route de l'API de données"},
    {~r/trades:(<|\{|\*|[1-9A-HJ-NP-Za-km-z]{32})/, "le topic trades:<mint>"},
    {~r/[`"]signals[`"]/, "le topic signals"},
    {~r/\bsubscribe \{/, "un subscribe de signaux"},
    {~r/"scope"\s*:\s*"(global|token)"/, "une règle de signal (scope)"},
    {~r/cumulative_volume_since_creation/, "le signal de volume cumulé"},
    {~r/\bunsubscribe\b/, "un unsubscribe de signaux"}
  ]

  # Aucun nom interne : composants, chemins du dépôt, formats de fichier,
  # chemins Rust, produit externe.
  @internal [
    {~r/\b(funrun|token-api|thp2|history2|convex)\b/i, "un composant"},
    {~r/\bhistory[-_]columns\b/i, "un composant"},
    # `](docs/page.md)` : lien vers une page du site, pas un chemin du dépôt.
    {~r{crates/|(?<!\]\()docs/|feat/|zyrk-vrpc}, "un chemin du dépôt"},
    {~r/\.t2\b/, "un format de fichier interne"},
    {~r/\b[A-Za-z_][A-Za-z0-9_]*::[A-Za-z_]/, "un chemin Rust"},
    {~r/\blakebed\b/i, "un produit externe"}
  ]

  defp table_rows,
    do: @doc_md |> String.split("\n") |> Enum.filter(&String.starts_with?(&1, "| `"))

  defp get(path, accept \\ "*/*") do
    conn(:get, path)
    |> Plug.Conn.put_req_header("accept", accept)
    |> GatewayWeb.Router.call(GatewayWeb.Router.init([]))
  end

  test "la racine sert le sommaire IA sans clé, et la page d'accueil à un navigateur" do
    for path <- ["/", "/llms.txt"] do
      conn = get(path)
      assert conn.status == 200
      assert conn.resp_body == GatewayWeb.DocsController.llms_txt()
    end

    assert get("/llms-full.txt").resp_body == @doc_md
    html = get("/", "text/html,*/*").resp_body
    assert html =~ "<!doctype html>"
    assert html =~ ~s(href="/docs/quick-start")
  end

  test "chaque page existe en Markdown et en HTML, et le sommaire la cite" do
    pages = GatewayWeb.DocsController.pages()

    files =
      Path.wildcard(Path.expand("../../priv/docs/*.md", __DIR__))
      |> Enum.map(&Path.basename(&1, ".md"))

    assert Enum.sort(files -- ["intro"]) == Enum.sort(Enum.map(pages, & &1.slug)),
           "chaque fichier de priv/docs doit être dans @groups"

    for p <- pages do
      assert GatewayWeb.DocsController.llms_txt() =~ "(docs/#{p.slug}.md)"
      md = get("/docs/#{p.slug}.md")
      assert md.status == 200 and md.resp_body == p.md
      html = get("/docs/#{p.slug}")
      assert html.status == 200 and html.resp_body =~ "<article class=\"doc\">"
      refute html.resp_body =~ ~r/href="[a-z0-9-]+\.md/, "lien .md non réécrit dans #{p.slug}"
    end

    assert get("/docs/nope").status == 404
    assert get("/docs/search.json").status == 200
  end

  test "chaque lien interne mène à une page qui existe" do
    slugs = Enum.map(GatewayWeb.DocsController.pages(), & &1.slug)

    for p <- GatewayWeb.DocsController.pages(),
        [_, target] <- Regex.scan(~r/\]\(([a-z0-9-]+)\.md[)#]/, p.md),
        do: assert(target in slugs, "#{p.slug} cite #{target}.md, qui n'existe pas")
  end

  test "chaque route des fonctions est une ligne du tableau des routes" do
    rows = table_rows()

    for route <- @functions_routes do
      assert Enum.any?(rows, &String.contains?(&1, "`" <> route)),
             "route #{route} absente du tableau de priv/docs/routes.md"
    end

    for route <- @absolute_routes, do: assert(@doc_md =~ route, "#{route} absent")
  end

  test "le routeur ne sert sous /v1/functions que ce que la doc décrit" do
    for %{path: "/v1/functions" <> _ = path} <- Phoenix.Router.routes(GatewayWeb.Router) do
      assert path in ["/v1/functions/*path", "/v1/functions/storage/*path"],
             "nouvelle route #{path} : documenter et ajouter à @functions_routes"
    end
  end

  test "la surface retirée n'est pas documentée" do
    for {pattern, what} <- @removed do
      refute @doc_md =~ pattern,
             "#{what} documenté(e) dans priv/docs : #{inspect(Regex.run(pattern, @doc_md))}"
    end

    # Les routes de données encore servies par le routeur n'apparaissent pas
    # sous leur chemin complet.
    for %{path: "/v1/" <> rest = path} <- Phoenix.Router.routes(GatewayWeb.Router),
        not String.starts_with?(rest, "functions") do
      prefix = rest |> String.split("/") |> hd()
      refute @doc_md =~ "/v1/" <> prefix <> "/", "route #{path} documentée"
    end
  end

  test "aucun nom interne n'est publié" do
    for {pattern, what} <- @internal do
      refute @doc_md =~ pattern,
             "#{what} dans priv/docs : #{inspect(Regex.run(pattern, @doc_md))}"
    end
  end

  test "le WebSocket des fonctions est documenté" do
    assert @doc_md =~ "wss://zss.nathanc.dev/v1/stream/websocket?api_key=thk_…&vsn=2.0.0"
    assert @doc_md =~ ~s(["1","1","functions","phx_join")
    assert @doc_md =~ ~s({available: false, reason: "functions_disabled"})
    assert @doc_md =~ ~s({"replay":true,"account":"…"})
    assert @doc_md =~ "`on_refusal=close`"

    for text <- [
          "**4401**",
          ~s("invalid_key"),
          ~s("unauthorized"),
          "`keyRefusalWindowMs` (default 360000, 6 min)",
          ~s("account_changed"),
          "a moved key is not\n  detected"
        ],
        do: assert(@doc_md =~ text, text)

    # Never sent: a suspended account's key is absent from the key table.
    refute @doc_md =~ "4403"
    refute @doc_md =~ "key_suspended\""
  end

  test "le stockage utilisateur et ses limites sont documentés" do
    assert @doc_md =~ "`ctx.storage.short` (1 GiB, each object expires 24 h"
    assert @doc_md =~ "`ctx.storage.long` (500 MiB, 7 days)"
    assert @doc_md =~ "`ctx.storage.durable` (50 MiB, never expires"
    assert @doc_md =~ "objects ≤ 64 MiB"
    assert @doc_md =~ "1 GiB of storage read + written"

    for code <- ~w(quota_exceeded too_large io_limit upload_limit value_changed not_found),
        do: assert(@doc_md =~ "`#{code}`", code)
  end

  test "l'accès restreint et les lectures tenues sont documentés" do
    assert @doc_md =~ "Not every account has access today"
    assert @doc_md =~ "functions_disabled"
    assert @doc_md =~ "waitMs"
    assert @doc_md =~ "POST executions/wait"
    assert @doc_md =~ "x-functions-waited"
  end
end
