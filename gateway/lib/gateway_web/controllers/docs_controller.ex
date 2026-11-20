defmodule GatewayWeb.DocsController do
  @moduledoc """
  Documentation publique, une page par domaine, servie deux fois depuis la
  même source Markdown (`priv/docs/*.md`) :

    * pour les agents IA : `/llms.txt` (sommaire), `/docs/<page>.md`,
      `/llms-full.txt` (tout en un fichier) ;
    * pour les humains : `/` et `/docs/<page>` en HTML (sommaire, plan de la
      page, recherche, copie des exemples).

  Tout est rendu à la compilation : aucune lecture disque par requête.
  """
  use Phoenix.Controller, formats: []
  alias GatewayWeb.DocsRender, as: R

  @dir Path.expand("../../../priv/docs", __DIR__)

  # Le sommaire : groupes dans l'ordre de lecture, une phrase par page pour
  # dire quand la lire. Toute page de priv/docs y figure (vérifié par le test).
  @groups [
    {"Get started",
     [
       {"quick-start", "Your first program: deploy, invoke, read the result."},
       {"access", "API keys, who has access, and every error code."},
       {"recipes", "Common tasks, each with the exact read and parameters."}
     ]},
    {"Read history (ctx.data)",
     [
       {"data-trades",
        "Trades of a wallet, a token or many tokens in columns: columns, many tokens, market fields, events, on-chain order."},
       {"data-coverage", "Quotes, old hours, how far back history goes."},
       {"data-tokens", "Per-token totals, token info and volume search."},
       {"data-snapshots", "Every token frozen at fixed ages, creator history, helpers."}
     ]},
    {"Compute over history (ctx.compute)",
     [
       {"compute", "Aggregates over every token in a window, run by the service."},
       {"compute-anchors", "Windows around each trade (copy trading, reactions)."}
     ]},
    {"Run your program",
     [
       {"jobs", "Parallel jobs, state, program lifecycle."},
       {"triggers", "Live triggers (trades, volume, price, pools, timers) and deliveries."},
       {"replay", "Replay past events to a function in the live format."},
       {"storage", "Files of the account: short, long and durable areas."},
       {"webhooks", "Push results to your bot, signed, retried."}
     ]},
    {"Limits",
     [
       {"http-limits", "Rate limit and sizes of your requests to this host."},
       {"function-limits", "CPU, wall time, memory, reads and storage of your code."}
     ]},
    {"Tools and API",
     [
       {"local", "Export history and run the same code on your machine."},
       {"routes", "Every HTTP route under /v1/functions/, and health checks."},
       {"websocket", "Live execution events over WebSocket."}
     ]}
  ]

  @intro_path Path.join(@dir, "intro.md")
  @external_resource @intro_path
  @intro File.read!(@intro_path)

  @pages (for {group, items} <- @groups, {slug, blurb} <- items do
            path = Path.join(@dir, slug <> ".md")
            @external_resource path
            md = File.read!(path)
            [title | _] = String.split(md, "\n", parts: 2)
            title = title |> String.trim_leading("# ") |> String.replace("`", "")
            %{slug: slug, group: group, blurb: blurb, title: title, md: md}
          end)

  @slugs Enum.map(@pages, & &1.slug)

  # Sommaire pour les agents : l'intro puis un lien par page, par groupe.
  @llms_txt @intro <>
              Enum.map_join(@groups, "", fn {group, items} ->
                "\n## #{group}\n\n" <>
                  Enum.map_join(items, "", fn {slug, blurb} ->
                    page = Enum.find(@pages, &(&1.slug == slug))
                    "- [#{page.title}](docs/#{slug}.md): #{blurb}\n"
                  end)
              end)

  @llms_full @intro <>
               Enum.map_join(@pages, "", fn p ->
                 "\n---\n\n" <>
                   (p.md
                    |> String.replace(~r/^#/m, "##")
                    |> String.replace(~r/\]\(([a-z0-9-]+)\.md/, "](docs/\\1.md"))
               end)

  def pages, do: @pages
  def llms_txt, do: @llms_txt
  def llms_full, do: @llms_full

  # --- Rendu HTML (à la compilation) ---------------------------------------

  @rendered (for p <- @pages, into: %{} do
               {html, toc} = R.render(p.md)
               {p.slug, %{html: html, toc: toc}}
             end)

  {intro_html, _} = R.render(@intro)
  @intro_html intro_html

  # Index de recherche : titre, groupe, sections et texte de chaque page.
  @search_json Jason.encode!(
                 for p <- @pages do
                   r = @rendered[p.slug]

                   %{
                     slug: p.slug,
                     title: p.title,
                     group: p.group,
                     sections: for({_, id, inner} <- r.toc, do: [id, R.strip_tags(inner)]),
                     text: R.strip_tags(r.html) |> String.slice(0, 20_000)
                   }
                 end
               )

  # --- Actions ------------------------------------------------------------

  # `/` : la page d'accueil pour un navigateur, le sommaire Markdown sinon
  # (curl, agents : ce que la racine servait déjà).
  def index(conn, _) do
    if browser?(conn), do: send_html(conn, home_html()), else: llms(conn, %{})
  end

  def llms(conn, _), do: send_md(conn, @llms_txt)
  def full(conn, _), do: send_md(conn, @llms_full)

  def search(conn, _) do
    conn
    |> put_resp_content_type("application/json")
    |> put_resp_header("cache-control", "public, max-age=300")
    |> send_resp(200, @search_json)
  end

  def page(conn, %{"page" => page}) do
    {slug, md?} =
      case String.split(page, ".md") do
        [slug, ""] -> {slug, true}
        _ -> {page, false}
      end

    cond do
      slug not in @slugs -> send_html(conn |> put_status(404), not_found_html())
      md? -> send_md(conn, Enum.find(@pages, &(&1.slug == slug)).md)
      true -> send_html(conn, page_html(slug))
    end
  end

  defp browser?(conn) do
    conn |> get_req_header("accept") |> Enum.any?(&String.contains?(&1, "text/html"))
  end

  defp send_md(conn, body) do
    conn
    |> put_resp_content_type("text/markdown")
    |> put_resp_header("cache-control", "public, max-age=300")
    |> send_resp(200, body)
  end

  defp send_html(conn, body) do
    conn
    |> put_resp_content_type("text/html")
    |> put_resp_header("cache-control", "public, max-age=300")
    |> send_resp(conn.status || 200, body)
  end

  # --- Gabarit -------------------------------------------------------------

  defp esc(s) do
    s
    |> String.replace("&", "&amp;")
    |> String.replace("<", "&lt;")
    |> String.replace(">", "&gt;")
    |> String.replace("\"", "&quot;")
  end

  defp nav_html(current) do
    Enum.map_join(@groups, "", fn {group, items} ->
      links =
        Enum.map_join(items, "", fn {slug, _} ->
          p = Enum.find(@pages, &(&1.slug == slug))
          cls = if slug == current, do: ~s( class="active" aria-current="page"), else: ""
          ~s(<li><a href="/docs/#{slug}"#{cls}>#{esc(p.title)}</a></li>)
        end)

      ~s(<div class="nav-group"><p>#{esc(group)}</p><ul>#{links}</ul></div>)
    end)
  end

  defp toc_html([]), do: ""

  defp toc_html(toc) do
    items =
      Enum.map_join(toc, "", fn {level, id, inner} ->
        ~s(<li class="l#{level}"><a href="##{id}">#{R.strip_tags(inner) |> String.trim()}</a></li>)
      end)

    ~s(<nav class="toc" aria-label="On this page"><p>On this page</p><ul>#{items}</ul></nav>)
  end

  defp home_html do
    cards =
      Enum.map_join(@groups, "", fn {group, items} ->
        links =
          Enum.map_join(items, "", fn {slug, blurb} ->
            p = Enum.find(@pages, &(&1.slug == slug))

            ~s(<a class="card" href="/docs/#{slug}"><strong>#{esc(p.title)}</strong><span>#{esc(blurb)}</span></a>)
          end)

        ~s(<section class="group"><h2>#{esc(group)}</h2><div class="cards">#{links}</div></section>)
      end)

    layout(
      "Zyrk Hosted Functions",
      nil,
      ~s(<article class="doc home">#{@intro_html}</article>#{cards}),
      "",
      "/llms.txt"
    )
  end

  defp page_html(slug) do
    p = Enum.find(@pages, &(&1.slug == slug))
    r = @rendered[slug]
    idx = Enum.find_index(@pages, &(&1.slug == slug))
    prev = if idx > 0, do: Enum.at(@pages, idx - 1)
    next = Enum.at(@pages, idx + 1)

    pager =
      [
        prev &&
          ~s(<a class="prev" href="/docs/#{prev.slug}"><span>Previous</span>#{esc(prev.title)}</a>),
        next &&
          ~s(<a class="next" href="/docs/#{next.slug}"><span>Next</span>#{esc(next.title)}</a>)
      ]
      |> Enum.filter(& &1)
      |> Enum.join()

    body =
      ~s(<p class="crumb">#{esc(p.group)}</p><article class="doc">#{r.html}</article><nav class="pager">#{pager}</nav>)

    layout(p.title <> " · Zyrk", slug, body, toc_html(r.toc), "/docs/#{slug}.md")
  end

  defp not_found_html,
    do:
      layout(
        "Not found · Zyrk",
        nil,
        ~s(<article class="doc"><h1>Page not found</h1><p><a href="/">Back to the contents</a></p></article>),
        "",
        "/llms.txt"
      )

  @css File.read!(Path.expand("../../../priv/docs/assets/docs.css", __DIR__))
  @js File.read!(Path.expand("../../../priv/docs/assets/docs.js", __DIR__))
  @external_resource Path.expand("../../../priv/docs/assets/docs.css", __DIR__)
  @external_resource Path.expand("../../../priv/docs/assets/docs.js", __DIR__)

  defp layout(title, current, body, toc, md_href) do
    """
    <!doctype html>
    <html lang="en">
    <head>
    <meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <title>#{esc(title)}</title>
    <link rel="alternate" type="text/markdown" href="#{md_href}">
    <link rel="stylesheet" href="https://cdnjs.cloudflare.com/ajax/libs/highlight.js/11.9.0/styles/github.min.css" media="(prefers-color-scheme: light)">
    <link rel="stylesheet" href="https://cdnjs.cloudflare.com/ajax/libs/highlight.js/11.9.0/styles/github-dark.min.css" media="(prefers-color-scheme: dark)">
    <style>#{@css}</style>
    </head>
    <body>
    <header class="top">
      <button class="menu" aria-label="Menu" aria-expanded="false">☰</button>
      <a class="brand" href="/">Zyrk <span>Hosted Functions</span></a>
      <div class="search"><input type="search" placeholder="Search the docs  ( / )" aria-label="Search"><div class="results" hidden></div></div>
      <button class="copy-md" data-md="#{md_href}" title="Copy this page as Markdown, to paste into an AI assistant">Copy for AI</button>
      <a class="raw" href="#{md_href}">.md</a>
    </header>
    <div class="shell">
      <aside class="side"><nav aria-label="Documentation"><a class="home-link#{if current == nil, do: " active", else: ""}" href="/">Overview</a>#{nav_html(current)}</nav><p class="llm-note">For AI agents: <a href="/llms.txt">llms.txt</a> · <a href="/llms-full.txt">llms-full.txt</a></p></aside>
      <main>#{body}</main>
      #{toc}
    </div>
    <script src="https://cdnjs.cloudflare.com/ajax/libs/highlight.js/11.9.0/highlight.min.js"></script>
    <script src="https://cdnjs.cloudflare.com/ajax/libs/highlight.js/11.9.0/languages/typescript.min.js"></script>
    <script>#{@js}</script>
    </body>
    </html>
    """
  end
end
