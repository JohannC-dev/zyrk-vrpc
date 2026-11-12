defmodule GatewayWeb.DocsTest do
  use ExUnit.Case, async: true
  import Plug.Test

  @doc_md File.read!(Path.expand("../../priv/llms.txt", __DIR__))

  defp documented(path) do
    path
    |> String.replace(~r/:(\w+)/, "{\\1}")
    |> String.replace("/*path", "/")
  end

  test "la racine sert la doc IA sans clé" do
    for path <- ["/", "/llms.txt"] do
      conn = conn(:get, path) |> GatewayWeb.Router.call(GatewayWeb.Router.init([]))
      assert conn.status == 200
      assert conn.resp_body == @doc_md
    end
  end

  test "chaque route publique des fonctions est documentée" do
    for %{path: "/v1/functions" <> _ = path} <- Phoenix.Router.routes(GatewayWeb.Router) do
      assert @doc_md =~ documented(path), "route #{path} absente de priv/llms.txt"
    end
  end

  # La doc publique ne parle que des fonctions hébergées : ni l'API HTTP
  # de données, ni les canaux WebSocket hors fonctions.
  test "les routes de données et les canaux hors fonctions ne sont pas documentés" do
    for %{path: "/v1/" <> rest = path} <- Phoenix.Router.routes(GatewayWeb.Router),
        not String.starts_with?(rest, "functions") do
      prefix = "/v1/" <> (rest |> String.split("/") |> hd()) <> "/"
      refute @doc_md =~ prefix, "route #{path} documentée dans priv/llms.txt"
    end

    refute @doc_md =~ "trades:"
    refute @doc_md =~ ~s("signals")
  end

  test "l'accès restreint, le canal des fonctions et les lectures tenues sont documentés" do
    assert @doc_md =~ "Not every account has access today"
    assert @doc_md =~ "functions_disabled"
    assert @doc_md =~ ~s(["1","1","functions","phx_join")
    assert @doc_md =~ "waitMs"
    assert @doc_md =~ "POST executions/wait"
  end

  test "les lectures ctx.data pour les tests locaux sont documentées" do
    for route <- ["GET totals/{mint}", "GET info/{mint}", "GET volume/search"],
        do: assert(@doc_md =~ route, route)

    assert @doc_md =~ "GET /v1/functions/totals/{mint}"
    assert @doc_md =~ "GET /v1/functions/volume/search"
  end
end
