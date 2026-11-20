defmodule GatewayWeb.DocsRender do
  @moduledoc "Markdown des pages de doc vers HTML, appelé à la compilation par DocsController."

  def slugify(text) do
    text
    |> String.replace(~r/<[^>]+>/, "")
    |> String.downcase()
    |> String.replace(~r/&[a-z]+;|&#\d+;/, "")
    |> String.replace(~r/[^a-z0-9]+/u, "-")
    |> String.trim("-")
  end

  # Markdown → HTML : ancres sur les titres, liens `x.md` vers `/docs/x`.
  def render(md) do
    html =
      md
      |> Earmark.as_html!(%Earmark.Options{code_class_prefix: "language-", smartypants: false})
      |> String.replace(~r/href="(?:docs\/)?([a-z0-9-]+)\.md(#[^"]*)?"/, "href=\"/docs/\\1\\2\"")
      |> String.replace(~r/href="llms-full\.txt"/, "href=\"/llms-full.txt\"")

    {html, toc} =
      Regex.split(~r/<h([23])>(.*?)<\/h\1>/s, html, include_captures: true)
      |> Enum.map_reduce([], fn part, toc ->
        case Regex.run(~r/^<h([23])>(.*?)<\/h\1>$/s, part) do
          [_, level, inner] ->
            id = slugify(inner)

            {"<h#{level} id=\"#{id}\"><a class=\"anchor\" href=\"##{id}\">#</a>#{inner}</h#{level}>",
             [{level, id, inner} | toc]}

          nil ->
            {part, toc}
        end
      end)

    {Enum.join(html), Enum.reverse(toc)}
  end

  def strip_tags(html),
    do: html |> String.replace(~r/<[^>]+>/, " ") |> String.replace(~r/\s+/, " ")
end
