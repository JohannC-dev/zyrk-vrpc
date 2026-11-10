defmodule GatewayWeb.Plugs.Parsers do
  @moduledoc """
  JSON bodies everywhere, except the user storage routes
  (`/v1/functions/storage/*`): their bodies are files of any type, streamed
  to funrun by `GatewayWeb.FunctionsController.storage/2`, never parsed nor
  buffered whole.

  The path is read as the router reads it (percent-decoded segments, as
  `Phoenix.Router` does): `/v1/functions/%73torage/…` is a storage route for
  both, so its body is never parsed here.
  """
  @behaviour Plug

  @impl true
  def init(opts), do: Plug.Parsers.init(opts)

  @impl true
  def call(conn, opts) do
    case decoded(conn.path_info) do
      ["v1", "functions", "storage" | _] -> conn
      _ -> Plug.Parsers.call(conn, opts)
    end
  end

  defp decoded(segments) do
    Enum.map(segments, &URI.decode/1)
  rescue
    # Malformed escapes: the router refuses the path anyway.
    ArgumentError -> segments
  end
end
