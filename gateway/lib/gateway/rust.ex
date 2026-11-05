defmodule Gateway.Rust do
  @moduledoc """
  Client de l'API privée Rust (contrat interne versionné `/internal/v1`).
  Phoenix n'accède jamais aux fichiers THP2 ni à SQLite.
  """
  @contracts [2]

  def get(path, params \\ %{}) do
    base = Application.fetch_env!(:gateway, :rust_url)
    token = Application.fetch_env!(:gateway, :internal_token)

    opts = Application.get_env(:gateway, :rust_req_options, [])

    case Req.get(
           base <> path,
           Keyword.merge(
             [
               params: params,
               auth: {:bearer, token},
               receive_timeout: 15_000,
               retry: false,
               decode_body: true
             ],
             opts
           )
         ) do
      {:ok, %{status: status, body: body} = r} ->
        case {status, contract(r)} do
          {401, _} -> {:error, :upstream_unauthorized}
          {_, v} when v in @contracts -> {:ok, status, body}
          {_, v} -> {:error, {:contract_mismatch, v}}
        end

      {:error, e} ->
        {:error, {:unavailable, e}}
    end
  end

  defp contract(r) do
    case Req.Response.get_header(r, "x-contract-version") do
      [v | _] ->
        case Integer.parse(v) do
          {n, ""} -> n
          _ -> nil
        end

      _ ->
        nil
    end
  end
end
