defmodule Gateway.Rust do
  @moduledoc """
  Client de l'API privée Rust (contrat interne versionné `/internal/v1`).
  Phoenix n'accède jamais aux fichiers THP2 ni à SQLite.
  """
  @contracts [2, 3]

  def get(path, params \\ %{}, timeout \\ 15_000) do
    request(:get, path, params: params, receive_timeout: timeout)
  end

  def post(path, body), do: request(:post, path, json: body)
  def put(path, body), do: request(:put, path, json: body)
  def delete(path), do: request(:delete, path, [])

  defp request(method, path, options) do
    base = Application.fetch_env!(:gateway, :rust_url)
    token = Application.fetch_env!(:gateway, :internal_token)

    opts = Application.get_env(:gateway, :rust_req_options, [])

    case Req.request(
           base <> path,
           Keyword.merge(
             [
               method: method,
               auth: {:bearer, token},
               receive_timeout: if(method == :get, do: 15_000, else: 2_000),
               retry: false,
               decode_body: true
             ],
             Keyword.merge(options, opts)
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
