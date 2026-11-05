defmodule Gateway.Rust do
  @moduledoc """
  Client de l'API privée Rust (contrat interne versionné `/internal/v1`).
  Phoenix n'accède jamais aux fichiers THP2 ni à SQLite.
  """
  @contracts [1]

  def get(path, params \\ %{}) do
    base = Application.fetch_env!(:gateway, :rust_url)
    token = Application.fetch_env!(:gateway, :internal_token)

    case Req.get(base <> path,
           params: params,
           auth: {:bearer, token},
           receive_timeout: 15_000,
           retry: false,
           decode_body: true
         ) do
      {:ok, %{status: status, body: body} = r} ->
        case contract(r) do
          v when v in @contracts -> {:ok, status, body}
          v -> {:error, {:contract_mismatch, v}}
        end

      {:error, e} ->
        {:error, {:unavailable, e}}
    end
  end

  defp contract(r) do
    case Req.Response.get_header(r, "x-contract-version") do
      [v | _] -> String.to_integer(v)
      _ -> nil
    end
  end

  def status do
    :persistent_term.get({__MODULE__, :status}, %{"upstream" => "unknown"})
  end

  def put_status(s), do: :persistent_term.put({__MODULE__, :status}, s)
end
