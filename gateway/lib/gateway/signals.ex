defmodule Gateway.Signals do
  @moduledoc """
  Logique pure des signaux de seuil sur le volume CUMULÉ DEPUIS CRÉATION
  (achats + ventes, quote native, SOL par défaut) — distinct du volume par
  période de la recherche.

  * Ciblé (un mint) : signal immédiat si le seuil est déjà atteint à
    l'abonnement (cumul complet), sinon au premier franchissement ; jamais répété.
  * Global : uniquement les franchissements futurs (`prev < seuil <= cum`)
    d'opérations live (`signalEligible`), pas de rattrapage des tokens déjà
    au-dessus, une fois par mint et par abonnement.
  * Cumul incomplet (création non couverte, trou, rétention ou redémarrage Rust) :
    aucun signal ; l'abonnement ciblé reste « en attente ».
  * Abonnements liés à la connexion, aucun replay.
  """

  defstruct [:id, :scope, :mint, :threshold, :quote, fired: MapSet.new()]

  @sol "So11111111111111111111111111111111111111112"

  def new(id, %{"scope" => "token", "mint" => mint, "threshold" => t} = p) when is_binary(mint) do
    if Gateway.Address.valid?(mint),
      do: build(id, :token, mint, t, p),
      else: {:error, :invalid_mint}
  end

  def new(id, %{"scope" => "global", "threshold" => t} = p), do: build(id, :global, nil, t, p)
  def new(_, _), do: {:error, :invalid_subscription}

  defp build(id, scope, mint, t, p) do
    quote_mint = p["quote"] || @sol
    decimals = p["quoteDecimals"] || 9

    with true <-
           is_binary(quote_mint) and (quote_mint == @sol or Gateway.Address.valid?(quote_mint)),
         true <- is_integer(decimals) and decimals in 0..18,
         {:ok, raw} <- parse_threshold(t, decimals),
         true <- raw > 0 do
      {:ok, %__MODULE__{id: id, scope: scope, mint: mint, threshold: raw, quote: quote_mint}}
    else
      _ -> {:error, :invalid_threshold}
    end
  end

  @doc "Seuil décimal (texte) en unités brutes, exact."
  def parse_threshold(t, decimals) when is_binary(t) do
    case Regex.run(~r/^(\d+)(?:\.(\d+))?$/, t) do
      [_, i] ->
        {:ok, String.to_integer(i) * pow10(decimals)}

      [_, i, f] when byte_size(f) <= decimals ->
        {:ok,
         String.to_integer(i) * pow10(decimals) +
           String.to_integer(f) * pow10(decimals - byte_size(f))}

      _ ->
        :error
    end
  end

  def parse_threshold(_, _), do: :error
  defp pow10(n), do: Integer.pow(10, n)

  @doc "À l'abonnement ciblé : `{:fire, sub}`, `{:wait, sub}` ou `{:pending_incomplete, sub}`."
  def on_subscribe(%{scope: :token} = s, totals) do
    cum = totals.cumulative
    complete = totals.complete

    cond do
      not complete -> {:pending_incomplete, s}
      cum >= s.threshold -> {:fire, %{s | fired: MapSet.put(s.fired, s.mint)}}
      true -> {:wait, s}
    end
  end

  def on_subscribe(s, _), do: {:wait, s}

  @doc "Sur une opération publiée : `{:fire, sub}` ou `{:none, sub}`."
  def on_event(s, ev) do
    mint = ev.mint
    cum = ev.cumulative
    amount = ev.amount
    prev = if is_integer(cum), do: cum - amount, else: nil

    relevant =
      is_integer(cum) and ev.quote_mint == s.quote and ev.complete and
        not MapSet.member?(s.fired, mint) and (s.scope == :global or s.mint == mint)

    cond do
      not relevant ->
        {:none, s}

      # Ciblé : premier franchissement live. Global : franchissement live strict.
      ev.eligible and prev < s.threshold and cum >= s.threshold ->
        {:fire, %{s | fired: MapSet.put(s.fired, mint)}}

      true ->
        {:none, s}
    end
  end

  def payload(s, mint, cum, basis) do
    %{
      "subscription" => s.id,
      "mint" => mint,
      "quoteMint" => s.quote,
      "thresholdRaw" => Integer.to_string(s.threshold),
      "cumulativeRaw" => Integer.to_string(cum),
      "basis" => basis,
      "metric" => "cumulative_volume_since_creation"
    }
  end
end
