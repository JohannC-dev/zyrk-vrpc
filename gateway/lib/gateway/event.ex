defmodule Gateway.Event do
  @moduledoc false
  defstruct [:raw, :publish_seq, :mint, :quote_mint, :amount, :cumulative, :eligible, :complete]

  def parse(
        %{
          "publishSeq" => seq,
          "mint" => mint,
          "quote" => %{"mint" => quote, "raw" => amount},
          "cumulativeQuoteRawAfter" => cumulative,
          "signalEligible" => eligible,
          "sinceCreationComplete" => complete
        } = raw
      )
      when is_integer(seq) and seq >= 0 and is_boolean(eligible) and is_boolean(complete) do
    with true <- Gateway.Address.valid?(mint),
         true <- Gateway.Address.valid?(quote),
         {:ok, amount} <- nonnegative(amount),
         {:ok, cumulative} <- optional_nonnegative(cumulative) do
      {:ok,
       %__MODULE__{
         raw: raw,
         publish_seq: seq,
         mint: mint,
         quote_mint: quote,
         amount: amount,
         cumulative: cumulative,
         eligible: eligible,
         complete: complete
       }}
    else
      _ -> :error
    end
  end

  def parse(_), do: :error

  defp optional_nonnegative(nil), do: {:ok, nil}
  defp optional_nonnegative(value), do: nonnegative(value)

  def nonnegative(value) when is_binary(value) do
    case Integer.parse(value) do
      {n, ""} when n >= 0 -> {:ok, n}
      _ -> :error
    end
  end

  def nonnegative(_), do: :error
end
