defmodule Gateway.Address do
  @moduledoc false
  def valid?(value) when is_binary(value),
    do: Regex.match?(~r/^[1-9A-HJ-NP-Za-km-z]{32,44}$/, value)

  def valid?(_), do: false
end
