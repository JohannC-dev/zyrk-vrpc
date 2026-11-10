defmodule Gateway.Key do
  @moduledoc false
  @behaviour Access
  defstruct [
    :key_id,
    :account_id,
    :functions_enabled,
    :hash,
    :status,
    :account_status,
    :limits,
    :usage_day,
    :usage_today,
    :usage_session_today,
    :account_usage_today,
    :account_usage_session_today
  ]

  def parse(
        %{
          "keyId" => id,
          "hash" => hash,
          "status" => status,
          "accountStatus" => account,
          "limits" => limits
        } = row
      )
      when is_binary(id) and is_binary(hash) and status in ["active", "revoked"] and
             account in ["active", "pending", "suspended", "refused"] and is_map(limits) do
    if Regex.match?(~r/^[0-9a-f]{16}$/, id) and Regex.match?(~r/^[0-9a-f]{64}$/, hash) and
         Enum.all?(~w(rpm daily ws subs), fn name ->
           is_integer(limits[name]) and limits[name] >= 0
         end) and
         valid_usage?(row) and valid_functions?(row) do
      {:ok,
       %__MODULE__{
         key_id: id,
         account_id: row["accountId"],
         functions_enabled: row["functionsEnabled"] || false,
         hash: hash,
         status: status,
         account_status: account,
         limits: limits,
         usage_day: row["usageDay"],
         usage_today: row["usageToday"],
         usage_session_today: row["usageSessionToday"],
         account_usage_today: row["accountUsageToday"],
         account_usage_session_today: row["accountUsageSessionToday"]
       }}
    else
      :error
    end
  end

  def parse(_), do: :error

  defp valid_functions?(row) do
    enabled = Map.get(row, "functionsEnabled", false)
    account = row["accountId"]

    is_boolean(enabled) and
      (is_nil(account) or
         (is_binary(account) and Regex.match?(~r/^[A-Za-z0-9_-]{1,128}$/, account))) and
      (not enabled or is_binary(account))
  end

  defp valid_usage?(row) do
    (is_nil(row["usageDay"]) or is_binary(row["usageDay"])) and
      Enum.all?(
        ~w(usageToday usageSessionToday accountUsageToday accountUsageSessionToday),
        fn k ->
          is_nil(row[k]) or (is_integer(row[k]) and row[k] >= 0)
        end
      )
  end

  @impl Access
  def fetch(key, name) do
    field =
      %{
        "keyId" => :key_id,
        "accountId" => :account_id,
        "functionsEnabled" => :functions_enabled,
        "hash" => :hash,
        "status" => :status,
        "accountStatus" => :account_status,
        "limits" => :limits,
        "usageDay" => :usage_day,
        "usageToday" => :usage_today,
        "usageSessionToday" => :usage_session_today,
        "accountUsageToday" => :account_usage_today,
        "accountUsageSessionToday" => :account_usage_session_today
      }[name]

    if field, do: {:ok, Map.fetch!(key, field)}, else: :error
  end

  @impl Access
  def get_and_update(_, _, _), do: raise("immutable key")
  @impl Access
  def pop(_, _), do: raise("immutable key")
end
