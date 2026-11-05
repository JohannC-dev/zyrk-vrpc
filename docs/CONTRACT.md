# Contrat interne Rust → Phoenix (`/internal/v1`)

* Transport : HTTP sur le réseau interne Contabo, jamais publié. `Authorization:
  Bearer <INTERNAL_TOKEN>` (≥ 32 caractères, comparaison en temps constant).
* En-tête `X-Contract-Version` sur chaque réponse ; `GET /internal/v1/contract` →
  `{contract, compatible, schema}`. Phoenix refuse une version absente de sa liste
  (`502 upstream_contract_mismatch`).
* Règle de compatibilité : Rust sert la version courante **et** la précédente
  (`CONTRACT_COMPATIBLE`) ; ajouts de champs uniquement dans une même version ;
  suppression/renommage = nouvelle version. On déploie Rust d'abord, puis Phoenix.

| Route | Rôle |
| --- | --- |
| `GET /health/live` | processus vivant (sans authentification) |
| `GET /health/ready` | écrivain frais (heartbeat ≤ 15 s), pas en drainage ; détail du vérificateur |
| `GET /internal/v1/tokens/{mint}/operations` | historique paginé |
| `GET /internal/v1/tokens/{mint}/totals` | cumul depuis création |
| `GET /internal/v1/wallets/{w}/buys` | achats paginés |
| `GET /internal/v1/volume/search` | recherche par volume |
| `GET /internal/v1/events?after_seq&limit` | flux des opérations publiées, `publishSeq` croissant, `headSeq` |

Champs du flux en plus de l'opération : `signalEligible` (collecte live et
publication ≤ `--signal-max-lag-ms` après réception), `sinceCreationComplete`,
`cumulativeQuoteRawAfter` (cumul du couple mint/quote après l'opération).

Codes : `400` paramètre, `409 partial_coverage`, `503 storage_busy`.
