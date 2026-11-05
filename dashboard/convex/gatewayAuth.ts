// Identité JWT de la gateway Phoenix. Phoenix signe des jetons RS256 de courte
// durée avec sa clé privée ; Convex les vérifie avec la clé publique fournie
// dans la variable GATEWAY_JWKS (data URI JWKS, cf. `mix gateway.jwks`).
export const GATEWAY_JWT_ISSUER = "https://gateway.token-history.invalid";
export const GATEWAY_JWT_AUDIENCE = "token-history-gateway";
export const GATEWAY_JWT_SUBJECT = "gateway";
