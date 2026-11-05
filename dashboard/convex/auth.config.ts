import { AuthConfig } from "convex/server";
import { GATEWAY_JWT_AUDIENCE, GATEWAY_JWT_ISSUER } from "./gatewayAuth";

const gatewayJwks = process.env.GATEWAY_JWKS;

export default {
  providers: [
    {
      type: "customJwt",
      applicationID: "convex",
      issuer: process.env.CONVEX_SITE_URL!,
      jwks: `${process.env.CONVEX_SITE_URL}/auth/.well-known/jwks.json`,
      algorithm: "RS256",
    },
    // Gateway Phoenix (abonnement aux clés). Absent tant que GATEWAY_JWKS
    // n'est pas défini : la gateway reste alors en mode HTTP.
    ...(gatewayJwks
      ? [{ type: "customJwt" as const, applicationID: GATEWAY_JWT_AUDIENCE, issuer: GATEWAY_JWT_ISSUER, jwks: gatewayJwks, algorithm: "RS256" as const }]
      : []),
  ],
} satisfies AuthConfig;
