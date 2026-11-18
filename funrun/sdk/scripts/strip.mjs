// Published JavaScript carries no comments: esbuild keeps the code as is
// (no minification, readable stack traces) and drops every comment.
import { transformSync } from "esbuild";

export const stripComments = (code) =>
  transformSync(code, { loader: "js", legalComments: "none", charset: "utf8" })
    .code;
