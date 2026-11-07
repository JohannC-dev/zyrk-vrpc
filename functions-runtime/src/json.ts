import { Schema } from "effect";
import { Json } from "@johannc-dev/zyrk/contracts";

/** Narrows a value that is JSON by construction; throws on anything else. */
export const toJson = Schema.decodeUnknownSync(Json);
