import { Cause, Effect } from "effect";

type Fields = Record<string, string>;

/** One operator log line: JSON on stderr, shared by every background loop. */
export function writeError(
  event: string,
  cause: Cause.Cause<unknown>,
  fields: Fields = {},
): void {
  process.stderr.write(
    JSON.stringify({
      event,
      ...fields,
      message: String(Cause.squash(cause)),
    }) + "\n",
  );
}
export const logError = (
  event: string,
  cause: Cause.Cause<unknown>,
  fields?: Fields,
) => Effect.sync(() => writeError(event, cause, fields));
