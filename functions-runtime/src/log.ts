import { Cause, Effect } from "effect";

/** One operator log line: JSON on stderr, shared by every background loop. */
export const logError = (event: string, cause: Cause.Cause<unknown>) =>
  Effect.sync(() => {
    process.stderr.write(
      JSON.stringify({ event, message: String(Cause.squash(cause)) }) + "\n",
    );
  });
