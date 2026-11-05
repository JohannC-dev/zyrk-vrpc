import { cronJobs } from "convex/server";
import { internal } from "./_generated/api";

const crons = cronJobs();
crons.interval("prune expired usage sessions", { minutes: 5 }, internal.gateway.pruneUsageSessions);
export default crons;
