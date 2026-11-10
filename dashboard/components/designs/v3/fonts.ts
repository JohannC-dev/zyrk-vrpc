import { Fraunces, IBM_Plex_Mono, Source_Sans_3 } from "next/font/google";

export const heading = Fraunces({ subsets: ["latin"], axes: ["opsz", "SOFT"], display: "swap" });
export const sans = Source_Sans_3({ subsets: ["latin"], display: "swap" });
export const mono = IBM_Plex_Mono({ subsets: ["latin"], weight: ["400", "500"], display: "swap" });
