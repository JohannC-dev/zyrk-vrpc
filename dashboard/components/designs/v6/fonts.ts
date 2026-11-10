import { IBM_Plex_Mono, IBM_Plex_Sans, Manrope } from "next/font/google";

export const sans = IBM_Plex_Sans({ subsets: ["latin"], weight: ["400", "500", "600", "700"] });
export const heading = Manrope({ subsets: ["latin"], weight: ["600", "700", "800"] });
export const mono = IBM_Plex_Mono({ subsets: ["latin"], weight: ["400", "500", "600"] });
