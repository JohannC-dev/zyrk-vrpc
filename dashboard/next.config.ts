import type { NextConfig } from "next";
// images.unoptimized : pas d'optimisation d'images côté serveur, donc pas de sharp/libvips dans l'image.
const config: NextConfig = { output: "standalone", poweredByHeader: false, images: { unoptimized: true } };
export default config;
