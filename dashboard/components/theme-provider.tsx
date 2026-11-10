"use client";
import { ThemeProvider as NextThemes } from "next-themes";
import type { ComponentProps } from "react";

/** Thème clair / sombre : classe `dark` sur <html>, système par défaut. */
export function ThemeProvider(props: ComponentProps<typeof NextThemes>) {
  return <NextThemes attribute="class" defaultTheme="system" enableSystem disableTransitionOnChange {...props} />;
}
