import type { ReactNode } from "react";
import { ConvexAuthNextjsServerProvider } from "@/lib/auth";
import "./globals.css";

export const metadata = { title: "Token History API" };

export default function RootLayout({ children }: { children: ReactNode }) {
  return (
    <html lang="fr">
      <body>
        <ConvexAuthNextjsServerProvider>{children}</ConvexAuthNextjsServerProvider>
      </body>
    </html>
  );
}
