// Enveloppe d'une version : pose `data-design` pour que theme.css de la version
// s'applique (via :root:has(...), donc aussi aux menus et dialogues rendus hors
// de l'arbre) et remplace les polices de la racine.
import type { ReactNode } from "react";

type Font = { style: { fontFamily: string } };

export function DesignScope({ id, sans, mono, heading, children }: { id: string; sans?: Font; mono?: Font; heading?: Font; children: ReactNode }) {
  const vars = [
    sans && `--font-sans:${sans.style.fontFamily};`,
    mono && `--font-mono:${mono.style.fontFamily};`,
    `--font-heading:${(heading ?? sans)?.style.fontFamily ?? "var(--font-sans)"};`,
  ].filter(Boolean).join("");
  return (
    <>
      <style href={`design-fonts-${id}`} precedence="default">{`:root:has([data-design="${id}"]){${vars}}`}</style>
      <div data-design={id} className="contents">{children}</div>
    </>
  );
}
