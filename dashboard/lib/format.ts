export const fmt = (n: number) => n.toLocaleString("fr-FR");
export const fmtDate = (ms: number | string) => new Date(ms).toLocaleDateString("fr-FR", { day: "numeric", month: "short", year: "numeric" });
