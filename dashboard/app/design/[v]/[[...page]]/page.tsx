import { notFound } from "next/navigation";
import { DESIGN_IDS, DESIGN_PAGES, type DesignPage } from "@/components/designs/pages";
import { DesignPreview } from "@/components/designs/preview";

export const metadata = { title: "Maquettes", robots: { index: false, follow: false } };

export function generateStaticParams() {
  return DESIGN_IDS.flatMap((v) => [{ v, page: [] as string[] }, ...DESIGN_PAGES.map((p) => ({ v, page: [p.id] }))]);
}

export default async function Page({ params }: { params: Promise<{ v: string; page?: string[] }> }) {
  const { v, page = [] } = await params;
  const screen = (page[0] ?? "client") as DesignPage;
  if (!DESIGN_IDS.includes(v as (typeof DESIGN_IDS)[number]) || page.length > 1 || !DESIGN_PAGES.some((p) => p.id === screen)) notFound();
  return <DesignPreview v={v} page={screen} />;
}
