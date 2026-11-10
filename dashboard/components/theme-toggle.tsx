"use client";
import { useSyncExternalStore } from "react";
import { useTheme } from "next-themes";
import { MonitorIcon, MoonIcon, SunIcon } from "lucide-react";
import { Button } from "@/components/ui/button";
import { DropdownMenu, DropdownMenuContent, DropdownMenuRadioGroup, DropdownMenuRadioItem, DropdownMenuTrigger } from "@/components/ui/dropdown-menu";
import { cn } from "@/lib/utils";

const subscribe = () => () => {};
/** Vrai après l'hydratation (le thème choisi n'est connu que côté navigateur). */
const useMounted = () => useSyncExternalStore(subscribe, () => true, () => false);

/** Choix clair / sombre / système (bouton icône + menu). */
export function ThemeToggle({ className, variant = "ghost" }: { className?: string; variant?: "ghost" | "outline" | "secondary" }) {
  const { theme, setTheme, resolvedTheme } = useTheme();
  const mounted = useMounted();
  const Icon = !mounted ? MonitorIcon : resolvedTheme === "dark" ? MoonIcon : SunIcon;
  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <Button variant={variant} size="icon" className={cn(className)} aria-label="Thème">
          <Icon />
        </Button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end">
        <DropdownMenuRadioGroup value={mounted ? theme : undefined} onValueChange={setTheme}>
          <DropdownMenuRadioItem value="light"><SunIcon /> Clair</DropdownMenuRadioItem>
          <DropdownMenuRadioItem value="dark"><MoonIcon /> Sombre</DropdownMenuRadioItem>
          <DropdownMenuRadioItem value="system"><MonitorIcon /> Système</DropdownMenuRadioItem>
        </DropdownMenuRadioGroup>
      </DropdownMenuContent>
    </DropdownMenu>
  );
}
