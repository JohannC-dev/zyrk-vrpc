"use client";
// Tableau léger sur bureau, cartes empilées sur téléphone (mêmes colonnes).
import type { ReactNode } from "react";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { cn } from "@/lib/utils";
import { Tile } from "./kit";

export type Col<T> = {
  head: string;
  cell: (row: T) => ReactNode;
  num?: boolean;
  className?: string;
  /** Pleine largeur dans la carte mobile. */
  wide?: boolean;
};

export function DataList<T>({ rows, cols, rowKey, rowClass }: { rows: T[]; cols: Col<T>[]; rowKey: (r: T) => string | number; rowClass?: (r: T) => string | undefined }) {
  const [first, ...rest] = cols;
  return (
    <>
      <ul className="grid gap-3 md:hidden">
        {rows.map((r) => (
          <li key={rowKey(r)} className={cn("rounded-[1.25rem] bg-card p-4 ring-1 ring-border", rowClass?.(r))}>
            <div className="font-heading text-base font-bold break-words">{first.cell(r)}</div>
            <dl className="mt-3 grid grid-cols-2 gap-x-4 gap-y-2.5 text-sm">
              {rest.map((c) => (
                <div key={c.head} className={cn("min-w-0", c.wide && "col-span-2")}>
                  <dt className="text-xs text-muted-foreground">{c.head}</dt>
                  <dd className="break-words tabular-nums">{c.cell(r)}</dd>
                </div>
              ))}
            </dl>
          </li>
        ))}
      </ul>
      <Tile className="hidden p-2 sm:p-2 md:block">
        <Table>
          <TableHeader>
            <TableRow className="hover:bg-transparent">
              {cols.map((c, i) => <TableHead key={c.head} className={cn(c.num && "text-right", i === 0 && "pl-4", i === cols.length - 1 && "pr-4")}>{c.head}</TableHead>)}
            </TableRow>
          </TableHeader>
          <TableBody>
            {rows.map((r) => (
              <TableRow key={rowKey(r)} className={rowClass?.(r)}>
                {cols.map((c, i) => (
                  <TableCell key={c.head} className={cn("align-top", c.num && "text-right tabular-nums", i === 0 && "pl-4 font-semibold", i === cols.length - 1 && "pr-4", c.className)}>{c.cell(r)}</TableCell>
                ))}
              </TableRow>
            ))}
          </TableBody>
        </Table>
      </Tile>
    </>
  );
}
