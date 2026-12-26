import { createContext, useContext, useEffect, useState, type ReactNode } from "react";

// Which genes the site works with, chosen by the toggle on the front page.
//   all          every gene in TCNA
//   somatic      COSMIC Cancer Gene Census genes with somatic mutations
//   non_somatic  every TCNA gene that is not in that list
export type GeneSet = "all" | "somatic" | "non_somatic";

// Which genome build to use when showing a gene's chromosome position.
// TCNA's expression data itself is GRCh38 (GDC); this only changes positions.
export type GenomeBuild = "GRCh38" | "GRCh37";

export const GENE_SET_LABELS: Record<GeneSet, string> = {
  all: "All genes",
  somatic: "Somatic (COSMIC)",
  non_somatic: "Non-somatic",
};

const GENE_SET_KEY = "tcna.geneSet";
const GENOME_BUILD_KEY = "tcna.genomeBuild";

function readStored<T extends string>(key: string, allowed: readonly T[], fallback: T): T {
  try {
    const value = localStorage.getItem(key);
    return value && (allowed as readonly string[]).includes(value) ? (value as T) : fallback;
  } catch {
    return fallback;
  }
}

function store(key: string, value: string) {
  try {
    localStorage.setItem(key, value);
  } catch {
    // Storage can be unavailable (private windows); the choice then lasts for this visit only.
  }
}

interface GeneSetState {
  geneSet: GeneSet;
  setGeneSet: (value: GeneSet) => void;
  genomeBuild: GenomeBuild;
  setGenomeBuild: (value: GenomeBuild) => void;
}

const GeneSetContext = createContext<GeneSetState | null>(null);

export function GeneSetProvider({ children }: { children: ReactNode }) {
  const [geneSet, setGeneSet] = useState<GeneSet>(() =>
    readStored(GENE_SET_KEY, ["all", "somatic", "non_somatic"] as const, "all")
  );
  const [genomeBuild, setGenomeBuild] = useState<GenomeBuild>(() =>
    readStored(GENOME_BUILD_KEY, ["GRCh38", "GRCh37"] as const, "GRCh38")
  );

  useEffect(() => store(GENE_SET_KEY, geneSet), [geneSet]);
  useEffect(() => store(GENOME_BUILD_KEY, genomeBuild), [genomeBuild]);

  return (
    <GeneSetContext.Provider value={{ geneSet, setGeneSet, genomeBuild, setGenomeBuild }}>
      {children}
    </GeneSetContext.Provider>
  );
}

export function useGeneSet(): GeneSetState {
  const state = useContext(GeneSetContext);
  if (!state) throw new Error("useGeneSet must be used inside <GeneSetProvider>");
  return state;
}

// COSMIC details for one somatic gene, as returned by /api/cosmic-somatic-genes.
export interface SomaticGeneInfo {
  gene_symbol: string;
  cosmic_symbol: string;
  germline: number;
  tier: number | null;
  role_in_cancer: string | null;
  chromosome: string | null;
  grch37_start: number | null;
  grch37_stop: number | null;
  grch38_start: number | null;
  grch38_stop: number | null;
}

export function formatPosition(info: SomaticGeneInfo, build: GenomeBuild): string | null {
  const start = build === "GRCh38" ? info.grch38_start : info.grch37_start;
  const stop = build === "GRCh38" ? info.grch38_stop : info.grch37_stop;
  if (!info.chromosome || start == null || stop == null) return null;
  return `chr${info.chromosome}:${start.toLocaleString()}–${stop.toLocaleString()} (${build})`;
}
