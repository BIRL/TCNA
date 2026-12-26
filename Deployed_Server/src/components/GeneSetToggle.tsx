import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group";
import { GENE_SET_LABELS, useGeneSet, type GeneSet, type GenomeBuild } from "@/lib/geneSet";

const GENE_SET_HELP: Record<GeneSet, string> = {
  all: "Analyses use every gene in TCNA.",
  somatic:
    "Gene lists show only the 718 TCNA genes with somatic mutations in the COSMIC Cancer Gene Census (v104).",
  non_somatic: "Gene lists leave out the COSMIC somatic genes, so you can compare them with the rest.",
};

const itemClass =
  "px-4 text-white/90 hover:bg-white/20 hover:text-white data-[state=on]:bg-white data-[state=on]:text-blue-900";

/** Front-page switch that chooses which genes the whole site works with. */
const GeneSetToggle = () => {
  const { geneSet, setGeneSet, genomeBuild, setGenomeBuild } = useGeneSet();

  return (
    <div className="mx-auto mt-10 max-w-3xl rounded-xl border border-white/30 bg-white/10 px-6 py-5 text-white">
      <div className="flex flex-col items-center gap-4 md:flex-row md:justify-center md:gap-10">
        <div className="flex flex-col items-center gap-2">
          <span className="text-sm font-semibold uppercase tracking-wide text-white/80">Genes</span>
          <ToggleGroup
            type="single"
            value={geneSet}
            onValueChange={(value) => value && setGeneSet(value as GeneSet)}
            aria-label="Genes to analyse"
            className="flex-wrap"
          >
            {(Object.keys(GENE_SET_LABELS) as GeneSet[]).map((set) => (
              <ToggleGroupItem key={set} value={set} className={itemClass}>
                {GENE_SET_LABELS[set]}
              </ToggleGroupItem>
            ))}
          </ToggleGroup>
        </div>

        <div className="flex flex-col items-center gap-2">
          <span className="text-sm font-semibold uppercase tracking-wide text-white/80">Gene positions</span>
          <ToggleGroup
            type="single"
            value={genomeBuild}
            onValueChange={(value) => value && setGenomeBuild(value as GenomeBuild)}
            aria-label="Genome build for gene positions"
          >
            {(["GRCh38", "GRCh37"] as GenomeBuild[]).map((build) => (
              <ToggleGroupItem key={build} value={build} className={itemClass}>
                {build}
              </ToggleGroupItem>
            ))}
          </ToggleGroup>
        </div>
      </div>
      <p className="mt-4 text-center text-sm text-white/90">{GENE_SET_HELP[geneSet]}</p>
    </div>
  );
};

export default GeneSetToggle;
