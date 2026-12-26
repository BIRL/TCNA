import { API_BASE } from "@/lib/api";
import { useState, useEffect } from "react";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { Input } from "@/components/ui/input";
import { Button } from "@/components/ui/button";
import { X, Search } from "lucide-react";
import {SelectedGene} from  "@/components/types/genes";
import { Link } from "react-router-dom";
import { formatPosition, useGeneSet, type SomaticGeneInfo } from "@/lib/geneSet";

interface GeneSelectorProps {
  selectedGenes: SelectedGene[];
  onGenesChange: (genes: SelectedGene[]) => void;
  maxGenes?: number;
}

type GeneItem = {
  gene: string;
  ensembl_id: string;
};

type GeneApiResponse = {
  genes: Record<string, string[]>;
};

const suggestedGenes = ["TP53", "BRCA1", "BRCA2", "KRAS", "EGFR", "PIK3CA", "APC", "PTEN"];

const GeneSelector = ({ selectedGenes, onGenesChange, maxGenes }: GeneSelectorProps) => {
  const [allGeneItems, setAllGeneItems] = useState<GeneItem[]>([]);
  const [searchTerm, setSearchTerm] = useState("");
  const [showDropdown, setShowDropdown] = useState(false);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const { geneSet, genomeBuild } = useGeneSet();
  const [somaticInfo, setSomaticInfo] = useState<Record<string, SomaticGeneInfo>>({});

  // COSMIC details (somatic badge + chromosome position) for somatic genes.
  // If the list isn't loaded on this server, the selector simply shows no badges.
  useEffect(() => {
    fetch(`${API_BASE}/cosmic-somatic-genes`)
      .then((res) => (res.ok ? res.json() : { genes: {} }))
      .then((data) => setSomaticInfo(data.genes ?? {}))
      .catch(() => setSomaticInfo({}));
  }, []);

  // Fetch genes + Ensembl IDs for the gene set chosen on the front page
  useEffect(() => {
    const fetchAllGenes = async () => {
      setLoading(true);
      setError(null);
      try {
        const res = await fetch(`${API_BASE}/gene_IDs?gene_set=${geneSet}`);
        if (!res.ok) {
          const body = await res.json().catch(() => null);
          throw new Error(body?.detail ?? `Server error ${res.status}`);
        }
        const data: GeneApiResponse = await res.json();
        const items: GeneItem[] = [];
        Object.entries(data.genes).forEach(([gene, ids]) => {
          ids.forEach((id) => items.push({ gene, ensembl_id: id }));
        });
        setAllGeneItems(items.sort((a, b) => a.gene.localeCompare(b.gene)));
      } catch (err) {
        console.error(err);
        setAllGeneItems([]);
        setError(
          geneSet === "all" || !(err instanceof Error)
            ? "Failed to load gene list from server."
            : err.message
        );
      } finally {
        setLoading(false);
      }
    };
    fetchAllGenes();
  }, [geneSet]);

  const availableSymbols = new Set(allGeneItems.map((item) => item.gene));
  // Only suggest genes that are in the current gene set (all 8 are somatic).
  const visibleSuggestions = loading ? [] : suggestedGenes.filter((gene) => availableSymbols.has(gene));
  const getGeneItemBySymbol = (symbol: string): GeneItem | undefined => {
    const match = allGeneItems.find((item) => item.gene === symbol);
    if (match) return match;

    // If genes aren't loaded yet, create a placeholder 
    // (you can update with true ID later if needed)
    return { gene: symbol, ensembl_id: symbol };
  };

  const filteredItems = allGeneItems
    .filter((item) => !selectedGenes.some((g) => g.ensembl_id === item.ensembl_id))
    .filter((item) => item.gene.toLowerCase().includes(searchTerm.toLowerCase()))
    .slice(0, 10);

  const handleSelect = (item: GeneItem) => {
    if (!selectedGenes.some((g) => g.ensembl_id === item.ensembl_id)) {
      const newSelection: SelectedGene = { ensembl_id: item.ensembl_id, gene_symbol: item.gene };
      if (maxGenes === 1) {
        onGenesChange([newSelection]);
      } else {
        onGenesChange([...selectedGenes, newSelection]);
      }
    }
    setSearchTerm("");
    setShowDropdown(false);
  };

  const handleRemove = (ensembl_id: string) => {
    onGenesChange(selectedGenes.filter((g) => g.ensembl_id !== ensembl_id));
  };

  // const handleSuggestedGeneAdd = (gene: string) => {
  //   const geneItems = allGeneItems.filter((item) => item.gene === gene);
  //   handleSelect(geneItems[0]);
  // };
  const handleSuggestedGeneAdd = (gene: string) => {
    const item = getGeneItemBySymbol(gene);
    handleSelect(item);
  };


  const handleClearGenes = () => onGenesChange([]);

  return (
    <Card className="border shadow-lg">
      <CardHeader>
        <CardTitle className="text-xl text-blue-800">
          Select Genes {maxGenes === 1 ? "(Select 1 Gene)" : maxGenes ? `(Max ${maxGenes} Genes)` : ""}
        </CardTitle>
      </CardHeader>

      <CardContent className="space-y-4">
        {geneSet !== "all" && (
          <p className="rounded-md bg-blue-50 px-3 py-2 text-sm text-blue-900">
            Showing <strong>{geneSet === "somatic" ? "COSMIC somatic" : "non-somatic"}</strong> genes only
            {!loading && !error && ` (${availableSymbols.size.toLocaleString()} genes)`}.{" "}
            <Link to="/" className="underline">Change on the home page</Link>
          </p>
        )}

        {/* Search */}
        <div className="relative">
          <Search className="absolute left-3 top-3 h-4 w-4 text-gray-400" />
          <Input
            type="text"
            placeholder={loading ? "Loading genes..." : "Search for genes..."}
            value={searchTerm}
            onChange={(e) => {
              setSearchTerm(e.target.value);
              setShowDropdown(e.target.value.length > 0);
            }}
            onFocus={() => setShowDropdown(searchTerm.length > 0)}
            disabled={loading || (maxGenes !== undefined && selectedGenes.length >= maxGenes)}
            className="pl-10"
          />

          {error && <p className="text-sm text-red-600 mt-1">{error}</p>}

          {showDropdown && filteredItems.length > 0 && (
            <div className="absolute z-10 w-full mt-1 bg-white border border-gray-200 rounded-md shadow-lg max-h-48 overflow-y-auto">
              {filteredItems.map((item) => (
                <button
                  key={item.ensembl_id}
                  onClick={() => handleSelect(item)}
                  className="w-full px-4 py-2 text-left hover:bg-blue-50 border-b border-gray-100 last:border-b-0"
                >
                  <div className="font-medium flex items-center gap-2">
                    {item.gene}
                    {somaticInfo[item.ensembl_id] && (
                      <span className="rounded bg-blue-100 px-1.5 py-0.5 text-[10px] font-semibold text-blue-800">
                        COSMIC somatic
                      </span>
                    )}
                  </div>
                  <div className="text-xs text-gray-500">
                    {item.ensembl_id}
                    {somaticInfo[item.ensembl_id] &&
                      formatPosition(somaticInfo[item.ensembl_id], genomeBuild) &&
                      ` · ${formatPosition(somaticInfo[item.ensembl_id], genomeBuild)}`}
                  </div>
                </button>
              ))}
            </div>
          )}
        </div>

        {/* Suggested Genes */}
        <div>
          {visibleSuggestions.length > 0 && (
            <h4 className="text-sm font-medium text-gray-700 mb-2">Suggested Genes:</h4>
          )}
          <div className="flex flex-wrap gap-2">
            {visibleSuggestions.map((gene) => (
              <Button
                key={gene}
                variant={selectedGenes.some((g) => g.gene_symbol === gene) ? "default" : "outline"}
                size="sm"
                onClick={() => handleSuggestedGeneAdd(gene)}
                // disabled={selectedGenes.length >= (maxGenes ?? Infinity)}
                className="text-xs"
              >
                {gene}
              </Button>
            ))}
            <Button onClick={handleClearGenes} className="ml-auto flex items-center gap-2" variant="outline">
              Clear genes
            </Button>
          </div>
        </div>

        {/* Selected Genes */}
        {selectedGenes.length > 0 && (
          <div className="space-y-2">
            <div className="flex items-center justify-between">
              <h4 className="text-sm font-medium text-gray-700">
                Selected Genes ({selectedGenes.length}{maxGenes ? `/${maxGenes}` : ""}):
              </h4>
            </div>

            <div className="flex flex-wrap gap-2">
              {selectedGenes.map((g) => (
                <div
                  key={g.ensembl_id}
                  className="px-3 py-1 bg-gray-100 rounded-md border text-sm flex items-center justify-between"
                >
                  <div>
                    <div className="font-semibold">{g.gene_symbol}</div>
                    {/* <div className="text-xs text-gray-500">{g.ensembl_id}</div> */}
                  </div>
                  <button
                    onClick={() => handleRemove(g.ensembl_id)}
                    className="ml-2 hover:bg-gray-300 rounded-full p-1"
                  >
                    <X className="h-3 w-3" />
                  </button>
                </div>
              ))}
            </div>
          </div>
        )}
      </CardContent>
    </Card>
  );
};

export default GeneSelector;
