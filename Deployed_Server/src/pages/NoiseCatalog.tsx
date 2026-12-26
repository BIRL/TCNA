import { API_BASE } from "@/lib/api";
import { useEffect, useState, type ReactNode } from "react";
import { Link } from "react-router-dom";
import { AlertCircle, ArrowDown, ArrowLeft, ArrowUp, Download, Search } from "lucide-react";
import Header from "@/components/header";
import Footer from "@/components/footer";
import { Card, CardContent } from "@/components/ui/card";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Alert, AlertDescription } from "@/components/ui/alert";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group";
import { formatPosition, useGeneSet, type SomaticGeneInfo } from "@/lib/geneSet";

type Mode = "noise" | "somatic";
type Norm = "tpm" | "fpkm" | "fpkm_uq";
type SortKey = "gene" | "cv_tumor" | "cv_normal" | "log2fc";

interface CatalogRow extends Partial<SomaticGeneInfo> {
  gene_symbol: string;
  ensembl_id: string;
  tcga_code: string;
  site_name: string | null;
  n_tumor: number;
  mean_tumor: number | null;
  cv_tumor: number | null;
  n_normal: number | null;
  mean_normal: number | null;
  cv_normal: number | null;
  log2fc: number | null;
}

interface CancerType {
  tcga_code: string;
  site_name: string | null;
}

const PAGE_SIZE = 50;
// TCNA elsewhere warns when a cancer site has fewer than 10 normal samples.
const LOW_NORMAL_SAMPLES = 10;

const MODE_TEXT: Record<Mode, { label: string; help: string }> = {
  noise: {
    label: "Noise-wise (all genes)",
    help: "Every gene in TCNA, ranked by the raw coefficient of variation (CV) of its expression in each cancer type.",
  },
  somatic: {
    label: "Somatic mutations (COSMIC)",
    help: "The 718 TCNA genes with somatic mutations in the COSMIC Cancer Gene Census (v104), with the same raw expression CV.",
  },
};

const NORM_LABELS: Record<Norm, string> = { tpm: "TPM", fpkm: "FPKM", fpkm_uq: "FPKM-UQ" };

const MIN_MEAN_OPTIONS = [
  { value: "0", label: "All genes" },
  { value: "1", label: "Mean ≥ 1" },
  { value: "10", label: "Mean ≥ 10" },
];

const formatNumber = (value: number | null | undefined, digits = 2) =>
  value == null ? "—" : value.toLocaleString(undefined, { maximumFractionDigits: digits, minimumFractionDigits: digits });

const NoiseCatalog = () => {
  const { geneSet, genomeBuild } = useGeneSet();
  const [mode, setMode] = useState<Mode>(geneSet === "somatic" ? "somatic" : "noise");
  const [norm, setNorm] = useState<Norm>("tpm");
  const [cancerType, setCancerType] = useState("all");
  const [minMean, setMinMean] = useState("0");
  const [searchInput, setSearchInput] = useState("");
  const [search, setSearch] = useState("");
  const [sort, setSort] = useState<SortKey>("cv_tumor");
  const [order, setOrder] = useState<"asc" | "desc">("desc");
  const [page, setPage] = useState(0);

  const [rows, setRows] = useState<CatalogRow[]>([]);
  const [total, setTotal] = useState(0);
  const [cancerTypes, setCancerTypes] = useState<CancerType[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    fetch(`${API_BASE}/noise-catalog/cancer-types`)
      .then((res) => (res.ok ? res.json() : { cancer_types: [] }))
      .then((data) => setCancerTypes(data.cancer_types ?? []))
      .catch(() => setCancerTypes([]));
  }, []);

  // Search after the user stops typing, rather than on every key.
  useEffect(() => {
    const timer = setTimeout(() => setSearch(searchInput.trim()), 400);
    return () => clearTimeout(timer);
  }, [searchInput]);

  // Any filter change starts again from the first page.
  useEffect(() => setPage(0), [mode, norm, cancerType, minMean, search, sort, order]);

  useEffect(() => {
    const controller = new AbortController();
    const params = new URLSearchParams({
      mode,
      norm,
      sort,
      order,
      min_mean: minMean,
      limit: String(PAGE_SIZE),
      offset: String(page * PAGE_SIZE),
    });
    if (cancerType !== "all") params.set("cancer_type", cancerType);
    if (search) params.set("search", search);

    setLoading(true);
    setError(null);
    fetch(`${API_BASE}/noise-catalog?${params}`, { signal: controller.signal })
      .then(async (res) => {
        const data = await res.json().catch(() => null);
        if (!res.ok) throw new Error(data?.detail ?? `Server error ${res.status}`);
        setRows(data.rows);
        setTotal(data.total);
      })
      .catch((err) => {
        if (err.name === "AbortError") return;
        setRows([]);
        setTotal(0);
        setError(err.message);
      })
      .finally(() => {
        if (!controller.signal.aborted) setLoading(false);
      });
    return () => controller.abort();
  }, [mode, norm, cancerType, minMean, search, sort, order, page]);

  const changeSort = (key: SortKey) => {
    if (key === sort) {
      setOrder(order === "desc" ? "asc" : "desc");
    } else {
      setSort(key);
      setOrder(key === "gene" ? "asc" : "desc");
    }
  };

  const SortHeader = ({ column, children }: { column: SortKey; children: ReactNode }) => (
    <button
      type="button"
      onClick={() => changeSort(column)}
      className="inline-flex items-center gap-1 font-semibold text-blue-900 hover:text-blue-700"
    >
      {children}
      {sort === column && (order === "desc" ? <ArrowDown className="h-3 w-3" /> : <ArrowUp className="h-3 w-3" />)}
    </button>
  );

  const downloadCsv = () => {
    const header = [
      "gene_symbol", "ensembl_id", "tcga_code", "site", `cv_tumor_${norm}`, `cv_normal_${norm}`,
      "log2fc_cv", "n_tumor", "n_normal",
      ...(mode === "somatic" ? ["role_in_cancer", "tier", "germline", `position_${genomeBuild}`] : []),
    ];
    const lines = rows.map((r) =>
      [
        r.gene_symbol, r.ensembl_id, r.tcga_code, r.site_name ?? "", r.cv_tumor ?? "", r.cv_normal ?? "",
        r.log2fc ?? "", r.n_tumor, r.n_normal ?? "",
        ...(mode === "somatic"
          ? [r.role_in_cancer ?? "", r.tier ?? "", r.germline ? "yes" : "no",
             formatPosition(r as SomaticGeneInfo, genomeBuild) ?? ""]
          : []),
      ].map((v) => `"${String(v).replace(/"/g, '""')}"`).join(",")
    );
    const blob = new Blob([[header.join(","), ...lines].join("\n")], { type: "text/csv" });
    const url = URL.createObjectURL(blob);
    const link = document.createElement("a");
    link.href = url;
    link.download = `noise_catalog_${mode}_${norm}_page${page + 1}.csv`;
    link.click();
    URL.revokeObjectURL(url);
  };

  const first = total === 0 ? 0 : page * PAGE_SIZE + 1;
  const last = Math.min(total, (page + 1) * PAGE_SIZE);

  return (
    <div className="min-h-screen bg-white flex flex-col">
      <Header />
      <main className="flex-grow">
        <div className="max-w-7xl mx-auto px-4 sm:px-6 lg:px-8 py-8">
          <Link to="/" className="inline-flex items-center text-blue-700 hover:text-blue-900 mb-4">
            <ArrowLeft className="h-4 w-4 mr-2" /> Back to Home
          </Link>
          <h1 className="text-3xl md:text-4xl font-bold text-blue-900 mb-2">
            A Catalog of Noise Mutations in Cancer
          </h1>
          <p className="text-blue-700 mb-6 max-w-4xl">
            Raw expression noise (CV = standard deviation ÷ mean × 100) for every gene in every TCGA cancer type,
            in tumor and normal samples. Switch between all genes and the COSMIC somatic cancer genes.
          </p>

          {/* Mode switch */}
          <ToggleGroup
            type="single"
            value={mode}
            onValueChange={(value) => value && setMode(value as Mode)}
            className="justify-start flex-wrap mb-2"
            aria-label="Catalog mode"
          >
            {(Object.keys(MODE_TEXT) as Mode[]).map((m) => (
              <ToggleGroupItem
                key={m}
                value={m}
                className="border border-blue-200 px-5 text-blue-900 data-[state=on]:bg-blue-900 data-[state=on]:text-white"
              >
                {MODE_TEXT[m].label}
              </ToggleGroupItem>
            ))}
          </ToggleGroup>
          <p className="text-sm text-gray-700 mb-6">{MODE_TEXT[mode].help}</p>

          {/* Filters */}
          <Card className="mb-6 border shadow-sm">
            <CardContent className="grid gap-4 p-5 sm:grid-cols-2 lg:grid-cols-4">
              <div className="space-y-1">
                <Label>Cancer type</Label>
                <Select value={cancerType} onValueChange={setCancerType}>
                  <SelectTrigger><SelectValue /></SelectTrigger>
                  <SelectContent>
                    <SelectItem value="all">All cancer types</SelectItem>
                    {cancerTypes.map((ct) => (
                      <SelectItem key={ct.tcga_code} value={ct.tcga_code}>
                        {ct.site_name ? `${ct.site_name} (${ct.tcga_code})` : ct.tcga_code}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </div>
              <div className="space-y-1">
                <Label>Normalization</Label>
                <Select value={norm} onValueChange={(v) => setNorm(v as Norm)}>
                  <SelectTrigger><SelectValue /></SelectTrigger>
                  <SelectContent>
                    {(Object.keys(NORM_LABELS) as Norm[]).map((n) => (
                      <SelectItem key={n} value={n}>{NORM_LABELS[n]}</SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </div>
              <div className="space-y-1">
                <Label title="Raw CV is very large for barely expressed genes">Mean tumor expression</Label>
                <Select value={minMean} onValueChange={setMinMean}>
                  <SelectTrigger><SelectValue /></SelectTrigger>
                  <SelectContent>
                    {MIN_MEAN_OPTIONS.map((o) => (
                      <SelectItem key={o.value} value={o.value}>{o.label}</SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </div>
              <div className="space-y-1">
                <Label htmlFor="catalog-search">Gene</Label>
                <div className="relative">
                  <Search className="absolute left-3 top-3 h-4 w-4 text-gray-400" />
                  <Input
                    id="catalog-search"
                    placeholder="e.g. TP53"
                    value={searchInput}
                    onChange={(e) => setSearchInput(e.target.value)}
                    className="pl-10"
                  />
                </div>
              </div>
            </CardContent>
          </Card>

          {error && (
            <Alert variant="destructive" className="mb-6">
              <AlertCircle className="h-4 w-4" />
              <AlertDescription>{error}</AlertDescription>
            </Alert>
          )}

          {/* Summary + download */}
          <div className="flex flex-wrap items-center justify-between gap-3 mb-3">
            <p className="text-sm text-gray-700">
              {loading
                ? "Loading…"
                : `Showing ${first.toLocaleString()}–${last.toLocaleString()} of ${total.toLocaleString()} gene–cancer pairs`}
            </p>
            <Button variant="outline" size="sm" onClick={downloadCsv} disabled={loading || rows.length === 0}>
              <Download className="h-4 w-4 mr-2" /> Download this page (CSV)
            </Button>
          </div>

          {/* Table */}
          <div className="overflow-x-auto rounded-md border">
            <Table>
              <TableHeader>
                <TableRow className="bg-blue-50">
                  <TableHead><SortHeader column="gene">Gene</SortHeader></TableHead>
                  <TableHead>Cancer type</TableHead>
                  <TableHead className="text-right"><SortHeader column="cv_tumor">Tumor CV (%)</SortHeader></TableHead>
                  <TableHead className="text-right"><SortHeader column="cv_normal">Normal CV (%)</SortHeader></TableHead>
                  <TableHead className="text-right" title="log2 of tumor CV ÷ normal CV; positive = noisier in tumor">
                    <SortHeader column="log2fc">log2 FC</SortHeader>
                  </TableHead>
                  <TableHead className="text-right">Samples (T / N)</TableHead>
                  {mode === "somatic" && (
                    <>
                      <TableHead>Role in cancer</TableHead>
                      <TableHead className="text-center">Tier</TableHead>
                      <TableHead>Position ({genomeBuild})</TableHead>
                    </>
                  )}
                </TableRow>
              </TableHeader>
              <TableBody className={loading ? "opacity-50" : ""}>
                {rows.map((r) => (
                  <TableRow key={`${r.ensembl_id}-${r.tcga_code}`}>
                    <TableCell>
                      <div className="font-semibold">{r.gene_symbol}</div>
                      {mode === "somatic" && r.germline ? (
                        <div className="text-xs text-amber-700">also germline</div>
                      ) : null}
                    </TableCell>
                    <TableCell>
                      <div>{r.site_name ?? "—"}</div>
                      <div className="text-xs text-gray-500">{r.tcga_code}</div>
                    </TableCell>
                    <TableCell className="text-right tabular-nums">{formatNumber(r.cv_tumor)}</TableCell>
                    <TableCell className="text-right tabular-nums">{formatNumber(r.cv_normal)}</TableCell>
                    <TableCell
                      className={`text-right tabular-nums ${
                        r.log2fc == null ? "" : r.log2fc > 0 ? "text-red-700" : "text-blue-700"
                      }`}
                    >
                      {formatNumber(r.log2fc, 3)}
                    </TableCell>
                    <TableCell className="text-right tabular-nums">
                      {r.n_tumor} /{" "}
                      <span
                        className={r.n_normal != null && r.n_normal < LOW_NORMAL_SAMPLES ? "text-amber-700" : ""}
                        title={
                          r.n_normal != null && r.n_normal < LOW_NORMAL_SAMPLES
                            ? "Fewer than 10 normal samples: normal CV is less reliable"
                            : undefined
                        }
                      >
                        {r.n_normal ?? 0}
                      </span>
                    </TableCell>
                    {mode === "somatic" && (
                      <>
                        <TableCell className="text-sm">{r.role_in_cancer ?? "—"}</TableCell>
                        <TableCell className="text-center">{r.tier ?? "—"}</TableCell>
                        <TableCell className="text-sm whitespace-nowrap">
                          {formatPosition(r as SomaticGeneInfo, genomeBuild)?.replace(` (${genomeBuild})`, "") ?? "—"}
                        </TableCell>
                      </>
                    )}
                  </TableRow>
                ))}
                {!loading && rows.length === 0 && !error && (
                  <TableRow>
                    <TableCell colSpan={mode === "somatic" ? 9 : 6} className="text-center text-gray-500 py-8">
                      No genes match these filters.
                    </TableCell>
                  </TableRow>
                )}
              </TableBody>
            </Table>
          </div>

          {/* Pagination */}
          <div className="flex items-center justify-end gap-2 mt-4">
            <Button variant="outline" size="sm" onClick={() => setPage(page - 1)} disabled={loading || page === 0}>
              Previous
            </Button>
            <span className="text-sm text-gray-700">
              Page {total === 0 ? 0 : page + 1} of {Math.max(1, Math.ceil(total / PAGE_SIZE)).toLocaleString()}
            </span>
            <Button variant="outline" size="sm" onClick={() => setPage(page + 1)} disabled={loading || last >= total}>
              Next
            </Button>
          </div>

          <p className="text-xs text-gray-500 mt-6 max-w-4xl">
            CV is computed from raw (non-log) expression values with TCNA's standard formula, and is 0 when a gene has
            a mean of 0 or only one sample. log2 FC compares tumor and normal CV and is blank when either is 0. Normal
            sample counts below {LOW_NORMAL_SAMPLES} are highlighted, as their CVs are less reliable. COSMIC data:
            Cancer Gene Census v104; gene positions follow the genome build chosen on the home page.
          </p>
        </div>
      </main>
      <Footer />
    </div>
  );
};

export default NoiseCatalog;
