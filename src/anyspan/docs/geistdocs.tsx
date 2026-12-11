import type {
  GeistdocsAgentReadinessConfig,
  GeistdocsAIConfig,
  GeistdocsNavbarBrand,
} from "@vercel/geistdocs/config";

export const navbarBrand: GeistdocsNavbarBrand = "vercel";
export const Logo = () => <span className="font-semibold text-lg">anyspan</span>;
export const title = "anyspan";
export const description =
  "Spans, sinks, and telemetry adapters for async and blocking Python";
export const github = {
  branch: "main",
  editPath: "docs/content/docs/{path}",
  owner: "anbuzin",
  repo: "anyspan",
};
export const nav = [
  { label: "Docs", href: "/docs" },
  { label: "Source", href: "https://github.com/anbuzin/anyspan" },
];
export const suggestions: string[] = [];
export const prompt = "";
export const ai = { enabled: false } satisfies GeistdocsAIConfig;
export const agent = {
  product: {
    name: "anyspan",
    description,
    category: "Python library",
    audience: ["Python developers"],
    useCases: ["Record spans", "Store and replay spans", "Export telemetry"],
  },
  links: [{
    label: "Source",
    href: "https://github.com/anbuzin/anyspan",
    description: "Python source and runnable examples",
  }],
} satisfies GeistdocsAgentReadinessConfig;
export const translations = { en: { displayName: "English" } };
export const basePath: string | undefined = undefined;
export const siteId: string | undefined = undefined;
