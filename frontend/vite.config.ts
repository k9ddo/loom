import { defineConfig, type Plugin, type Rollup } from "vite";
import react from "@vitejs/plugin-react";
import tailwindcss from "@tailwindcss/vite";
import { fileURLToPath } from "node:url";

// The two fonts every page renders with (Inter and Inconsolata, latin subset) are
// discovered only after the CSS has been downloaded and parsed, one round trip after the
// HTML. A preload link in the HTML starts them with the script. The other subsets stay
// lazy — `unicode-range` fetches them only for text that needs them.
const PRELOADED_FONTS = [/^inter-latin-wght-normal-/, /^inconsolata-latin-wght-normal-/];

function fontPreload(): Plugin {
  return {
    name: "loom-font-preload",
    apply: "build",
    transformIndexHtml: {
      order: "post",
      handler(_html, ctx) {
        const bundle = ctx.bundle ?? {};
        const tags = [];
        for (const fileName of Object.keys(bundle)) {
          const base = fileName.split("/").pop() ?? "";
          if (!base.endsWith(".woff2") || !PRELOADED_FONTS.some((re) => re.test(base))) continue;
          tags.push({
            tag: "link",
            attrs: { rel: "preload", as: "font", type: "font/woff2", crossorigin: "", href: `/${fileName}` },
            injectTo: "head" as const,
          });
        }
        return tags;
      },
    },
  };
}

// Whether a module is reached from the entry by static imports alone, so the first paint
// waits on it.
function loadsAtBoot(id: string, getModuleInfo: Rollup.GetModuleInfo, seen = new Set<string>()): boolean {
  const info = getModuleInfo(id);
  if (!info || seen.has(id)) return false;
  if (info.isEntry) return true;
  seen.add(id);
  return info.importers.some((importer) => loadsAtBoot(importer, getModuleInfo, seen));
}

// The chunks manualChunks names below. The entry imports both, so they are loaded before
// any lazy import runs.
const BOOT_CHUNK = /^assets\/(vendor|clickui)-/;

// Served at the server root, so HTML and asset URLs are absolute under /.
// In dev (`npm run dev`), proxy API calls to the Loom server on :7777.
export default defineConfig({
  base: "/",
  plugins: [react(), tailwindcss(), fontPreload()],
  resolve: {
    alias: [
      // Click UI's dark tokens and page defaults, which its exports map does not expose.
      // Loaded directly instead of through ClickUIProvider, whose barrel import would ship
      // every component's CSS and both themes.
      {
        find: "click-ui-styles",
        replacement: fileURLToPath(
          new URL("./node_modules/@clickhouse/click-ui/dist/esm/theme/styles", import.meta.url),
        ),
      },
      // Click UI's Icon resolves a name against its flag, logo and payment-mark maps too,
      // importing them whole (~1 MB); the dashboard draws interface icons and one logo,
      // ClickHouse's, which `logoMap.ts` takes from Click UI's own module.
      {
        find: /^.*\/(Flags|Payments)(Light|Dark)\.js$/,
        replacement: fileURLToPath(new URL("./src/lib/emptyAssetMap.ts", import.meta.url)),
      },
      {
        find: /^.*\/Logos(Light|Dark)\.js$/,
        replacement: fileURLToPath(new URL("./src/lib/logoMap.ts", import.meta.url)),
      },
      {
        find: "click-ui-logo-clickhouse",
        replacement: fileURLToPath(
          new URL(
            "./node_modules/@clickhouse/click-ui/dist/esm/components/Assets/Logos/Clickhouse.js",
            import.meta.url,
          ),
        ),
      },
    ],
  },
  build: {
    outDir: "dist",
    emptyOutDir: true,
    target: "es2020",
    // A lazy import preloads the chunks it needs, listed in the chunk that imports it: the
    // entry lists every view's. A boot chunk is loaded already, so no list names it.
    modulePreload: {
      resolveDependencies: (_file, deps, { hostType }) =>
        hostType === "js" ? deps.filter((dep) => !BOOT_CHUNK.test(dep)) : deps,
    },
    // Each view is a chunk of its own: one import() per view in src/views/registry.ts.
    rollupOptions: {
      output: {
        // A shared module only lazy views use (fieldError, Stat, TabTrigger, ...) would be a
        // chunk of a few hundred bytes, one request each; Rollup merges a chunk under 1 kB
        // into one that loads with it.
        experimentalMinChunkSize: 1000,
        // The chunk that holds the error wording is named after it, whatever small chunk Rollup
        // merged it with: lib/staleChunk.ts finds it by that name (WORDING_CHUNK). The build fails
        // if that chunk is another module's entry, such as a lazy view's: a stale tab missing it
        // would then skip the reload.
        chunkFileNames: (chunk) => {
          const wording = "/src/lib/errorWords.ts";
          if (!chunk.moduleIds.some((id) => id.endsWith(wording))) return "assets/[name]-[hash].js";
          if (chunk.facadeModuleId && !chunk.facadeModuleId.endsWith(wording)) {
            throw new Error(`errorWords.ts is in the chunk of ${chunk.facadeModuleId}`);
          }
          return "assets/errorWords-[hash].js";
        },
        // Long-lived vendor chunks, so an app change does not re-download them. A function, not
        // a package list: a listed package brings its whole entry, and Click UI's entry
        // re-exports every component and its CSS. Only the modules the app imports go in, and
        // of Click UI only those the shell loads at boot; the components only lazy views use
        // (Select and its sortable list, Table, Pagination, ...) split with those views.
        manualChunks(id, { getModuleInfo }) {
          if (id.includes("/node_modules/@clickhouse/click-ui/") && loadsAtBoot(id, getModuleInfo)) return "clickui";
          if (/\/node_modules\/(react|react-dom|scheduler|zustand|@radix-ui\/[^/]+)\//.test(id)) return "vendor";
        },
      },
    },
  },
  server: {
    port: 5173,
    // xfwd: the proxy names its client in X-Forwarded-For, which uvicorn applies for a
    // loopback peer, so a caller that reaches `vite --host` from another host is that host
    // to the server, never a loopback peer and so never the single user.
    proxy: {
      "/v1": { target: "http://127.0.0.1:7777", xfwd: true },
      "/mcp": { target: "http://127.0.0.1:7777", xfwd: true },
    },
  },
});
