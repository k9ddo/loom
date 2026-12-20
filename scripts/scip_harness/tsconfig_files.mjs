#!/usr/bin/env node
// Read the file set of every tsconfig of a checkout with the TypeScript
// compiler's own parser, through the same path scip-typescript reads configs:
// readConfigFile + its jsconfig defaults (only when compilerOptions exists) +
// parseJsonConfigFileContent.
//
// Usage: tsconfig_files.mjs [--typescript <node_modules dir>] [--configs-from-stdin] <checkout> [<tsconfig>...]
//
// One process reads all the configs: the caller passes every tsconfig it
// discovered (or feeds them NUL-separated on stdin with --configs-from-stdin),
// and gets one JSON object on stdout:
//
//   {"typescript": "<version>" | null,
//    "fallback":   "<why the compiler could not be read>" | null,
//    "configs":    [{"path": "<checkout-relative tsconfig>",
//                    "fileNames": ["<checkout-relative source file>", ...],
//                    "projectReferences": ["<checkout-relative project>", ...],
//                    "extendedSourceFiles": ["<checkout-relative base config>", ...],
//                    "wildcardDirectories": ["<path>", ...],
//                    "declaresFiles": true | false,
//                    "parsed": true | false,
//                    "errors": ["<diagnostic>", ...]}]}
//
// A `fallback` is fatal for the whole run: node or a TypeScript package with
// the compiler API could not be found or loaded, and the caller stops. A per-config `errors` list
// holds the compiler's non-TS18003 diagnostics for a config it parsed anyway;
// `parsed` is false only when the config could not be read as a config object
// or parsing threw, and its fileNames stay empty.
//
// The typescript module is resolved through @sourcegraph/scip-typescript's
// own nested typescript first — the copy the emitter actually runs — and the
// compiler API is checked on whatever is found. The client checkout's own
// node_modules is never preferred.

import { createRequire } from "node:module";
import { existsSync, realpathSync, readFileSync } from "node:fs";
import { dirname, isAbsolute, join, relative, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

function isCompiler(ts) {
  return (
    !!ts &&
    typeof ts.readConfigFile === "function" &&
    typeof ts.parseJsonConfigFileContent === "function" &&
    typeof ts.getParsedCommandLineOfConfigFile === "function" &&
    typeof ts.flattenDiagnosticMessageText === "function"
  );
}

function loadTypeScript(typescriptDir) {
  // The emitter's own binary is the first source: the worker exports
  // SCIP_TYPESCRIPT (`.../@sourcegraph/scip-typescript/dist/src/main.js` or
  // its bin link), so resolving `typescript` from its realpath reads the copy
  // the emitter loads wherever it is installed. The compiler tier's
  // node_modules, the script dir and the global install beside node stay as
  // fallbacks. The checkout's own node_modules is deliberately not probed.
  let lastError = null;
  let sawNoApi = null;
  const requireFrom = (from) => createRequire(pathToFileURL(join(from, "probe.js")));
  const tryModule = (resolved) => {
    const ts = requireFrom("/")(resolved);
    if (!isCompiler(ts)) {
      sawNoApi = `typescript ${ts && ts.version ? ts.version : "?"} has no compiler API`;
      return null;
    }
    return ts;
  };
  const scipBinary = process.env.SCIP_TYPESCRIPT;
  if (scipBinary) {
    try {
      const resolvedBinary = realpathSync(scipBinary);
      // Only the emitter package itself is authoritative for the SCIP_TYPESCRIPT
      // shortcut; a wrapper's ancestors' node_modules must not silently win.
      if (resolvedBinary.includes("@sourcegraph/scip-typescript")) {
        const require = createRequire(resolvedBinary);
        const resolved = require.resolve("typescript");
        const ts = tryModule(resolved);
        if (ts) return { ts, error: null };
      }
    } catch (error) {
      lastError = error;
    }
  }
  const dirs = [];
  if (typescriptDir) dirs.push(typescriptDir);
  if (process.env.SCIP_TS_ORACLE_TYPESCRIPT) dirs.push(process.env.SCIP_TS_ORACLE_TYPESCRIPT);
  const prefix = process.env.LOOM_CODE_TOOLCHAIN_PREFIX;
  if (prefix) dirs.push(join(prefix, "lib", "loom-node-tools", "node_modules"));
  dirs.push(dirname(fileURLToPath(import.meta.url)));
  dirs.push(resolve(dirname(realpathSync(process.execPath)), "..", "lib"));
  for (const dir of dirs) {
    const probes = [
      join(dir, "@sourcegraph", "scip-typescript", "node_modules", "typescript"),
      join(dir, "node_modules", "@sourcegraph", "scip-typescript", "node_modules", "typescript"),
      join(dir, "@sourcegraph", "scip-typescript"),
      join(dir, "node_modules", "@sourcegraph", "scip-typescript"),
      dir,
    ];
    for (const probe of probes) {
      try {
        let resolved;
        if (probe.endsWith("typescript") && existsSync(join(probe, "package.json"))) {
          resolved = probe;
        } else {
          const require = requireFrom(existsSync(probe) ? probe : dir);
          resolved = require.resolve("typescript", { paths: [probe] });
        }
        const ts = tryModule(resolved);
        if (ts) return { ts, error: null };
      } catch (error) {
        lastError = error;
      }
    }
  }
  return {
    ts: null,
    error: sawNoApi || `typescript not found from ${lastError?.code || "any probe"}`,
  };
}

function defaultCompilerOptions(file) {
  // scip-typescript's jsconfig defaults, applied only when compilerOptions is
  // present in the config (as written).
  return file && file.endsWith("jsconfig.json")
    ? {
        allowJs: true,
        maxNodeModuleJsDepth: 2,
        allowSyntheticDefaultImports: true,
        skipLibCheck: true,
        noEmit: true,
      }
    : {};
}

function readConfig(ts, checkout, file) {
  const absolute = resolve(file);
  const rel = (path) => {
    const relPath = relative(checkout, path).split("\\").join("/");
    return isAbsolute(relPath) ? relPath : relPath === "" ? "." : relPath;
  };
  const read = ts.readConfigFile(absolute, (path) => ts.sys.readFile(path));
  if (read.error) {
    const text = ts.flattenDiagnosticMessageText(read.error.messageText, " ");
    return {
      path: rel(absolute),
      fileNames: [],
      projectReferences: [],
      extendedSourceFiles: [],
      wildcardDirectories: [],
      declaresFiles: true,
      parsed: false,
      errors: [text],
    };
  }
  const raw = read.config || {};
  const declaresNoFiles =
    (Array.isArray(raw.files) &&
      raw.files.length === 0 &&
      (raw.include === undefined || (Array.isArray(raw.include) && raw.include.length === 0))) ||
    (raw.files === undefined && Array.isArray(raw.include) && raw.include.length === 0);
  const extended = [];
  try {
    const host = {
      ...ts.sys,
      onUnRecoverableConfigFileDiagnostic: () => {},
    };
    const full = ts.getParsedCommandLineOfConfigFile(absolute, undefined, host);
    const sources = full && full.options && full.options.configFile && full.options.configFile.extendedSourceFiles;
    if (Array.isArray(sources)) extended.push(...sources);
  } catch (_error) {
    // The compiler path below still decides fileNames; an unreadable extends
    // chain is recorded in its diagnostics.
  }
  const config = raw;
  if (config.compilerOptions !== undefined) {
    config.compilerOptions = { ...config.compilerOptions, ...defaultCompilerOptions(absolute) };
  }
  let parsed;
  try {
    parsed = ts.parseJsonConfigFileContent(config, ts.sys, dirname(absolute));
  } catch (failure) {
    return {
      path: rel(absolute),
      fileNames: [],
      projectReferences: [],
      extendedSourceFiles: extended.map(rel),
      wildcardDirectories: [],
      declaresFiles: !declaresNoFiles,
      parsed: false,
      errors: [String(failure && failure.message ? failure.message : failure)],
    };
  }
  const diagnostics = (parsed.errors || [])
    .filter((d) => d.code !== 18003)
    .map((d) => ts.flattenDiagnosticMessageText(d.messageText, " "));
  return {
    path: rel(absolute),
    fileNames: (parsed.fileNames || []).map(rel),
    // A reference keeps the shape it was written with: a directory names the
    // project's directory, an explicit .json names the config file itself.
    projectReferences: (parsed.projectReferences || []).map((r) =>
      rel(
        ts.combinePaths(dirname(absolute), r.path.endsWith(".json") ? r.path : r.path.replace(/\/tsconfig\.json$/, "")),
      ),
    ),
    extendedSourceFiles: [...new Set(extended.map(rel))],
    // The include globs, resolved at the directory of the config declaring
    // them (extends included): a key outside the project's directory says
    // its documents may leave it, whether or not a file matched yet.
    wildcardDirectories: Object.keys(parsed.wildcardDirectories || {}).map(rel),
    // A config that inherits its include lists files whatever its own `files` says.
    declaresFiles: !declaresNoFiles || (parsed.fileNames || []).length > 0,
    parsed: true,
    errors: diagnostics,
  };
}

function main(argv) {
  let typescriptDir = null;
  let fromStdin = false;
  const rest = [];
  for (let i = 0; i < argv.length; i += 1) {
    if (argv[i] === "--typescript") {
      typescriptDir = argv[++i];
    } else if (argv[i] === "--configs-from-stdin") {
      fromStdin = true;
    } else {
      rest.push(argv[i]);
    }
  }
  const [checkout, ...argvConfigs] = rest;
  let configs = argvConfigs;
  if (fromStdin) {
    const input = readFileSync(0, "utf8");
    configs = input.split("\u0000").filter((entry) => entry !== "");
  }
  const out = { typescript: null, fallback: null, configs: [] };
  if (!checkout) {
    out.fallback = "no checkout argument";
    process.stdout.write(JSON.stringify(out));
    return 2;
  }
  const root = resolve(checkout);
  const { ts, error } = loadTypeScript(typescriptDir);
  if (!ts) {
    out.fallback = error;
    process.stdout.write(JSON.stringify(out));
    return 2;
  }
  out.typescript = ts.version;
  for (const config of configs) {
    try {
      out.configs.push(readConfig(ts, root, resolve(root, config)));
    } catch (failure) {
      out.configs.push({
        path: config,
        fileNames: [],
        projectReferences: [],
        extendedSourceFiles: [],
        wildcardDirectories: [],
        declaresFiles: true,
        parsed: false,
        errors: [String(failure && failure.message ? failure.message : failure)],
      });
    }
  }
  process.stdout.write(JSON.stringify(out));
  return 0;
}

process.exitCode = main(process.argv.slice(2));
