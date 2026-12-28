// Runs a wasm32-wasip1 test binary: node fuzz/wasi-runner.cjs <file.wasm> [args]
const fs = require("node:fs");
const { WASI } = require("node:wasi");
const [wasmPath, ...args] = process.argv.slice(2);
const wasi = new WASI({ version: "preview1", args: [wasmPath, ...args], env: process.env });
const bytes = fs.readFileSync(wasmPath);
WebAssembly.compile(bytes)
  .then((mod) => WebAssembly.instantiate(mod, wasi.getImportObject()))
  .then((inst) => process.exit(wasi.start(inst)));
