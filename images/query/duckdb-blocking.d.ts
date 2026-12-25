// The package has types for this file only under another extension.
declare module '*/duckdb-browser-blocking.mjs' {
  type Types = typeof import('../../node_modules/@duckdb/duckdb-wasm/dist/duckdb-browser-blocking.js');
  export const createDuckDB: Types['createDuckDB'];
  export const DuckDBDataProtocol: Types['DuckDBDataProtocol'];
  export const BROWSER_RUNTIME: Types['BROWSER_RUNTIME'];
  export const VoidLogger: Types['VoidLogger'];
}
