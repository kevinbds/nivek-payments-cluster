// Imported first by node.ts. This build of DuckDB is for browsers, but turns to
// Node files when it sees Node. The type "renderer", which Electron sets for
// its pages, tells it not to.
Object.defineProperty(process, 'type', { value: 'renderer' });
