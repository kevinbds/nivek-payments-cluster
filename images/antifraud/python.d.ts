/** scripts/build.mjs bundles these files as text. */
declare module '*.py' {
  const source: string;
  export default source;
}
