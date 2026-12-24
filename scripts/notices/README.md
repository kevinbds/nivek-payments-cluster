# Licenses of what the packages do not say

`npm run build` writes `dist/LICENSES.txt` from what goes into each image. Go modules, npm packages and Python wheels
bring their license. The wasm files inside some of them do not say what they were compiled from, so a person has to:

- `contents.json` lists what is inside each of these packages, for one version of it.
- `texts/` has the licenses, copied without changes from the address in `contents.json`.

The build fails when a package brings a binary that is not described here, when its version is not the described one, and when a
license is missing. To describe a new version, look at how it was built: the build files of the project at that tag, the
libraries named in the binary (`strings`), and its source maps.
