// Writes an asset larger than one part.

import { writeFile } from 'node:fs/promises';
import path from 'node:path';

const words = Uint32Array.from({ length: (21 << 20) / 4 }, (_, i) => i);
await writeFile(path.join(process.argv[2] ?? '.', 'big.bin'), words);
