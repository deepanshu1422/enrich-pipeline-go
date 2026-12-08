// Copies load-test results from ../results into src/data so the site can be
// deployed from web/ alone. Drops the bulky raw k6 files.
import { readdirSync, copyFileSync } from 'node:fs';
for (const f of readdirSync('../results')) {
  if (f.endsWith('.json') && !f.startsWith('k6-')) copyFileSync(`../results/${f}`, `src/data/${f}`);
}
console.log('synced');
