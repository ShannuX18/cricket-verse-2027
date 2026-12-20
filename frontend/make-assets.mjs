// Lists every picture and sound of the website so intro.html can load them all during its loading screen.
// Run automatically by build.mjs; run `node frontend/make-assets.mjs` after adding or removing files in the asset folders.
import { readdir, writeFile } from 'node:fs/promises';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';

export async function listAssets(root) {
  const out = [];
  const walk = async (dir, rel) => {
    for (const e of await readdir(join(root, dir), { withFileTypes: true }).catch(() => [])) {
      const r = rel ? `${rel}/${e.name}` : e.name;
      if (e.isDirectory()) await walk(join(dir, e.name), r);
      else if (/\.(webp|png|jpe?g|svg|gif|mp3)$/i.test(e.name)) out.push(r);
    }
  };
  for (const d of ['images', 'logos', 'flags', 'players', 'sounds']) await walk(d, d);
  return out.sort();
}

if (process.argv[1] && fileURLToPath(import.meta.url) === process.argv[1]) {
  const here = dirname(fileURLToPath(import.meta.url));
  const list = await listAssets(here);
  await writeFile(join(here, 'assets.json'), JSON.stringify(list));
  console.log(`assets.json: ${list.length} files`);
}
