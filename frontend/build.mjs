
import { listAssets } from './make-assets.mjs';
import { cp, mkdir, readFile, writeFile } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const frontendDir = dirname(fileURLToPath(import.meta.url));
const socketUrlValue = process.env.CV_SOCKET_URL?.trim();

if (!socketUrlValue) {
  throw new Error('CV_SOCKET_URL must be set to the production Socket.IO backend URL.');
}

let socketUrl;
try {
  socketUrl = new URL(socketUrlValue);
} catch {
  throw new Error('CV_SOCKET_URL must be a valid HTTPS origin.');
}

const localHosts = new Set(['localhost', '127.0.0.1', '::1']);
if (
  socketUrl.protocol !== 'https:' ||
  socketUrl.origin !== socketUrlValue.replace(/\/$/, '') ||
  localHosts.has(socketUrl.hostname) ||
  socketUrl.hostname.endsWith('.localhost')
) {
  throw new Error('CV_SOCKET_URL must be a public HTTPS origin without a path.');
}

const sourcePath = join(frontendDir, 'cricket-verse-2027-socket-phase1.html');
const outputDir = join(frontendDir, 'dist');
const html = await readFile(sourcePath, 'utf8');
const headTag = /<head(?:\s[^>]*)?>/i;

if (!headTag.test(html)) {
  throw new Error('Frontend HTML is missing its head element.');
}

const configScript = `<script>window.CV_SOCKET_URL=${JSON.stringify(socketUrl.origin)};</script>`;
const builtHtml = html
  .replace(headTag, match => `${match}\n${configScript}`)
  .replaceAll("'http://localhost:3001'", 'window.CV_SOCKET_URL');

if (builtHtml.includes('http://localhost:3001')) {
  throw new Error('Production frontend still contains a localhost Socket.IO URL.');
}

await mkdir(outputDir, { recursive: true });
await writeFile(join(outputDir, 'index.html'), builtHtml);
// Static asset folders referenced by the HTML (player photos, logos, flags, images, sounds).
for (const dir of ['players', 'logos', 'flags', 'images', 'sounds']) {
  await cp(join(frontendDir, dir), join(outputDir, dir), { recursive: true });
}
await writeFile(join(outputDir, 'assets.json'), JSON.stringify(await listAssets(outputDir)));
await cp(join(frontendDir, 'intro.html'), join(outputDir, 'intro.html'));
await cp(join(frontendDir, '_headers'), join(outputDir, '_headers'));
console.log('Production frontend built with its Socket.IO endpoint configured.');
