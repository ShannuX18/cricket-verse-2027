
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

const configLines = [`window.CV_SOCKET_URL=${JSON.stringify(socketUrl.origin)};`];
const supabaseUrlValue = process.env.CV_SUPABASE_URL?.trim();
const supabaseAnonKeyValue = (process.env.CV_SUPABASE_ANON_KEY || process.env.CV_SUPABASE_PUBLISHABLE_KEY)?.trim();

if (supabaseUrlValue && supabaseAnonKeyValue) {
  let sbUrl;
  try {
    sbUrl = new URL(supabaseUrlValue);
  } catch {
    throw new Error('CV_SUPABASE_URL must be a valid HTTPS origin.');
  }
  if (sbUrl.protocol !== 'https:' || sbUrl.origin !== supabaseUrlValue.replace(/\/$/, '')) {
    throw new Error('CV_SUPABASE_URL must be a public HTTPS origin without a path.');
  }
  if (supabaseAnonKeyValue.startsWith('sb_secret_')) {
    throw new Error('Never pass a Supabase secret key to CV_SUPABASE_ANON_KEY.');
  }
  const jwtParts = supabaseAnonKeyValue.split('.');
  if (jwtParts.length === 3) {
    try {
      const payload = JSON.parse(Buffer.from(jwtParts[1], 'base64url').toString('utf8'));
      if (payload?.role === 'service_role') {
        throw new Error('Never pass a Supabase service_role key to CV_SUPABASE_ANON_KEY.');
      }
    } catch (error) {
      if (error.message.includes('service_role')) throw error;
    }
  }
  configLines.push(`window.CV_SUPABASE_URL=${JSON.stringify(sbUrl.origin)};`);
  configLines.push(`window.CV_SUPABASE_ANON_KEY=${JSON.stringify(supabaseAnonKeyValue)};`);
}

const configScript = `<script>${configLines.join('')}</script>`;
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
