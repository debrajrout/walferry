// Makes the pictures of the README: node pictures/render.mjs race|sunk|soak [--still seconds]
import { createServer } from 'node:http';
import { readFile, mkdir, rm } from 'node:fs/promises';
import { execFileSync } from 'node:child_process';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { chromium } from 'playwright-core';

const site = path.resolve(import.meta.dirname, '..'), out = path.resolve(site, '../docs/images');
const [name, flag, at] = process.argv.slice(2);
const FPS = 20;
const types = { '.html': 'text/html', '.js': 'text/javascript', '.css': 'text/css', '.json': 'application/json', '.woff2': 'font/woff2' };
const server = createServer(async (q, r) => {
  try {
    const file = path.join(site, path.normalize(new URL(q.url, 'http://x').pathname));
    r.setHeader('content-type', types[path.extname(file)] ?? 'application/octet-stream');
    r.end(await readFile(file));
  } catch { r.statusCode = 404; r.end(); }
}).listen(0, '127.0.0.1');
await new Promise((ok) => server.on('listening', ok));
const browser = await chromium.launch({ executablePath: process.env.CHROMIUM });
const page = await browser.newPage({ viewport: { width: 1200, height: 630 } });
page.on('pageerror', (e) => { console.error(e); process.exit(1); });
await page.goto(`http://127.0.0.1:${server.address().port}/pictures/${name}.html`);
await page.waitForFunction('window.ready');
await page.evaluate('document.fonts.ready');
await mkdir(out, { recursive: true });
const shot = async (t, file) => { await page.evaluate((t) => window.draw(t), t); await page.screenshot({ path: file }); };
if (flag === '--still') await shot(Number(at), process.env.STILL ?? `${out}/still.png`);
else {
  const frames = path.join(tmpdir(), `walferry-${name}`);
  await rm(frames, { recursive: true, force: true });
  await mkdir(frames);
  const seconds = await page.evaluate('window.seconds');
  for (let n = 0; n < seconds * FPS; n++) await shot(n / FPS, `${frames}/${String(n).padStart(4, '0')}.png`);
  await shot(await page.evaluate('window.still'), `${out}/${name}.png`);
  execFileSync('ffmpeg', ['-v', 'error', '-y', '-framerate', String(FPS), '-i', `${frames}/%04d.png`, '-filter_complex',
    '[0]split[a][b];[a]palettegen=max_colors=64:stats_mode=full[p];[b][p]paletteuse=dither=none:diff_mode=rectangle', `${out}/${name}.gif`]);
  await rm(frames, { recursive: true });
}
await browser.close();
server.close();
