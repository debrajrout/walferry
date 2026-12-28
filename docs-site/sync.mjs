// Copies the Markdown files into the site: the first heading becomes the title, and links between files become links
// between pages. A link to a file that is not a page goes to GitHub.
import { existsSync, mkdirSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { dirname, join, relative, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { pages } from './pages.mjs';

const here = dirname(fileURLToPath(import.meta.url));
const root = resolve(here, '..');
const out = join(here, 'src/content/docs');
const github = 'https://github.com/debrajrout/walferry';
const byFile = new Map(pages.map((p) => [p.from, p]));

rmSync(out, { recursive: true, force: true });
mkdirSync(out, { recursive: true });
for (const page of pages) {
  const dir = dirname(join(root, page.from));
  const link = (whole, text, target) => {
    if (/^([a-z]+:|#)/.test(target)) return whole;
    const [path, anchor] = target.split('#');
    const file = relative(root, resolve(dir, path));
    const hash = anchor ? `#${anchor}` : '';
    const found = byFile.get(file) ?? byFile.get(join(file, 'README.md'));
    // On GitHub a file name is a fine link text; on the site the page has a title.
    if (found && /\.md$/.test(text)) text = found.title;
    if (found) return `[${text}](/walferry/${found.to}/${hash})`;
    if (!existsSync(join(root, file))) throw new Error(`${page.from}: the link to ${target} goes nowhere`);
    return `[${text}](${github}/${statSync(join(root, file)).isDirectory() ? 'tree' : 'blob'}/main/${file}${hash})`;
  };
  // Links inside code blocks stay as they are.
  const body = readFileSync(join(root, page.from), 'utf8')
    .replace(/^# .*\n+/, '')
    .split(/(^```[\s\S]*?^```$)/m)
    .map((part, n) => (n % 2 ? part : part.replace(/\[([^\]]+)\]\(([^)\s]+)\)/g, link)))
    .join('')
    .replace(/^```mermaid\n[\s\S]*?^```$/gm, () => readFileSync(join(here, 'src/diagrams/route.svg'), 'utf8').trim());
  const meta = { title: page.title, description: page.description, editUrl: `${github}/edit/main/${page.from}` };
  const front = Object.entries(meta).map(([k, v]) => `${k}: ${JSON.stringify(v)}`).join('\n');
  writeFileSync(join(out, `${page.to}.md`), `---\n${front}\n---\n\n${body}`);
}
console.log(`${pages.length} pages`);
