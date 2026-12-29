# The docs site

The pages come from the Markdown files listed in [pages.mjs](pages.mjs), such as [docs](../docs). Edit those files;
they also read well on GitHub. The home page is [src/pages/index.astro](src/pages/index.astro).

```sh
cd docs-site       # needs Node 22.23.4 or newer
npm ci
npm run dev        # preview
npm run build      # also checks every link between the pages
```

To add a page, write the Markdown file, add it to `pages.mjs`, and add its name to the sidebar in
[astro.config.mjs](astro.config.mjs).

The numbers on the home page are in [src/data](src/data). Change them only together with
[the benchmark results](../lab/baseline/README.md), and only after a new run.

## The animated pictures

The pictures in the main README are drawn by the pages in [pictures](pictures), with the numbers in [src/data](src/data).
After a change of the numbers, make them again. This needs `ffmpeg`.

```sh
npm install --no-save playwright-core && npx playwright-core install chromium-headless-shell
node pictures/soak.mjs OUTPUT-FILE         # only after a new run of lab/check/soak.py
node pictures/render.mjs race              # or sunk, or soak
```
