import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';
import linksValidator from 'starlight-links-validator';

const github = 'https://github.com/debrajrout/walferry';
export default defineConfig({
  site: 'https://debrajrout.github.io',
  base: '/walferry',
  trailingSlash: 'always',
  integrations: [
    starlight({
      title: 'walferry',
      logo: { src: './src/mark.svg', alt: '' },
      favicon: '/mark.svg',
      social: [{ icon: 'github', label: 'walferry on GitHub', href: github }],
      customCss: ['@fontsource-variable/archivo/wdth.css', '@fontsource-variable/spline-sans-mono', './src/styles/docs.css'],
      expressiveCode: { themes: ['github-dark-default', 'github-light-default'], styleOverrides: { borderRadius: '4px', frames: { frameBoxShadowCssValue: 'none' } } },
      plugins: [linksValidator({ exclude: ['/walferry/'] })],
      sidebar: [
        { label: 'Start here', items: ['quickstart', 'goals', 'how-it-works'] },
        { label: 'Use it', items: ['configuration', 'operate'] },
        { label: 'The proof', items: ['benchmarks', 'correctness', 'debezium'] },
        { label: 'Project', items: ['roadmap', 'changelog', { label: 'Contribute', link: `${github}/blob/main/CONTRIBUTING.md` }] },
      ],
    }),
  ],
});
