// @ts-check
// `@type` JSDoc annotations allow editor autocompletion and type checking
// (when paired with `@ts-check`).
// There are various equivalent ways to declare your Docusaurus config.
// See: https://docusaurus.io/docs/api/docusaurus-config

import {themes as prismThemes} from 'prism-react-renderer';
import remarkSearchFunctionNames from './src/remark/search-function-names.mjs';

/** @type {import('@docusaurus/types').Config} */
const config = {
  title: 'GeoBrix',
  tagline: 'High-performance spatial processing library for Databricks',
  favicon: 'img/favicon.ico',

  // GitHub Pages project site: https://databrickslabs.github.io/geobrix/
  // Set DOCS_STATIC_ZIP=1 for relative paths (static zip). Set DOCS_PRIVATE_PAGES=1 for legacy private Pages URL.
  url: process.env.DOCS_PRIVATE_PAGES === '1' ? 'https://friendly-fiesta-2eo74ww.pages.github.io' : 'https://databrickslabs.github.io',
  baseUrl: process.env.DOCS_STATIC_ZIP === '1' ? './' : (process.env.DOCS_PRIVATE_PAGES === '1' ? '/' : '/geobrix/'),
  // Hash router for static zip so file:// opens work (pathname is then in hash, e.g. #/)
  ...(process.env.DOCS_STATIC_ZIP === '1' ? { future: { experimental_router: 'hash' } } : {}),

  // GitHub pages deployment config.
  // If you aren't using GitHub pages, you don't need these.
  organizationName: 'databrickslabs', // Usually your GitHub org/user name.
  projectName: 'geobrix', // Usually your repo name.

  onBrokenLinks: 'warn',

  // Re-scroll to the URL hash after fonts/layout settle, so deep anchors on very
  // long reference pages (e.g. api/raster-functions) land on their section instead
  // of short. See the module for details.
  clientModules: [
    './src/clientModules/scrollToHashOnLoad.js',
    './src/clientModules/zarrOldAnchors.js',
    './src/clientModules/tabAnchors.js',
    './src/clientModules/tocFollow.js',
    './src/clientModules/sidebarFollow.js',
  ],

  // Markdown configuration
  markdown: {
    hooks: {
      onBrokenMarkdownLinks: 'warn',
    },
  },

  // Even if you don't use internationalization, you can use this field to set
  // useful metadata like html lang. For example, if your site is Chinese, you
  // may want to replace "en" with "zh-Hans".
  i18n: {
    defaultLocale: 'en',
    locales: ['en'],
  },

  // Custom webpack plugin to enable importing test files
  plugins: [
    function customWebpackPlugin(context, options) {
      return {
        name: 'custom-webpack-plugin',
        configureWebpack(config, isServer, utils) {
          return {
            module: {
              rules: [
                {
                  test: /\.(py|scala|snippet)$/,
                  use: 'raw-loader',
                },
                {
                  test: /\.ipynb$/,
                  use: 'raw-loader',
                },
              ],
            },
          };
        },
      };
    },
    // Convert absolute paths to relative in HTML/CSS so static zip works when opening index.html from any folder (file://)
    ...(process.env.DOCS_STATIC_ZIP === '1' ? ['@someok/docusaurus-plugin-relative-paths'] : []),
    [
      '@docusaurus/plugin-client-redirects',
      {
        redirects: [
          { from: '/docs/beta-release-notes', to: '/docs/release-notes' },
          { from: '/docs/api/h3-raster-tessellation', to: '/docs/api/grid-raster-tessellation' },
          // The Zarr Stores page became a set of topic pages under the Zarr function reference.
          // Old #anchors are re-pointed by src/clientModules/zarrOldAnchors.js.
          { from: '/docs/formats/zarr', to: '/docs/api/zarr-stores' },
          // The 0.6.0 release notes split into New, Changes and Breaking pages.
          { from: '/docs/release-notes-0-6', to: '/docs/release-notes/0-6/new' },
          // The Vapor-Eyes and Genie Map examples are removed; Strata covers their story.
          { from: '/docs/notebooks/vapor-eyes', to: '/docs/notebooks/strata' },
          { from: '/docs/examples/genie-map', to: '/docs/notebooks/strata' },
          // Each section's overview page is served at the section root; the old /overview URL
          // redirects there so existing links keep working.
          { from: '/docs/advanced/overview', to: '/docs/advanced' },
          { from: '/docs/models/overview', to: '/docs/models' },
          { from: '/docs/ingestion/overview', to: '/docs/ingestion' },
          { from: '/docs/readers/overview', to: '/docs/readers' },
          { from: '/docs/api/overview', to: '/docs/api' },
        ],
      },
    ],
  ],

  // Local full-text search, built into the site at build time (no external service, so it works
  // on GitHub Pages). Skipped for the offline static zip (hash router, file:// paths), which
  // cannot fetch the index.
  themes: [
    ...(process.env.DOCS_STATIC_ZIP === '1'
      ? []
      : [
          [
            '@easyops-cn/docusaurus-search-local',
            /** @type {import('@easyops-cn/docusaurus-search-local').PluginOptions} */
            ({
              hashed: true,
              language: ['en'],
              indexDocs: true,
              indexBlog: false,
              indexPages: false,
              docsRouteBasePath: '/docs',
              highlightSearchTermsOnTargetPage: true,
              explicitSearchResultPath: true,
              searchResultLimits: 8,
              searchResultContextMaxLength: 60,
              // One index for the whole site (about 3.4 MB gzip, fetched on the first search and then
              // cached). Search contexts per section were measured and left out: from an API page they
              // hid the installation, reader, writer and release-notes pages from ordinary queries.
            }),
          ],
        ]),
  ],

  presets: [
    [
      'classic',
      /** @type {import('@docusaurus/preset-classic').Options} */
      ({
        docs: {
          sidebarPath: './sidebars.js',
          // Search finds a function by its full SQL name (see the plugin); the static zip has no search.
          remarkPlugins: process.env.DOCS_STATIC_ZIP === '1' ? [] : [remarkSearchFunctionNames],
          // Please change this to your repo.
          // Remove this to remove the "edit this page" links.
          editUrl:
            'https://github.com/databrickslabs/geobrix/tree/master/docs/',
        },
        blog: {
          showReadingTime: true,
          // Please change this to your repo.
          // Remove this to remove the "edit this page" links.
          editUrl:
            'https://github.com/databrickslabs/geobrix/tree/master/docs/',
        },
        theme: {
          customCss: './src/css/custom.css',
        },
      }),
    ],
  ],

  themeConfig:
    /** @type {import('@docusaurus/preset-classic').ThemeConfig} */
    ({
      // Replace with your project's social card
      image: 'img/geobrix-social-card.jpg',
      navbar: {
        title: 'GeoBrix',
        logo: {
          alt: 'GeoBrix Logo',
          src: 'img/geobrix-mark.png',
        },
        items: [
          {
            type: 'docSidebar',
            sidebarId: 'tutorialSidebar',
            position: 'left',
            label: 'Documentation',
          },
          {
            to: '/docs/api',
            label: 'API Reference',
            position: 'left'
          },
          {
            to: '/docs/api/execution-tiers',
            label: 'Surfaces & Levels',
            position: 'left'
          },
          {
            to: '/docs/readers-writers',
            label: 'Readers & Writers',
            position: 'left'
          },
          // The archive is a separate static site on the published docs host; the offline
          // static zip (DOCS_STATIC_ZIP=1) does not contain it, so it gets no version menu.
          ...(process.env.DOCS_STATIC_ZIP === '1'
            ? []
            : [
                {
                  type: 'dropdown',
                  // The label names the version being read; the matching entry below is
                  // highlighted (activeBaseRegex) on every docs page.
                  label: '0.6 (current)',
                  position: 'right',
                  items: [
                    {
                      label: '0.6 (current)',
                      to: '/docs/intro',
                      // Tested against the full pathname (baseUrl included) on desktop and
                      // the baseUrl-less one on mobile, so it matches /docs under either.
                      activeBaseRegex: '/docs(/|$)',
                    },
                    {
                      // pathname:// keeps the baseUrl, does a full page load (the archive
                      // is a separate static site) and skips the broken-link check.
                      label: '0.5.x (archive)',
                      href: 'pathname:///archive/0.5/',
                      target: '_self',
                    },
                  ],
                },
              ]),
          {
            href: 'https://github.com/databrickslabs/geobrix',
            label: 'GitHub',
            position: 'right',
          },
        ],
      },
      footer: {
        style: 'dark',
        logo: {
          alt: 'Databricks Labs',
          src: 'img/databricks-labs-logo.png',
          href: 'https://www.databricks.com/learn/labs',
          width: 56,
          height: 56,
        },
        links: [
          {
            title: 'Docs',
            items: [
              {
                label: 'Getting Started',
                to: '/docs/intro',
              },
              {
                label: 'Installation',
                to: '/docs/installation',
              },
              {
                label: 'Quick Start',
                to: '/docs/quick-start',
              },
            ],
          },
          {
            title: 'Functions',
            items: [
              {
                label: 'Raster Functions',
                to: '/docs/api/raster-functions',
              },
              {
                label: 'GridX',
                to: '/docs/api/gridx-functions',
              },
              {
                label: 'VectorX',
                to: '/docs/api/vectorx-functions',
              },
            ],
          },
          {
            title: 'More',
            items: [
              {
                label: 'GitHub',
                href: 'https://github.com/databrickslabs/geobrix',
              },
              {
                label: 'Databricks Labs',
                href: 'https://www.databricks.com/learn/labs',
              },
            ],
          },
        ],
        copyright: `Copyright © ${new Date().getFullYear()} Databricks Labs. Built with Docusaurus.`,
      },
      prism: {
        theme: prismThemes.github,
        darkTheme: prismThemes.dracula,
        additionalLanguages: ['java', 'scala', 'bash', 'sql'],
      },
    }),
};

export default config;

