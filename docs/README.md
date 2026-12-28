# GeoBrix Documentation

This directory contains the Docusaurus-based documentation for GeoBrix.

## Prerequisites

- Node.js 18.0 or higher
- npm or yarn

## Installation

```bash
cd docs
npm install
```

## Local Development

```bash
npm start
```

This command starts a local development server and opens up a browser window. Most changes are reflected live without having to restart the server.

## Build

```bash
npm run build
```

This command generates static content into the `build` directory and can be served using any static contents hosting service.

## Deployment

### GitHub Actions (recommended)

Docs are built and deployed automatically by the [Deploy documentation](https://github.com/databrickslabs/geobrix/actions/workflows/deploy-docs.yml) workflow when you push to `main` (under `docs/`) or run it manually.

**One-time setup:** In the repo go to **Settings → Pages**. Under **Build and deployment**, set **Source** to **GitHub Actions**. The site will be published at **https://databrickslabs.github.io/geobrix/**.

### Manual deploy (optional)

### Using SSH:

```bash
USE_SSH=true npm run deploy
```

### Not using SSH:

```bash
GIT_USER=<Your GitHub username> npm run deploy
```

If you use the `deploy` script, the default config builds for the public site at **https://databrickslabs.github.io/geobrix/** (`url: 'https://databrickslabs.github.io'`, `baseUrl: '/geobrix/'`). Set `DOCS_PRIVATE_PAGES=1` when building for a legacy private Pages URL.

## Structure

```
docs/
├── docs/                    # Documentation markdown files
│   ├── intro.md            # Introduction
│   ├── installation.md     # Installation guide
│   ├── quick-start.md      # Quick start guide
│   ├── packages/           # Package documentation
│   ├── readers/            # Reader documentation
│   ├── api/                # API reference
│   └── examples/           # Examples
├── src/                     # Custom React components
│   ├── components/         # Custom components
│   ├── css/               # Custom CSS
│   └── pages/             # Custom pages
├── static/                  # Static assets
│   └── img/               # Images
├── docusaurus.config.js    # Docusaurus configuration
├── sidebars.js             # Sidebar configuration
└── package.json            # Node.js dependencies
```

## Customization

### Configuration

Edit `docusaurus.config.js` to customize:
- Site metadata
- Theme configuration
- Plugin settings
- Navigation

### Sidebar

Edit `sidebars.js` to customize the documentation sidebar structure.

### Styling

Custom styles can be added in `src/css/custom.css`.

### Homepage

The homepage is defined in `src/pages/index.js`.

## Writing Documentation

### Markdown Files

Documentation is written in Markdown with MDX support. Each file should have front matter:

```markdown
---
sidebar_position: 1
---

# Page Title

Content here...
```

### Code Blocks

Use fenced code blocks with language specification:

```markdown
```python
from databricks.labs import gbx
from databricks.labs.gbx.rasterx import functions as rx
gbx.register(spark)
```
```

### Images

Place images in `static/img/` and reference them:

```markdown
![Alt text](../../../static/img/image.png)
```

## Versioning

To create a new version:

```bash
npm run docusaurus docs:version 1.0.0
```

## Search

The site has full-text search from `@easyops-cn/docusaurus-search-local`. It builds its index at build time, so it needs no external service and works on GitHub Pages.

- **Production build only.** The index is written by `npm run build`. The dev server (`npm start`) shows the search box but returns no results. Preview search with `gbx:docs:restart`, which builds and serves.
- **Function names.** `src/remark/search-function-names.mjs` gives each function's reference heading an invisible `gbx_<name>` and spaced form, read from the manifest. Headings and anchors do not change.
- **Index scope.** One index covers the whole site, about 3.4 MB gzip. The browser fetches it on the first search and caches it. Per-section indexes were measured and left out, because they hid other sections from ordinary queries.
- **Static zip.** The offline zip has no search (`DOCS_STATIC_ZIP=1` skips the plugin).

## Contributing

1. Make changes to markdown files in `docs/`
2. Test locally with `npm start`
3. Build and verify with `npm run build`
4. Submit pull request

## Troubleshooting

### Build Errors

If you encounter build errors:

1. Clear cache: `npm run clear`
2. Delete `node_modules` and reinstall: `rm -rf node_modules && npm install`
3. Check for broken links or invalid markdown

### Dev Server Issues

If the dev server doesn't start:

1. Check that port 3000 is available
2. Try `npm run clear` and restart
3. Verify Node.js version is 18.0 or higher

## Resources

- [Docusaurus Documentation](https://docusaurus.io/)
- [Markdown Guide](https://www.markdownguide.org/)
- [MDX Documentation](https://mdxjs.com/)

