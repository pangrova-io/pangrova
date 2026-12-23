# Pangrova website

The Docusaurus site publishes `../docs` and `blog/`. Use Node.js 22 and pnpm 10,
matching `.github/workflows/deploy-website.yml`. `pnpm-lock.yaml` is the dependency
lockfile; do not introduce a second package-manager lockfile.

```bash
cd website
pnpm install --frozen-lockfile
pnpm start
```

Before submitting a documentation or site change:

```bash
pnpm run typecheck
pnpm run build
```

The build checks the publication inventory, repository Markdown image references,
and the Pages artifact freshness policy before Docusaurus renders the site.
Run `pnpm run check:docs` and `pnpm run check:images` to run the first two checks
independently. Local images must exist and use relative
paths that also resolve in GitHub previews; external image URLs are not fetched.
Search uses a hash in the index filename rather than the query string so the
index resolves in both GitHub Pages and `pnpm serve` under `/pangrova/`.
Broken routes, Markdown targets and anchors fail the build. `docs-publication.json` is the explicit published source allowlist and editorial inventory. Each page has one audience and purpose; `sidebars.ts` owns navigation. The build rejects any unregistered, unsupported, draft, or unlisted file under `docs/`, with one explicit non-published exception for the existing recovery measurement tool. Keep transient engineering evidence and unpublished working notes outside tracked repository files and the public source root. Run `pnpm run check:docs` before the full build. See [the documentation guide](../docs/contributing/documentation.md) for the required semantic review checklist.

`static/img/` is the shared image source for this site and the root README. The
root README and the documentation embed the editable
`static/img/architecture-overview.svg` directly. Retain `static/.nojekyll`, which is a
GitHub Pages deployment marker.

The official site is https://pangrova-io.github.io/pangrova/, deployed by
`.github/workflows/deploy-website.yml` on every push to `main` that changes `docs/`
or `website/`, the root README, or the Pages build configuration. Builds can
proceed independently. The production deployment lock is shared by main
pushes and manual main runs; while holding that lock, the runner compares the
artifact's source commit with the current main publication inputs. A stale
artifact is not deployed, but unrelated code-only commits do not block a valid
website release. For a private repository an organization owner must enable Pages once
(Settings → Pages → Source: GitHub Actions), which requires a plan that
includes Pages; the deployment token cannot create the site itself. Pull
requests build and typecheck the site without deploying. Builds default to the
`/pangrova/` base path; `PANGROVA_SITE_URL` and `PANGROVA_SITE_BASE_URL` override
the URL and base path for another host. No `gh-pages` branch is used.
