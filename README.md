# CANOPY — Lead Intelligence & Workflow OS

**Find businesses worth calling.** Enter a place, a niche and a quantity; CANOPY
discovers real businesses, resolves duplicates, interrogates every phone number,
investigates official websites for owners, and scores what is actually reachable.
Every claim carries its evidence. Nothing is invented.

First vertical: **US tree-service businesses**, built to feed a cold-calling
pipeline for AI automations. Landscaping and lawn care ship alongside; the
architecture adds niches by taxonomy, not by rewrite.

## How it works

| Stage | What happens | Source |
|---|---|---|
| Discovery | Geographic plan across state shards, radius filter | Overture Maps Places (open data, monthly) |
| Identity | Dedupe by phone / domain / name+ZIP, records merged with audit trail | — |
| Phone intelligence | NANP validation, toll-free & premium flags, shared-number/call-center detection, empirical area-code locality | Dataset-derived NPA index |
| Investigation | Official website (archived copy): owner statements with quoted evidence, extra phones, emails, socials | Common Crawl |
| Cross-check | Independent directory agreement upgrades phone evidence | OpenStreetMap (Overpass) |
| Scoring | Transparent, itemized lead + phone scores | — |

**Phone evidence tiers:** format-valid → directory-listed → corroborated
(same number on an independent source) → confirmed reachable (only when *you*
log an answered call). CANOPY never claims a line is mobile/landline/live
without a real lookup — no free authoritative line-type lookup exists, so it
says so instead of guessing.

**Owner identification:** explicit statements on the business's own website
("owned and operated by…", schema.org founder data), quoted verbatim.
Founder ≠ owner, surname-in-business-name is a hint, never a name.

## Architecture

- `index.html` — the entire product: premium minimal UI, workflow engine,
  IndexedDB lead database, campaigns, pipeline, CSV/XLSX export, audit log.
  No build step, no framework, no API keys.
- `data/<niche>/<STATE>.json` — compact business shards, loaded on demand.
- `data/index.json` — manifest (release, counts). `data/npa.json` — empirical
  area-code → state shares derived from the dataset itself.
- `pipeline/build_data.py` — DuckDB extraction from Overture's public S3
  GeoParquet (bbox + taxonomy predicate pushdown). Run monthly by
  `.github/workflows/refresh-data.yml` on GitHub Actions (free for public repos).
- `worker/enrich.js` — optional Cloudflare Worker to investigate websites live
  instead of via archive. The app works fully without it.
- `docs/` — phone-intelligence and owner-identification specs.

## Data & legality

Public business contact information only. Overture Places is published under
CDLA-Permissive-2.0 / Apache-2.0 by source; OpenStreetMap under ODbL.
No Google/Facebook/LinkedIn scraping — link-outs only. No paid services are
introduced silently; a paid source (e.g. Google Places API) can later be added
as a replaceable integration with its availability shown in the Sources view.

Respect TCPA, Do Not Call rules and local time before dialing.

## Run locally

```bash
python3 -m http.server 8000   # then open http://localhost:8000
```

Rebuild data: `pip install duckdb && python pipeline/build_data.py`
