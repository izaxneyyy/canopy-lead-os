#!/usr/bin/env python3
"""CANOPY data pipeline: extract US home-service businesses from Overture Maps Places
(open data, CDLA-Permissive-2.0 / Apache-2.0 by source) into compact per-state shards.
No API key. Run monthly by GitHub Actions; each run pins the latest Overture release.
"""
import duckdb, json, os, sys, time, urllib.request
from collections import defaultdict
from urllib.parse import urlparse

# Niches match by category keyword patterns so taxonomy naming variants are covered.
NICHES = {
    "tree_service":  {"label": "Tree Services",  "patterns": ["tree_service", "arborist"]},
    "landscaping":   {"label": "Landscaping",    "patterns": ["landscap"]},
    "lawn_service":  {"label": "Lawn Care",      "patterns": ["lawn"]},
    "plumbing":      {"label": "Plumbing",       "patterns": ["plumb"]},
    "electrical":    {"label": "Electrical",     "patterns": ["electric"]},
    "roofing":       {"label": "Roofing",        "patterns": ["roof"]},
    "hvac":          {"label": "HVAC",           "patterns": ["hvac", "heating", "air_conditioning"]},
    "cleaning":      {"label": "Cleaning",       "patterns": ["cleaning", "maid"]},
    "pest_control":  {"label": "Pest Control",   "patterns": ["pest"]},
    "pool_service":  {"label": "Pool Service",   "patterns": ["pool"]},
    "concrete":      {"label": "Concrete",       "patterns": ["concrete"]},
    "fencing":       {"label": "Fencing",        "patterns": ["fence", "fencing"]},
    "painting":      {"label": "Painting",       "patterns": ["paint"]},
    "moving":        {"label": "Moving",         "patterns": ["moving", "mover"]},
    "locksmith":     {"label": "Locksmith",      "patterns": ["locksmith"]},
    "auto_repair":   {"label": "Auto Repair",    "patterns": ["auto_repair", "car_repair", "automotive_repair"]},
    "dentist":       {"label": "Dentists",       "patterns": ["dentist", "dental"]},
    "real_estate":   {"label": "Real Estate",    "patterns": ["real_estate"]},
}
def niche_for(cat, alt):
    c = (cat or "").lower()
    for key, spec in NICHES.items():
        if any(p in c for p in spec["patterns"]):
            return key
    if alt and "tree_service" in alt:
        return "tree_service"
    return None
OUT = os.path.join(os.path.dirname(__file__), "..", "data")

def fetch_json(url):
    last = None
    for attempt in range(5):
        try:
            with urllib.request.urlopen(url, timeout=60) as r:
                return r.read()
        except Exception as e:
            last = e
            try:  # some proxies break chunked urllib reads; curl handles them
                import subprocess
                out = subprocess.run(["curl", "-sf", "--max-time", "60", url],
                                     capture_output=True, timeout=70)
                if out.returncode == 0 and out.stdout:
                    return out.stdout
            except Exception:
                pass
            time.sleep(5 * (attempt + 1))
    raise last

def latest_release():
    return json.loads(fetch_json("https://stac.overturemaps.org/catalog.json"))["latest"]

def connect():
    con = duckdb.connect()
    pr = os.environ.get("https_proxy") or os.environ.get("HTTPS_PROXY")
    if pr:
        p = urlparse(pr)
        if p.hostname and p.username:
            con.execute(f"SET http_proxy='{p.hostname}:{p.port}'")
            con.execute("SET http_proxy_username=?", [p.username])
            con.execute("SET http_proxy_password=?", [p.password or ""])
    con.execute("INSTALL httpfs; LOAD httpfs; SET s3_region='us-west-2';"
                "SET enable_http_metadata_cache=true; SET parquet_metadata_cache=true;"
                "SET threads=1; SET http_retries=5; SET http_retry_wait_ms=2000;"
                "SET http_retry_backoff=2; SET http_timeout=120;")
    return con

STATE_BBOX = {
 "AL":(-88.47,30.22,-85.61,35.01),"AK":(-179.15,51.21,-129.98,71.35),"AZ":(-114.82,31.33,-109.05,37.0),
 "AR":(-94.62,33.0,-90.07,36.5),"CA":(-124.41,32.53,-114.13,42.01),"CO":(-109.06,36.99,-102.04,41.0),
 "CT":(-73.73,40.95,-71.79,42.05),"DE":(-75.79,38.45,-75.05,39.84),"DC":(-77.12,38.79,-76.91,38.99),
 "FL":(-87.63,24.52,-80.03,31.0),"GA":(-85.61,30.36,-80.84,35.0),"HI":(-160.25,18.91,-154.81,22.24),
 "ID":(-117.24,41.99,-111.04,49.0),"IL":(-91.51,36.97,-87.02,42.51),"IN":(-88.1,37.77,-84.78,41.76),
 "IA":(-96.64,40.38,-90.14,43.5),"KS":(-102.05,36.99,-94.59,40.0),"KY":(-89.57,36.5,-82.64,39.15),
 "LA":(-94.04,28.93,-89.0,33.02),"ME":(-71.08,43.06,-66.95,47.46),"MD":(-79.49,37.91,-75.05,39.72),
 "MA":(-73.51,41.24,-69.93,42.73),"MI":(-90.42,41.7,-82.12,48.31),"MN":(-97.24,43.5,-89.49,49.38),
 "MS":(-91.66,30.17,-88.1,35.01),"MO":(-95.77,36.0,-89.1,40.58),"MT":(-116.05,44.36,-104.04,49.0),
 "NE":(-104.05,39.99,-95.31,43.0),"NV":(-120.0,35.0,-114.04,42.0),"NH":(-72.56,42.7,-70.7,45.31),
 "NJ":(-75.56,38.93,-73.89,41.36),"NM":(-109.05,31.33,-103.0,37.0),"NY":(-79.76,40.5,-71.86,45.02),
 "NC":(-84.32,33.84,-75.4,36.59),"ND":(-104.05,45.93,-97.09,49.0),"OH":(-84.82,38.4,-80.52,41.98),
 "OK":(-103.0,33.62,-94.43,37.0),"OR":(-124.57,41.99,-116.46,46.29),"PA":(-80.52,39.72,-74.69,42.27),
 "RI":(-71.86,41.32,-71.12,42.02),"SC":(-83.35,32.03,-78.54,35.21),"SD":(-104.06,42.48,-96.45,45.94),
 "TN":(-90.31,34.98,-81.65,36.68),"TX":(-106.65,25.84,-93.51,36.5),"UT":(-114.05,36.99,-109.05,42.0),
 "VT":(-73.44,42.73,-71.46,45.02),"VA":(-83.68,36.54,-75.24,39.47),"WA":(-124.73,45.54,-116.92,49.0),
 "WV":(-82.64,37.2,-77.72,39.72),"WI":(-92.89,42.49,-86.81,47.08),"WY":(-111.05,40.99,-104.05,45.0),
}

CACHE = os.path.join(os.path.dirname(__file__), "cache")

def fetch_tile(args):
    state, (x0, y0, x1, y1), src, pattern_re = args
    os.makedirs(CACHE, exist_ok=True)
    cache_path = os.path.join(CACHE, state + ".json")
    if os.path.exists(cache_path):
        with open(cache_path) as f:
            rows = [tuple(r) for r in json.load(f)]
        print(f"tile {state}: {len(rows)} rows (cached)", flush=True)
        return rows
    t = time.time()
    last_err = None
    for attempt in range(4):
        try:
            con = connect()
            rows = con.execute(f"""
            SELECT id, names.primary, taxonomy.primary, taxonomy.alternates,
                   phones, websites, emails, socials, addresses,
                   confidence, operating_status, bbox.xmin, bbox.ymin,
                   list_transform(sources, lambda s: s.dataset),
                   list_max(list_transform(sources, lambda s: s.update_time))
            FROM read_parquet({src})
            WHERE bbox.xmin BETWEEN {x0} AND {x1} AND bbox.ymin BETWEEN {y0} AND {y1}
              AND (lower(taxonomy.primary) SIMILAR TO '.*({pattern_re}).*'
                   OR list_has_any(coalesce(taxonomy.alternates, []), ['tree_service']))
              AND names.primary IS NOT NULL AND length(trim(names.primary)) > 1
              AND coalesce(operating_status,'') NOT IN ('permanently_closed','closed')
              AND coalesce(confidence,0) >= 0.30
        """).fetchall()
            break
        except Exception as e:
            last_err = e
            print(f"tile {state}: attempt {attempt+1} failed ({e}); retrying", flush=True)
            time.sleep(10 * (attempt + 1))
    else:
        raise last_err
    print(f"tile {state}: {len(rows)} rows in {time.time()-t:.0f}s", flush=True)
    with open(cache_path, "w") as f:
        json.dump(rows, f, default=str)
    return rows

def main():
    rel = os.environ.get("OVERTURE_RELEASE") or latest_release()
    # Direct HTTPS file list: the s3:// route's encoded paths fail through some
    # proxies; plain HTTPS range reads are reliable everywhere incl. CI.
    import xml.etree.ElementTree as ET
    listing = f"https://overturemaps-us-west-2.s3.us-west-2.amazonaws.com/?list-type=2&prefix=release/{rel}/theme=places/type=place/"
    keys = [e.text for e in ET.fromstring(fetch_json(listing).decode()).iter() if e.tag.endswith("Key")]
    assert keys, "no parquet files in Overture listing"
    src = "[" + ",".join(
        "'https://overturemaps-us-west-2.s3.us-west-2.amazonaws.com/" + k + "'" for k in keys) + "]"
    pattern_re = "|".join(sorted({p for n in NICHES.values() for p in n["patterns"]}))
    print(f"release={rel} niches={list(NICHES)}", flush=True)
    # State-tile extraction: bbox predicate pushdown prunes parquet row groups,
    # tiles run in parallel, overlapping tiles dedupe by record id below.
    from concurrent.futures import ThreadPoolExecutor
    only = os.environ.get("ONLY_STATES")
    # 2-degree grid cells: each query stays under proxy transfer limits and
    # prunes parquet row groups geographically. Cells near major metros first,
    # so partial runs still cover the biggest markets. Records are assigned to
    # state shards by their address region below; overlaps dedupe by id.
    metros = [(40.7,-74.0),(34.0,-118.2),(41.9,-87.6),(32.8,-96.8),(29.8,-95.4),
              (33.7,-84.4),(38.9,-77.0),(39.9,-75.2),(25.8,-80.2),(33.4,-112.1),
              (42.4,-71.1),(37.8,-122.4),(33.9,-117.9),(47.6,-122.3),(32.7,-117.2),
              (39.7,-104.9),(28.5,-81.4),(35.2,-80.8),(36.2,-86.8),(39.1,-94.6),
              (40.4,-80.0),(39.1,-84.5),(30.3,-97.7),(45.5,-122.7),(35.5,-97.5),
              (36.2,-115.1),(43.0,-87.9),(35.1,-90.0),(39.8,-86.2),(37.3,-121.9),
              (30.3,-81.7),(35.8,-78.6),(38.6,-90.2),(40.8,-111.9),(29.4,-98.5),
              (39.3,-76.6),(43.0,-89.4),(44.98,-93.3),(41.5,-81.7),(27.9,-82.5)]
    cells = []
    lon = -125
    while lon < -66:
        lat = 24
        while lat < 50:
            cells.append((lon, lat, lon + 2, lat + 2)); lat += 2
        lon += 2
    cells += [(-170, 51, -130, 72), (-161, 18, -154, 23)]  # AK, HI
    # Global metro cells (London, Toronto, Dubai, Sydney, Melbourne, Vancouver,
    # Montreal, Dublin, Auckland) — shards keyed by country code below.
    cells += [(-2, 50, 2, 53), (-81, 42, -77, 45), (53, 23, 57, 27),
              (150, -35, 153, -32), (144, -39, 147, -36), (-125, 48, -121, 51),
              (-75, 44, -71, 47), (-8, 52, -5, 55), (173, -38, 177, -35),
              (-6, 53, -2, 56), (54, 24, 56, 26)]
    def metro_dist(cell):
        cx, cy = (cell[0] + cell[2]) / 2, (cell[1] + cell[3]) / 2
        return min((cy - m[0]) ** 2 + (cx - m[1]) ** 2 for m in metros)
    cells.sort(key=metro_dist)
    tiles = [(f"cell_{c[0]}_{c[1]}", c, src, pattern_re) for c in cells
             if not only or f"cell_{c[0]}_{c[1]}" in only.split(",")]
    t = time.time(); rows = []
    failed = []
    with ThreadPoolExecutor(max_workers=int(os.environ.get("WORKERS", "6"))) as ex:
        futures = {ex.submit(fetch_tile, tile): tile[0] for tile in tiles}
        for fut in __import__("concurrent.futures", fromlist=["as_completed"]).as_completed(futures):
            try:
                rows.extend(fut.result())
            except Exception as e:
                failed.append(futures[fut])
                print(f"tile {futures[fut]}: FAILED after retries ({e})", flush=True)
    if failed:
        print("WARNING missing states:", failed, flush=True)
    print(f"fetched {len(rows)} rows (pre-dedupe) in {time.time()-t:.0f}s", flush=True)

    shards = defaultdict(list)   # (niche,state) -> records
    seen = set()
    for (rid, name, cat, alt, phones, websites, emails, socials, addresses,
         conf, status, lon, lat, datasets, updated) in rows:
        addr = (addresses or [{}])[0] if addresses else {}
        region = (addr.get("region") or "")
        country = (addr.get("country") or "").upper()
        if region.startswith("US-"):
            state = region[3:]
        elif country and country != "US":
            state = country  # global shard keyed by country code
        else:
            continue
        if len(state) != 2:
            continue
        niche = niche_for(cat, alt)
        if not niche or rid in seen:
            continue
        seen.add(rid)
        rec = {"id": rid, "n": name.strip(), "cat": cat}
        if alt: rec["alt"] = alt
        if phones: rec["ph"] = phones
        if websites: rec["web"] = websites
        if emails: rec["em"] = emails
        if socials: rec["soc"] = socials
        if addr.get("freeform"): rec["addr"] = addr["freeform"]
        if addr.get("locality"): rec["city"] = addr["locality"]
        rec["st"] = state
        if addr.get("postcode"): rec["zip"] = addr["postcode"][:5]
        rec["lat"] = round(lat, 5); rec["lon"] = round(lon, 5)
        rec["conf"] = round(conf or 0, 3)
        if status: rec["status"] = status
        if datasets: rec["src"] = sorted(set(d for d in datasets if d))
        if updated: rec["upd"] = str(updated)[:10]
        shards[(niche, state)].append(rec)

    manifest = {"release": rel, "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "source": "Overture Maps Places", "niches": {}}
    total = 0
    for key, spec in NICHES.items():
        states = {}
        os.makedirs(os.path.join(OUT, key), exist_ok=True)
        for (niche, state), recs in sorted(shards.items()):
            if niche != key: continue
            recs.sort(key=lambda r: -r["conf"])
            path = os.path.join(OUT, key, f"{state}.json")
            with open(path, "w") as f:
                json.dump(recs, f, separators=(",", ":"), ensure_ascii=False)
            states[state] = {"count": len(recs),
                             "phones": sum(1 for r in recs if r.get("ph")),
                             "websites": sum(1 for r in recs if r.get("web"))}
            total += len(recs)
        manifest["niches"][key] = {"label": spec["label"], "states": states,
                                   "total": sum(s["count"] for s in states.values())}
        print(key, manifest["niches"][key]["total"], "records,", len(states), "states")
    # empirical area-code -> state shares (phone locality evidence, derived from the data itself)
    from collections import Counter
    npa_counts = defaultdict(Counter)
    for (niche, state), recs in shards.items():
        for r in recs:
            for ph in r.get("ph", []):
                d = "".join(ch for ch in ph if ch.isdigit())
                if len(d) == 11 and d[0] == "1": d = d[1:]
                if len(d) == 10: npa_counts[d[:3]][state] += 1
    npa_index = {}
    for npa, counter in npa_counts.items():
        total = sum(counter.values())
        if total >= 20:
            npa_index[npa] = {st: round(c / total, 3) for st, c in counter.most_common(6) if c / total >= 0.02}
    with open(os.path.join(OUT, "npa.json"), "w") as f:
        json.dump(npa_index, f, separators=(",", ":"))
    print("npa index:", len(npa_index), "area codes")
    with open(os.path.join(OUT, "index.json"), "w") as f:
        json.dump(manifest, f, indent=1)
    print("TOTAL", total)

if __name__ == "__main__":
    main()
