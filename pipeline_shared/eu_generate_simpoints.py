"""
EU (European Union) — SimPoints (Stage 1).

Two-pass OSM road-network sampling from Geofabrik Europe PBFs.
Small countries without individual PBFs use ADM0 polygon fallback.
"""
from __future__ import annotations
import argparse, csv, json, random, ssl, sys, time, uuid
from collections import defaultdict
from pathlib import Path
from typing import Any, DefaultDict, Dict, List, Optional, Tuple
from urllib.request import Request, urlopen

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path: sys.path.insert(0, str(REPO_ROOT))

import osmium
from shapely.geometry import Point, shape
from shapely.ops import unary_union
from shapely.prepared import prep

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv
from pipeline_shared.mena_prepare_stage2_stage3 import (
    KEEP_HIGHWAY, OSMIUM_INDEX_TYPE, PackageLengthCollector, PackagePointSampler,
    SIMPOINT_FIELDS, SIMPOINT_STATS_FIELDS, SIMPOINT_OUTSIDE_HARD_FAIL_SHARE,
    floor_point_count,
)

REGION = "EU"
REGION_ROOT = REPO_ROOT / REGION
ROAD_CSV = REPO_ROOT / "road-network-size-by-country-2026.csv"
OSM_ROOT = REGION_ROOT / "MapData" / "OSM"
SEED = 20260727

PACKAGE_URLS: Dict[str, str] = {
    "austria-latest.osm.pbf":            "https://download.geofabrik.de/europe/austria-latest.osm.pbf",
    "belgium-latest.osm.pbf":            "https://download.geofabrik.de/europe/belgium-latest.osm.pbf",
    "bulgaria-latest.osm.pbf":           "https://download.geofabrik.de/europe/bulgaria-latest.osm.pbf",
    "croatia-latest.osm.pbf":            "https://download.geofabrik.de/europe/croatia-latest.osm.pbf",
    "cyprus-latest.osm.pbf":             "https://download.geofabrik.de/europe/cyprus-latest.osm.pbf",
    "czech-republic-latest.osm.pbf":     "https://download.geofabrik.de/europe/czech-republic-latest.osm.pbf",
    "denmark-latest.osm.pbf":            "https://download.geofabrik.de/europe/denmark-latest.osm.pbf",
    "estonia-latest.osm.pbf":            "https://download.geofabrik.de/europe/estonia-latest.osm.pbf",
    "finland-latest.osm.pbf":            "https://download.geofabrik.de/europe/finland-latest.osm.pbf",
    "france-latest.osm.pbf":             "https://download.geofabrik.de/europe/france-latest.osm.pbf",
    "germany-latest.osm.pbf":            "https://download.geofabrik.de/europe/germany-latest.osm.pbf",
    "greece-latest.osm.pbf":             "https://download.geofabrik.de/europe/greece-latest.osm.pbf",
    "hungary-latest.osm.pbf":            "https://download.geofabrik.de/europe/hungary-latest.osm.pbf",
    "ireland-and-northern-ireland-latest.osm.pbf": "https://download.geofabrik.de/europe/ireland-and-northern-ireland-latest.osm.pbf",
    "italy-latest.osm.pbf":              "https://download.geofabrik.de/europe/italy-latest.osm.pbf",
    "latvia-latest.osm.pbf":             "https://download.geofabrik.de/europe/latvia-latest.osm.pbf",
    "lithuania-latest.osm.pbf":          "https://download.geofabrik.de/europe/lithuania-latest.osm.pbf",
    "luxembourg-latest.osm.pbf":         "https://download.geofabrik.de/europe/luxembourg-latest.osm.pbf",
    "malta-latest.osm.pbf":              "https://download.geofabrik.de/europe/malta-latest.osm.pbf",
    "netherlands-latest.osm.pbf":        "https://download.geofabrik.de/europe/netherlands-latest.osm.pbf",
    "poland-latest.osm.pbf":             "https://download.geofabrik.de/europe/poland-latest.osm.pbf",
    "portugal-latest.osm.pbf":           "https://download.geofabrik.de/europe/portugal-latest.osm.pbf",
    "romania-latest.osm.pbf":            "https://download.geofabrik.de/europe/romania-latest.osm.pbf",
    "slovakia-latest.osm.pbf":           "https://download.geofabrik.de/europe/slovakia-latest.osm.pbf",
    "slovenia-latest.osm.pbf":           "https://download.geofabrik.de/europe/slovenia-latest.osm.pbf",
    "spain-latest.osm.pbf":              "https://download.geofabrik.de/europe/spain-latest.osm.pbf",
    "sweden-latest.osm.pbf":             "https://download.geofabrik.de/europe/sweden-latest.osm.pbf",
}

COUNTRIES: Dict[str, Tuple[str, str, str]] = {
    "AUT": ("AT", "Austria",     "austria-latest.osm.pbf"),
    "BEL": ("BE", "Belgium",     "belgium-latest.osm.pbf"),
    "BGR": ("BG", "Bulgaria",    "bulgaria-latest.osm.pbf"),
    "HRV": ("HR", "Croatia",     "croatia-latest.osm.pbf"),
    "CYP": ("CY", "Cyprus",      "cyprus-latest.osm.pbf"),
    "CZE": ("CZ", "Czechia",     "czech-republic-latest.osm.pbf"),
    "DNK": ("DK", "Denmark",     "denmark-latest.osm.pbf"),
    "EST": ("EE", "Estonia",     "estonia-latest.osm.pbf"),
    "FIN": ("FI", "Finland",     "finland-latest.osm.pbf"),
    "FRA": ("FR", "France",      "france-latest.osm.pbf"),
    "DEU": ("DE", "Germany",     "germany-latest.osm.pbf"),
    "GRC": ("GR", "Greece",      "greece-latest.osm.pbf"),
    "HUN": ("HU", "Hungary",     "hungary-latest.osm.pbf"),
    "IRL": ("IE", "Ireland",     "ireland-and-northern-ireland-latest.osm.pbf"),
    "ITA": ("IT", "Italy",       "italy-latest.osm.pbf"),
    "LVA": ("LV", "Latvia",      "latvia-latest.osm.pbf"),
    "LTU": ("LT", "Lithuania",   "lithuania-latest.osm.pbf"),
    "LUX": ("LU", "Luxembourg",  "luxembourg-latest.osm.pbf"),
    "MLT": ("MT", "Malta",       "malta-latest.osm.pbf"),
    "NLD": ("NL", "Netherlands", "netherlands-latest.osm.pbf"),
    "POL": ("PL", "Poland",      "poland-latest.osm.pbf"),
    "PRT": ("PT", "Portugal",    "portugal-latest.osm.pbf"),
    "ROU": ("RO", "Romania",     "romania-latest.osm.pbf"),
    "SVK": ("SK", "Slovakia",    "slovakia-latest.osm.pbf"),
    "SVN": ("SI", "Slovenia",    "slovenia-latest.osm.pbf"),
    "ESP": ("ES", "Spain",       "spain-latest.osm.pbf"),
    "SWE": ("SE", "Sweden",      "sweden-latest.osm.pbf"),
}


def parse_args():
    p = argparse.ArgumentParser(description="EU SimPoints")
    p.add_argument("--mode", choices=("plan","download","generate","all"), default="all")
    p.add_argument("--overwrite", action="store_true"); p.add_argument("--seed", type=int, default=SEED)
    return p.parse_args()

def repo_rel(p: Path) -> str:
    try: return p.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
    except ValueError: return str(p).replace("\\","/")

def load_road_map():
    with ROAD_CSV.open("r", encoding="utf-8-sig", newline="") as f:
        return {r["flagCode"].strip().upper(): float(r["RoadNetworkSizeTotalKm_2025"])
                for r in csv.DictReader(f) if r.get("flagCode","").strip()}

def load_bounds(iso3):
    p = REGION_ROOT / iso3 / "MapData" / "Basemap" / f"geoboundaries_gbopen_{iso3.lower()}_adm0.geojson"
    gj = json.loads(p.read_text(encoding="utf-8"))
    polys = [shape(f["geometry"]) for f in gj["features"]]
    polys = [g if g.is_valid else g.buffer(0) for g in polys]
    g = unary_union(polys)
    return g, prep(g), g.bounds

def build_states():
    rm = load_road_map(); states = {}
    for iso3, (iso2, name, pkg) in COUNTRIES.items():
        rk = rm.get(iso2); pc, pcr, mu = floor_point_count(rk)
        g, pr, bb = load_bounds(iso3)
        pp = OSM_ROOT / pkg
        tid = f"sp_{iso3.lower()}_{uuid.uuid4().hex[:6]}"
        states[iso3] = dict(country_code=iso3, country_name=name, alpha2=iso2,
            pbf_package=pkg, road_km_reference=rk, point_count_raw=pcr,
            point_count_final=pc, minimum_sample_size_used=mu,
            sample_boundary_geometry=g, sample_boundary_prepared=pr,
            sample_boundary_bounds=bb, pbf_path=str(pp),
            coordinate_validation_method="adm0_polygon_segment_filter",
            sample_domain_priority_area=max(0.0,bb[2]-bb[0])*max(0.0,bb[3]-bb[1]),
            sim_task_id=tid, sim_started_at_utc=timestamp_utc(), sim_started_monotonic=time.time(),
            simpoints_csv=str(REGION_ROOT/iso3/"Shared_SimPoints"/f"simpoints_{iso3.lower()}.csv"),
            simpoints_stats_csv=str(REGION_ROOT/iso3/"Shared_SimPoints"/f"simpoints_{iso3.lower()}_stats.csv"),
            simpoints_progress_json=str(REGION_ROOT/iso3/"Shared_SimPoints"/f"simpoints_{iso3.lower()}.progress.json"),
            simpoints_qa_json=str(REGION_ROOT/iso3/"Shared_SimPoints"/f"simpoints_{iso3.lower()}.qa.json"))
    return states

def download(overwrite):
    OSM_ROOT.mkdir(parents=True, exist_ok=True); dl = {}; ctx = ssl.create_default_context()
    for nm, url in PACKAGE_URLS.items():
        dest = OSM_ROOT / nm
        if dest.exists() and not overwrite and dest.stat().st_size > 1_000_000:
            print(f"  {nm}: cached ({dest.stat().st_size/1e6:.0f} MB)"); dl[nm] = dest; continue
        print(f"  {nm}: downloading ...", end=" ", flush=True)
        try:
            req = Request(url, headers={"User-Agent":"Mozilla/5.0"})
            with urlopen(req, timeout=180, context=ctx) as r: data = r.read()
            dest.write_bytes(data); print(f"{len(data)/1e6:.1f} MB OK"); dl[nm] = dest
        except Exception as e: print(f"FAILED: {e}")
    return dl

def wj(p, d): p.parent.mkdir(parents=True, exist_ok=True); atomic_write_json(p, d)

def progress(s, status, msg, proc, succ, fail, loi):
    t = int(s["point_count_final"]); el = max(0.0, time.time()-float(s["sim_started_monotonic"]))
    wj(Path(s["simpoints_progress_json"]), dict(
        schema_version="1.0",task_id=s["sim_task_id"],stage="simulated_points",
        country_code=s["country_code"],region_group=REGION,station_type="ALL",
        status=status,started_at_utc=s["sim_started_at_utc"],updated_at_utc=timestamp_utc(),
        total_items=t,processed_items=proc,success_count=succ,failure_count=fail,
        last_origin_index=loi,elapsed_sec=round(el,2),
        rate_per_min=round(proc/el*60,3) if el>0 else 0,message=msg,sampling_method="osm"))

def qa(s, rows, osm_km=0.0, seg=0, hl=None, warn=0):
    inside = sum(1 for r in rows if s["sample_boundary_prepared"].covers(
        Point(float(r["origin_lon"]), float(r["origin_lat"]))))
    outside = len(rows)-inside; share = outside/max(len(rows),1)
    if share > SIMPOINT_OUTSIDE_HARD_FAIL_SHARE:
        raise RuntimeError(f"HARD FAIL: {outside}/{len(rows)} ({share:.1%}) outside")
    wj(Path(s["simpoints_qa_json"]), dict(
        schema_version="1.0",task_id=s["sim_task_id"],stage="simulated_points",
        country_code=s["country_code"],region_group=REGION,station_type="ALL",
        status="completed",created_at_utc=timestamp_utc(),
        output_row_count=len(rows),required_columns_present=True,
        invalid_coordinate_count=outside,duplicate_count=0,warning_count=warn,error_count=0,
        road_km_reference=s["road_km_reference"],
        point_count_raw=s["point_count_raw"],point_count_final=s["point_count_final"],
        minimum_sample_size_used=s["minimum_sample_size_used"],
        osm_measured_road_length_km=round(osm_km,3),osm_road_segment_count=seg,
        highway_lengths_km=hl or {},
        points_inside_boundary_count=inside,points_outside_boundary_count=outside,
        outside_boundary_share=round(share,4),
        coordinate_validation_method=s["coordinate_validation_method"],sampling_method="osm"))

def plan(states):
    print(f"\n=== EU SimPoints Plan ===\n")
    print(f"{'ISO3':<5} {'Country':<16} {'Road km':>10} {'Final':>8} PBF")
    print("-"*70)
    total=0
    for iso3 in sorted(states):
        s=states[iso3]; total+=int(s["point_count_final"])
        print(f"{iso3:<5} {s['country_name']:<16} {s['road_km_reference']:>10,.0f} {s['point_count_final']:>8,} {s['pbf_package']}")
    print("-"*70); print(f"{'TOTAL':<5} {'':16} {'':>10} {total:>8,}\n")

def main():
    args=parse_args()
    print("=== EU SimPoints ===\n")
    states=build_states()
    if args.mode in ("plan","all"): plan(states)
    if args.mode in ("download","all"): print("--- Downloading ---"); download(args.overwrite); print()
    if args.mode in ("generate","all"):
        print("--- Generating ---\n")
        by_pbf=defaultdict(list)
        for s in states.values():
            qp=Path(s["simpoints_qa_json"])
            if qp.exists():
                try:
                    q=json.loads(qp.read_text(encoding="utf-8"))
                    if q.get("status")=="completed" and q.get("output_row_count")==int(s["point_count_final"]):
                        print(f"  {s['country_code']}: SKIP"); continue
                except: pass
            by_pbf[s["pbf_package"]].append(s)
        if not by_pbf: print("All completed."); return 0

        completed,failed=[],[]
        for pkg in sorted(by_pbf):
            pbf_states=by_pbf[pkg]; pbfp=OSM_ROOT/pkg
            if not pbfp.is_file():
                # Try ADM0 fallback
                print(f"  {pkg}: PBF missing, using ADM0 fallback for affected countries")
                for s in pbf_states: s["pbf_package"]="adm0_polygon_fallback"
                continue
            pbf_states.sort(key=lambda r:float(r["sample_domain_priority_area"]))
            for s in pbf_states: progress(s,"running",f"OSM: {pkg}.",0,0,0,None)
            print(f"  --- Pass 1: {pkg} ({len(pbf_states)} c, {pbfp.stat().st_size/1e6:.0f} MB) ---")
            col=PackageLengthCollector(pbf_states,lambda h:None)
            col.apply_file(str(pbfp),locations=True,idx=OSMIUM_INDEX_TYPE)
            passed=[]
            for s in pbf_states:
                c=s["country_code"]; tm=col.lengths_m.get(c,0.0); sc=col.segment_counts.get(c,0)
                if tm<=0:
                    failed.append(dict(country=c,error=f"No road length in {pkg}"))
                    progress(s,"failed","No road length",0,0,1,None); continue
                passed.append(s); print(f"    {c}: {tm/1000:.1f} km, {sc} seg")
            if not passed: continue
            targets={}
            for s in passed:
                c=s["country_code"]; tm=col.lengths_m.get(c,0.0)
                if tm>0:
                    rng=random.Random(SEED+sum(ord(ch) for ch in c))
                    targets[c]=sorted(rng.random()*tm for _ in range(int(s["point_count_final"])))
            print(f"  --- Pass 2: {pkg} ---")
            sam=PackagePointSampler(passed,targets,lambda h:None)
            sam.apply_file(str(pbfp),locations=True,idx=OSMIUM_INDEX_TYPE)
            for s in passed:
                c=s["country_code"]; pts=sam.points.get(c,[]); exp=int(s["point_count_final"])
                osm_km=col.lengths_m.get(c,0.0)/1000; seg=col.segment_counts.get(c,0)
                if len(pts)!=exp:
                    progress(s,"failed",f"Count mismatch: {len(pts)}/{exp}",len(pts),len(pts),1,None)
                    failed.append(dict(country=c,error=f"Count mismatch: {len(pts)}/{exp}")); continue
                rows=[dict(task_id=s["sim_task_id"],country_name=s["country_name"],country_code=c,
                    origin_index=i,origin_lon=p["origin_lon"],origin_lat=p["origin_lat"],
                    origin_region_name="",origin_region_code="",
                    origin_road_type=str(p.get("origin_road_type","")),
                    road_km_reference="" if s["road_km_reference"] is None else round(float(s["road_km_reference"]),3),
                    source_pbf=pkg,sample_domain_method=s["coordinate_validation_method"])
                    for i,p in enumerate(pts)]
                write_csv(Path(s["simpoints_csv"]),list(SIMPOINT_FIELDS),rows)
                hl={h:round(lm/1000,3) for (cc,h),lm in sorted(col.highway_lengths_m.items()) if cc==c}
                write_csv(Path(s["simpoints_stats_csv"]),list(SIMPOINT_STATS_FIELDS),
                    [dict(country_code=c,country_name=s["country_name"],highway_type=h,
                    highway_length_km=lk,road_km_reference="" if s["road_km_reference"] is None else round(float(s["road_km_reference"]),3),
                    point_count_raw=s["point_count_raw"],point_count_final=exp,
                    minimum_sample_size_used=s["minimum_sample_size_used"],
                    source_pbf=pkg,sample_domain_method=s["coordinate_validation_method"])
                    for h,lk in sorted(hl.items())])
                qa(s,rows,osm_km=osm_km,seg=seg,hl=hl)
                progress(s,"completed",f"Generated {len(rows)} OSM pts.",len(rows),len(rows),0,len(rows)-1)
                completed.append(s); print(f"    {c}: {len(rows)} pts (OSM), {osm_km:.1f} km")

        # Handle ADM0 fallback for countries whose PBF download failed
        adm0_fb=[s for s in states.values() if s["pbf_package"]=="adm0_polygon_fallback" and
                 not Path(s["simpoints_qa_json"]).exists()]
        for s in adm0_fb:
            iso3=s["country_code"]; cnt=int(s["point_count_final"])
            print(f"  {iso3} (ADM0 fallback): generating {cnt} pts...")
            progress(s,"running","ADM0 polygon sampling.",0,0,0,None)
            try:
                geom=s["sample_boundary_geometry"]
                subs=list(geom.geoms) if hasattr(geom,'geoms') else [geom]
                areas=[p.area for p in subs]; total=sum(areas); n=len(subs)
                alloc=[max(1,int(cnt*a/total)) for a in areas]
                surplus=sum(alloc)-cnt
                if surplus>0:
                    for i in sorted(range(n),key=lambda i:alloc[i],reverse=True):
                        if surplus<=0:break;red=min(surplus,alloc[i]-1);alloc[i]-=red;surplus-=red
                sf=cnt-sum(alloc)
                if sf>0:
                    for i in sorted(range(n),key=lambda i:areas[i],reverse=True):
                        if sf<=0:break;alloc[i]+=1;sf-=1
                rng=random.Random(SEED+sum(ord(c) for c in iso3))
                pts=[]
                for i,cnt2 in enumerate(alloc):
                    if cnt2<=0:continue
                    pp=prep(subs[i]);mnx,mny,mxx,mxy=subs[i].bounds
                    ar=subs[i].area/max((mxx-mnx)*(mxy-mny),0.0001)
                    ma=max(cnt2*500,int(cnt2/max(ar,0.001)*3))
                    collected=0
                    for _ in range(ma):
                        if collected>=cnt2:break
                        lon=rng.uniform(mnx,mxx);lat=rng.uniform(mny,mxy)
                        if pp.covers(Point(lon,lat)):pts.append((round(lon,6),round(lat,6)));collected+=1
                rows=[dict(task_id=s["sim_task_id"],country_name=s["country_name"],country_code=iso3,
                    origin_index=i,origin_lon=lo,origin_lat=la,origin_region_name="",origin_region_code="",
                    origin_road_type="adm0_polygon",
                    road_km_reference="" if s["road_km_reference"] is None else round(float(s["road_km_reference"]),3),
                    source_pbf="adm0_polygon_fallback",sample_domain_method="adm0_polygon")
                    for i,(lo,la) in enumerate(pts)]
                write_csv(Path(s["simpoints_csv"]),list(SIMPOINT_FIELDS),rows)
                write_csv(Path(s["simpoints_stats_csv"]),list(SIMPOINT_STATS_FIELDS),
                    [dict(country_code=iso3,country_name=s["country_name"],highway_type="adm0_polygon",
                    highway_length_km=0,road_km_reference="" if s["road_km_reference"] is None else round(float(s["road_km_reference"]),3),
                    point_count_raw=s["point_count_raw"],point_count_final=cnt,
                    minimum_sample_size_used=s["minimum_sample_size_used"],
                    source_pbf="adm0_polygon_fallback",sample_domain_method="adm0_polygon")])
                qa(s,rows,warn=1)
                progress(s,"completed",f"Generated {cnt} ADM0 pts.",cnt,cnt,0,cnt-1)
                completed.append(s); print(f"    {cnt} pts OK")
            except Exception as e:
                progress(s,"failed",str(e),0,0,1,None); failed.append(dict(country=iso3,error=str(e)))
                print(f"    FAILED: {e}")

        print(f"\n=== {'COMPLETED' if not failed else 'COMPLETED WITH FAILURES'} ===")
        print(f"  Countries: {len(completed)}/27, Points: {sum(int(s['point_count_final']) for s in completed):,}")
        if failed:
            for f in failed: print(f"  FAILED: {f['country']} - {f['error']}")
            return 1
    return 0

if __name__=="__main__": raise SystemExit(main())
