"""Allocate certified-total 2026 Georgia precinct returns to 2020 Census blocks.

The precinct export and certified county file must agree for every county,
district and party bucket. Geometry is the repository's 2024 precinct layer;
2026 names without a unique 2024 match are allocated within their county and,
for district races, within their election district. This is an estimate.
"""
from __future__ import annotations

import csv
import io
import json
import re
import zipfile
from collections import defaultdict
from pathlib import Path

import numpy as np
import pandas as pd
import shapefile
from shapely import STRtree, distance, points, union_all
from shapely.geometry import shape

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "Data"
OUT = DATA / "dra/2026"
OFFICES = {
    "U.S. Senate": ("US Senate", None),
    "Governor": ("Governor", None),
    "Lieutenant Governor": ("Lieutenant Governor", None),
    "Secretary of State": ("Secretary of State", None),
    "Attorney General": ("Attorney General", None),
    "Commissioner of Agriculture": ("Commissioner of Agriculture", None),
    "Commissioner of Insurance": ("Commissioner of Insurance", None),
    "State School Superintendent": ("State School Superintendent", None),
    "Commissioner of Labor": ("Commissioner of Labor", None),
    "U.S. House": ("U.S. House", "CD119"),
    "State House": ("Georgia House of Representatives", "SLDL24"),
    "State Senate": ("Georgia State Senate", "SLDU24"),
}


def norm(value):
    return re.sub(r"[^A-Z0-9]", "", str(value).upper())


def alias_keys(value):
    raw = str(value).strip()
    keys = {norm(raw)}
    if re.fullmatch(r"0*\d+", raw):
        keys.add(str(int(raw)))
    # The 2026 SOS labels often prepend a numeric precinct code to the
    # descriptive name retained by the 2024 boundary file.
    without_code = re.sub(r"^0*\d+\s*[-. ]\s*", "", raw).strip()
    if without_code and without_code != raw:
        keys.add(norm(without_code))
    return keys - {""}


def party(value):
    return {"DEM": "D", "REP": "R", "DEMOCRAT": "D", "REPUBLICAN": "R"}.get(str(value).upper(), "O")


def district(value):
    value = str(value).strip()
    if not value or value.lower() == "nan":
        return "ALL"
    try:
        return str(int(float(value)))
    except ValueError:
        return value.upper()


def rounded(weights, target):
    if target == 0:
        return np.zeros(len(weights), dtype=np.int64)
    weights = np.maximum(np.asarray(weights, dtype=float), 0)
    if not len(weights) or weights.sum() <= 0:
        raise ValueError("Positive votes have no eligible block weights")
    exact = weights * (target / weights.sum())
    base = np.floor(exact).astype(np.int64)
    order = np.lexsort((np.arange(len(base)), -(exact - base)))
    base[order[: target - int(base.sum())]] += 1
    return base


def load_blocks():
    with zipfile.ZipFile(DATA / "ga_cvap_2024_2020_b_csv.zip") as archive:
        with archive.open("ga_cvap_2024_2020_b.csv") as stream:
            cvap = pd.read_csv(stream, usecols=["GEOID20", "CVAP_TOT24"], dtype={"GEOID20": str})
    cvap = cvap.rename(columns={"CVAP_TOT24": "weight"})
    cvap["weight"] = cvap.weight.fillna(0).clip(lower=0)
    coords = {}
    with zipfile.ZipFile(DATA / "tl_2020_13_tabblock20.zip") as archive:
        name = next(n for n in archive.namelist() if n.endswith(".dbf"))
        reader = shapefile.Reader(dbf=io.BytesIO(archive.read(name)))
        for record in reader.iterRecords():
            row = record.as_dict()
            coords[row["GEOID20"]] = (float(row["INTPTLON20"]), float(row["INTPTLAT20"]))
    cvap["county"] = cvap.GEOID20.str[2:5]
    cvap["lon"] = cvap.GEOID20.map(lambda key: coords[key][0])
    cvap["lat"] = cvap.GEOID20.map(lambda key: coords[key][1])
    if cvap.GEOID20.duplicated().any():
        raise ValueError("Duplicate blocks in CVAP source")
    return cvap.sort_values("GEOID20").reset_index(drop=True)


def assign_precincts(blocks):
    features = json.loads((DATA / "Voting_Precincts_2024.geojson").read_text(encoding="utf-8"))["features"]
    by_county = defaultdict(list)
    aliases = defaultdict(set)
    for feature in features:
        p = feature["properties"]
        county = p["id"].split("-")[1][-3:]
        by_county[county].append(feature)
        for field in ("prec_id", "precinct_full_name", "precinct_norm"):
            for key in alias_keys(p.get(field, "")):
                aliases[(county, key)].add(p["id"])
    assigned = pd.Series("", index=blocks.index, dtype=str)
    nearest_count = 0
    for county, group in blocks.groupby("county"):
        features_here = by_county.get(county, [])
        if not features_here:
            raise ValueError(f"Missing 2024 precinct geometry for county {county}")
        tree = STRtree([shape(f["geometry"]) for f in features_here])
        pts = points(group.lon.to_numpy(), group.lat.to_numpy())
        point_ids, shape_ids = tree.query(pts, predicate="intersects")
        choices = np.full(len(group), -1, dtype=np.int32)
        for i, j in zip(point_ids, shape_ids):
            if choices[i] < 0:
                choices[i] = j
        missing = np.flatnonzero(choices < 0)
        if len(missing):
            choices[missing] = tree.nearest(pts[missing])
            nearest_count += len(missing)
        assigned.iloc[group.index] = [features_here[i]["properties"]["id"] for i in choices]
    blocks["precinct_shape"] = assigned
    return aliases, nearest_count


def apply_spalding_2026(blocks):
    """Bridge 2024 precinct blocks to the eight 2026 Spalding precincts.

    County election office consolidation notice (2026-01-14):
    https://spaldingcountyelections.com/wp-content/uploads/2026/01/PRESS-RELEASE-PRECINCT-CONSOLIDATION-01142026.pdf
    Old 8 and 16 were divided. For those two, assign each block internal point
    to the nearest documented successor's unchanged 2024 polygon core.
    """
    groups = {
        "P1": (1, 5, 6), "P2": (2, 3, 7), "P3": (13, 14),
        "P4": (21,), "P5": (19,), "P6": (9,),
        "P7": (10, 12), "P8": (11, 20),
    }
    old_to_new = {f"2024-13255-{old}": new for new, olds in groups.items() for old in olds}
    features = json.loads((DATA / "Voting_Precincts_2024.geojson").read_text(encoding="utf-8"))["features"]
    geometry = {f["properties"]["id"]: shape(f["geometry"])
                for f in features if f["properties"]["county_norm"] == "SPALDING"}
    if set(geometry) != set(old_to_new) | {"2024-13255-8", "2024-13255-16"}:
        raise ValueError("Spalding 2024 precinct geometry changed; review the 2026 bridge")
    indices = blocks.index[blocks.county == "255"]
    result = pd.Series("", index=indices, dtype=str)
    method = pd.Series("consolidated", index=indices, dtype=str)
    for old, new in old_to_new.items():
        result.loc[indices[blocks.loc[indices, "precinct_shape"] == old]] = new
    for old, successors in [("2024-13255-8", ("P7", "P8")),
                            ("2024-13255-16", ("P3", "P4", "P5", "P6"))]:
        part = indices[blocks.loc[indices, "precinct_shape"] == old]
        if len(part) == 0:
            continue
        pts = points(blocks.loc[part, "lon"].to_numpy(), blocks.loc[part, "lat"].to_numpy())
        distances = np.column_stack([
            distance(pts, union_all([geometry[f"2024-13255-{code}"] for code in groups[new]]))
            for new in successors
        ])
        result.loc[part] = [successors[i] for i in distances.argmin(axis=1)]
        method.loc[part] = "split_nearest_core"
    if (result == "").any():
        raise ValueError("Some Spalding blocks lack a 2026 successor precinct")
    bridge = pd.DataFrame({"GEOID20": blocks.loc[indices, "GEOID20"],
                           "old_precinct_shape": blocks.loc[indices, "precinct_shape"],
                           "new_precinct": result, "method": method})
    bridge.to_csv(OUT / "spalding_2026_block_bridge.csv", index=False, lineterminator="\n")
    blocks.loc[indices, "precinct_shape"] = "2026-13255-" + result
    return {"blocks": len(bridge), "split_estimated_blocks": int((method == "split_nearest_core").sum())}


def apply_current_county_geometry(blocks, county, path, name_field, prefix):
    """Use a county GIS layer whose precinct names match the 2026 roster."""
    features = json.loads((DATA / path).read_text(encoding="utf-8"))["features"]
    names = [norm(f["properties"][name_field]) for f in features]
    if len(names) != len(set(names)):
        raise ValueError(f"Duplicate names in {path}")
    ids = [f"{prefix}-{name}" for name in names]
    group = blocks.index[blocks.county == county]
    tree = STRtree([shape(f["geometry"]) for f in features])
    pts = points(blocks.loc[group, "lon"].to_numpy(), blocks.loc[group, "lat"].to_numpy())
    point_ids, shape_ids = tree.query(pts, predicate="intersects")
    choices = np.full(len(group), -1, dtype=np.int32)
    for i, j in zip(point_ids, shape_ids):
        if choices[i] < 0:
            choices[i] = j
    missing = np.flatnonzero(choices < 0)
    if len(missing):
        choices[missing] = tree.nearest(pts[missing])
    blocks.loc[group, "precinct_shape"] = [ids[i] for i in choices]
    return {name: id_ for name, id_ in zip(names, ids)}, {"blocks": len(group), "nearest_blocks": len(missing)}


def apply_documented_merges(blocks):
    # Gordon's 2026 returns combine 849-A County and 849-B Calhoun City.
    # Walton's board consolidated four precinct pairs in 2025-26.
    merges = {
        "2024-13211-4": "2024-13211-1", # Morgan precincts 1 and 4 -> Community Center
        "2024-13247-HC": "2024-13247-MA", # Honey Creek -> Magnet
        "2024-13247-HI": "2024-13247-MI", # Hightower -> Milstead
        "2024-13055-1382": "2024-13055-940", # Haywood -> Gore
        "2024-13055-962": "2024-13055-940",  # Subligna -> Gore
        "2024-13129-849-B": "2024-13129-849-A",
        "2024-13297-454": "2024-13297-414",  # Mountain -> Gratis
        "2024-13297-503": "2024-13297-1675", # Blasingame -> AG Center
        "2024-13297-426": "2024-13297-419",  # W Monroe -> South Monroe
        "2024-13297-423": "2024-13297-416",  # Broken Arrow -> Walnut Grove
    }
    counts = {}
    for old, new in merges.items():
        mask = blocks.precinct_shape == old
        if not mask.any() or not (blocks.precinct_shape == new).any():
            raise ValueError(f"Missing precinct geometry for documented merge {old} -> {new}")
        counts[old] = int(mask.sum())
        blocks.loc[mask, "precinct_shape"] = new
    return counts


def apply_grady_2026(blocks):
    """Implement Grady's January 2026 published 13-to-9 consolidation."""
    successor = {
        "L": "G01", "B": "G01", "SH": "G02", "W": "G02",
        "R": "G03", "H": "G03", "C04": "G04", "C05": "G05",
        "S": "G06", "WL": "G07", "P": "G08", "D": "G09", "M": "G09",
    }
    mask = blocks.county == "131"
    old = blocks.loc[mask, "precinct_shape"]
    remapped = old.map({f"2024-13131-{key}": f"2026-13131-{value}"
                        for key, value in successor.items()})
    if remapped.isna().any():
        raise ValueError("Unknown Grady 2024 precinct in 2026 consolidation")
    blocks.loc[mask, "precinct_shape"] = remapped
    return {"blocks": int(mask.sum()), "old_precincts": 13, "new_precincts": 9}


def apply_worth_2026(blocks):
    """Bridge Worth's 2025 closures; estimate its two documented splits."""
    old_to_new = {
        1: 1, 2: 2, 3: 3, 4: 4, 6: 5, 9: 6, 15: 7,
        14: 8, 10: 9, 12: 8,
    }
    idx = blocks.index[blocks.county == "321"]
    old = blocks.loc[idx, "precinct_shape"].copy()
    result = old.map({f"2024-13321-{key}": f"2026-13321-{value}"
                      for key, value in old_to_new.items()})
    method = pd.Series("direct_or_merged", index=idx, dtype=str)
    for code, successors in [(7, (5, 6)), (11, (8, 9))]:
        part = idx[old == f"2024-13321-{code}"]
        candidates = [idx[result == f"2026-13321-{s}"] for s in successors]
        if any(len(c) == 0 for c in candidates):
            raise ValueError("Worth split has no successor core")
        pts = points(blocks.loc[part, "lon"].to_numpy(), blocks.loc[part, "lat"].to_numpy())
        distances = np.column_stack([
            distance(pts, union_all(points(blocks.loc[c, "lon"].to_numpy(),
                                           blocks.loc[c, "lat"].to_numpy())))
            for c in candidates
        ])
        result.loc[part] = [f"2026-13321-{successors[i]}" for i in distances.argmin(axis=1)]
        method.loc[part] = "split_nearest_core"
    if result.isna().any():
        raise ValueError("Worth 2024 precinct lacks 2026 successor")
    pd.DataFrame({"GEOID20": blocks.loc[idx, "GEOID20"],
                  "old_precinct_shape": old, "new_precinct_shape": result,
                  "method": method}).to_csv(OUT / "worth_2026_block_bridge.csv",
                                             index=False, lineterminator="\n")
    blocks.loc[idx, "precinct_shape"] = result
    return {"file": "worth_2026_block_bridge.csv", "blocks": len(idx),
            "split_estimated_blocks": int((method == "split_nearest_core").sum())}


def load_results():
    local = pd.read_csv(DATA / "20261103__ga__general__precinct.csv", dtype=str).fillna("")
    certified = pd.read_csv(DATA / "20261103__ga__general__certified_county_results.csv", dtype=str).fillna("")
    local["votes"] = pd.to_numeric(local.votes, errors="raise").astype(np.int64)
    certified["votes"] = pd.to_numeric(certified.votes, errors="raise").astype(np.int64)
    local["party_key"] = local.party.map(party)
    certified["party_key"] = certified.party.map(party)
    local["district_key"] = local.district.map(district)
    certified["district_key"] = certified.district.map(district)
    local["county_key"] = local.county.map(norm)
    certified["county_key"] = certified.county.map(norm)
    if set(certified.status) != {"certified"}:
        raise ValueError("Certified source includes noncertified rows")
    return local, certified


def load_lookup(aliases):
    lookup = pd.read_csv(DATA / "20261103__ga__general__precinct_lookup.csv", dtype=str).fillna("")
    county_fips = {norm(f["properties"]["NAME20"]): f["properties"]["COUNTYFP20"]
                   for f in json.loads((DATA / "tl_2020_13_county20.geojson").read_text(encoding="utf-8"))["features"]}
    mapping = {}
    for row in lookup.itertuples():
        county = county_fips[norm(row.county)]
        candidates = [aliases[(county, key)] for x in (row.precinct_id, row.precinct_name) for key in alias_keys(x)]
        unique = [next(iter(s)) for s in candidates if len(s) == 1]
        if unique and all(x == unique[0] for x in unique):
            mapping[(norm(row.county), norm(row.precinct_name))] = unique[0]
    return mapping, county_fips


def load_districts(blocks, kind):
    if kind is None:
        return np.full(len(blocks), "ALL", dtype=object)
    path = DATA / f"13_GA_{kind}.txt"
    with path.open(newline="", encoding="utf-8-sig") as stream:
        rows = csv.DictReader(stream)
        field = next(c for c in rows.fieldnames if c != "GEOID")
        mapping = {r["GEOID"]: district(r[field]) for r in rows}
    result = blocks.GEOID20.map(mapping)
    if result.isna().any():
        raise ValueError(f"{kind}: {result.isna().sum()} blocks lack district assignments")
    return result.to_numpy()


def bridge_unlinked_blocks(blocks, lookup, local, county_fips):
    """Assign retired shapes to nearest matched 2026 precinct within county."""
    senate = local[local.office == "U.S. Senate"].copy()
    senate["shape"] = [lookup.get((r.county_key, norm(r.precinct)), "") for r in senate.itertuples()]
    bridge = []
    fips_names = {v: k for k, v in county_fips.items()}
    for county, group in blocks.groupby("county"):
        name = fips_names[county]
        rows = senate[senate.county_key == name]
        if rows.loc[rows["shape"] == "", "votes"].sum() > 3:
            continue
        linked = set(rows["shape"])
        source = group[group.precinct_shape.isin(linked)]
        missing = group[~group.precinct_shape.isin(linked)]
        if source.empty or missing.empty:
            continue
        tree = STRtree(points(source.lon.to_numpy(), source.lat.to_numpy()))
        nearest = tree.nearest(points(missing.lon.to_numpy(), missing.lat.to_numpy()))
        successors = source.precinct_shape.iloc[nearest].to_numpy()
        for row, successor in zip(missing.itertuples(), successors):
            bridge.append({"GEOID20": row.GEOID20, "county": name,
                           "old_precinct_shape": row.precinct_shape,
                           "assigned_precinct_shape": successor,
                           "method": "nearest_matched_block"})
        blocks.loc[missing.index, "precinct_shape"] = successors
    pd.DataFrame(bridge, columns=["GEOID20", "county", "old_precinct_shape",
                                  "assigned_precinct_shape", "method"]).to_csv(
        OUT / "unlinked_block_bridge.csv", index=False, lineterminator="\n")
    return {"file": "unlinked_block_bridge.csv", "blocks": len(bridge),
            "counties": len({r["county"] for r in bridge})}


def build():
    OUT.mkdir(parents=True, exist_ok=True)
    blocks = load_blocks()
    aliases, nearest_count = assign_precincts(blocks)
    spalding = apply_spalding_2026(blocks)
    glynn_map, glynn_stats = apply_current_county_geometry(
        blocks, "127", "precinct_2026_glynn.geojson", "PRECINCTID", "2026-13127"
    )
    douglas_map, douglas_stats = apply_current_county_geometry(
        blocks, "097", "precinct_2026_douglas.geojson", "PRECINCTID", "2026-13097"
    )
    oconee_map, oconee_stats = apply_current_county_geometry(
        blocks, "219", "precinct_current_oconee.geojson", "name", "current-13219"
    )
    paulding_map, paulding_stats = apply_current_county_geometry(
        blocks, "223", "precinct_current_paulding.geojson", "PrecinctID", "current-13223"
    )
    forsyth_map, forsyth_stats = apply_current_county_geometry(
        blocks, "117", "precinct_2026_forsyth.geojson", "PrecinctID", "2026-13117"
    )
    grady_stats = apply_grady_2026(blocks)
    worth_stats = apply_worth_2026(blocks)
    merged_blocks = apply_documented_merges(blocks)
    local, certified = load_results()
    lookup, county_fips = load_lookup(aliases)
    for number in range(1, 9):
        lookup[("SPALDING", f"P{number}")] = f"2026-13255-P{number}"
    for key, value in glynn_map.items():
        lookup[("GLYNN", key)] = value
    sos_lookup = pd.read_csv(DATA / "20261103__ga__general__precinct_lookup.csv", dtype=str).fillna("")
    for row in sos_lookup[sos_lookup.county == "Douglas"].itertuples():
        lookup[("DOUGLAS", norm(row.precinct_name))] = douglas_map[norm(row.precinct_id)]
    for key, value in oconee_map.items():
        lookup[("OCONEE", key)] = value
    for row in sos_lookup[sos_lookup.county == "Paulding"].itertuples():
        id_ = norm(row.precinct_id)
        gis_id = {"0005C": "0005B", "0019C": "0019B"}.get(id_, id_)
        lookup[("PAULDING", norm(row.precinct_name))] = paulding_map[gis_id]
    for number in range(1, 10):
        for row in sos_lookup[(sos_lookup.county == "Grady") & (sos_lookup.precinct_id == f"G{number:02d}")].itertuples():
            lookup[("GRADY", norm(row.precinct_name))] = f"2026-13131-G{number:02d}"
    for row in sos_lookup[sos_lookup.county == "Troup"].itertuples():
        code = int(row.precinct_id.split("-")[0])
        lookup[("TROUP", norm(row.precinct_name))] = f"2024-13285-{code}"
    lookup[("BURKE", norm("North Waynesboro"))] = "2024-13033-14"
    lookup[("MORGAN", norm("Community Center"))] = "2024-13211-1"
    lookup[("HOUSTON", norm("FBCH"))] = "2024-13153-HAFS"
    for row in sos_lookup[sos_lookup.county == "Forsyth"].itertuples():
        lookup[("FORSYTH", norm(row.precinct_name))] = forsyth_map[str(int(row.precinct_id))]
    for row in sos_lookup[sos_lookup.county == "Worth"].itertuples():
        lookup[("WORTH", norm(row.precinct_name))] = f"2026-13321-{int(row.precinct_id)}"
    unlinked_bridge = bridge_unlinked_blocks(blocks, lookup, local, county_fips)
    manifest = {"year": 2026, "geography": "2020 Census blocks", "source_precinct": "Data/20261103__ga__general__precinct.csv", "certified_control": "Data/20261103__ga__general__certified_county_results.csv", "geometry": "Data/Voting_Precincts_2024.geojson", "current_county_layers": {"glynn": {"file": "Data/precinct_2026_glynn.geojson", **glynn_stats}, "douglas": {"file": "Data/precinct_2026_douglas.geojson", **douglas_stats}, "oconee": {"file": "Data/precinct_current_oconee.geojson", **oconee_stats}, "paulding": {"file": "Data/precinct_current_paulding.geojson", **paulding_stats}, "forsyth": {"file": "Data/precinct_2026_forsyth.geojson", **forsyth_stats}}, "grady_bridge": grady_stats, "worth_bridge": worth_stats, "documented_merge_blocks": merged_blocks, "unlinked_bridge": unlinked_bridge, "spalding_bridge": {"file": "spalding_2026_block_bridge.csv", "source": "Spalding County Board of Elections January 14, 2026 consolidation notice", **spalding}, "weight": "2024 CVAP on 2020 blocks", "nearest_geometry_blocks": nearest_count, "files": []}
    for office, (cert_office, plan) in OFFICES.items():
        src = local[local.office == office].copy()
        cert = certified[certified.office == cert_office].copy()
        if src.empty or cert.empty:
            raise ValueError(f"Missing returns for {office}")
        keys = ["county_key", "district_key", "party_key"]
        actual = src.groupby(keys).votes.sum()
        controls = cert.groupby(keys).votes.sum()
        delta = actual.sub(controls, fill_value=0)
        if (delta != 0).any():
            raise ValueError(f"{office}: precinct returns disagree with certified county controls: {delta[delta != 0].head()}")
        source_counties = set(src.county_key)
        if plan is None and len(source_counties) != 159:
            raise ValueError(f"{office}: only {len(source_counties)} counties")
        src["shape"] = [lookup.get((r.county_key, norm(r.precinct)), "") for r in src.itertuples()]
        b = blocks[["GEOID20", "county", "precinct_shape", "weight"]].copy()
        b["district_key"] = load_districts(blocks, plan)
        b["county_key"] = b.county.map({v: k for k, v in county_fips.items()})
        if b.county_key.isna().any():
            raise ValueError("Unknown block county")
        b["bucket"] = list(zip(b.county_key, b.district_key))
        src["bucket"] = list(zip(src.county_key, src.district_key))
        supported = set(b.bucket)
        if not set(src.bucket).issubset(supported):
            raise ValueError(f"{office}: certified district bucket has no blocks: {set(src.bucket)-supported}")
        output = pd.DataFrame({"GEOID20": b.GEOID20, "Tot": 0, "D": 0, "R": 0})
        block_groups = {key: np.asarray(index, dtype=int) for key, index in b.groupby("bucket", sort=False).indices.items()}
        source_groups = {key: group for key, group in src.groupby(["county_key", "district_key", "party_key"], sort=False)}
        diagnostics = {"direct_votes": 0, "county_fallback_votes": 0, "unmatched_precincts": 0}
        for (county, dist, pty), target in controls.items():
            idx = block_groups[(county, dist)]
            rows = source_groups[(county, dist, pty)]
            shape_votes = rows[rows["shape"] != ""].groupby("shape").votes.sum()
            direct = int(shape_votes.sum())
            fallback = int(target) - direct
            diagnostics["direct_votes"] += direct
            diagnostics["county_fallback_votes"] += fallback
            diagnostics["unmatched_precincts"] += rows.loc[rows["shape"] == "", "precinct"].nunique()
            weights = b.weight.iloc[idx].to_numpy(float)
            ids = b.precinct_shape.iloc[idx]
            shape_weight = b.loc[idx].groupby("precinct_shape").weight.sum()
            local_weight = np.zeros(len(idx), dtype=float)
            for shp, count in shape_votes.items():
                total_weight = float(shape_weight.get(shp, 0))
                if total_weight > 0:
                    local_weight[ids.to_numpy() == shp] += count * weights[ids.to_numpy() == shp] / total_weight
                else:
                    fallback += int(count)
                    diagnostics["direct_votes"] -= int(count)
                    diagnostics["county_fallback_votes"] += int(count)
            if fallback:
                if weights.sum() <= 0:
                    weights = np.ones(len(idx), dtype=float)
                local_weight += fallback * weights / weights.sum()
            votes = rounded(local_weight, int(target))
            column = pty if pty in {"D", "R"} else "Tot"
            output.loc[idx, column] += votes
        output["Tot"] += output.D + output.R
        output = output.astype({"Tot": "int64", "D": "int64", "R": "int64"})
        if (output.Tot < output.D + output.R).any():
            raise ValueError(f"{office}: total below major party votes")
        totals = {"Tot": int(output.Tot.sum()), "D": int(output.D.sum()), "R": int(output.R.sum())}
        if totals["Tot"] != int(controls.sum()):
            raise ValueError(f"{office}: statewide total mismatch")
        filename = "GA_2026_" + office.replace("U.S.", "US").replace(" ", "_") + "_DRA_blocks.csv"
        output.to_csv(OUT / filename, index=False, lineterminator="\n")
        manifest["files"].append({"office": office, "file": filename, "blocks": len(output), "totals": totals, **diagnostics})
        print(filename, totals, diagnostics)
    (OUT / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    build()
