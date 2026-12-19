"""Build reported district races and estimated partisan totals on 2022 lines."""
import json
import re
import geopandas as gpd
import pandas as pd
from build_2026_dra_block_csvs import DATA, load_blocks, rounded
from build_2026_district_aggregates import update_manifest

RACES = [
    ("U.S. House", "congressional", "cong", "CD118", "CD119", 14),
    ("State Senate", "state_senate", "sldu", "SLDU22", "SLDU24", 56),
    ("State House", "state_house", "sldl", "SLDL22", "SLDL24", 180),
]
PARTIES = ["dem", "rep", "other"]


def assignment(code):
    frame = pd.read_csv(DATA / f"13_GA_{code}.txt", index_col=0, dtype=str)
    frame.index = frame.index.astype(str)
    return frame.iloc[:, 0].astype(int)


def precinct_weights(points, layer):
    stem = f"ga_2024_gen_{layer}_prec"
    shapes = gpd.read_file(f"zip://{DATA / 'ga_2024_gen_prec.zip'}!{stem}/{stem}.shp")
    joined = points.to_crs(shapes.crs).sjoin(shapes[["geometry"]], predicate="within")
    joined = joined[joined.src == joined.index_right.map(shapes.iloc[:, 5].astype(int))]
    groups = joined.groupby(["index_right", "dst"]).weight
    weights = groups.sum().unstack(fill_value=0)
    counts = groups.size().unstack(fill_value=0)
    weights = weights.where(weights.sum(axis=1) > 0, counts, axis=0)
    weights = weights.div(weights.sum(axis=1), axis=0)
    # Tiny precinct fragments without a block point use the nearest eligible block.
    for i in shapes.index.difference(weights.index):
        pool = points[points.src == int(shapes.iloc[i, 5])]
        center = shapes.geometry.iloc[i].representative_point()
        dst = pool.loc[pool.to_crs(shapes.crs).distance(center).idxmin(), "dst"]
        weights.loc[i, dst] = 1
    result = {}
    for col in shapes.columns[6:-1]:
        district, party = re.fullmatch(r"G(?:CON|SL|SU)(\d+)([A-Z]).*", col).groups()
        key = (int(district), {"D": "dem", "R": "rep"}.get(party, "other"))
        shares = weights.mul(shapes[col], axis=0).sum()
        result[key] = result.get(key, 0) + shares
    return result


def build(blocks, race, year, raw):
    office, scope, layer, old, current, n = race
    contest = "us_house" if layer == "cong" else scope
    rows = raw[raw.office == office].copy()
    rows["src"] = rows.district.astype(int)
    rows["party"] = rows.party.str[:3].str.upper().map({"DEM":"dem","REP":"rep"}).fillna("other")
    direct = rows.groupby(["src", "party"]).votes.sum().unstack(fill_value=0).reindex(columns=PARTIES, fill_value=0)
    assert set(direct.index) == set(range(1, n+1))
    if year == 2022:
        write_results(scope, contest, year, 2022, direct, direct, rows)
        return
    points = blocks.assign(src=assignment(current), dst=assignment(old))
    assert points[["src","dst"]].notna().all().all()
    if year == 2026:
        slug = office.replace(".", "").replace(" ", "_")
        dra = pd.read_csv(DATA / f"dra/2026/GA_2026_{slug}_DRA_blocks.csv", dtype={"GEOID20":str}).set_index("GEOID20")
        assert dra.index.is_unique and set(dra.index) == set(points.index)
        votes = points.join(dra).rename(columns={"D":"dem","R":"rep"})
        votes["other"] = votes.Tot - votes.dem - votes.rep
        assert (votes.other >= 0).all()
        cross = votes.groupby(["src","dst"])[PARTIES].sum()
    else:
        weights = precinct_weights(points, layer)
        cross = points.groupby(["src","dst"]).size().to_frame("count")
        for party in PARTIES:
            cross[party] = 0
            for src, total in direct[party].items():
                if total:
                    w = weights[src, party].reindex(cross.loc[src].index, fill_value=0)
                    cross.loc[src, party] = rounded(w, total)
        cross = cross[PARTIES]
    pd.testing.assert_frame_equal(cross.groupby(level=0).sum(), direct, check_names=False, check_dtype=False)
    write_results(scope, contest, year, 2022, cross.groupby(level=1).sum(), direct, rows, cross)
    write_results(scope, contest, year, 2024, direct, direct, rows)


def write_results(scope, contest, year, lines, table, direct, rows, cross=None):
    assert len(table) == len(direct)
    estimated = cross is not None
    # cross includes zero-vote block pairs. Require a one-to-one match in both directions.
    identical = {}
    if estimated:
        pairs = cross.index.to_frame(index=False)
        matches = pairs[~pairs.src.duplicated(False) & ~pairs.dst.duplicated(False)]
        identical = dict(zip(matches.dst, matches.src))
    output = {}
    for district, counts in table.iterrows():
        d, r, o = map(int, counts)
        total = d+r+o
        row = dict(dem_votes=d, rep_votes=r, other_votes=o, total_votes=total,
                   margin_pct=100*(r-d)/total if total else 0)
        if estimated and district not in identical:
            contributions = cross.xs(district, level=1)
            sources = contributions.index[contributions.sum(axis=1)>0].tolist()
            row.update(source_districts=sources, dem_candidate="Democratic", rep_candidate="Republican",
                       uncontested_sources=[s for s in sources if min(direct.loc[s, ["dem","rep"]]) == 0])
            if scope == "congressional":
                by_source = contributions.sum(axis=1)
                primary = int(by_source.idxmax())
                if by_source[primary] > total / 2:
                    row["primary_district"] = primary
                    row["primary_votes"] = int(by_source[primary])
                    for party in PARTIES[:2]:
                        names = rows[(rows.src == primary) & (rows.party == party)].groupby("candidate").votes.sum()
                        if len(names):
                            row[party+"_candidate"] = re.sub(r"\s*\(I\)$", "", names.idxmax())
        else:
            source = identical.get(district, district)
            if estimated:
                assert counts.tolist() == direct.loc[source].tolist()
                row.update(reported_district=int(source))
            for party in PARTIES[:2]:
                names = rows[(rows.src == source) & (rows.party == party)].groupby("candidate").votes.sum()
                row[party+"_candidate"] = names.idxmax() if len(names) else ""
            row["winner"], row["winner_party"] = ("Democratic","DEM") if d>r else ("Republican","REP")
        output[str(district)] = row
    folder = DATA / f"district_contests_{lines}"
    file = f"{scope}_{contest}_{year}.json"
    meta = dict(scope=scope, contest_type=contest, year=year, district_lines_year=lines,
                status="mixed" if estimated else "reported",
                source=("2026 DRA blocks" if year==2026 else "2024 RDH precinct splits weighted by block CVAP") if estimated else ("Data/export-2022NovGen.json" if year == 2022 else "Georgia precinct returns"),
                generated_by="scripts/build_district_races.py")
    if estimated:
        meta.update(reported_districts=len(identical), estimated_districts=len(table)-len(identical))
        meta["source"] = "Georgia precinct returns for identical boundaries, otherwise " + meta["source"]
    payload = dict(meta=meta, general=dict(results=output))
    (folder/file).write_text(json.dumps(payload, indent=2)+"\n", encoding="utf8")
    entry = dict(meta, file=file, rows=len(table), districts=len(table), major_party_contested=True,
                 total_votes=int(table.sum().sum()), **{p+"_total":int(table[p].sum()) for p in PARTIES})
    update_manifest(folder/"manifest.json", [entry])
    print(lines, file, entry["total_votes"], flush=True)


def build_2022_races():
    source = json.loads((DATA / "export-2022NovGen.json").read_text(encoding="utf-8-sig"))
    rows = []
    for item in source["results"]["ballotItems"]:
        match = re.match(r"^(US House|State House|State Senate)(?: of Representatives)?(?: - District| Dist) (\d+)\b", item["name"])
        if not match:
            continue
        for option in item["ballotOptions"]:
            name = re.sub(r"(?: \((?:I|Rep|Dem)\))+$", "", option["name"]).replace('""', '"')
            rows.append(dict(office=match[1].replace("US House", "U.S. House"), district=int(match[2]), candidate=name,
                             party=option["politicalParty"], votes=option["voteCount"]))
    raw = pd.DataFrame(rows)
    for race in RACES:
        build(None, race, 2022, raw)


if __name__ == "__main__":
    build_2022_races()
    b = load_blocks().set_index("GEOID20")
    blocks = gpd.GeoDataFrame(b, geometry=gpd.points_from_xy(b.lon,b.lat), crs=4326)
    for year, file in [(2026,"20261103__ga__general__precinct.csv"), (2024,"20241105__ga__general__precinct-level.csv")]:
        raw = pd.read_csv(DATA/file, low_memory=False).rename(columns={"total_votes":"votes"})
        for race in RACES:
            build(blocks, race, year, raw)
