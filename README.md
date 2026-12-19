# Peach State Pulse (2000-2026)

Interactive Georgia elections atlas focused on county, precinct, congressional, and legislative results with trend-aware summaries and weighted district overlays.

This repository is deployed as a static GitHub Pages site. This README intentionally documents data, methodology, and maintenance only, and omits local startup/run instructions.

## Project Overview

Peach State Pulse is a single-page map application (`index.html`) that loads precomputed result slices and boundary data from `Data/`.

Core capabilities:

- County, congressional, state house, and state senate map views.
- Precinct overlay with polygon rendering at higher zoom and centroid fallback behavior for interaction.
- Visualization modes:
  - Margins
  - Winners
  - Shift (change vs nearest prior cycle for the same contest)
  - Flips (party control change vs nearest prior cycle)
- Context panels that show:
  - Statewide race summary for selected contest/year
  - Focused geography summary
  - Historical trend cards with consistent margin math
- Click-to-zoom interaction for county and district geographies.

UI notes:

- County hover tooltip follows the NCMap layout pattern (desktop-collapsed quickline, mobile compact → expandable details). The Close button only appears when a tooltip is pinned.
- District hover tooltips keep the original rendering system/hooks but use a more legible hierarchy and compact chips. District result bars retain a visible 50% marker.
- Tooltips can be pinned so you can pan/zoom without losing the hovered summary.
- A source badge indicates how precinct results were matched (VTD20-derived join vs fallback matching).
- Precinct centroids log match stats to the console when the overlay is active (total/matched-by-norm/id/fallback/unmatched) to help validate coverage.
- Map overlays (county/district/precinct layers) are inserted below basemap symbol layers so town/place labels remain readable and consistent.

## Precinct display names

The precinct overlay uses `Data/precinct_friendly_names_latest.json` for readable, county-scoped labels. A verified church affiliation in a friendly label (PCA, PCUSA, EPC, OPC, ECO, or Evangel Presbytery) takes precedence over an older venue name embedded in the map geometry. The app cache-busts this lookup so published label changes appear without changing precinct IDs, boundaries, or election-result joins.

## Geographic Layers

Primary boundaries in use:

- Counties: `Data/tl_2020_13_county20.geojson`
- Precinct/VTD base: `Data/tl_2020_13_vtd20.geojson`
- Precinct overlay polygons: `Data/Voting_Precincts.geojson`
- Precinct centroids: `Data/precinct_centroids.geojson`
- Congressional (CD118 reference): `Data/tl_2022_13_cd118.geojson`
- State House (2022 geometry): `Data/tl_2022_13_sldl.geojson`
- State Senate (2022 geometry): `Data/tl_2022_13_sldu.geojson`

Supporting metadata:

- Congressional district info: `Data/ga_congressional_districts.csv`
- State House district info: `Data/ga_state_house_districts.csv`
- State Senate district info: `Data/ga_state_senate_districts.csv`
- District descriptions: `Data/ga_district_descriptions.json`
- County demographics summary (optional): `Data/ga_county_demographics.json`
- County population estimates (CO-EST, 2020-2025): `Data/CO-EST2025-POP-13.csv`

## Election Coverage

- Time window in app experience: 2000 through 2026 (contest-dependent coverage).
- County/statewide slices: generated from OpenElections-style GA CSV exports.
- Precinct-keyed derived slices: VTD20-keyed outputs (modern join keys) for years where precinct-level source data is available.
- District overlays: produced by reallocating precinct results into district lines using weighted crosswalks.

Not every contest exists in every year/scope. Availability is controlled by manifest files and source data completeness.

## Data Products

### 1) County/Statewide Contest Slices

- Manifest: `Data/contests/manifest.json`
- Files: `Data/contests/<contest_type>_<year>.json`
- Primary builder: `build_ga_election_data.py`

Each file contains county-level rows with fields such as:

- `county`
- `dem_votes`
- `rep_votes`
- `other_votes`
- `total_votes`
- `dem_candidate`
- `rep_candidate`
- `margin`
- `margin_pct`
- `winner`
- `color`

### 2) District Contest Slices

- Manifests: `Data/district_contests_2022/manifest.json`, `Data/district_contests_2024/manifest.json`
- Files: `Data/district_contests_<lines-year>/<scope>_<contest_type>_<year>.json`
- Primary builder: `scripts/build_district_contests_from_derived_vtd20.py` (`--lines-year` 2022 or 2024)
- For years with incomplete precinct-to-VTD joins, use `--reconcile-county-totals`. It constrains each county to the canonical totals in `Data/contests`, preserving the mapped within-county district distribution. A VTD20 turnout file can supply district weights only when an entire county is otherwise unmatched.

Scopes:

- `congressional`
- `state_house`
- `state_senate`

Each file contains:

- `meta` (source, year, coverage, matched vote totals, input files)
- `general.results` keyed by district number

### 3) Derived Precinct/VTD20 Contest Slices

- Year manifest: `Data/derived_vtd20/<year>/contests/manifest.json`
- Files: `Data/derived_vtd20/<year>/contests/vtd20/*.json`
- Primary pipeline:
  - `scripts/batch_build_vtd20_years.py`
  - `scripts/build_vtd20_crosswalk.py`
  - `scripts/build_vtd10_key_to_vtd20_keymap.py` (pre-2020 support)
  - `scripts/build_contest_jsons.py`

File shape (high level):

- Top-level metadata: `office`, `district`, `level`, `keys`
- `results`: object keyed by VTD20 join key (typically `GEOID20` / `id`)
  - vote totals: `total_votes`, `dem_votes`, `rep_votes`, `other_votes`
  - winner fields: `winner_candidate`, `winner_party`, `winner_votes`, `margin_votes`

### 4) Precinct-to-District Crosswalks

- `Data/crosswalks/precinct_to_cd118.csv`
- `Data/crosswalks/precinct_to_2022_state_house.csv`
- `Data/crosswalks/precinct_to_2024_state_house.csv`
- `Data/crosswalks/precinct_to_2022_state_senate.csv`
- `Data/crosswalks/precinct_to_2024_state_senate.csv`

Primary builder:

- `scripts/build_precinct_district_crosswalks_from_blockassign.py`

## Selected County Popup Analysis

When a county is selected, the top-right selected popup (vote counter) includes three county-level analysis sections that are computed from data already in this repo (no external fetches):

- **Trajectory Snapshot**: labels the county’s electoral direction using the selected year result, shift since 2020, long-run shift, flip history, and streaks (contest-specific).
- **Census Check**: compares post-2020 population change (CO-EST) against the county’s vote movement to label reinforcement / realignment pressure / mixed / limited change.
- **County Census Insight**: a short, Georgia-specific plain-English growth context sentence (Atlanta core/suburban/exurban, Black Belt rural, regional metros, etc.) without claiming causation.

Georgia-specific context is assigned via a lightweight county-type classifier inside `index.html` (name-driven buckets with optional demographic refinement when available).

## Methodology

### Precinct Join Strategy

The app prioritizes stable ID-based joins and then uses normalized fallback matching only when necessary.

- Preferred key for precinct detail: VTD20 `GEOID20`/`id` (stable geography identifier).
- Supplemental key support for older years can bridge VTD10-era naming to VTD20 keys.
- Normalized county+precinct matching is used as fallback for records with inconsistent naming.

### Precinct Rendering and Centroids

Precinct interaction uses a mix of polygons and centroids:

- `Data/Voting_Precincts.geojson` provides higher-zoom precinct polygons for rendering.
- `Data/precinct_centroids.geojson` provides point features used for fast hit-testing and as a fallback when polygons are suppressed.
- Centroids are intended to be *visually inside* their polygons (not just mathematical centroids), improving hover/click behavior for thin/concave shapes.

### Overlay Allocation Strategy

District overlays are weighted reallocations, not winner-take-all assignment.

- Crosswalk rows contain `precinct_key`, `district_num`, and `area_weight`.
- A precinct can contribute votes fractionally to multiple districts.
- Production crosswalks use official block-equivalency assignments weighted by block-level CVAP; geometry overlap remains the builder's default fallback unless `--from-equivalencies` is requested.
- The six `Data/13_GA_{CD118,CD119,SLDL22,SLDL24,SLDU22,SLDU24}.txt` Census block-equivalency files provide authoritative block-to-plan assignments. `--from-equivalencies` combines them with block-level `CVAP_TOT24` from `Data/ga_cvap_2024_2020_b_csv.zip`; it never uses land area as a proxy for voters.
- County reconciliation uses integer largest-remainder allocation, so published district totals conserve the exact statewide Democratic, Republican, other, and total vote counts.
- After a full district rebuild, run `scripts/repair_2024_state_house_president.py`. Its direct 2024 SOS House/Senate/Congressional district vote buckets supersede modeled crosswalk allocation for the 2024 presidential slices; it also maintains the corresponding 2022-lines remaps.
- Then run `scripts/repair_2022_district_buckets.py`. It uses same-election SOS congressional, State House, and State Senate ballot buckets to repair every 2022 general-election statewide overlay in the 2022-lines archive. Older election buckets are not reused because their district labels refer to superseded maps.
- In Georgia's multi-candidate 2020 U.S. Senate contests, the Democratic and Republican buckets represent the eventual runoff nominees; every other candidate is included in `other`.

### Modern-Line Reference

District visualizations are aligned to modern district references used by the map:

- Congressional: CD118
- Legislative overlays: 2024-targeted house/senate crosswalk outputs

This supports consistent longitudinal comparison but means historical results are interpreted on modern line systems.

## Precision and Display Policy

To prevent visible 0.01-point drift between displayed shares and displayed lead:

- Candidate shares are rounded to two decimals for display.
- Signed and absolute margin labels are derived from those rounded shares.
- Focus cards and "Trend at a glance" use the same rounded-share basis.
- Color bins still map from margin magnitude categories for visual comparability.

Relevant app functions in `index.html`:

- `roundedVoteSharePct(...)`
- `roundedSignedMarginPctValue(...)`
- `roundedMarginPctValue(...)`
- `focusLeadMarginLabel(...)`
- `winnerMarginLabelShort(...)`

Recent display consistency update:

- County and statewide winner-call margin labels now always include a trailing `%` when showing margin percentage text.
- County shift-mode labels now always include a trailing `%`.

## Candidate Label and Party Normalization

Normalization logic exists in both county/statewide and contest-build pipelines.

Key behavior:

- Party tokens normalize to major buckets (`D`/`R`/other variants).
- Legacy incumbent-coded party fields like `IR`, `RI`, `ID`, `DI` are normalized.
- Candidate names are converted from all-caps source forms to regular case where needed.
- Incumbent marker `(I)` (and legacy `(R*)`) is rewritten as a trailing `*` in JSON candidate labels (e.g. `Jane Doe (I)` → `Jane Doe*`).

Primary normalization locations:

- `build_ga_election_data.py`
- `scripts/build_contest_jsons.py`

## Repository Layout

- `index.html`: complete front-end application, map logic, UI, and data loading.
- `Data/`: source CSV/GeoJSON assets and generated JSON/crosswalk outputs.

## County Population Estimates (CO-EST)

The app loads county population estimates from `Data/CO-EST2025-POP-13.csv`.

This repo keeps that file in a normalized, analysis-friendly format:

- Columns: `county_name, county_norm, base_2020, population_2020..population_2025, change_2020_2025, change_2020_2025_pct, change_2024_2025, change_2024_2025_pct`
- `change_2020_2025_pct` is computed from `population_2020` → `population_2025`
- `change_2024_2025_pct` is computed from `population_2024` → `population_2025`

Note: the in-app parser is resilient and can also read the original Census export shape (header rows + dotted county lines), but the cleaned format is preferred for maintenance.

## County Demographics Source

County demographic summaries in `Data/ga_county_demographics.json` are aggregated from the repository's DRA Georgia VTD tabblock dataset:

- Race/ethnicity shares: `T_20_CENS` (2020 Census total population fields)
- VAP totals: `V_20_VAP` (2020 voting-age population fields)

This keeps the county demographic panel self-contained and consistent with the other DRA-backed demographic assets already used elsewhere in the project.
- `scripts/`: data prep and transformation scripts.
- `build_ga_election_data.py`: top-level statewide/county contest builder.
- Utility scripts in root:
  - `convert_to_openelections.py`
  - `download_precinct_years.py`
  - `inspect_excel.py`
  - `shp_to_geojson.py`

## Data Lineage (High Level)

1. Raw election CSVs are ingested from `Data/` (county and precinct variants by year).
2. County/statewide contest slices are built into `Data/contests`.
3. Precinct files are mapped to VTD20 keys and emitted into `Data/derived_vtd20/<year>/contests`.
4. Precinct-to-district weighted crosswalk CSVs are produced in `Data/crosswalks`.
5. District contest slices are aggregated into `Data/district_contests_2022` / `Data/district_contests_2024` from derived VTD20 outputs (by lines vintage).
6. The front-end loads manifests and slices dynamically based on selected contest/year/view mode.

For the preliminary 2026 general election, `scripts/convert_enhanced_voting_json_to_openelections.py`
converts the Georgia SOS Enhanced Voting export and preserves precinct IDs in a separate lookup.
`scripts/build_2026_district_aggregates.py` allocates statewide contests to the directly reported
2026 congressional and legislative districts, then produces 2022-lines congressional, State House,
and State Senate versions using the repository's constrained old-lines remap weights.

### 2024 and 2026 district races

The Eleventh Circuit [dismissed the appeals over Georgia's remedial maps](https://doitforthecaselaw.com/decisions/eleventh-circuit-24-10231/) as moot. Georgia could use the 2022 lines again in 2028 if those maps can lawfully be implemented by the statutory deadline. The 2028 boundaries remain unsettled.

The atlas puts both election cycles on the same boundaries so readers can compare partisan margins and see which districts might be competitive if the 2022 lines return. Congress, State House and State Senate open on **2022 Lines**. Districts with identical boundaries show reported results. Changed districts show partisan estimates. Select **2024 Lines** to see all races as voters saw them.

Run `python scripts/build_district_races.py` after the general district builders. It reads the precinct returns for U.S. House, State House and State Senate and writes both district vintages. The 2024 lines show reported vote totals grouped by the district on the ballot.

The 2022 lines show estimates of votes by party. In 2026 the builder joins the three local DRA files in `Data/dra/2026` to Census block assignments for both plans. Regenerate those files with `python scripts/build_2026_dra_block_csvs.py` if needed. For 2024 it uses the district-specific RDH precinct layers in `Data/ga_2024_gen_prec.zip`. Within each precinct fragment, eligible block points are weighted by citizen voting-age population, falling back to block counts or the nearest eligible block. The resulting party shares are scaled to reported party totals in each original district and rounded by largest remainder.

The builder checks party totals against the precinct returns in each original district. A reconstructed district can include several races or areas where a major party fielded no candidate. The estimates describe ballots cast and cannot establish who would have won under different boundaries.

## Validation and QA Focus

Recommended checks during data refreshes:

- Manifest integrity:
  - `Data/contests/manifest.json` references existing files.
  - `Data/district_contests_2022/manifest.json` and `Data/district_contests_2024/manifest.json` reference existing files.
- Spot-check derived VTD20 manifests:
  - `Data/derived_vtd20/<year>/contests/manifest.json` should only reference files that exist in `Data/derived_vtd20/<year>/contests/vtd20/`.
- Join coverage:
  - Use `scripts/check_join_coverage.py` to compare geometry keys vs results keys for targeted contests.
- Vote conservation:
  - Confirm district-reallocated totals match the canonical statewide Democratic, Republican, other, and total vote counts exactly when county reconciliation is enabled.
- Overlay spot checks:
  - Manually verify metro Atlanta and coastal/north Georgia district boundaries against known patterns.
- Precision consistency:
  - Validate displayed shares and lead labels are internally consistent in county, statewide, and trend cards.

## Known Constraints and Caveats

- Historical races are viewed through modern boundary references for district overlays.
- Some source files include non-geographic buckets (for example absentee/provisional-style records) that may count in totals but not map cleanly to a polygon.
- Precinct naming variability across years/files can still produce edge-case fallback mismatches.
- Contest availability by year depends on source completeness and may vary by office/scope.

## Maintenance Guide (No Runtime Steps)

When updating the project for new source files or corrected joins:

1. Normalize/prepare boundary inputs and precinct geometry products.
2. Rebuild county/statewide contest slices.
3. Rebuild VTD20-derived precinct contest slices for affected years/offices.
4. Rebuild precinct-to-district crosswalks if boundary assumptions changed.
5. Rebuild district contest slices from updated derived VTD20 outputs.
6. Validate manifest entries, join coverage, and representative county/district spot checks.
7. Commit regenerated artifacts and script changes together so provenance is clear.

## Deployment Note

GitHub Pages serves this project as static assets. Deployment/runtime hosting is handled by Pages, so this README deliberately excludes local run instructions.

## Basemap Notes

This app uses Mapbox Light (`mapbox://styles/mapbox/light-v11`) and matches the NCMap basemap runtime settings:

- Mapbox telemetry is disabled (to reduce ad-blocker console noise).
- `preserveDrawingBuffer: true` and `performanceMetricsCollection: false` are set on the map instance.

## CVAP data attribution

Citizen Voting Age Population (CVAP) totals use the U.S. Census Bureau's 2020-2024 American Community Survey five-year CVAP Special Tabulation. Precinct and legacy-boundary aggregates use the Redistricting Data Hub's **2024 CVAP Data Disaggregated to 2020 Census Blocks**.

- Census source: https://www.census.gov/programs-surveys/decennial-census/about/voting-rights/cvap/2020-2024-CVAP.html
- Block-level source and processing: https://redistrictingdatahub.org/

Credit: **U.S. Census Bureau; Redistricting Data Hub.**

## Legend layout (September 2026)

The map key now uses the same expandable, scrollable category-row layout as Margin Categories for Winners, Flips, Shift, and Demographics. Each row pairs a named category with its map color and a short range or interpretation. Population Change uses the same layout where that mode is available.

Shift retains its 15-step diverging spectrum and separates Democratic and Republican movement at 0.5, 1, 5, 10, 15, 20, and 25 percentage points. Movement below 0.5 points is near-white; the 25-point-and-higher category is named **Extreme**. The blue/orange colorblind palette follows the same directional bins.

## Change history

See [CHANGELOG.md](CHANGELOG.md) for dated interface and data updates.
