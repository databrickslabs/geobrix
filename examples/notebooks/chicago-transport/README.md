# Chicago Transport

A notebook series on where trucks park and electric vehicles charge in Chicago and a 250-mile ring around it. It uses [GeoBrix](https://databrickslabs.github.io/geobrix/) and the Databricks built-in H3, ST, vector search and Lakebase features.

The series builds one inventory of truck stops, truck parking, rest areas, charging sites, fuel and warehouses from public sources that you fetch yourself. It resolves the same site seen by several providers into one, first by brute force and then with the search engines Databricks ships, and measures each engine against the exact search. It then gives every charging site the facts the Department of Energy lists for it, looks at 50 DC fast-charging sites in aerial imagery, and puts measured numbers on four inputs of a simulation: how full truck parking is by hour of the week, how long a car waits at a charger, how many trucks and cars set out from where, and what a winter storm does hour by hour. Another notebook builds the road network the simulation drives on. It adds the turns, the travel time from each origin cell to its sites, and pgRouting in Lakebase.

![Overview: config_nb, notebooks 01 to 03 resolve the sites, notebooks 06 and 07 read them, and notebook 08 builds the road network.](https://raw.githubusercontent.com/databrickslabs/geobrix/main/resources/images/diagrams/chicago-transport/chicago-transport-overview.png)

> **Requires GeoBrix 0.6.2 or newer.** `config_nb` installs the environment 6 wheel from the v0.6.2 GitHub release. To install it another way, see the [installation page](https://databrickslabs.github.io/geobrix/docs/installation).

> **Data sources.** Every source is public, and you fetch it yourself into your own Unity Catalog schema and Volume. The folder holds no data files. Notebook outputs show small samples and aggregates, each with its credit line.
>
> - **Overture Maps** places and parking areas are CDLA-Permissive-2.0, Apache-2.0 or CC0 by source dataset. The parking areas come from OpenStreetMap.
> - **OpenStreetMap**, through Overpass, is ODbL, credit "© OpenStreetMap contributors". Anything derived from OpenStreetMap data stays in your schema.
> - **All the Places** store locations are CC0.
> - **NTAD Truck Stop Parking**, from the U.S. Department of Transportation, has no use restriction.
> - **State TPIMS truck parking feeds** (Illinois, Indiana, Kentucky and Minnesota) state no licence. The series cites them and does not republish them.
> - **AFDC**, the Department of Energy's Alternative Fuels Data Center, allows any purpose; the series credits it.
> - **City of Chicago** business licences, height and weight limits and ride-hail trips come with the City's terms and a disclaimer that the series prints where the data appears.
> - **CMAP**, the Chicago Metropolitan Agency for Planning, publishes its travel demand model. You download the 3.2 GB archive yourself and credit CMAP. Its truck and visitor tables derive from data that CMAP bought, so the series never republishes them.
> - **FAF5**, **LODES**, the **American Community Survey** and **HPMS** are federal data. See each provider's terms.
> - **NAIP** imagery is public domain, with credit to the USDA Farm Service Agency.
> - **HRRR** weather is NOAA open data, with credit to NOAA.
> - **Esri World Gray Canvas** is the basemap of the static maps. Each map prints the credit that the tile provider supplies, "Tiles (C) Esri -- Esri, DeLorme, NAVTEQ".
>
> `config_nb` carries the credit line each source needs, and every map and figure prints the lines of the sources it shows.

---

<!-- BEGIN GENERATED what-this-shows -->
## What this shows

### Capabilities

- [Maps in notebooks with VizX: rasters, vectors, grids, PMTiles and point clouds](https://databrickslabs.github.io/geobrix/docs/api/vizx): 5 Python helpers.
- [Find and download imagery and open datasets: STAC, NASA Earthdata and the sample downloaders](https://databrickslabs.github.io/geobrix/docs/api/stac): 3 Python helpers.
- [Raster tiles, large rasters, virtual tiles and raster I/O helpers](https://databrickslabs.github.io/geobrix/docs/api/tile-structure): 3 functions.
- [Read and write raster file formats: GeoTIFF, COG, NetCDF, EXIF and LiDAR](https://databrickslabs.github.io/geobrix/docs/readers): 1 format.
- [Process rasters in SQL and Python: clip, resample, reproject, filter and combine](https://databrickslabs.github.io/geobrix/docs/api/raster-functions): 1 function.
- [Rasters onto grids: H3, BNG, Quadbin and custom grid cells](https://databrickslabs.github.io/geobrix/docs/api/grid-raster-tessellation): 1 function.
- [Read and write vector file formats: Shapefile, GeoPackage, File GDB and GeoJSON](https://databrickslabs.github.io/geobrix/docs/readers/vector): 1 format.

### Functions called

5 functions, by SQL name. The Python API drops the `gbx_` prefix.

`gbx_rst_clip`, `gbx_rst_fromfile`, `gbx_rst_h3_rastertogridavg`, `gbx_rst_height`, `gbx_rst_width`

Python helpers: `sample.ArcGisFeatureDownloader`, `sample.NaipDownloader`, `sample.OvertureClient`, `vizx.cells_as_gdf`, `vizx.grid_layer`, `vizx.plot_interactive`, `vizx.plot_tile`, `vizx.vector_layer`.

### Formats

[`raster_gbx`](https://databrickslabs.github.io/geobrix/docs/readers/raster), [`shapefile_gbx`](https://databrickslabs.github.io/geobrix/docs/readers/shapefile)

### Compute and products

- Compute: Serverless environment 6, with no JAR. Notebook 03 also uses a Lakebase project and an AI Search endpoint.
- Products: Unity Catalog, Lakebase, AI Search, Model Serving

### How to run

1. Import the whole folder into a Databricks workspace; the notebooks import the `chicago/` package beside them.
2. Set `catalog_name` and `schema_name` in `config_nb`, and check that the Volume `data` exists.
3. Run the notebooks in numeric order. Each starts with `%run ./config_nb`.
4. Label the audit pairs of notebook 02 with the labeller, or go on with the silver labels.

Tested with GeoBrix 0.6.1.
<!-- END GENERATED what-this-shows -->

## Notebooks at a glance

Each notebook says what it needs from the one before. `config_nb` holds the shared settings and helpers; every notebook pulls it in with `%run`, and you do not run it on its own.

### 01 — Land the providers

![Notebook 01 — provider files → bronze tables → poi_std](https://raw.githubusercontent.com/databrickslabs/geobrix/main/resources/images/diagrams/chicago-transport/chicago-transport-01.png)

- **Seven providers, one Volume.** Overture places, All the Places, OpenStreetMap, NTAD, the four state TPIMS feeds, AFDC and the City's business licences each land in a `poi_bronze_<provider>` table, and `provider_fetches` records every file. A re-run reads what exists and fetches nothing; `FORCE_REBUILD = True` fetches and rebuilds everything.
- **Fetched sizes.** Overture is 2,810,086 places (588.9 MB) of which 35,106 map to a family. The notebook also lands 264,254 Overture parking areas, 8,946 AFDC stations, 288 NTAD sites and the City's 1,808 height and weight limits (`chicago_height_limits`, kept for the road network).
- **One standard table.** `poi_std` holds 45,067 records inside the ring, each with a `category_family`, name, brand and address keys, a point, H3 cells at resolutions 9 and 15, a ring zone, a stated capacity where the source carries one, and a unit-length embedding of 1,024 dimensions.
- **Records by provider.** Overture 28,169, OpenStreetMap 6,583, AFDC 6,643, All the Places 2,510, the City's licences 852, NTAD 240 and TPIMS 70.
- **Stated capacity.** NTAD states 7,203 spaces at 240 sites, TPIMS 2,617 at 51, and AFDC 20,041 ports at 6,643 stations.
- **A ring map and the credit lines.** The map draws every record by provider, with the credit of each source and the City's disclaimer under it.

### 02 — Brute-force resolution

![Notebook 02 — poi_std → candidate pairs → scores → audit → links and entities](https://raw.githubusercontent.com/databrickslabs/geobrix/main/resources/images/diagrams/chicago-transport/chicago-transport-02.png)

- **Block.** Two rules pair records of two providers in one family. They are H3 neighbours and the ten nearest records of every other provider (the product's `APPROX NEAREST` join). The result is 1,062,322 candidate pairs, with 32 s for the nearest-neighbour join.
- **Score.** Each pair gets a distance, name, embedding, brand and house-number score and a weighted sum. Scoring all the pairs takes 18 s.
- **Calibrate on labelled pairs.** `t_hi` and `t_lo` come from your labelled pairs and are measured on pairs the thresholds never saw, with bootstrap intervals. Until you label the 200 audit pairs, the notebook uses silver labels (keys two sources share) and says so.
- **On silver labels every quality number checks that the pipeline runs end to end. None of it is a result.**
- **Audit run.** 200 labelled pairs (82 matches), 140 to calibrate and 60 held out, and 20 of 20 pairs that got the same label twice. The thresholds are calibrated on all 140 calibration pairs: 0.495 pooled, 0.460 for the truck families and 0.488 for charging stations.
- **Why not after the veto.** On the pairs the road veto leaves, the calibration holds 59 matches and 3 non-matches. The pooled threshold then falls to 0.334, the lowest-scoring match. A set that small cannot set a threshold.
- **Road veto.** A public road between two records rules them out as one place. The notebook tests the 44,843 pairs within 1,000 m against 3,197,879 Overture road segments of the ring. It rules out 2 of the 82 labelled matches and catches 110 of the 117 non-matches.
- **The margin.** The sweep is flat from 5 m to 50 m: the same 2 matches are ruled out at every margin. The 15 m comes from a range of 15 to 20 m set before the sweep, not from the labels.
- **A known limit.** Tunnels, roads on a lower level and roads under a bridge count as crossings. Grade separation is not modelled.
- **Links.** Every pair at or above its family threshold that no road separates and that lies within 1,000 m is a link. Of the 22,190 pairs above the thresholds that no road separates, 13,492 are more than 1,000 m apart, at a median of 5,493 m. So the span is part of the rule.
- **Entities.** There are 8,698 links and 39,705 entities for 45,067 records. 2,943 entities have two or more providers, and the largest has 16 records. The guard that cuts chains wider than 1,000 m cut nothing.
- **Held-out pairs (60, 21 matches).** The rule has an F1 of 0.950 (0.86 to 1.00) and a recall of 0.90. Its precision is 1.00, with an exact interval of 0.83 to 1.00. Mutual best, the earlier rule, has 0.727 (0.54 to 0.87) and a recall of 0.57.
- **How far to trust it.** The held-out pairs were also used to choose the link rule, the calibration order and the margin. The 0.950 is the best of the options tried on them, so it is optimistic.
- **Gaps of one pair.** The veto's gain is one non-match on 60 pairs: the F1 is 0.950 with it and 0.927 without it, and the intervals overlap. The thresholds calibrated after the veto differ on 5 pairs (an F1 of 0.889, a precision of 0.83).
- **Did blocking lose matches?** The exhaustive search finds 12,482 pairs within 3 km that score at least `t_hi`. The two rules keep about 90% of them and skip about 98.6% of the 73,520,377 possible pairs.

### 03 — Resolve sites with the search engines

![Notebook 03 — poi_std → poi_serve → search engines → judge → sites](https://raw.githubusercontent.com/databrickslabs/geobrix/main/resources/images/diagrams/chicago-transport/chicago-transport-03.png)

- **Same job for every engine.** Each engine returns the ten best partners of a record. The rule of notebook 02 decides: every pair above `t_hi` that no public road separates and that lies within 1,000 m links.
- **The sample.** The engines run on one fixed sample of 1,100 records, which holds the 60 held-out pairs of your labels. The exact search runs all 45,067.
- **Engines measured.** Recall at 10 against the exact search is 0.85 for `APPROX NEAREST` with one join per family and provider. It is 0.56 on the Delta vector index. It is 0.89 for pgvector. It is 0.88 for Postgres with PostGIS, `pg_trgm` and pgvector in one query.
- **Search engines.** Lakebase Search also finds 0.88. AI Search finds 0.88 with a hybrid query and 0.86 with the reranker added, but the reranker makes more links (494 against 476). The notebook does not say whether it helps.
- **The exact search** takes 7 s for 45,067 queries. It keeps ten partners for a record. It misses 7 links that Part 2 finds, all in charging, where a record has 11 to 15 partners above the threshold.
- **F1 on your labels.** Every engine has the same F1 of 0.950 on the 60 held-out pairs (21 matches): precision 1.00 and recall 0.90, the same 19 matches. The held-out pairs do not separate the engines, so read recall at 10 and the latency.
- **How far to trust it.** The held-out pairs also informed the design choices of notebook 02, so the 0.950 is optimistic.
- **Latency is not one measure.** The p50 is 3.9 ms for Lakebase Search, a warm Postgres query by id. For AI Search it is 103 ms for hybrid and 143 ms with the reranker. Each of those is an HTTPS call that sends the text and the vector.
- **AI Search.** The notebook makes the endpoint `chicago-transport-vs` and a Delta Sync index on it when they are missing, and records what it made. The first index on a new endpoint took 1,396 s, about 23 minutes.
- **AI Search cost.** The endpoint bills while it exists. The last cell of the notebook deletes only what the notebook made.
- **What the vector index bought.** The index took 463 s to build in the background. The same global join takes 22 s with it and 26 s without it.
- **The interactive engine.** Postgres hybrid answers one record in a p50 of 2.5 ms and a p95 of 4.9 ms, over 300 queries.
- **The road veto.** On the exact search over all records it takes the links from 9,654 to 8,691. Mutual best finds 5,521.
- **The judge.** `ai_query` asked a Foundation Model endpoint about 16 new pairs in 8 s (228 ms a call), with no failed calls. The rest of its 460 pairs were cached, and the 20 pairs asked again gave the same verdict.
- **The judge's effect.** It lifted 30 pairs to links and rejected 52 of the rule's 8,691, which leaves 8,669 links. No held-out pair is within its reach.
- **Sites.** `sites_resolved` has 39,721 sites for 45,067 records, and 8,222 of them have a lot polygon. 2,929 sites hold records of two or more providers.
- **The point.** It is the anchor's for 31,499 sites, the members' centroid for 8,134 and the centre of a lot cell for 88.
- **Capacity.** `site_capacity_l0` holds the capacity the providers state (10,875 rows). `site_footprint_prior` holds the count a lot of that area would hold, for 6,142 sites.

### 06 — The electric charging sites

![Notebook 06 — sites_resolved + AFDC → ev_sites → growth, freshness, coverage → 50 DC sites on NAIP](https://raw.githubusercontent.com/databrickslabs/geobrix/main/resources/images/diagrams/chicago-transport/chicago-transport-06.png)

- **One row per charging site.** `ev_sites` holds 6,643 AFDC stations (1,822 with DC ports) with their ports at each level, rated power, network, status, dates and flags for OpenStreetMap and Overture. 6,529 are open.
- **Open DC stations.** 1,774 open DC stations hold 7,286 DC ports. 796 of them (45%) have one or two DC ports, and those hold 15% of the DC ports. 1,773 state a rated power and 988 rate 150 kW or more.
- **Growth.** 5,715 of the 6,529 open stations (88%) opened from 2020 on, carrying 6,446 DC ports.
- **What the other sources see.** OpenStreetMap lists 12.7% of the open stations, 39.2% of the open DC stations and 62.8% of their DC ports. Overture lists 12.8%, 21.5% and 23.3%. The shares are lower bounds that depend on the resolution of notebook 03.
- **Leads.** 1,097 resolved charging sites are listed by other sources and not by AFDC. 337 lie within 50 m of an AFDC station, so some are probably the same station.
- **50 DC sites in aerial imagery.** The rule picks the largest open site of each network and deals out the rest, from 39 networks. Each gets a NAIP chip around its AFDC point at 0.60 m (2024 and 2025 images), cut with `gbx_rst_clip`.

### 07 — Grounding the simulation

![Notebook 07 — TPIMS feeds → hour-of-week occupancy; AFDC → charger queues; CMAP, FAF5, LODES, ACS, ride-hail → demand segments; HRRR → weather](https://raw.githubusercontent.com/databrickslabs/geobrix/main/resources/images/diagrams/chicago-transport/chicago-transport-07.png)

- **Truck parking by the hour of the week.** A mixed model fits the occupancy of 50 TPIMS sites (844 cells of four states) and extrapolates it to the truck stops and public parking sites of notebook 03. Leave-one-state-out coverage of the 80% band runs from 62% (Kentucky) to 99% (Illinois), where 80% is aimed for. The profile has 88,368 rows, and 261 of the 1,205 sites are inside the range of the sample sites and get a site row.
- **A short sample.** The readings come from a short grab of the feeds and a poll of 23,058 readings from 2026-12-29 to 2026-12-30, the holiday week. They reach 19 of the 168 hours of the week and no weekend. The profile marks which hours are measured (`in_sample`) and which come from the fixed daily shape.
- **Charger queues.** The Erlang C wait of each of 6,529 open sites comes from its ports and rated power. The median wait at the peak is 1.3 minutes, and 25.3% of the sites wait more than 5 minutes. The utilisation and session length are parameters of `evq.site_params`, not measurements of this region.
- **Demand.** Ten segments (four of trucks, six of electric cars) make 1,883,271 rows of trips a day from an H3 resolution 9 cell to a destination cell, by period of the day. The CMAP travel demand model (a 3.22 GB archive), FAF5, LODES, the American Community Survey and the City's ride-hail trips feed them. CMAP's truck trips across the edge of the region are 2.7 times the FAF5 figure inbound (51,317 against 18,949 a day) and 2.6 times outbound (51,317 against 19,589); the two count different things, and the notebook rescales neither.
- **Weather.** 48 hourly HRRR files (474 MB) of the 2026-01-30 to 01-31 winter storm go to H3 cells of resolution 7: 6,050,160 rows over 126,045 cells, written in 3 min 14 s. A figure sets the 3 km snow depth beside the same field averaged to a 0.25° grid.

### 08 — The road network and routing

![Notebook 08 — Overture roads + FAF5 freeways → two-tier edges and turns → travel times from cell to site → pgRouting in Lakebase](https://raw.githubusercontent.com/databrickslabs/geobrix/main/resources/images/diagrams/chicago-transport/chicago-transport-08.png)

- **Two tiers.** Tier 1 cuts 364,117 Overture road segments of the 40-mile core at their connectors into 855,535 edges. Tier 2 adds the FAF5 freeways outside the core: 28,657 edges, and 48 freeway joins and 17 CMAP points of entry connect the two. The graph has 884,263 edges, 768,873 nodes and 2,312,628 turns.
- **Traffic and trucks.** CMAP's assigned volumes reach 91% of the edges of the classes it carries, and they weight the turns. 29,005 edges (3.4%) are closed to a 14 ft truck: a low bridge, a posted height limit, an Overture access rule, or CMAP's heavy-truck permission. That permission closes DuSable Lake Shore Drive (1.5% allowed) and leaves the Kennedy open (98.6%).
- **Joins are a simplification.** A freeway end of tier 2 joins the nearest freeway of tier 1 by a straight line driven at 30 mph. The 48 such joins have a median of 0.54 km and a longest of 6.8 km. Two points of entry still lie about 30 km from a road: 3638 and 3642.
- **How connected tier 2 is.** FAF5's divided freeways are one-way links that meet only where the data joins them. Read as two-way, 93% of tier 2 is one piece. Driven as they are, 54% is. All 17 points of entry lie in the part that is connected both ways, for trucks too.
- **Assumed free flow.** CMAP gives a peak factor for 7 to 9 am and 4 to 6 pm only. Every other period is free flow at the speed Overture posts or the class default. `tod_speed_factor` holds the factor of CMAP period `p` at index `p - 1`.
- **Travel times.** Each of 8,298 origin cells gets its nearest 20 sites of each class. Of these, 5,406 are car cells and 2,892 truck cells. Times are free flow and the two peaks: 978,030 rows over 5,487 cells and 2,177 sites. A cell more than 500 m from a road node of tier 1 has no rows. That leaves out 3,411 of 8,817 car cells and 723 of 3,615 truck cells. The morning peak takes 1.33 times the free-flow time on average. The run takes 4 min 32 s in 128 tasks.
- **pgRouting in Lakebase.** `pgr_edges` (884,263 edges) syncs to Lakebase in 54 s. A 50 by 50 many-to-many `pgr_dijkstraCost` takes 19 s, against 16 s for the batch routine (scipy Dijkstra), and the 2,500 costs agree exactly.
- **Terms.** Every table of the notebook derives from OpenStreetMap through Overture. So `edges`, `nodes`, `turns`, `tt_cell_site`, `pgr_edges` and its Lakebase copy stay in your schema and project.

### 09a — The simulation inputs and their calibration

- **What it does.** It builds the inputs of the simulation once and fits two numbers to TPIMS together. Part 9 reads both. Run it again when Parts 1 to 8 change.
- **Inputs.** The simulation sees 1,864,987 demand rows for 1,890,366 trips a day and 884,263 road edges. It also reads the load already at the sites, the weather and the general traffic. Every trip gets a shortest path over the real edges: 622,160 paths. The input run 422426354923561 built them in 294 s.
- **Two inventories.** Arms A2 to A4 see 2,175 resolved sites: 503 DC, 1,404 level 2, 175 public parking and 93 truck stops. Arms A0 and A1 see 1,919 records of one source, as that source lists them. Both have 2,596 DC fast ports.
- **Sites left out.** 6,585 sites of the four classes are in neither inventory. A site needs a road node and travel times. It has travel times only if it is among the 20 nearest of its class to some cell of Part 8.
- **Through trucks.** The FAF5 assignment of 2022 counts combination trucks at the links of the 17 points of entry. Where it counts more than the demand crosses, the input run 422426354923561 added 7,002 through trips a day.
- **Trip ends off the graph.** Beyond the 40-mile core the graph keeps only the main roads. 214,089 trips (11.3%) start or end 2 to 25 km from it and take its nearest node. On the ring, 55% of truck trip ends lie more than 2 km off the graph. 29% lie more than 5 km off, and 10% more than 10 km. In the core the median is 0.06 km. Only 1,843 trips (0.1%) have no node within 25 km; they are counted and not simulated.
- **The background.** A TPIMS site carries the mean profile of the other fitting sites of its class, never its own series. The held-out sites are not in that pool.
- **Calibration.** It fits two shares. One is the share of the driving limit a long-haul truck has used at the cordon. The other is the share of the TPIMS profile the truck sites carry. The objective is the sum of the squared gaps of the evening and morning levels at the 31 fitting sites. A coarse grid and a finer one ran 27 days of arm A3, three pairs of them twice with another seed.
- **What the fit pins.** Over the fitting sites the background averages to nearly TPIMS's own level. So the load share, pinned at 1.00, mostly says that the simulated trucks add a few points at the TPIMS sites.
- **The band.** Twice the seed spread of the objective, 0.00127, is the threshold. On the straight-line profile every cordon share from 0.01 to 0.20 fits within it; 0.40 and 0.60 fit worse. The true upper edge lies between 0.20 and 0.40. The lower end, 0.01, is the grid's floor, not a bound of TPIMS. FAF5 gives 0.38, which TPIMS rejects.
- **The fit keeps 0.20**, the upper end of the band, at a load share of 1.00. There the simulation is 5.7 points above TPIMS in the evening and 1.4 in the morning. So the truck results of Part 9 are an upper bound over the cordon share, not over anything else.
- **Held out.** At the 19 held-out sites the test reaches a correlation of 0.52, below the 0.57 of the fitting sites' mean profile. The run as simulated there reaches 0.39.
- **Runtime.** With the inputs stored the notebook took 133 minutes (run 594913871135483). The coarse grid took 79 minutes and the finer grid 52, in waves of five. A day at a cordon share of 0.4 or 0.6 took about twice as long as one at 0.1 or 0.2. It stops more trucks, and more of them search the whole graph for a new path.
- **Memory.** A finished day held at most 2,180 MB in its task. One task was lost at about 2,300 MB in a wave of five and ran again with the same seed. The limit is the size of one task, not how many run at once.

### 09 — The simulation

- **What it does.** Trucks and electric cars drive the road network for a day, 810,393 trips, and choose a place to stop. Five arms differ in what the driver sees and how the driver chooses. A0 and A2 go to the nearest site. A1 and A3 choose by detour and wait, and hold a place on the way. A4 is the best assignment of all drivers who need a site at once.
- **Calibration.** It reads the fit of Part 9a and prints where it came from. It refuses a fit of other inputs, code or run parameters. It runs the five arms at both ends of the cordon band, 0.20 and 0.01. `SIM_SIZE = "full"` runs the replicates that give intervals, and fits the calibration again.
- **Runtime.** With the inputs and the calibration stored it took 56 minutes (run 35730455086027). The 13 runs go out in three waves of five and take 52 minutes. A task held at most 2,194 MB.
- **Served.** Every arm serves 91% to 95% of the needs inside the travel-time table.
- **Choosing by cost.** On the resolved inventory (A2 to A3) the mean wait of the served falls from 15.2 to 0.3 minutes. The 95th percentile falls from 85 to zero. The mean time to a place, unserved needs included, falls from 23 to 8 minutes. Overflow falls by 912 vehicles, from 3,139 to 2,227.
- **Overflow means no free place.** In A3, 2,141 of the 2,227 had no site of their kind in reach at their last look. None had sites in reach that were all full. The other 86 chose a site and got no place in time. A site in reach is one of the 20 nearest of its class to the vehicle's cell, within its hours or charge.
- **Needs the data cannot serve.** 11,844 needs of A3 lie where the travel-time table has no cells, all but one on the ring beyond the core. They are counted apart, not as overflow.
- **Trucks, as a range.** At the cordon share of 0.20, 3,849 trucks in A3 need a site and 125 find none. At 0.01 the figures are 74 and 2. This upper bound holds over the cordon share only. The electric cars hardly change.
- **The resolved inventory.** At 0.20 it removes 453 vehicles without a place with the nearest-site rule, all trucks, and 69 with the aware rule. At 0.01 the truck overflow does not change. The DC fast ports are the same; level 2 differs.
- **The system optimum** leaves 7 vehicles fewer without a place than the aware rule.
- **One replicate.** Each arm ran once, so there is no interval.
- **Held out.** The test at the held-out sites reaches a correlation of 0.54 (0.52 with the calibration's seed). The mean profile of the fitting sites alone reaches 0.57.
- **Fast chargers** are used 16.5% of the run by the simulated cars alone, against the 16.2% of a day that Part 7 took. No source gives the load of other cars at the chargers, so they carry none.
- **Trips at the cap.** No trip of any arm reaches the trip cap, and none gets stuck. A vehicle that cannot rejoin its route after a stop plans a new shortest path to its destination.
- **Checks.** Public parking is 83% full at the peak against the 94% of IDOT, a fit check. Interstate trucks total 131% of the HPMS single-unit and combination count at 11 sections, and 169% of the combination count. The correlation of the logarithms is -0.40. The sections lie on 2 routes at 7 places on the ring. HPMS is the only check that uses no input of the run.
- **Not validated.** No check shows that the simulated trucks drive or park where real ones do. The truck map, the truck overflow by arm and the inventory effect on trucks show the model's pattern.

---

## Labelling

You label the resolution audit yourself, and a customer labels their own with the same tool. The audit is 200 pairs: 140 calibrate the thresholds and 60 are held out. Twenty pairs are shown again in a second round, without their first label, to measure how often you agree with yourself. Labels are not part of this repository.

### The local app (one command)

Run notebook 02 once, so the audit queue exists. Then, on your own computer, with the [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/) signed in to your profile:

```bash
python3 examples/notebooks/chicago-transport/tools/label_app.py --profile <your profile>
```

The app needs only Python 3.10 or later and the CLI. It does the following.

- **Pulls** the pairs of the current round. It reads `labeller/pair_queue.json` from the Volume, which notebook 02 writes beside the page. When the file is missing it reads the tables through a serverless SQL warehouse. With none, it creates a small one that stops after 10 idle minutes.
- **Serves** a page on `127.0.0.1` only and opens your browser. You see both records side by side with the differing words marked, the distance, and a map with the two points. Press `s` to switch to aerial imagery.
- **Saves** every label to `~/.chicago-labels/` the moment you press the key. Quit and run the command again to carry on where you stopped. Keys: `1` match, `2` not a match, `3` unsure, arrows move, `z` undoes. The page moves on by itself after each label.
- **Shows** progress, the pairs left and a time estimate from your own pace. Round 2 opens when round 1 is complete, and never shows your first label.
- **Syncs** when you press **Sync** or **Finish and quit** (or press Ctrl-C in the terminal). It uploads `labels_pair_<round>.csv` to the `labels` folder of the Volume, replacing the file from an earlier sync. Then it loads every label file of that folder into `audit_labels`. As in notebook 02, the latest time wins for each pair and round. After round 2 it prints your self-agreement.

The app never shows a matcher's label or score, because your labels are the truth those matchers are judged against. Options: `--catalog` and `--schema` (default `geospatial_catalog` and `chicago_transport`), `--volume-dir`, `--warehouse`, `--state-dir`, `--refresh` to pull the pairs again, `--no-browser`. The map tiles load in your browser from OpenStreetMap contributors and the USGS National Map. A points mode, for the image chips of the spot bake-off, is not built yet.

### The page in the notebook

Without the app, `chicago.labeller` writes a self-contained labeller page to your Volume (set `LABEL_UI = True` to show it in the notebook). **Download CSV** saves your labels in your browser. Upload the CSV to the `labels` folder with the Catalog Explorer upload, and run notebook 02 again. It ingests every file of the folder into `audit_labels`.

## A longer TPIMS poll

`jobs/tpims_poll.py` is a Serverless Python-file task that polls the public truck parking feeds every five minutes into `tpims_snapshots`, `tpims_fetches` and `tpims_sites` of a catalog and schema you give it (`--catalog`, `--schema`, and `--package-dir` when the `chicago/` folder is not beside `jobs/`). A longer history refits the daily shape of notebook 07. Export the snapshots and sites as parquet to the folder `TPIMS_HISTORY_DIR` of `config_nb`, and notebook 07 reads them next time it runs.

## Terms notes

- Fetch only what the provider's terms allow, and read them first. The data stays in your own schema and Volume; do not publish it.
- OpenStreetMap data and anything derived from it is ODbL. That covers the Overture parking areas and the road tables `edges`, `nodes`, `turns`, `tt_cell_site` and `pgr_edges`, with its Lakebase copy. Keep derived tables in your schema, and credit "© OpenStreetMap contributors" wherever you show them.
- Pilot appears only as a brand in the Overture and All the Places data. The series does not call Pilot's own API.
- The City of Chicago asks that anything built on its data shows this disclaimer: *This site provides applications using data that has been modified for use from its original source, www.cityofchicago.org, the official website of the City of Chicago. The City of Chicago makes no claims as to the content, accuracy, timeliness, or completeness of any of the data provided at this site. The data provided at this site is subject to change at any time. It is understood that the data provided at this site is being used at one's own risk.*

## Files

| File | What it is |
|---|---|
| `config_nb.ipynb` | Settings, the ring, table helpers and the map helpers. Run by every notebook with `%run`. |
| `01_land_providers.ipynb` | The providers to `poi_std`. |
| `02_bruteforce_resolution.ipynb` | Candidate pairs, scores, calibration and links. |
| `03_engine_resolution.ipynb` | The search engines, the judge and `sites_resolved`. |
| `06_ev_site_profile.ipynb` | The charging sites and the NAIP chips. |
| `07_grounding.ipynb` | Truck parking occupancy, charger queues, demand and weather. |
| `08_road_network.ipynb` | The two-tier road graph, its turns, the travel times from cells to sites and pgRouting in Lakebase. |
| `09a_calibration.ipynb` | The inputs of the simulation, the shortest path of every trip, and the calibration to TPIMS. |
| `09_simulation.ipynb` | Five arms over one day on the road network, and what the resolved site inventory changes. |
| `chicago/` | The example package the notebooks import: fetchers, the crosswalk, the resolution rule, the engines, the labeller and the models. Import it with the notebooks. |
| `tools/label_app.py` | The local labelling app: pull the pairs, label in your browser, sync to the Volume and `audit_labels`. |
| `jobs/tpims_poll.py` | The TPIMS poll job. |
| `tests/` | Offline tests of `chicago/`; they need no network. |

## Prerequisites

- Serverless environment 6. The series runs at the Python level, with no JAR.
- A Unity Catalog catalog and schema set in `config_nb`, and a Volume named `data` that already exists under the schema.
- A workspace with `ai_query` and an embedding endpoint (`EMBED_MODEL` in `config_nb`). Notebook 03 also uses a Lakebase project, and creates one when it is missing. Its Lakebase Search engine needs that project's Lakebase Search setting on, and its AI Search engine makes an endpoint and an index.
- Network access over HTTPS for the downloads. AFDC uses one call with the free `DEMO_KEY`, and the notebook names a fallback if the call is refused.

## Run order

1. Open `config_nb.ipynb`. Set `catalog_name` and `schema_name`, and check that the Volume exists.
2. Run the numbered notebooks in order. Each starts with `%run ./config_nb`.
3. Every table is written once and a re-run reads it. Set `FORCE_REBUILD = True` after `%run ./config_nb` to rebuild.
4. The notebooks ship with `INTERACTIVE_PLOTS = False`, so GitHub shows static maps.
