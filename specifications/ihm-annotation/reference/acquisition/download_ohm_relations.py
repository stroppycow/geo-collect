#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Téléchargement et gel des relations OSM/OHM sélectionnées pour combler les
lignes ``none`` de la spec « pays et territoires étrangers ».

Méthode : requête Overpass (syntaxe d'union — l'endpoint OHM parse mal
``relation(id1,id2,...)`` comme une bbox), assemblage client des géométries
de relation (utilitaires du dépôt : chaînage des ways + anneaux inner→outer),
conversion WKT → GeoJSON via DuckDB, métriques de contrôle (aire sphéroïde,
emprise, points).

Sélection (règle gelée, même convention que CShapes : recouvrement temporel
maximal ; période OHM ``[start_date, end_date]`` fin incluse, période COG
``[start_date, end_date[`` fin exclue ; à égalité / ligne COG ouverte, la
relation courante ouverte est préférée) :

| clé COG              | source | relation | nom                              | période              |
|----------------------|--------|----------|----------------------------------|----------------------|
| 99129 Vatican        | OHM    | 2751259  | Status Civitatis Vaticanae       | 1929-02-11→ouvert    |
| 99445 St-Martin NL   | OHM    | 2874770  | Sint Maarten                     | 2010-10-10→ouvert    |
| 99230 HK colonie     | OHM    | 2694460  | British Hong Kong                | 1945-08-30→1997-06-30|
| 99230 HK RAS         | OSM    | 913110   | 香港 Hong Kong (actuelle)        | ouverte              |
| 99232 Macao          | OHM    | 2694462  | Portuguese Macau                 | 1887→1999-12-19      |
| 99232 Macao RAS      | OHM    | 2939288  | Macau                            | 1999-12-20→ouvert    |
| 99119 NDH            | OHM    | 2747830  | Nezavisna Država Hrvatska        | 1943-09-10→1945-05-15|
| 99115 Bohême         | OHM    | 2704750  | Protektorat Böhmen und Mähren    | 1939-03-14→1945-05-08|
| 99116 Moravie        | OHM    | 2704750  | (partagée avec Bohême)           | 1939-03-14→1945-05-08|
| 99117 Slovaquie      | OHM    | 2747847  | Slovenská republika              | 1939-11-21→1945-04-04|
| 99120 Monténégro     | OHM    | 2855621  | German-occupied Montenegro       | 1943-09-12→1944-12-15|
| 99213 Bélouchistan   | OHM    | 2922449  | Khanate of Kalat                 | 1876→1947-08-15      |
| 99325 Tanger         | OHM    | 2848365  | Tangier International Zone       | 1945-10-11→1956-10-29|
| 99225 Bornéo 43-46   | OHM    | 2848289  | British Military Administration  | 1945-09-10→1946-07-01|
| 99225 Bornéo 46-63   | OHM    | 2848290+2848298+2848296 (union) | North Borneo+Sarawak+Brunei | 1946→1963 |
| 99506 Samoa          | OSM    | 1872673  | Sāmoa (actuelle, wd Q683)        | ouverte              |
| 99308 BIOT           | OHM    | 2831864  | British Indian Ocean Territory   | 1976-06-29→ouvert    |
| 99218 Mandchoukouo   | OHM    | 2885965  | 滿洲國 Manchukuo                 | 1932→1945-08-17      |

Le groupement COG « Bornéo britannique » (99225) n'a **aucune relation OHM
unique** : OHM modélise les territoires britanniques séparément. Arbitrage
utilisateur (24.12) :
- ligne 1943-1946 (Brunei + Bornéo du Nord + Sarawak + Labuan) → relation
  2848289 « British Military Administration of Borneo » (224 983 km² = somme
  exacte des 4 territoires ; OHM la date 1945-1946 mais les frontières
  coloniales sont restées stables sous occupation japonaise 1942-45) ;
- ligne 1946-1963 (Brunei + Bornéo du Nord + Sarawak) → **union** des
  relations 2848290 « Colony of North Borneo » + 2848298 « Colony of Sarawak »
  + 2848296 « Protectorate of Brunei » (aucune relation unique ne couvre le
  groupement : les trois colonies existent séparément jusqu'en 1963).

La ligne HK RAS bascule sur OSM : les 4 relations RAS OHM (2695031, 2961474,
2889670, 2889671) ont un anneau outer systématiquement incomplet (chaîne de
707 points non fermable, ~114.20-114.23 E / 22.54-22.56 N — zone des
remblaiements du harbour) ; la relation OSM actuelle 913110 (wd Q8646)
s'assemble valide, frontière du SAH inchangée depuis 1997.

La ligne Samoa bascule aussi sur OSM (relation 1872673 « Sāmoa », wd Q683) à
la demande de l'utilisateur : la relation OHM 2959852 « Western Samoa » est
dégradée (1 seul way, sans rôle ni wikidata) ; les deux géométries sont
quasi identiques (~12 890 km², eaux territoriales incluses).

Sortie : ``ohm_relations_draft.geojson`` (brouillon, à inspecter avant gel).
"""
from __future__ import annotations

import csv
import json
import sys
from pathlib import Path

import duckdb

REPO = Path("/home/onyxia/work/geo-collect")
sys.path.insert(0, str(REPO / "src"))

from rnipp_geo_data_collector.acquisition.suppliers.overpass.config import (  # noqa: E402
    OverpassSupplierConfig,
)
from rnipp_geo_data_collector.processings.osm_geometry_merge import (  # noqa: E402
    _new_session,
    assemble_element_geometry,
    run_overpass_query,
)

HERE = Path(__file__).resolve().parent
SPEC = REPO / "config/external/foreign_territories/entites.csv"
OUT = HERE / "ohm_relations_draft.geojson"
FETCHED_AT = "2026-12-24"

ENDPOINTS = {
    "ohm": "https://overpass-api.openhistoricalmap.org/api/interpreter",
    "osm": "https://overpass-api.de/api/interpreter",
}

# (clé COG code|start_date, endpoint, [ids relations]) — une seule id =
# géométrie de la relation ; plusieurs ids = UNION (ST_Union) des géométries.
SELECTION = [
    ("99129|1943-01-01", "ohm", [2751259]),
    ("99445|2010-10-10", "ohm", [2874770]),
    ("99230|1943-01-01", "ohm", [2694460]),
    ("99230|1997-07-01", "osm", [913110]),
    ("99232|1975-01-01", "ohm", [2694462]),
    ("99232|1999-12-20", "ohm", [2939288]),
    ("99119|1943-01-01", "ohm", [2747830]),
    ("99115|1943-01-01", "ohm", [2704750]),
    ("99116|1943-01-01", "ohm", [2704750]),
    ("99117|1943-01-01", "ohm", [2747847]),
    ("99120|1943-01-01", "ohm", [2855621]),
    ("99213|1943-01-01", "ohm", [2922449]),
    ("99325|1943-01-01", "ohm", [2848365]),
    ("99225|1943-01-01", "ohm", [2848289]),
    ("99225|1946-07-15", "ohm", [2848290, 2848298, 2848296]),  # union
    ("99506|1962-01-01", "osm", [1872673]),
    ("99308|1976-06-29", "ohm", [2831864]),
    ("99218|1943-01-01", "ohm", [2885965]),
]


def main() -> None:
    spec_rows = {
        f"{r['insee_code']}|{r['start_date']}": r
        for r in csv.DictReader(open(SPEC, encoding="utf-8"))
    }
    # relations uniques par endpoint
    by_endpoint: dict[str, list[int]] = {"ohm": [], "osm": []}
    for _, endpoint, rel_ids in SELECTION:
        for rel_id in rel_ids:
            if rel_id not in by_endpoint[endpoint]:
                by_endpoint[endpoint].append(rel_id)
    total = sum(len(v) for v in by_endpoint.values())
    print(f"{len(SELECTION)} lignes COG → {total} relations uniques "
          f"(OHM {len(by_endpoint['ohm'])}, OSM {len(by_endpoint['osm'])})")

    # Téléchargement (cache par endpoint), puis fusion des éléments
    elements: list[dict] = []
    for endpoint, rel_ids in by_endpoint.items():
        if not rel_ids:
            continue
        config = OverpassSupplierConfig(
            endpoint_url=ENDPOINTS[endpoint],
            user_agent="rnipp-geo-data-collector/0.1 (curated research, ODbL)",
            connect_timeout=20,
            read_timeout=600,
            query_timeout=300,
        )
        cache = HERE / f"ohm_raw_{endpoint}.json"
        if cache.exists():
            parsed = json.loads(cache.read_text(encoding="utf-8"))
            print(f"  {endpoint}: cache {cache.name}")
        else:
            session = _new_session(config)
            inner = "".join(f"relation({i});" for i in rel_ids)
            query = (
                f"[out:json][timeout:{config.query_timeout}];"
                f"({inner});out body; >; out skel qt;"
            )
            parsed = run_overpass_query(session, config, query)
            cache.write_text(json.dumps(parsed), encoding="utf-8")
            print(f"  {endpoint}: téléchargé")
        els = parsed.get("elements", [])
        print(f"  {endpoint}: {len(els)} éléments")
        elements.extend(els)
    merged = {"elements": elements}

    # Assemblage WKT par relation
    wkts: dict[int, str] = {}
    for _, _, rel_ids in SELECTION:
        for rel_id in rel_ids:
            if rel_id in wkts:
                continue
            wkt = assemble_element_geometry(merged, "relation", rel_id)
            if wkt is None:
                print(f"  relation/{rel_id} : AUCUNE GÉOMÉTRIE assemblée !")
                continue
            wkts[rel_id] = wkt

    # WKT → GeoJSON + métriques via DuckDB
    con = duckdb.connect()
    con.load_extension("spatial")
    con.execute("SET geometry_always_xy = true")
    features = []
    for key, endpoint, rel_ids in SELECTION:
        parts = [wkts.get(rid) for rid in rel_ids]
        if any(p is None for p in parts):
            print(f"  {key} : géométrie manquante pour {rel_ids} — ignoré")
            continue
        if len(parts) == 1:
            final_wkt = parts[0]
        else:  # union N-aire (ST_Union binaire itéré)
            final_wkt = parts[0]
            for p in parts[1:]:
                final_wkt = con.execute(
                    "SELECT ST_AsText(ST_Union(ST_GeomFromText($1),"
                    " ST_GeomFromText($2)))",
                    [final_wkt, p],
                ).fetchone()[0]
        row = con.execute(
            """
            SELECT ST_AsGeoJSON(g) AS geojson,
                   ST_Area_Spheroid(g) / 1000000.0 AS aire_km2,
                   ST_XMin(g) AS xmin, ST_YMin(g) AS ymin,
                   ST_XMax(g) AS xmax, ST_YMax(g) AS ymax,
                   ST_NPoints(g) AS npts,
                   ST_GeometryType(g) AS gtype
            FROM (SELECT ST_GeomFromText($1) AS g)
            """,
            [final_wkt],
        ).fetchone()
        geojson, aire_km2, xmin, ymin, xmax, ymax, npts, gtype = row
        cog = spec_rows[key]
        id_label = "+".join(str(r) for r in rel_ids)
        features.append({
            "type": "Feature",
            "id": f"{endpoint}/relation/{id_label}",
            "properties": {
                "ohm_ids": rel_ids,
                "endpoint": endpoint,
                "is_union": len(rel_ids) > 1,
                "cog_key": key,
                "cog_label": cog["label"],
                "cog_period": f"{cog['start_date']}→{cog['end_date'] or 'ouvert'}",
                "geometry_type": gtype,
                "aire_km2": round(float(aire_km2), 1),
                "bbox": [round(xmin, 4), round(ymin, 4),
                         round(xmax, 4), round(ymax, 4)],
                "npts": int(npts),
                "fetched_at": FETCHED_AT,
                "source": "openhistoricalmap" if endpoint == "ohm" else "osm",
            },
            "geometry": json.loads(geojson),
        })
        print(f"  {key:22s} {endpoint}/{id_label:<22} {gtype:<22} "
              f"aire={float(aire_km2):>12,.1f} km²  pts={npts:>6}  "
              f"bbox=[{xmin:.2f},{ymin:.2f},{xmax:.2f},{ymax:.2f}]")

    fc = {"type": "FeatureCollection", "features": features}
    OUT.write_text(json.dumps(fc, ensure_ascii=False), encoding="utf-8")
    size_mb = OUT.stat().st_size / 1e6
    print(f"\n=== {len(features)} géométries → {OUT.name} ({size_mb:.1f} Mo) ===")


if __name__ == "__main__":
    main()
