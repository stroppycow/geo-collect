#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Prépare les données IHM « pays et territoires étrangers » (phase 2).

Construit ``ihm/data/entities.geojson`` : les 508 lignes de la spec
``config/external/foreign_territories/entites.csv`` avec

- la géométrie du brouillon selon le builder :
  * ``cshapes_span``      → span CShapes gelé (``draft_entities.geojson``,
                           phase 0 — géométries déjà basse résolution) ;
  * ``geoboundaries_adm0``→ ADM0 geoBoundaries (étape 10) simplifié
                           ``ST_Simplify(…, 0.01)`` : l'IHM n'a pas besoin
                           des 1,6 M de points d'AUS ; l'aire affichée est
                           calculée sur la géométrie complète ;
  * ``ohm_relation``      → relation OpenHistoricalMap gelée
                           (``ohm_relations.geojson``, geometry_source
                           ``openhistoricalmap``) ;
  * ``osm_relation``      → relation OSM (OpenStreetMap) gelée (même asset,
                           geometry_source ``osm``) — HK RAS 913110 et
                           Samoa 1872673 ;
  * ``curated``           → géométrie de la chaîne 981 (Île des Faisans,
                           POINT OSM validé) lue dans
                           ``output/09_processing/collectivites_outremer.parquet`` ;
  * ``none``              → pas de géométrie ;
- l'aire réelle (``ST_Area_Spheroid`` sur la géométrie complète, km²) ;
- toutes les métadonnées de la spec (``needs_review`` en booléen) + les
  détails du builder (``parametres`` déballé pour cshapes, ``iso3`` pour
  geoboundaries).

Zéro géométrie inventée : chaque entité sans source reste sans géométrie.
"""
from __future__ import annotations

import csv
import json
import sys
from pathlib import Path

REPO = Path("/home/onyxia/work/geo-collect")
sys.path.insert(0, str(REPO / "src"))

HERE = Path(__file__).resolve().parent
CFG_DIR = REPO / "config" / "external" / "foreign_territories"
SPEC = CFG_DIR / "entites.csv"
OHM_ASSET = CFG_DIR / "ohm_relations.geojson"
DRAFT = HERE / "draft_entities.geojson"
CLEANED_DIR = REPO / "output" / "10_processing" / "cleaned"
CHAIN_PARQUET = REPO / "output" / "09_processing" / "collectivites_outremer.parquet"
OUT_DIR = HERE / "ihm" / "data"
OUT = OUT_DIR / "entities.geojson"

SIMPLIFY_TOL = 0.01  # degrés (~1 km) — affichage IHM uniquement


def main() -> None:
    from rnipp_geo_data_collector.utils.duckdb import init_duckdb_connection

    rows = list(csv.DictReader(open(SPEC, encoding="utf-8")))
    print(f"spec : {len(rows)} lignes")

    # -- géométries CShapes (draft phase 0, déjà basse résolution) --------
    draft = json.loads(DRAFT.read_text(encoding="utf-8"))
    cshapes_geom = {}
    for feat in draft["features"]:
        p = feat["properties"]
        cshapes_geom[f"{p['insee_code']}|{p['start_date']}"] = feat["geometry"]
    print(f"draft CShapes : {len(cshapes_geom)} géométries")

    # -- aires CShapes (ST_Area_Spheroid sur le draft gelé) -----------------
    con = init_duckdb_connection(memory_limit="10GB")
    con.execute("SET geometry_always_xy = true")
    cshapes_aire = {
        key: aire
        for key, aire in con.execute(f"""
            SELECT insee_code || '|' || CAST(start_date AS VARCHAR),
                   ST_Area_Spheroid(geom) / 1e6
            FROM ST_Read('{DRAFT.resolve()}')
        """).fetchall()
    }
    con.close()
    print(f"aires CShapes : {len(cshapes_aire)} spans")

    # -- géométries geoBoundaries (parquets étape 10, simplifiées) ---------
    iso3s_needed = sorted(
        {r["iso3"] for r in rows if r["builder"] == "geoboundaries_adm0"}
    )
    missing = [
        iso for iso in iso3s_needed
        if not (CLEANED_DIR / f"geoBoundaries-{iso}-ADM0.parquet").is_file()
    ]
    if missing:
        print(f"ERREUR — parquets geoBoundaries manquants ({len(missing)}) : "
              f"{missing}", file=sys.stderr)
        sys.exit(1)

    con = init_duckdb_connection(memory_limit="10GB")
    con.execute("SET geometry_always_xy = true")
    gb = {}  # iso3 -> {"geom": geojson simplifié, "aire_km2": float}
    for iso in iso3s_needed:
        parquet = CLEANED_DIR / f"geoBoundaries-{iso}-ADM0.parquet"
        n = con.execute(
            f"SELECT count(*) FROM read_parquet('{parquet}')"
        ).fetchone()[0]
        if n != 1:
            print(f"ERREUR — {iso} : {n} features en parquet (attendu 1)",
                  file=sys.stderr)
            sys.exit(1)
        aire, geom_json = con.execute(f"""
            SELECT ST_Area_Spheroid(geometry) / 1e6,
                   ST_AsGeoJSON(ST_Simplify(geometry, {SIMPLIFY_TOL}))
            FROM read_parquet('{parquet}')
        """).fetchone()
        gb[iso] = {"geom": json.loads(geom_json), "aire_km2": aire}
    con.close()
    print(f"geoBoundaries : {len(gb)} ISO3 simplifiés (tol {SIMPLIFY_TOL}°)")

    # -- géométries OHM/OSM (asset gelé, simplifiées pour l'affichage) ------
    ohm_geom: dict[str, dict] = {}
    ohm_aire: dict[str, float | None] = {}
    if OHM_ASSET.is_file():
        asset = json.loads(OHM_ASSET.read_text(encoding="utf-8"))
        for f in asset["features"]:
            ohm_aire[f["properties"]["cog_key"]] = f["properties"]["aire_km2"]
        con = init_duckdb_connection(memory_limit="4GB")
        con.execute("SET geometry_always_xy = true")
        # read_json_auto aplatit les propriétés GeoJSON en colonnes
        # top-level (cog_key, geometry, …) — pas de struct « properties »
        ohm_rows = con.execute(
            "SELECT cog_key,"
            " ST_AsGeoJSON(ST_Simplify(geometry, " + str(SIMPLIFY_TOL) + "))"
            " FROM read_json_auto(" + repr(str(OHM_ASSET.resolve())) + ","
            " maximum_object_size := 300000000)"
        ).fetchall()
        con.close()
        for cog_key, geom_json in ohm_rows:
            ohm_geom[cog_key] = json.loads(geom_json)
        print(f"OHM/OSM : {len(ohm_geom)} relations simplifiées "
              f"(tol {SIMPLIFY_TOL}°)")
    else:
        print(f"AVERTISSEMENT — asset OHM absent ({OHM_ASSET.name})")

    # -- géométrie curée (chaîne 981) --------------------------------------
    con = init_duckdb_connection()
    con.load_extension("spatial")
    chain = con.execute("""
        SELECT ST_AsGeoJSON(geometry)
        FROM read_parquet(?)
        WHERE insee_code = '981'
    """, [str(CHAIN_PARQUET)]).fetchone()
    con.close()
    if chain is None:
        print("ERREUR — chaîne 981 introuvable", file=sys.stderr)
        sys.exit(1)
    chain_geom = json.loads(chain[0])
    print(f"curated : chaîne 981 = {chain_geom['type']}")

    # -- assemblage ----------------------------------------------------------
    features = []
    stats = {"avec_geometrie": 0, "sans_geometrie": 0}
    for r in rows:
        key = f"{r['insee_code']}|{r['start_date']}"
        builder = r["builder"]
        geom = None
        aire_km2 = None
        if builder == "cshapes_span":
            geom = cshapes_geom.get(key)
            if geom is None:
                print(f"AVERTISSEMENT — {key} : span absent du draft",
                      file=sys.stderr)
            aire_km2 = cshapes_aire.get(key)
        elif builder == "geoboundaries_adm0":
            entry = gb[r["iso3"]]
            geom = entry["geom"]
            aire_km2 = entry["aire_km2"]
        elif builder in ("ohm_relation", "osm_relation"):
            geom = ohm_geom.get(key)
            if geom is None:
                print(f"AVERTISSEMENT — {key} : relation absente de "
                      f"{OHM_ASSET.name}", file=sys.stderr)
            # l'aire est celle de l'asset (géométrie complète, pas la
            # simplification d'affichage)
            aire_km2 = ohm_aire.get(key)
        elif builder == "curated":
            geom = chain_geom
        # none : pas de géométrie

        props = {
            "key": key,
            "insee_code": r["insee_code"],
            "label": r["label"],
            "start_date": r["start_date"],
            "end_date": r["end_date"],
            "famille": r["famille"],
            "territoire": r["territoire"],
            "builder": builder,
            "iso3": r["iso3"],
            "geometry_source": r["geometry_source"],
            "asset": r["asset"],
            "confiance": r["confiance"],
            "needs_review": r["needs_review"] == "True",
            "notes": r["notes"],
            "aire_km2": round(aire_km2, 1) if aire_km2 is not None else None,
        }
        if builder == "cshapes_span":
            props.update(json.loads(r["parametres"]))
        elif builder in ("ohm_relation", "osm_relation"):
            props.update(json.loads(r["parametres"]))
        features.append({
            "type": "Feature",
            "properties": props,
            "geometry": geom,
        })
        stats["avec_geometrie" if geom else "sans_geometrie"] += 1

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    OUT.write_text(
        json.dumps({"type": "FeatureCollection", "features": features},
                   ensure_ascii=False),
        encoding="utf-8",
    )
    size_mb = OUT.stat().st_size / 1e6
    print(f"\n=== {len(features)} entités → {OUT} ({size_mb:.1f} Mo) ===")
    print(f"    avec géométrie : {stats['avec_geometrie']} "
          f"| sans géométrie : {stats['sans_geometrie']}")
    nb_review = sum(1 for f in features if f["properties"]["needs_review"])
    print(f"    needs_review : {nb_review}")


if __name__ == "__main__":
    main()
