#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Gèle l'asset ``ohm_relations.geojson`` (config/external/foreign_territories)
à partir du brouillon ``ohm_relations_draft.geojson`` + des caches Overpass.

Chaque feature conserve la géométrie COMPLÈTE (source de vérité) + des
propriétés d'identification : cog_key (jointure spec), source, relation_ids
(liste — une seule id, ou plusieurs pour une UNION comme Bornéo 1946),
noms des relations, période source combinée (start_date/end_date OHM/OSM),
recouvrement COG, aire sphéroïde (calculée sur la géométrie complète),
emprise, points.

Aucune simplification ici : ``prepare_ihm_data.py`` simplifie pour l'affichage
IHM uniquement (tol 0.01°), l'aire restant calculée sur le complet.
"""
from __future__ import annotations

import csv
import json
from datetime import date, timedelta
from pathlib import Path

H = Path("/tmp/opencode/foreign-territories")
SPEC = Path("/home/onyxia/work/geo-collect/config/external/"
            "foreign_territories/entites.csv")
OUT_ASSET = Path("/home/onyxia/work/geo-collect/config/external/"
                 "foreign_territories/ohm_relations.geojson")


def parse_start(s: str | None) -> date | None:
    if not s:
        return None
    s = s.strip()
    if len(s) == 4 and s.isdigit():  # année seule → 1er janvier
        return date(int(s), 1, 1)
    try:
        return date.fromisoformat(s)
    except ValueError:
        return None


def parse_end(s: str | None) -> date | None:
    if not s:
        return None
    s = s.strip()
    if len(s) == 4 and s.isdigit():  # année seule → 31 décembre
        return date(int(s), 12, 31)
    try:
        return date.fromisoformat(s)
    except ValueError:
        return None


def overlap_days(cog_start: str, cog_end: str,
                 src_start: str | None, src_end: str | None) -> int | None:
    """Recouvrement (jours) période COG [début, fin[ vs relation [début, fin].

    Fin COG exclue (convention COG) ; fin relation incluse (convention OSM)
    donc +1 jour pour la rendre exclue. ``None`` si au moins une des deux
    périodes est ouverte des deux côtés (pas de recouvrement fini).
    """
    cs = parse_start(cog_start)
    ce = parse_start(cog_end) if cog_end else None  # déjà exclue
    ss = parse_start(src_start)
    se = parse_end(src_end)
    if cs is None:
        return None
    o_start = max(cs, ss) if ss else cs
    se_excl = se + timedelta(days=1) if se else None
    if ce is None and se_excl is None:
        return None  # ouverte des deux côtés
    o_end = se_excl if ce is None else (ce if se_excl is None else min(ce, se_excl))
    d = (o_end - o_start).days
    return d if d > 0 else 0


def main() -> None:
    draft = json.loads((H / "ohm_relations_draft.geojson").read_text(encoding="utf-8"))
    spec_rows = {
        f"{r['insee_code']}|{r['start_date']}": r
        for r in csv.DictReader(open(SPEC, encoding="utf-8"))
    }
    # tags de relation par (endpoint, id)
    rel_tags: dict[tuple[str, int], dict] = {}
    for endpoint, cache_name in (("ohm", "ohm_raw_ohm.json"),
                                 ("osm", "ohm_raw_osm.json")):
        els = json.loads((H / cache_name).read_text(encoding="utf-8"))["elements"]
        for e in els:
            if e["type"] == "relation":
                rel_tags[(endpoint, e["id"])] = e.get("tags", {})

    features = []
    print(f"{'clé COG':22s} {'src':4s} {'relation(s)':>22s} {'nom':34s} "
          f"{'période source':24s} {'recouv':>7s} {'aire km²':>12s}")
    for f in draft["features"]:
        p = f["properties"]
        key, endpoint = p["cog_key"], p["endpoint"]
        rel_ids = p["ohm_ids"]
        is_union = p["is_union"]
        # infos par relation
        rel_infos = []
        for rid in rel_ids:
            tags = rel_tags.get((endpoint, rid), {})
            rel_infos.append({
                "id": rid,
                "name": tags.get("name") or tags.get("name:en") or "",
                "start": tags.get("start_date"),
                "end": tags.get("end_date"),
            })
        names = [ri["name"] for ri in rel_infos]
        # période combinée : début le plus précoce, fin la plus tardive
        valid_starts = [(parse_start(ri["start"]), ri["start"])
                        for ri in rel_infos if parse_start(ri["start"])]
        valid_ends = [(parse_end(ri["end"]), ri["end"])
                      for ri in rel_infos if parse_end(ri["end"])]
        src_start = min(valid_starts)[1] if valid_starts else rel_infos[0]["start"]
        src_end = max(valid_ends)[1] if valid_ends else rel_infos[0]["end"]
        cog = spec_rows[key]
        ov = overlap_days(cog["start_date"], cog["end_date"], src_start, src_end)
        id_label = "+".join(str(r) for r in rel_ids)
        features.append({
            "type": "Feature",
            "id": f"{endpoint}/relation/{id_label}",
            "properties": {
                "cog_key": key,
                "source": "openhistoricalmap" if endpoint == "ohm" else "osm",
                "relation_ids": rel_ids,
                "names": names,
                "is_union": is_union,
                "source_start": src_start,
                "source_end": src_end,
                "overlap_jours": ov,
                "aire_km2": p["aire_km2"],
                "bbox": p["bbox"],
                "npts": p["npts"],
                "geometry_type": p["geometry_type"],
                "fetched_at": p["fetched_at"],
            },
            "geometry": f["geometry"],
        })
        src_label = "OHM" if endpoint == "ohm" else "OSM"
        period = f"{src_start or '?'}→{src_end or 'ouvert'}"
        name_show = names[0] if not is_union else f"{len(names)} relations (union)"
        print(f"{key:22s} {src_label:4s} {id_label:>22s} {name_show[:34]:34s} "
              f"{period:24s} {str(ov) if ov is not None else 'ouvert':>7s} "
              f"{p['aire_km2']:>12,.1f}")

    fc = {"type": "FeatureCollection", "features": features}
    OUT_ASSET.write_text(json.dumps(fc, ensure_ascii=False), encoding="utf-8")
    print(f"\n=== asset gelé : {len(features)} features → {OUT_ASSET.name} "
          f"({OUT_ASSET.stat().st_size / 1e6:.1f} Mo) ===")


if __name__ == "__main__":
    main()
