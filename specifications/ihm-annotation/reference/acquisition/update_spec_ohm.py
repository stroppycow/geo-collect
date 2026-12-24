#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Met à jour les 18 lignes ``none`` de la spec comblées via OHM/OSM.

Lit l'asset gelé ``ohm_relations.geojson`` (relation_ids, names, période
source combinée, recouvrement, is_union) et pour chaque clé COG :
  - builder        → ``ohm_relation`` / ``osm_relation``
  - geometry_source→ ``openhistoricalmap`` / ``osm``
  - confiance      → ``medium``
  - needs_review   → ``True``
  - asset          → ``ohm_relations.geojson``
  - parametres     → provenance OHM/OSM (liste de relations, noms, période,
                     recouvrement, is_union)
  - notes          → contexte historique préservé + source + caveats

Les 490 autres lignes sont réécrites à l'identique (CSV CRLF, round-trip
vérifié byte-par-byte).
"""
from __future__ import annotations

import csv
import json
from pathlib import Path

CFG = Path("/home/onyxia/work/geo-collect/config/external/foreign_territories")
SPEC = CFG / "entites.csv"
ASSET = CFG / "ohm_relations.geojson"

# notes par clé COG (contexte historique + source OHM/OSM + caveats)
NOTES = {
    "99129|1943-01-01": (
        "Vatican 1943-2019 (microÉtat) ; CShapes ne le modélise pas. "
        "Complément OHM (24.12) : relation 2751259 « Status Civitatis "
        "Vaticanae » (depuis 1929-02-11, ouverte), aire ~0,5 km². "
        "Arbitrage IHM."),
    "99445|2010-10-10": (
        "Saint-Martin (partie néerlandaise) — geoBoundaries ne sert pas SXM "
        "en ADM0 (HTTP 404) ; CShapes ne modélise pas Sint Maarten. "
        "Complément OHM (24.12) : relation 2874770 « Sint Maarten » (depuis "
        "2010-10-10, ouverte). Aire 573,8 km² — la limite OSM/OHM inclut les "
        "eaux territoriales, bien supérieure à la masse terrestre de l'île ; "
        "needs_review. Arbitrage IHM."),
    "99230|1943-01-01": (
        "Hong Kong 1943-1997 (colonie britannique) ; CShapes n'a pas Hong "
        "Kong distinct. Complément OHM (24.12) : relation 2694460 « British "
        "Hong Kong » (période 1945-08-30→1997-06-30, ~2 895 km²). La période "
        "OHM débute en 1945 (d'après-guerre), la ligne COG en 1943 ; "
        "recouvrement 18 933 j. Arbitrage IHM."),
    "99230|1997-07-01": (
        "Hong Kong (RAS depuis 1997) — geoBoundaries ne sert pas HKG en ADM0 "
        "(HTTP 404) ; CShapes ne modélise pas Hong Kong. Complément OSM "
        "(24.12) : relation 913110 « 香港 Hong Kong » (wd Q8646, ouverte), "
        "~2 756 km² — la limite inclut eaux territoriales et remblaiements. "
        "Les 4 relations RAS OHM ont un anneau outer systématiquement "
        "incomplet (chaîne de 707 points non fermable, zone des remblaiements "
        "du harbour) → repli OSM. Arbitrage IHM."),
    "99232|1975-01-01": (
        "Macao 1975-1999 (territoire portugais) ; CShapes n'a pas Macao. "
        "Complément OHM (24.12) : relation 2694462 « Portuguese Macau » "
        "(période 1887→1999-12-19, ~115 km²). La limite OHM inclut les eaux "
        "territoriales, plus grande que la péninsule seule. Arbitrage IHM."),
    "99232|1999-12-20": (
        "Macao (RAS depuis 1999) — geoBoundaries ne sert pas MAC en ADM0 "
        "(HTTP 404) ; CShapes ne modélise pas Macao. Complément OHM (24.12) : "
        "relation 2939288 « Macau » (depuis 1999-12-20, ouverte), ~115 km² — "
        "la limite inclut les eaux territoriales. Arbitrage IHM."),
    "99119|1943-01-01": (
        "Croatie 1943-1945 = État indépendant croate (ustache) sous "
        "protection axe ; CShapes « Croatia » (gw 344) n'a de span que depuis "
        "1992 — la NDH n'est pas modélisée. Complément OHM (24.12) : "
        "relation 2747830 « Nezavisna Država Hrvatska » (période "
        "1943-09-10→1945-05-15, ~115 738 km²). ND : le COG ne la distingue "
        "pas de la Yougoslavie pour cette période. Arbitrage IHM."),
    "99115|1943-01-01": (
        "1943-1945 : Protectorat de Bohême-Moravie (territoire allemand). "
        "CShapes n'a pas d'entité « Bohemia » distincte (fusionnée dans "
        "Tchécoslovaquie / Allemagne). Complément OHM (24.12) : relation "
        "2704750 « Protektorat Böhmen und Mähren » (période "
        "1939-03-14→1945-05-08, ~49 029 km²) — partagée avec la ligne "
        "Moravie (99116) : le Protectorat est une entité unique. "
        "Arbitrage IHM."),
    "99116|1943-01-01": (
        "1943-1945 : Protectorat de Bohême-Moravie. Pas d'entité CShapes "
        "distincte. Complément OHM (24.12) : relation 2704750 « Protektorat "
        "Böhmen und Mähren » (période 1939-03-14→1945-05-08, ~49 029 km²) — "
        "partagée avec la ligne Bohême (99115) : le Protectorat est une "
        "entité unique, les deux lignes référencent la même géométrie. "
        "Arbitrage IHM."),
    "99117|1943-01-01": (
        "Slovaquie 1943-1945 = République slovaque (État client allemand). "
        "CShapes « Slovakia » (gw 317) n'a de span que depuis 1992 ; la "
        "République slovaque 1939-1945 n'y est pas une entité distincte. "
        "Complément OHM (24.12) : relation 2747847 « Slovenská republika » "
        "(période 1939-11-21→1945-04-04, ~38 005 km²). Arbitrage IHM."),
    "99120|1943-01-01": (
        "Monténégro 1943-1945 (occupation italienne/allemande) ; CShapes "
        "« Montenegro » (gw 341) n'a pas de span 1943-1945 (indépendance "
        "2006). Complément OHM (24.12) : relation 2855621 « German-occupied "
        "territory of Montenegro » (période 1943-09-12→1944-12-15, ~14 425 "
        "km²) — zone d'occupation, pas le Monténégro d'avant-guerre. "
        "Arbitrage IHM."),
    "99213|1943-01-01": (
        "1943-1947 : Bélouchistan (Khanat de Kalat ?). Pas d'entité CShapes "
        "distincte. Complément OHM (24.12) : relation 2922449 « Khanate of "
        "Kalat » (période 1876→1947-08-15, ~77 454 km²) — la note de spec "
        "suggérait déjà « Khanat de Kalat ? », cohérent. Arbitrage IHM."),
    "99325|1943-01-01": (
        "Tanger 1943-1956 = zone internationale de Tanger ; pas d'entité "
        "CShapes. Complément OHM (24.12) : relation 2848365 « Tangier "
        "International Zone » (période 1945-10-11→1956-10-29, ~48 km²). La "
        "période OHM débute en 1945, la ligne COG en 1943. Arbitrage IHM."),
    "99225|1943-01-01": (
        "Bornéo britannique 1943-1946 (groupement Brunei + Bornéo du Nord + "
        "Sarawak + Labuan) ; CShapes a Sabah/Sarawak distincts, pas de "
        "« British Borneo ». OHM ne modélise pas ce groupement comme une "
        "entité unique. Complément OHM (24.12, arbitrage utilisateur) : "
        "relation 2848289 « British Military Administration of Borneo » "
        "(224 983 km² = somme exacte des 4 territoires). Bémol : OHM la date "
        "1945-09-10→1946-07-01 (recouvrement 295 j seulement), mais les "
        "frontières coloniales sont restées stables sous occupation japonaise "
        "(1942-45) — la géométrie vaut pour toute la ligne. Arbitrage IHM."),
    "99225|1946-07-15": (
        "Bornéo britannique 1946-1963 (groupement Brunei + Bornéo du Nord + "
        "Sarawak) ; CShapes a Sabah/Sarawak distincts, pas de « British "
        "Borneo ». OHM ne modélise pas ce groupement : les trois colonies "
        "existent séparément. Complément OHM (24.12, arbitrage utilisateur) : "
        "UNION des relations 2848290 « Colony of North Borneo » + 2848298 "
        "« Colony of Sarawak » + 2848296 « Protectorate of Brunei » "
        "(224 710 km², période combinée 1946-07-01→1963-09-16, recouvrement "
        "6 272 j). Labuan (644 km², minuscule) exclue du groupement COG "
        "1946. Arbitrage IHM."),
    "99506|1962-01-01": (
        "Samoa occidentales 1962-1997 — le COG date 1962-1997 alors que "
        "l'indépendance allemande est antérieure ; CShapes n'a pas « Samoa ». "
        "Complément OSM (24.12, demande utilisateur) : relation 1872673 "
        "« Sāmoa » (wd Q683, ouverte). La relation OHM 2959852 « Western "
        "Samoa » était dégradée (1 seul way, sans rôle ni wikidata). Aire "
        "12 891 km² — la limite OSM inclut les eaux territoriales, bien plus "
        "que les ~2 842 km² de terres. Arbitrage IHM."),
    "99308|1976-06-29": (
        "Territoire britannique de l'océan Indien (BIOT) — geoBoundaries ne "
        "sert pas IOT en ADM0 (HTTP 404) ; CShapes n'a pas d'entité BIOT. "
        "Complément OHM (24.12) : relation 2831864 « British Indian Ocean "
        "Territory » (depuis 1976-06-29, ouverte), ~2 821 km² (eaux "
        "territoriales incluses, les îles seules sont minuscules). "
        "Arbitrage IHM."),
    "99218|1943-01-01": (
        "1943-1945 : Mandchoukouo (État fantôme japonais). Pas d'entité "
        "CShapes distincte (fusionnée dans China). Complément OHM (24.12, "
        "note utilisateur = confirmation de source) : relation 2885965 "
        "« 滿洲國 » (période 1932→1945-08-17, ~1 294 307 km²). "
        "Arbitrage IHM."),
}


def main() -> None:
    asset = json.loads(ASSET.read_text(encoding="utf-8"))
    by_key = {f["properties"]["cog_key"]: f["properties"]
              for f in asset["features"]}

    rows = list(csv.DictReader(open(SPEC, encoding="utf-8")))
    fieldnames = list(rows[0].keys())
    updated = 0
    for r in rows:
        key = f"{r['insee_code']}|{r['start_date']}"
        if key not in NOTES:
            continue
        props = by_key[key]
        source = props["source"]  # openhistoricalmap | osm
        r["builder"] = ("ohm_relation" if source == "openhistoricalmap"
                        else "osm_relation")
        r["geometry_source"] = source
        r["confiance"] = "medium"
        r["needs_review"] = "True"
        r["asset"] = "ohm_relations.geojson"
        r["parametres"] = json.dumps({
            "relation_ids": props["relation_ids"],
            "source_names": props["names"],
            "source_start": props["source_start"],
            "source_end": props["source_end"],
            "overlap_jours": props["overlap_jours"],
            "is_union": props["is_union"],
        }, ensure_ascii=False)
        r["notes"] = NOTES[key]
        updated += 1

    assert updated == 18, f"attendu 18 mises à jour, obtenu {updated}"

    with open(SPEC, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=fieldnames, lineterminator="\r\n")
        w.writeheader()
        w.writerows(rows)
    print(f"{updated} lignes mises à jour → {SPEC.name}")


if __name__ == "__main__":
    main()
