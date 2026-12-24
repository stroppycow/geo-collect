#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Phase 0 — construction de la spec « pays et territoires étrangers ».

Lit les 508 lignes du registre COG (pays + territoires, étape 01), le
dictionnaire de mapping FR→source (``mapping.py``) et les spans CShapes 2.1
(fichier complet avec géométries), puis génère :

  1. ``config/external/foreign_territories/entites.csv`` — la spec 508 lignes
     (un builder par ligne : ``geoboundaries_adm0`` / ``cshapes_span`` /
     ``curated`` / ``none``) ;
  2. ``config/external/foreign_territories/cshapes_spans.geojson`` — asset gelé
     des spans CShapes retenus (un feature par span distinct, clé ``cle``) ;
  3. un draft GeoJSON de prévisualisation IHM (géométries CShapes seules —
     geoBoundaries arrive à l'étape 1, polygones curés à l'étape 2).

Règle de sélection du span CShapes : **intersection temporelle maximale** entre
la période COG ``[start_date, end_date[`` (fin exclue, convention COG) et le
span ``[gwsdate, gwedate]`` (fin **incluse** : les spans CShapes consécutifs se
succèdent sans jour manquant — ex. URSS fin 23.08.1991 / début 24.08.1991 — et
leurs heures 22:00/23:00 sont des artefacts d'import). Règle documentée, rien
d'inventé, gelée à la construction. Périodes ouvertes (``end_date`` vide) :
fin = aujourd'hui. Span sans recouvrement positif → repli ``none`` +
``needs_review``.

Aucune géométrie n'est inventée : une ligne sans source propre devient
builder ``none`` + ``needs_review``.
"""
from __future__ import annotations

import csv
import json
import sys
from collections import defaultdict
from datetime import date, timedelta
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from mapping import (  # noqa: E402
    CURRENT_NOISO_MAP,
    HISTORICAL_ISO_MAP,
    HISTORICAL_MAP,
)

REPO = Path("/home/onyxia/work/geo-collect")
OUT_DIR = REPO / "config" / "external" / "foreign_territories"
CSHAPES_FULL = Path("/tmp/opencode/former-colonies/cshapes_2.1.geojson")
ROWS_JSON = HERE / "rows.json"
DRAFT_OUT = HERE / "draft_entities.geojson"

TODAY = date.today()
FAR_FUTURE = date(2100, 1, 1)  # fin sentinel pour spans CShapes ouverts
FAR_PAST = date(1800, 1, 1)
OPEN_LABEL = "aujourd'hui"  # libellé des périodes ouvertes (end_date vide)

SPEC_COLUMNS = [
    "insee_code", "label", "start_date", "end_date", "famille", "territoire",
    "builder", "iso3", "formes", "asset", "parametres", "geometry_source",
    "confiance", "needs_review", "notes",
]

CSHAPES_ASSET_NAME = "cshapes_spans.geojson"

# ISO3 présents dans la spec mais absents du gbOpen courant (pré-check API
# geoBoundaries : HTTP 404, 24.12.2026) — lignes actuel+ISO sans source
# geoBoundaries ; CShapes ne les modélise pas non plus → repli none +
# needs_review (arbitrage IHM ; une curation ultérieure — polygones curés ou
# autre source — reste possible hors périmètre de la Phase 0).
GEOBOUNDARIES_NOT_SERVED = {
    "ALA": (
        "Åland — geoBoundaries ne sert pas ALA en ADM0 (HTTP 404 au pré-check "
        "API gbOpen) ; CShapes ne modélise pas Åland → none. Arbitrage IHM "
        "(curation possible ultérieure)."
    ),
    "SXM": (
        "Saint-Martin (partie néerlandaise) — geoBoundaries ne sert pas SXM en "
        "ADM0 (HTTP 404 au pré-check API gbOpen) ; CShapes ne modélise pas "
        "Sint Maarten → none. Arbitrage IHM."
    ),
    "HKG": (
        "Hong Kong (RAS depuis 1997) — geoBoundaries ne sert pas HKG en ADM0 "
        "(HTTP 404 au pré-check API gbOpen) ; CShapes ne modélise pas "
        "Hong Kong → none. Arbitrage IHM."
    ),
    "MAC": (
        "Macao (RAS depuis 1999) — geoBoundaries ne sert pas MAC en ADM0 "
        "(HTTP 404 au pré-check API gbOpen) ; CShapes ne modélise pas Macao "
        "→ none. Arbitrage IHM."
    ),
    "IOT": (
        "Territoire britannique de l'océan Indien (BIOT) — geoBoundaries ne "
        "sert pas IOT en ADM0 (HTTP 404 au pré-check API gbOpen) ; CShapes "
        "n'a pas d'entité BIOT (cf. mapping « Îles britanniques de l'Océan "
        "Indien ») → none. Arbitrage IHM."
    ),
    "ESH": (
        "Sahara occidental — geoBoundaries ne sert pas ESH en ADM0 (HTTP 404 "
        "au pré-check API gbOpen) ; CShapes n'a que « Spanish Sahara » "
        "(gw 609, span 09.10.1958→12.11.1975) sans recouvrement avec la "
        "période COG 1994-présent → none. Arbitrage IHM."
    ),
}

# Groupements COG dont l'ISO3 est celui du pays métropolitain : l'ADM0
# geoBoundaries est un sur-ensemble (le pays entier), pas le groupement lui-
# même. Builder conservé (seule source propre disponible), confiance abaissée
# à medium + needs_review pour arbitrage IHM (même traitement que la
# « Turquie d'Europe » côté CShapes).
GROUP_ISO_SUPERSET = {
    "Territoires portugais de l’océan Atlantique": (
        "Le COG attribue l'ISO3 métropolitain PRT au groupement ; l'ADM0 "
        "geoBoundaries PRT est le Portugal entier — sur-ensemble des territoires "
        "atlantiques (Açores, Madère) : approximation documentée, à arbitrer "
        "en IHM."
    ),
    "Territoires espagnols en Afrique du Nord": (
        "Le COG attribue l'ISO3 métropolitain ESP au groupement ; l'ADM0 "
        "geoBoundaries ESP est l'Espagne entière — les enclaves nord-africaines "
        "(Ceuta, Melilla, plazas de soberanía) ne sont pas isolables en ADM0 : "
        "sur-ensemble documenté, à arbitrer en IHM."
    ),
}


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def parse_cs_date(value):
    """« 31.12.1885 23:00:00 » → date(1885, 12, 31). None si vide/absent."""
    if not value:
        return None
    head = str(value).split()[0]  # « 31.12.1885 »
    day, month, year = head.split(".")
    return date(int(year), int(month), int(day))


def iso(d):
    return d.isoformat() if d else ""


def classify(row):
    period = "historique" if row["end_date"] else "actuel"
    iso_part = "+ISO" if row["iso3166alpha3_code"] else "-ISO"
    return period + iso_part


def overlap_days(cog_start, cog_end, s_start, s_end):
    """Jours d'intersection entre la période COG [cog_start, cog_end[ (fin
    exclue) et le span CShapes [s_start, s_end] (fin incluse)."""
    lo = max(cog_start, s_start)
    hi = min(cog_end, s_end + timedelta(days=1))
    return (hi - lo).days if hi > lo else 0


def select_span(cog_start, cog_end, spans):
    """Renvoie (gwcode, span_start, span_end, feature, overlap) du span CShapes
    à intersection temporelle maximale avec la période COG, ou None."""
    cog_end = cog_end or TODAY
    best = None
    best_ov = 0
    for gwcode, s_start, s_end, feat in spans:
        s_start = s_start or FAR_PAST
        s_end = s_end or FAR_FUTURE
        ov = overlap_days(cog_start, cog_end, s_start, s_end)
        if ov > best_ov:
            best_ov = ov
            best = (gwcode, s_start, s_end, feat)
    if best is None:
        return None
    return (*best, best_ov)


def cle_of(gwcode, s_start, s_end):
    return f"g{gwcode}_{iso(s_start)}_{iso(s_end) or 'open'}"


# ---------------------------------------------------------------------------
# Chargement
# ---------------------------------------------------------------------------
def main():
    rows = json.loads(ROWS_JSON.read_text(encoding="utf-8"))
    cshapes = json.loads(CSHAPES_FULL.read_text(encoding="utf-8"))

    # Index CShapes : cntry_name -> [(gwcode, span_start, span_end, feature)]
    by_name = defaultdict(list)
    gwcode_per_name = defaultdict(set)
    for feat in cshapes["features"]:
        props = feat.get("properties", {})
        name = props.get("cntry_name")
        if not name:
            continue
        entry = (
            props.get("gwcode"),
            parse_cs_date(props.get("gwsdate")),
            parse_cs_date(props.get("gwedate")),
            feat,
        )
        by_name[name].append(entry)
        gwcode_per_name[name].add(props.get("gwcode"))

    warnings = []
    for name, gws in gwcode_per_name.items():
        if len(gws) > 1:
            warnings.append(f"homonymie CShapes : {name!r} a {len(gws)} gwcodes {sorted(gws)}")

    # span_key -> feature (gel, dédupliqué)
    frozen = {}
    spec_rows = []
    counts = defaultdict(int)
    no_overlap_rows = []

    for row in rows:
        code = row["insee_code"]
        label = row["label"]
        start = date.fromisoformat(row["start_date"])
        end = date.fromisoformat(row["end_date"]) if row["end_date"] else None
        iso3 = row["iso3166alpha3_code"] or ""
        klass = classify(row)

        builder = None
        cshapes_name = None
        confiance = "high"
        needs_review = False
        notes = ""
        parametres = {}
        asset = ""

        if klass == "actuel+ISO":
            # 215 lignes : contour ADM0 geoBoundaries actuel (étape 10).
            if iso3 in GEOBOUNDARIES_NOT_SERVED:
                # ISO3 absent du gbOpen (pré-check API) → pas de source.
                builder = "none"
                confiance = "low"
                needs_review = True
                notes = GEOBOUNDARIES_NOT_SERVED[iso3]
            else:
                builder = "geoboundaries_adm0"
                confiance = "high"
                notes = (
                    f"Contour ADM0 geoBoundaries {iso3} (étape 10, ODbL) — "
                    f"frontière actuelle du pays ; aucune modification "
                    f"revendiquée sur la période COG."
                )
                if label in GROUP_ISO_SUPERSET:
                    confiance = "medium"
                    notes = notes + " " + GROUP_ISO_SUPERSET[label]

        elif klass == "historique+ISO":
            # 3 lignes : géométrie historique CShapes malgré un ISO3 présent.
            key = (code, row["start_date"], row["end_date"])
            entry = HISTORICAL_ISO_MAP.get(key)
            if entry is None:
                builder = "none"
                confiance = "low"
                needs_review = True
                notes = "Mapping historique+ISO manquant — à curer."
            else:
                cshapes_name, confiance, notes = entry
                builder = "cshapes_span"

        elif klass == "historique-ISO":
            # 276 lignes : mapping par libellé.
            if label not in HISTORICAL_MAP:
                builder = "none"
                confiance = "low"
                needs_review = True
                notes = "Libellé historique absent du mapping — à curer."
            else:
                entry = HISTORICAL_MAP[label]
                if entry is None or entry[0] is None:
                    # none délibéré : (None, conf, note) ou None nu
                    builder = "none"
                    confiance = entry[1] if isinstance(entry, tuple) else "low"
                    notes = entry[2] if isinstance(entry, tuple) else ""
                    needs_review = True
                else:
                    cshapes_name, confiance, notes = entry
                    builder = "cshapes_span"

        else:  # actuel-ISO
            # 14 lignes : Kosovo (CShapes), Faisans (curé), 12 groupements (none).
            entry = CURRENT_NOISO_MAP.get(label)
            if entry is None:
                builder = "none"
                confiance = "low"
                needs_review = True
                notes = "Libellé actuel-sans-ISO absent du mapping — à curer."
            else:
                src_builder, source, confiance, notes = entry
                if src_builder == "cshapes_span":
                    builder = "cshapes_span"
                    cshapes_name = source
                elif src_builder == "curated_polygon":
                    builder = "curated"
                    parametres = {"curated_ref": source}
                else:
                    builder = "none"
                    needs_review = True

        # --- Sélection du span CShapes (si builder cshapes_span) ---
        if builder == "cshapes_span":
            spans = by_name.get(cshapes_name, [])
            if not spans:
                builder = "none"
                confiance = "low"
                needs_review = True
                notes = (notes + " " if notes else "") + (
                    f"Entité CShapes {cshapes_name!r} absente du jeu 2.1 — repli none."
                )
                cshapes_name = None
            else:
                sel = select_span(start, end, spans)
                if sel is None or sel[4] <= 0:
                    builder = "none"
                    confiance = "low"
                    needs_review = True
                    notes = (notes + " " if notes else "") + (
                        f"Aucun span CShapes {cshapes_name!r} ne recouvre la "
                        f"période {iso(start)}→{iso(end) or OPEN_LABEL} — repli none."
                    )
                    cshapes_name = None
                else:
                    gwcode, s_start, s_end, feat, ov = sel
                    cle = cle_of(gwcode, s_start, s_end)
                    parametres = {
                        "cshapes_cle": cle,
                        "gwcode": gwcode,
                        "cntry_name": cshapes_name,
                        "span_start": iso(s_start),
                        "span_end": iso(s_end),
                        "overlap_jours": ov,
                    }
                    asset = CSHAPES_ASSET_NAME
                    # gel du feature (dédup par cle)
                    if cle not in frozen:
                        frozen[cle] = {
                            "type": "Feature",
                            "properties": {
                                "cle": cle,
                                "gwcode": gwcode,
                                "cntry_name": cshapes_name,
                                "span_start": iso(s_start),
                                "span_end": iso(s_end),
                            },
                            "geometry": feat.get("geometry"),
                        }

        if builder == "none":
            parametres = {}
            asset = ""
            needs_review = True

        if not needs_review and confiance != "high":
            needs_review = True

        geometry_source = builder
        famille = row.get("_table", "")
        territoire = row.get("long_label") or label
        if territoire == label:
            territoire = label

        spec_rows.append({
            "insee_code": code,
            "label": label,
            "start_date": row["start_date"],
            "end_date": row["end_date"],
            "famille": famille,
            "territoire": territoire,
            "builder": builder,
            "iso3": iso3,
            "formes": "",
            "asset": asset,
            "parametres": json.dumps(parametres, ensure_ascii=False),
            "geometry_source": geometry_source,
            "confiance": confiance,
            "needs_review": str(bool(needs_review)),
            "notes": notes,
        })
        counts[builder] += 1
        counts[f"class:{klass}"] += 1
        if builder == "none" and klass != "none" and "repli none" in notes:
            no_overlap_rows.append((code, label, row["start_date"], row["end_date"]))

    # -------------------------------------------------------------------------
    # Écriture entites.csv
    # -------------------------------------------------------------------------
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    spec_path = OUT_DIR / "entites.csv"
    with open(spec_path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=SPEC_COLUMNS, quoting=csv.QUOTE_MINIMAL)
        writer.writeheader()
        writer.writerows(spec_rows)

    # -------------------------------------------------------------------------
    # Écriture asset CShapes gelé
    # -------------------------------------------------------------------------
    asset_path = OUT_DIR / CSHAPES_ASSET_NAME
    asset_fc = {
        "type": "FeatureCollection",
        "name": "cshapes_foreign_territories_spans",
        "crs": {"type": "name", "properties": {"name": "urn:ogc:def:crs:OGC:1.3:CRS84"}},
        "features": [frozen[k] for k in sorted(frozen)],
    }
    asset_path.write_text(
        json.dumps(asset_fc, ensure_ascii=False), encoding="utf-8"
    )

    # -------------------------------------------------------------------------
    # Draft GeoJSON IHM (géométries CShapes seules — geoBoundaries à l'étape 1)
    # -------------------------------------------------------------------------
    draft_features = []
    for spec in spec_rows:
        if spec["builder"] != "cshapes_span":
            continue
        params = json.loads(spec["parametres"])
        cle = params["cshapes_cle"]
        feat = frozen.get(cle)
        if not feat:
            continue
        draft_features.append({
            "type": "Feature",
            "properties": {
                "insee_code": spec["insee_code"],
                "label": spec["label"],
                "start_date": spec["start_date"],
                "end_date": spec["end_date"],
                "builder": spec["builder"],
                "geometry_source": spec["geometry_source"],
                "confiance": spec["confiance"],
                "needs_review": spec["needs_review"],
                "gwcode": params["gwcode"],
                "cntry_name": params["cntry_name"],
                "span_start": params["span_start"],
                "span_end": params["span_end"],
                "overlap_jours": params["overlap_jours"],
                "notes": spec["notes"],
            },
            "geometry": feat["geometry"],
        })
    draft_fc = {
        "type": "FeatureCollection",
        "name": "foreign_territories_draft_cshapes",
        "crs": {"type": "name", "properties": {"name": "urn:ogc:def:crs:OGC:1.3:CRS84"}},
        "features": draft_features,
    }
    DRAFT_OUT.write_text(json.dumps(draft_fc, ensure_ascii=False), encoding="utf-8")

    # -------------------------------------------------------------------------
    # Diagnostic
    # -------------------------------------------------------------------------
    print("=== Compte par builder ===")
    for b in ("geoboundaries_adm0", "cshapes_span", "curated", "none"):
        print(f"  {b:20s}: {counts[b]}")
    print("\n=== Compte par classe COG ===")
    for c in ("actuel+ISO", "actuel-ISO", "historique+ISO", "historique-ISO"):
        print(f"  {c:16s}: {counts[f'class:{c}']}")
    print(f"\n=== Asset CShapes gelé : {len(frozen)} spans distincts ===")
    print(f"    fichier : {asset_path} ({asset_path.stat().st_size/1e6:.1f} Mo)")
    print(f"=== Draft IHM : {len(draft_features)} features CShapes ===")
    print(f"    fichier : {DRAFT_OUT}")
    print(f"\n=== Spec : {len(spec_rows)} lignes → {spec_path} ===")
    if no_overlap_rows:
        print(f"\n=== AVIS : {len(no_overlap_rows)} lignes cshapes→none (pas de recouvrement) ===")
        for code, label, s, e in no_overlap_rows[:40]:
            print(f"  {code} {label!r} {s}→{e or 'ouvert'}")
    if warnings:
        print(f"\n=== AVIS mapping ({len(warnings)}) ===")
        for w in warnings:
            print("  " + w)


if __name__ == "__main__":
    main()