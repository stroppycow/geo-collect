# `reference/` — archive non-normative (IHM v1 + code d'acquisition)

Code d'**archive** de l'IHM d'annotation v1 (port 5004) et du workflow
d'acquisition qui a produit la spec `config/external/foreign_territories/`
(jalon 1 de la spécification `../SPECIFICATION.md`).

**Cette archive est non-normative** : la spécification `../SPECIFICATION.md`
est le seul document contractuel pour la reconstruction de l'application.
L'IHM v1 sert de référence comportementale (le point de depart fonctionnel)
et le code d'acquisition documente le contrat de données (préparation des
géométries, gel des assets, mise à jour de la spec).

## Contenu

| Répertoire | Contenu | Origine |
|---|---|---|
| `ihm/` | Serveur (`foreign_territories_ihm.py`, stdlib Python) + frontend statique (Leaflet vendored, `index.html`, `app.js`, `app.css`) | `/tmp/opencode/foreign-territories/ihm/` au 2026-12-24 |
| `acquisition/` | `mapping.py` (mapping FR → source), `build_spec.py` (phase 0 : spec + asset CShapes gelé), `download_ohm_relations.py` (Overpass OHM/OSM), `freeze_ohm_asset.py` (gel de l'asset OHM), `update_spec_ohm.py` (intégration des rejets IHM dans la spec), `prepare_ihm_data.py` (préparation des données IHM v1) | `/tmp/opencode/foreign-territories/` au 2026-12-24 |

## Exclusions volontaires

- **Caches Overpass bruts** (`*_raw.json`, `hk913110.json`, sondes
  `ohm_probe*`) : artefacts d'exploration, pas du code ;
- **Brouillons et données générées** (`draft_entities.geojson`,
  `ohm_relations_draft.geojson`, `ihm/data/entities.geojson`,
  `ihm/backups/`) : les données canoniques vivent dans le dépôt
  (`config/external/foreign_territories/`, `output/`) ;
- **Journaux** (`ihm.log`, `ihm-access.log`, `*_log.txt`) ;
- **Scripts d'exploration ponctuelle** (`ohm_probe*.py`,
  `explore_borneo.py`, `measure_borneo.py`, `precheck_*.py`,
  `run_step10.py`, `gen_yaml_block.py`, `test_read_asset.py`).

## Limites connues de l'IHM v1 (corrigées par la spec)

- Pas de tableau de bord (seulement une ligne de progression) ;
- Liste plate : les 42 codes INSEE porteurs de plusieurs lignes COG
  (successions de statuts) sont noyés dans la liste ;
- Pas de raccourcis clavier ;
- Une seule géométrie visible par entité (pas de comparaison de sources) ;
- Aucun indicateur de sanity (les aires anomalies — géométries
  « waters-inclusive » type Samoa 12 891 km² — ne sont détectables qu'en
  lisant les notes).
