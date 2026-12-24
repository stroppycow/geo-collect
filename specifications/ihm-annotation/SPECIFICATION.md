# Spécification — IHM d'annotation des contours des pays et territoires étrangers

> **Statut** — Document **normatif** : il décrit l'application d'annotation
> à reconstruire **de zéro** par un agent. L'IHM v1 (port 5004) et le code
> d'acquisition qui a produit la spec sont archivés dans
> [`reference/`](reference/README.md) — **non normatifs**, utiles comme
> référence comportementale et contrat de données.

## 1. Objet et périmètre

L'application est une **IHM locale d'annotation** des contours proposés pour
les 508 lignes des registres COG `pays` + `territoires` (les pays et
territoires étrangers référencés par la nomenclature INSEE, période
1943-01-01 → présent), produites par l'étape 15 de la chaîne
`foreign_territories_geometries` (406 lignes avec géométrie, 102 sans
source fiable).

Elle sert à **arbitrer chaque proposition** : valider, rejeter (avec note),
comparer les sources candidates, détecter les anomalies — et consigner les
décisions dans le sidecar `config/external/foreign_territories/foreign_territories_review.json`,
qui alimente en retour la spec `entites.csv` (boucle d'annotation :
décision → intégration spec → régénération étape 15 → relecture).

### Artefacts du dépôt utilisés (contrats de données)

| Artefact | Rôle |
|---|---|
| `config/external/foreign_territories/entites.csv` | La spec : 508 lignes × 15 colonnes (`insee_code`, `label`, `start_date`, `end_date`, `famille`, `territoire`, `builder`, `iso3`, `formes`, `asset`, `parametres`, `geometry_source`, `confiance`, `needs_review`, `notes`) — une ligne par registre COG, clé `(insee_code, start_date)` unique |
| `config/external/foreign_territories/foreign_territories_review.json` | Le sidecar : décisions d'annotation (format §6) — **seul état écrit par l'application** |
| `output/15_processing/pays_et_territoires_etrangers_1943_current.geojson` | La partition étape 15 : les 406 lignes écrites avec géométrie + provenance (12 colonnes) — source des géométries affichées |
| `config/external/foreign_territories/cshapes_spans.geojson` | Asset gelé : 125 spans CShapes 2.1 (géométries complètes) — source des candidats CShapes |
| `config/external/foreign_territories/ohm_relations.geojson` | Asset gelé : 18 relations OHM/OSM — source des candidats OHM/OSM |
| `output/10_processing/cleaned/geoBoundaries-<ISO3>-ADM0.parquet` | Tables ADM0 geoBoundaries (207 ISO3) — source des candidats « contour actuel » |

Aucun autre fichier du dépôt n'est lu ni écrit par l'application.

## 2. Non-objectifs (rejets assumés)

Trois fonctionnalités ont été **explicitement rejetées** ; l'agent ne doit
pas les implémenter :

1. **Historique append-only des décisions** — la réversibilité repose sur
   **git** : le sidecar est committé à chaque jalon d'annotation ; annuler
   une décision = `git revert`. Pas de table d'historique dans
   l'application.
2. **Export / sauvegardes applicatives** — pas d'export CSV/GeoJSON ni de
   gestion de sauvegardes côté IHM. L'écriture atomique du sidecar
   (tmp + `os.replace`) est conservée — c'est une sécurité d'écriture, pas
   une fonctionnalité.
3. **Annotation en masse** — chaque décision est prise entité par entité.
   Pas de « tout valider », pas de sélection multiple.

## 3. Cadre méthodologique (hérité de la chaîne)

- **Approximation documentée, jamais inventée** : l'application affiche les
  propositions telles quelles (source, confiance, `needs_review`, notes
  d'approximation) ; elle n'en crée aucune.
- **Jamais-fail par entité** : une entité sans géométrie (102 lignes `none`,
  ou construction sautée) reste visible dans la liste avec son statut
  « sans source » — elle n'est jamais masquée.
- **Sobriété** : aucune dépendance nouvelle. Serveur en **stdlib Python**
  (`http.server`), frontend en **Leaflet vendored** (aucun build, aucun
  CDN), pas de base de données.

## 4. Architecture

```
┌─────────────────────────────┐      ┌──────────────────────────────┐
│ Navigateur (frontend)       │      │ Serveur (stdlib Python)      │
│  index.html + app.js + css  │◄────►│  ThreadingHTTPServer :5004   │
│  Leaflet (vendored)         │ HTTP │  ├─ lit la spec + sidecar    │
│  aucune dépendance externe  │      │  ├─ lit la partition étape 15│
└─────────────────────────────┘      │  └─ écrit le sidecar (atomique)
                                     └──────────────────────────────┘
```

- **Serveur** : un module Python autonome (`ihm_annotation.py`), stdlib
  uniquement (`http.server.ThreadingHTTPServer`, `json`, `threading`,
  `os`, `shutil`, `datetime`, `argparse`). Écriture du sidecar sous
  verrou (`threading.Lock`), atomique (tmp + `os.replace`), avec sauvegarde
  horodatée locale facultative (détail d'implémentation, pas une
  fonctionnalité — cf. §2.2).
- **Frontend** : `static/index.html` + `static/app.js` + `static/app.css` +
  Leaflet vendored (`leaflet.js`, `leaflet.css` — copier depuis
  `reference/ihm/static/`). Zéro framework, zéro bundler.
- **Préparation des données** : `prepare_data.py` (stdlib + DuckDB du dépôt,
  comme `reference/acquisition/prepare_ihm_data.py`) fusionne les artefacts
  du §1 en `data/entities.geojson` servie en statique. Exécuté avant le
  serveur ; relançable après chaque régénération de la partition.
- **Déploiement** : port **5004** par défaut ; accès via l'ingress SSP
  Cloud `https://user-shz42c-98637-0.user.lab.sspcloud.fr/proxy/5004/` ;
  le serveur tolère le préfixe de proxy `/proxy/<port>/` (normalisation de
  route — voir `reference/ihm/foreign_territories_ihm.py`, méthode
  `_route`).

## 5. Préparation des données (`prepare_data.py`)

Entrées : les 6 artefacts du §1. Sortie : `data/entities.geojson` —
une FeatureCollection, **une feature par ligne de spec (508)**, triée par
`(insee_code, start_date)`.

Propriétés de chaque feature :

| Propriété | Source |
|---|---|
| `key` (`"<insee_code>|<start_date>"`), `insee_code`, `label`, `start_date`, `end_date`, `famille`, `territoire`, `builder`, `iso3`, `formes`, `asset`, `parametres` (JSON déballé), `geometry_source`, `confiance`, `needs_review` (booléen), `notes` | `entites.csv` |
| `geometry` | partition étape 15 (null si absente — 102 lignes) |
| `aire_km2` | aire sphéroïde calculée sur la géométrie **complète** de la partition |
| `candidats` | tableau de géométries alternatives (§8.5), **au plus 4 au total** (priorité : ADM0 actuel, puis spans CShapes par recouvrement décroissant, puis relations OHM/OSM), simplifiées pour l'affichage (`ST_Simplify(…, 0.01)` — ~1 km) |
| `alertes` | indicateurs de sanity calculés à la préparation (§8.6), sauf `rejet_sans_note` (calculé côté serveur) : tableau de codes |

Géométries **simplifiées uniquement pour l'affichage** de la carte
(tolérance 0,01° — les géométries complètes font des millions de points
pour AUS/NZL) ; les aires et alertes sont toujours calculées sur les
géométries complètes. Aucune géométrie inventée : une entité sans source
reste sans géométrie.

## 6. Contrat du sidecar (seul état écrit)

```json
{
  "entites": {
    "<insee_code>|<start_date>": {
      "decision": "validee" | "rejetee",
      "note": "<texte libre, optionnel>",
      "horodatage": "<ISO 8601 secondes>"
    }
  },
  "final": { "valide": false, "note": "", "horodatage": null }
}
```

- Clés `code|start_date` — uniques sur les 508 lignes ;
- `decision: null` côté API = **effacer** la décision (retirer la clé) ;
- `final` : validation globalisée de l'annotation (bloc unique, pas
  historique) ;
- Écriture **atomique** (tmp + `os.replace`) sous verrou ; le serveur relit
  le sidecar à chaque requête (pas de cache serveur des décisions) ;
- **Réversibilité = git** : le sidecar est committé à chaque jalon ;
  l'application n'implémente ni historique ni export (cf. §2).

## 7. Contrat HTTP

### GET

| Route | Réponse |
|---|---|
| `/` | `index.html` |
| `/ping` | texte `pong — <horodatage>` |
| `/static/<fichier>` | fichiers statiques (Content-Type par extension, garde anti-traversée) |
| `/data/entities.geojson` | la FeatureCollection préparée (§5) |
| `/api/entities` | `{ "entites": [ …métadonnées + décision/note/horodatage fusionnés depuis le sidecar… ], "final": {…}, "horodatage": "…" }` |
| `/api/final` | le bloc `final` du sidecar |

### POST

| Route | Corps | Effet |
|---|---|---|
| `/api/decision` | `{ "key": "<code>|<date>", "decision": "validee"\|"rejetee"\|null, "note": "…" }` | écrit (ou efface) la décision dans le sidecar ; `400` si clé ou décision invalide |
| `/api/final` | `{ "valide": true\|false, "note": "…" }` | écrit le bloc `final` |

Toutes les réponses JSON en `application/json; charset=utf-8`,
`Cache-Control: no-store`. Journal d'accès maison (append, horodaté).

## 8. Exigences fonctionnelles

### 8.1 Socle (comportement de l'IHM v1 — voir `reference/`)

L'application reconstruite conserve le socle fonctionnel de v1 : liste
filtrable (chips famille, builder, `needs_review`, décision) + recherche
(code, label, ISO3, notes) ; carte Leaflet (tuiles OSM plan + satellite
Esri, légende par builder, couleurs par builder) ; fiche entité complète
(période COG, builder, `geometry_source`, ISO3, asset, aire, confiance,
`needs_review`, notes, détails par builder — gwcode/span/recouvrement
CShapes, liens de relations OHM/OSM, union) ; actions valider / rejeter /
effacer avec note ; progression `N/508 décidées · needs_review X/Y` ;
validation finalisée (modale + résumé).

### 8.2 R2 — Tableau de bord

Un **panneau tableau de bord** (onglet ou bandeau repliable) calculé côté
client depuis `/api/entities` :

- progression globale : décidées / 508, `needs_review` décidées / total ;
- ventilation par **famille** (pays / territoires) et par **builder** :
  counts + décisions (validées / rejetées / sans décision) ;
- répartition des **confiances** (high / medium / low) ;
- état des géométries : avec géométrie (406) / sans source (102) ;
- **rejets** : liste des entités rejetées avec leurs notes (chaque rejet
  est une action à-intégrer dans la spec — cf. §9) ;
- statut de la **validation finalisée**.

Chiffres cliquables : un compte filtre la liste (ex. clic « rejetées » →
liste filtrée).

### 8.3 R3 — Groupement par code + frise chronologique

99 codes INSEE portent **plusieurs lignes COG** (42 avec plusieurs
libellés distincts — successions de statuts : Bornéo 99225 → 5 lignes
1943 / 1946 / 1963 / 1984 / 2019 ; Hong Kong 99230 → colonie 1943 /
RAS 1997 ; URSS 99123 → 16 lignes ; …). Exigences :

- la liste **groupe les lignes par `insee_code`** (groupes repliables,
  libellé = code + libellé le plus long du groupe + badge du nombre de
  lignes) ; le mode « liste plate » (v1) reste disponible (bascule) ;
- la fiche entité affiche une **frise chronologique** du code : une barre
  horizontale par ligne COG du même code, positionnée sur
  `[start_date, end_date[` (les lignes ouvertes s'étendent jusqu'à
  aujourd'hui), colorée par builder, surlignée par décision (verte
  validée, rouge rejetée, grise sans décision) ; la ligne courante est
  marquée;
- un clic sur une barre de la frise **sélectionne** la ligne correspondante.

### 8.4 R4 — Raccourcis clavier

Raccourcis globaux (désactivés quand le focus est dans un champ de saisie
— `input`, `textarea`, `select`) :

| Touche | Action |
|---|---|
| `j` / `↓`, `k` / `↑` | entité suivante / précédente (liste filtrée, groupes dépliés) |
| `v` | valider l'entité sélectionnée |
| `r` | rejeter l'entité sélectionnée |
| `e` / `Retour arrière` | effacer la décision |
| `n` | aller à l'entité `needs_review` sans décision suivante |
| `/` | focus sur la recherche |
| `Échap` | fermer la modale / quitter la recherche |
| `?` | afficher/masquer l'aide des raccourcis (modale) |

Chaque action clavier est aussi un bouton (mêmes handlers) ; les décisions
clavier passent par la même API que les clics.

### 8.5 R5 — Comparaison multi-sources

Pour l'entité sélectionnée, la fiche liste les **candidats** (préparés au
§5, au plus 4, hors la proposition courante) et permet de les **superposer
à la carte** (case par candidat, couleur dédiée + légende, aires
affichées) :

| Candidat | Source | Règle de préparation |
|---|---|---|
| Contour actuel (ADM0) | `geoBoundaries-<ISO3>-ADM0.parquet` | si la ligne a un `iso3` — même quand le builder est `cshapes_span`/`ohm_relation` (le pays a existé plus tard ou ailleurs) |
| Spans CShapes | `cshapes_spans.geojson` | spans dont le nom correspond au pays/territoire et l'intersection temporelle avec la période COG est non nulle, triés par recouvrement décroissant (max 3) |
| Relations OHM/OSM | `ohm_relations.geojson` | relations dont `cog_key` correspond ou dont la période source recouvre la période COG (max 2) |

Chaque candidat affiche : source, période, aire, recouvrement temporel
(quand pertinent). **Aucun appel réseau** : uniquement les artefacts gelés
du dépôt. La comparaison sert l'arbitrage (ex. Chine 99216 : span CShapes
vs alternatives) ; elle ne modifie pas la proposition.

### 8.6 R6 — Indicateurs de sanity

Chaque entité porte des **alertes** (codes, préparés au §5 — sauf
`rejet_sans_note`, cf. fin de section — affichées en badges dans la liste
et la fiche, agrégées au tableau de bord) :

| Code | Signification | Calcul |
|---|---|---|
| `approximation_documentee` | approximation documentée dans les notes | les notes portent un marqueur d'approximation (eaux, zone tampon, sur-ensemble, groupement, approximati…) — remonte les approximations documentées (Sint Maarten, Macao, Hong Kong, Samoa, supersets coloniaux — 12 entités sur les données courantes) |
| `geom_ponctuelle` | géométrie ponctuelle là où un contour est attendu | type `Point` (informatif : l'Île des Faisans 99162 est légitimement un POINT) |
| `recouvrement_faible` | ancrage temporel faible | builder `cshapes_span`/`ohm_relation`/`osm_relation` et recouvrement COG < 30 jours (ex. URSS 1991 : span de 6 jours) |
| `iso3_manquant` | spec incomplète | builder `geoboundaries_adm0` sans `iso3` (0 entité sur les données courantes — défensif) |
| `sans_geometrie` | construction sautée | builder ≠ `none` mais géométrie absente de la partition (0 entité — défensif) |
| `rejet_sans_note` | rejet sans justification | décision `rejetee` sans note (vérifié à la lecture du sidecar, côté serveur) |

**Pas d'alerte sur l'aire** : les aires de cette collection sont légitimement
extrêmes dans les deux sens (Vatican 0,5 km², URSS 22 M km²) — toute
détection statistique produirait des faux positifs. L'aire reste affichée
(fiche, candidats, tableau de bord) ; les géométries « waters-inclusive »
sont documentées dans les notes et remontées par `approximation_documentee`.

Les seuils sont des **constantes documentées** du module de préparation
(ajustables sans changer le contrat). Exception : `rejet_sans_note` dépend
de l'état vivant du sidecar — il est calculé **côté serveur** à la lecture
de `/api/entities` (fusion décision + alertes préparées), pas à la
préparation.

## 9. Boucle d'annotation (rappel du workflow)

1. annoter dans l'IHM → décisions dans le sidecar ;
2. **commit git du sidecar** (jalon) — réversibilité ;
3. intégrer les rejets porteurs de source dans la spec (`entites.csv` +
   assets gelés — cf. `reference/acquisition/update_spec_ohm.py`) ;
4. régénérer la partition (étape 15) puis `prepare_data.py` ;
5. relire.

L'application **n'écrit jamais la spec ni la partition** — seulement le
sidecar.

## 10. Critères d'acceptation

1. `prepare_data.py` produit 508 features (406 avec géométrie, 102 sans),
   clés `code|start_date` uniques, `needs_review` en booléen ;
2. le serveur démarre sur le port 5004 (stdlib seul), répond à `/ping`,
   sert la spec fusionnée des décisions via `/api/entities` ;
3. aller-retour décision : POST `/api/decision` (valider, rejeter, effacer)
   → sidecar écrit atomiquement, rechargé tel quel par `/api/entities` ;
   fichier sidecar conforme au contrat §6 (clé, `decision`, `note`,
   `horodatage`) ;
4. validation finalisée : POST `/api/final` → bloc `final` conforme ;
5. R2 : le tableau de bord affiche les compteurs du §8.2, les clics
   filtrent la liste ;
6. R3 : les 99 codes multi-lignes sont groupés ; la frise affiche les
   barres par ligne COG du code avec décision colorée ; un clic sélectionne ;
7. R4 : les 8 lignes de raccourcis du §8.4 fonctionnent, inertes dans les
   champs de saisie ;
8. R5 : au moins un candidat affiché pour une entité `iso3` (ADM0) et une
   entité CShapes multi-spans (ex. Chine 99216) ; superposition/désactivation
   à la carte ;
9. R6 : les 6 codes d'alerte sont calculés et affichés ;
   `approximation_documentee` se déclenche pour Samoa 99506 (12 891 km²,
   limites incluant les eaux — approximation documentée) et
   `geom_ponctuelle` pour l'Île des Faisans 99162 ;
10. aucune dépendance nouvelle (stdlib serveur, Leaflet vendored, pas de
    build) ; aucune écriture hors sidecar ;
11. réversibilité : `git diff` du sidecar montre uniquement les décisions
    du jalon en cours.

## 11. Lancement

```bash
# préparation des données (après régénération éventuelle de la partition)
.venv/bin/python prepare_data.py

# serveur
.venv/bin/python ihm_annotation.py                # 0.0.0.0:5004
.venv/bin/python ihm_annotation.py --port 8010 --host 127.0.0.1
```

Accès : `https://user-shz42c-98637-0.user.lab.sspcloud.fr/proxy/5004/`.

## 12. Référence (non normative)

[`reference/`](reference/README.md) : IHM v1 (serveur + frontend) et code
d'acquisition (mapping, spec, gel des assets, OHM/OSM, préparation des
données). Caches Overpass bruts, brouillons, journaux et données générées
exclus de l'archive.
