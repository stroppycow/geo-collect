#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""IHM locale d'annotation des contours des pays et territoires étrangers.

Sert les 508 lignes des registres COG ``insee_pays`` + ``insee_territoire``
(spéc ``config/external/foreign_territories/entites.csv``, étape 15) sur une
carte Leaflet :

- liste filtrable (famille, builder, needs_review, décision) + recherche,
  avec statut de décision par entité ;
- carte : contour proposé (couleur = builder), tuiles OSM/Esri ;
- fiche entité : période COG, builder, aire réelle, confiance,
  ``needs_review``, notes d'approximation ;
- actions par entité : **valider** / **rejeter** + note de relecture —
  écriture atomique dans le sidecar historisé
  ``config/external/foreign_territories/foreign_territories_review.json``
  (clés ``code|start_date``, uniques sur les 508 lignes) ;
- validation finalisée globalisée (bloc ``final`` du sidecar).

Les données sont lues dans ``/tmp/opencode/foreign-territories/ihm/data``
(préparées par ``prepare_ihm_data.py`` à partir de la spec, du draft CShapes
et des parquets geoBoundaries de l'étape 10).

Zéro dépendance : stdlib uniquement. Lancement :

    .venv/bin/python foreign_territories_ihm.py           # 0.0.0.0:5004
    .venv/bin/python foreign_territories_ihm.py --port 8010 --host 127.0.0.1

Accès via l'ingress SSP Cloud :
    https://user-shz42c-98637-0.user.lab.sspcloud.fr/proxy/5004/
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import threading
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

REPO_ROOT = "/home/onyxia/work/geo-collect"
SIDECAR_PATH = os.path.join(
    REPO_ROOT, "config", "external", "foreign_territories",
    "foreign_territories_review.json",
)
WORK_DIR = "/tmp/opencode/foreign-territories/ihm"
DATA_DIR = os.path.join(WORK_DIR, "data")
STATIC_DIR = os.path.join(WORK_DIR, "static")
BACKUP_DIR = os.path.join(WORK_DIR, "backups")
ACCESS_LOG = os.path.join(WORK_DIR, "ihm-access.log")

LOCK = threading.Lock()


# ------------------------------------------------------------------ sidecar

def read_sidecar() -> dict:
    try:
        with open(SIDECAR_PATH, encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, json.JSONDecodeError):
        data = {}
    data.setdefault("entites", {})
    if not isinstance(data.get("final"), dict):
        data["final"] = {"valide": False, "note": "", "horodatage": None}
    return data


def write_sidecar(data: dict) -> None:
    """Écriture atomique (tmp + os.replace) avec sauvegarde horodatée."""
    os.makedirs(BACKUP_DIR, exist_ok=True)
    if os.path.exists(SIDECAR_PATH):
        stamp = datetime.now().strftime("%Y%m%d-%H%M%S-%f")
        shutil.copy2(SIDECAR_PATH,
                     os.path.join(BACKUP_DIR, f"foreign_territories_review.{stamp}.json"))
        backups = sorted(
            name for name in os.listdir(BACKUP_DIR)
            if name.startswith("foreign_territories_review.")
        )
        for old in backups[:-20]:
            os.remove(os.path.join(BACKUP_DIR, old))
    tmp = SIDECAR_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
        f.write("\n")
    os.replace(tmp, SIDECAR_PATH)


# ------------------------------------------------------------------ entités

def entity_key(insee_code: str, start_date: str) -> str:
    return f"{insee_code}|{start_date}"


_META_CACHE: dict = {}


def load_entities_meta() -> list[dict]:
    """Métadonnées des 508 entités (sans la géométrie — la carte la charge
    séparément via /data/entities.geojson)."""
    if "metas" not in _META_CACHE:
        with open(os.path.join(DATA_DIR, "entities.geojson"), encoding="utf-8") as f:
            fc = json.load(f)
        metas = []
        for feat in fc["features"]:
            p = dict(feat["properties"])
            metas.append(p)  # key déjà présent (préparé par prepare_ihm_data)
        _META_CACHE["metas"] = metas
    return _META_CACHE["metas"]


# ------------------------------------------------------------------ serveur

class Handler(BaseHTTPRequestHandler):
    server_version = "ForeignTerritoriesIHM/1.0"

    # -- routage -------------------------------------------------------

    @staticmethod
    def _route(path: str) -> str:
        """Normalise la route : tolère les proxys à préfixe type SSP Cloud
        /proxy/<port>/ — que le préfixe ait été supprimé ou non en amont —
        et le slash final des pages."""
        parts = path.split("/")
        if len(parts) >= 3 and parts[1] == "proxy" and parts[2].isdigit():
            path = "/" + "/".join(parts[3:])
        if len(path) > 1:
            path = path.rstrip("/")
        return path or "/"

    def log_message(self, fmt, *args):  # journal maison, pas celui de http.server
        pass

    def _send(self, code: int, body, ctype: str = "application/json; charset=utf-8"):
        data = body if isinstance(body, bytes) else body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)
        self._access_log(code, len(data))

    def _access_log(self, code: int, size: int):
        try:
            with open(ACCESS_LOG, "a", encoding="utf-8") as f:
                f.write(
                    f"{datetime.now().strftime('%H:%M:%S')} {self.client_address[0]} "
                    f"{self.command} {self.path} -> {code} ({size} o)\n"
                )
        except OSError:
            pass

    def _payload(self) -> dict:
        n = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(n) if n else b"{}"
        try:
            return json.loads(raw or b"{}")
        except json.JSONDecodeError:
            return {}

    _STATIC_TYPES = {
        ".js": "application/javascript; charset=utf-8",
        ".css": "text/css; charset=utf-8",
        ".html": "text/html; charset=utf-8",
        ".geojson": "application/geo+json; charset=utf-8",
        ".json": "application/json; charset=utf-8",
        ".png": "image/png",
        ".svg": "image/svg+xml",
    }

    def _send_file(self, root: str, rel: str):
        root = os.path.realpath(root)
        full = os.path.realpath(os.path.join(root, rel))
        if not full.startswith(root + os.sep) or not os.path.isfile(full):
            return self._send(404, json.dumps({"error": "fichier inconnu"}))
        ctype = self._STATIC_TYPES.get(os.path.splitext(full)[1],
                                       "application/octet-stream")
        with open(full, "rb") as f:
            self._send(200, f.read(), ctype)

    # -- GET ------------------------------------------------------------

    def do_GET(self):
        path = self._route(urlparse(self.path).path)
        if path == "/":
            return self._send_file(STATIC_DIR, "index.html")
        if path == "/ping":
            return self._send(200, f"pong — {datetime.now().isoformat(timespec='seconds')}",
                              "text/plain; charset=utf-8")
        if path.startswith("/static/"):
            return self._send_file(STATIC_DIR, path[len("/static/"):])
        if path.startswith("/data/"):
            return self._send_file(DATA_DIR, path[len("/data/"):])
        if path == "/api/entities":
            return self._api_entities()
        if path == "/api/final":
            with LOCK:
                return self._send(200, json.dumps(read_sidecar()["final"],
                                                  ensure_ascii=False))
        return self._send(404, json.dumps({"error": f"route inconnue : {path}"}))

    def _api_entities(self):
        with LOCK:
            sidecar = read_sidecar()
        decisions = sidecar["entites"]
        out = []
        for meta in load_entities_meta():
            key = meta["key"]
            dec = decisions.get(key) or {}
            meta = dict(meta)
            meta["decision"] = dec.get("decision")
            meta["note"] = dec.get("note", "")
            meta["horodatage"] = dec.get("horodatage")
            out.append(meta)
        self._send(200, json.dumps({
            "entites": out,
            "final": sidecar["final"],
            "horodatage": datetime.now().isoformat(timespec="seconds"),
        }, ensure_ascii=False))

    # -- POST -----------------------------------------------------------

    def do_POST(self):
        path = self._route(urlparse(self.path).path)
        payload = self._payload()
        if path == "/api/decision":
            return self._api_decision(payload)
        if path == "/api/final":
            return self._api_final(payload)
        return self._send(404, json.dumps({"error": f"route inconnue : {path}"}))

    def _api_decision(self, payload: dict):
        key = str(payload.get("key") or "")
        decision = payload.get("decision")
        note = str(payload.get("note") or "")
        if "|" not in key:
            return self._send(400, json.dumps({"error": "clé invalide (code|date)"}))
        if decision not in ("validee", "rejetee", None):
            return self._send(400, json.dumps(
                {"error": "decision doit être validee, rejetee ou null"}))
        with LOCK:
            sidecar = read_sidecar()
            if decision is None:
                sidecar["entites"].pop(key, None)
            else:
                sidecar["entites"][key] = {
                    "decision": decision,
                    "note": note,
                    "horodatage": datetime.now().isoformat(timespec="seconds"),
                }
            write_sidecar(sidecar)
        return self._send(200, json.dumps({"ok": True, "key": key,
                                           "decision": decision},
                                          ensure_ascii=False))

    def _api_final(self, payload: dict):
        valide = bool(payload.get("valide"))
        note = str(payload.get("note") or "")
        with LOCK:
            sidecar = read_sidecar()
            sidecar["final"] = {
                "valide": valide,
                "note": note,
                "horodatage": datetime.now().isoformat(timespec="seconds"),
            }
            write_sidecar(sidecar)
        return self._send(200, json.dumps({"ok": True, "final": sidecar["final"]},
                                          ensure_ascii=False))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=5004)
    parser.add_argument("--host", default="0.0.0.0")
    args = parser.parse_args()
    os.makedirs(BACKUP_DIR, exist_ok=True)
    server = ThreadingHTTPServer((args.host, args.port), Handler)
    print(f"IHM pays et territoires étrangers sur http://{args.host}:{args.port}/ "
          f"(sidecar : {SIDECAR_PATH})", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
