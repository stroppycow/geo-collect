/* IHM pays et territoires étrangers — annotation étape 15.
   Zéro dépendance hors Leaflet. Adapté de l'IHM anciennes colonies (5003) :
   pas d'arbitrages (annotation par ligne), filtres builder/needs_review/
   décision, couleurs par builder. */
"use strict";

const FAM_LABELS = { pays: "Pays", territoires: "Territoires" };
const BUILDER_LABELS = {
  geoboundaries_adm0: "geoBoundaries ADM0 (actuel)",
  cshapes_span: "CShapes span (historique)",
  ohm_relation: "OpenHistoricalMap (historique)",
  osm_relation: "OpenStreetMap (actuel)",
  curated: "Curé (géométrie validée)",
  none: "Sans source",
};
const BUILDER_COLORS = {
  geoboundaries_adm0: "#2980b9",
  cshapes_span: "#e67e22",
  ohm_relation: "#16a085",
  osm_relation: "#27ae60",
  curated: "#8e44ad",
  none: "#7f8c8d",
};

let metas = [];            // métadonnées + décisions (via /api/entities)
let geoById = {};          // key -> geometry (via /data/entities.geojson)
let finalBlock = { valide: false, note: "", horodatage: null };

let map, proposedLayer, allLayer;
let currentFam = "all";
let currentBuilder = "all";
let currentReview = "all";
let currentDecision = "all";
let currentSearch = "";
let selectedKey = null;

const $ = (sel) => document.querySelector(sel);

function fmtNum(n) {
  if (n === "" || n === null || n === undefined) return "—";
  const x = Number(n);
  return Number.isFinite(x)
    ? x.toLocaleString("fr-FR", { maximumFractionDigits: 1 })
    : String(n);
}

function statusOf(m) {
  if (m.decision === "validee") return { cls: "validee", txt: "validée" };
  if (m.decision === "rejetee") return { cls: "rejetee", txt: "rejetée" };
  if (m.builder === "none" || !geoById[m.key])
    return { cls: "sans_source", txt: "sans source" };
  return { cls: "propose", txt: "proposée" };
}

/* ---------------------------------------------------------------- données */

async function loadAll() {
  const [entRes, geoRes] = await Promise.all([
    fetch("api/entities").then((r) => r.json()),
    fetch("data/entities.geojson").then((r) => r.json()),
  ]);
  metas = entRes.entites;
  finalBlock = entRes.final || finalBlock;
  geoById = {};
  for (const f of geoRes.features) {
    if (f.geometry) geoById[f.properties.key] = f.geometry;
  }
  renderAll();
}

async function refreshDecisions() {
  const entRes = await fetch("api/entities").then((r) => r.json());
  metas = entRes.entites;
  finalBlock = entRes.final || finalBlock;
  renderList();
  renderProgress();
}

/* ------------------------------------------------------------------ rendu */

function renderAll() {
  renderChips();
  renderFilters();
  renderList();
  renderProgress();
  initMap();
}

function renderChips() {
  const fams = ["all", ...Object.keys(FAM_LABELS)];
  $("#fam-chips").innerHTML = fams
    .map((f) => {
      const label = f === "all" ? "Toutes" : FAM_LABELS[f];
      const n = f === "all" ? metas.length
        : metas.filter((m) => m.famille === f).length;
      return `<button class="chip ${f === currentFam ? "active" : ""}"
        data-fam="${f}">${label} (${n})</button>`;
    })
    .join("");
  for (const el of document.querySelectorAll("#fam-chips .chip")) {
    el.addEventListener("click", () => {
      currentFam = el.dataset.fam;
      renderChips();
      renderList();
    });
  }
}

function renderFilters() {
  const sel = $("#flt-builder");
  const builders = [...new Set(metas.map((m) => m.builder))].sort();
  sel.innerHTML = '<option value="all">Tous les builders</option>' +
    builders.map((b) => {
      const n = metas.filter((m) => m.builder === b).length;
      return `<option value="${b}" ${b === currentBuilder ? "selected" : ""}>` +
        `${BUILDER_LABELS[b] || b} (${n})</option>`;
    }).join("");
  sel.value = currentBuilder;
  $("#flt-review").value = currentReview;
  $("#flt-decision").value = currentDecision;
}

function visibleMetas() {
  return metas.filter((m) => {
    if (currentFam !== "all" && m.famille !== currentFam) return false;
    if (currentBuilder !== "all" && m.builder !== currentBuilder) return false;
    if (currentReview === "yes" && !m.needs_review) return false;
    if (currentReview === "no" && m.needs_review) return false;
    if (currentDecision === "undecided" && m.decision) return false;
    if ((currentDecision === "validee" || currentDecision === "rejetee") &&
        m.decision !== currentDecision) return false;
    if (currentSearch) {
      const hay = `${m.insee_code} ${m.label} ${m.territoire || ""} ` +
        `${m.iso3 || ""} ${m.builder} ${m.notes || ""}`.toLowerCase();
      if (!hay.includes(currentSearch)) return false;
    }
    return true;
  });
}

function renderList() {
  const rows = visibleMetas().map((m) => {
    const st = statusOf(m);
    const sel = m.key === selectedKey ? "selected" : "";
    const review = m.needs_review ? ' <span class="badge-review" title="needs_review">⚠</span>' : "";
    const sw = `<span class="sw" style="background:${BUILDER_COLORS[m.builder] || "#7f8c8d"}"></span>`;
    return `<div class="ent-row ${sel}" data-key="${m.key}">
      <div>
        <div>${sw}<span class="code">${m.insee_code}</span>
          <span class="label">${m.label}</span>${review}</div>
        <div class="period">${m.start_date} → ${m.end_date || "ouvert"}</div>
      </div>
      <span class="status ${st.cls}">${st.txt}</span>
    </div>`;
  });
  const n = rows.length;
  $("#entity-list").innerHTML = (n ? "" :
    '<div class="detail-empty">Aucune entité.</div>') + rows.join("");
  for (const el of document.querySelectorAll(".ent-row")) {
    el.addEventListener("click", () => selectEntity(el.dataset.key));
  }
}

function renderProgress() {
  const decided = metas.filter((m) => m.decision).length;
  const reviewTotal = metas.filter((m) => m.needs_review).length;
  const reviewDecided = metas.filter((m) => m.needs_review && m.decision).length;
  $("#progress").innerHTML =
    `Entités : <b>${decided}</b>/${metas.length} décidées · ` +
    `needs_review : <b>${reviewDecided}</b>/${reviewTotal}`;
  const btn = $("#btn-final");
  if (finalBlock.valide) {
    btn.textContent = "✓ Validation finalisée";
    btn.classList.add("done");
  } else {
    btn.textContent = "Validation finalisée…";
    btn.classList.remove("done");
  }
}

/* ------------------------------------------------------------------- carte */

function initMap() {
  if (map) return;
  map = L.map("map").setView([20, 10], 2);
  const osm = L.tileLayer("https://tile.openstreetmap.org/{z}/{x}/{y}.png", {
    maxZoom: 18,
    attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a>',
  });
  const sat = L.tileLayer(
    "https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/{z}/{y}/{x}",
    { maxZoom: 18, attribution: "Esri World Imagery" });
  osm.addTo(map);
  L.control.layers({ "Plan OSM": osm, "Satellite Esri": sat }, null,
    { position: "topright" }).addTo(map);

  allLayer = L.geoJSON(null, {
    style: (f) => ({
      color: BUILDER_COLORS[f.properties.builder] || "#7f8c8d",
      weight: 2, fillColor: BUILDER_COLORS[f.properties.builder] || "#7f8c8d",
      fillOpacity: 0.35,
    }),
    onEachFeature: (f, layer) => {
      const p = f.properties;
      layer.bindPopup(`<b>${p.insee_code}</b> — ${p.label}<br>` +
        `${p.start_date} → ${p.end_date || "ouvert"}`);
      layer.on("click", () => selectEntity(`${p.insee_code}|${p.start_date}`));
    },
  }).addTo(map);
  proposedLayer = L.geoJSON(null, {
    style: { color: "#2c3e50", weight: 3, fillOpacity: 0.05 },
  }).addTo(map);

  const legend = L.control({ position: "bottomleft" });
  legend.onAdd = () => {
    const div = L.DomUtil.create("div", "legend");
    div.innerHTML = Object.entries(BUILDER_LABELS)
      .map(([b, label]) =>
        `<span class="sw" style="background:${BUILDER_COLORS[b]}"></span>${label}`)
      .join("<br>");
    return div;
  };
  legend.addTo(map);
}

function refreshAllLayer() {
  const feats = metas
    .filter((m) => geoById[m.key])
    .map((m) => ({
      type: "Feature",
      properties: m,
      geometry: geoById[m.key],
    }));
  allLayer.clearLayers();
  allLayer.addData({ type: "FeatureCollection", features: feats });
}

function selectEntity(key) {
  selectedKey = key;
  renderList();
  const m = metas.find((x) => x.key === key);
  if (!m) return;

  proposedLayer.clearLayers();
  const geom = geoById[key];
  if (geom) {
    proposedLayer.addData({
      type: "Feature",
      properties: m,
      geometry: geom,
    });
    map.fitBounds(proposedLayer.getBounds().pad(0.15));
  }
  renderDetail(m);
}

/* ------------------------------------------------------------------- fiche */

function renderDetail(m) {
  const st = statusOf(m);
  const rows = [
    ["Code INSEE (ligne chaîne)", `<code>${m.insee_code}</code>`],
    ["Période COG", `${m.start_date} → ${m.end_date || "ouvert"}`],
    ["Famille", FAM_LABELS[m.famille] || m.famille],
    ["Territoire (long libellé COG)", m.territoire || "—"],
    ["Builder", BUILDER_LABELS[m.builder] || m.builder],
    ["Clé geometry_source", m.geometry_source ? `<code>${m.geometry_source}</code>` : "—"],
    ["ISO3", m.iso3 ? `<code>${m.iso3}</code>` : "—"],
    ["Asset", m.asset ? `<code>${m.asset}</code>` : "—"],
    ["Aire brouillon", m.aire_km2 ? `${fmtNum(m.aire_km2)} km²` : "—"],
    ["Confiance", m.confiance || "—"],
    ["needs_review", m.needs_review ? "oui" : "non"],
    ["Statut proposition", st.txt],
  ];
  if (m.builder === "cshapes_span") {
    rows.push(
      ["CShapes gwcode", m.gwcode ?? "—"],
      ["CShapes nom", m.cntry_name || "—"],
      ["Span CShapes", m.span_start ? `${m.span_start} → ${m.span_end || "ouvert"}` : "—"],
      ["Recouvrement COG", m.overlap_jours !== undefined ? `${fmtNum(m.overlap_jours)} j` : "—"],
    );
  }
  if (m.builder === "ohm_relation" || m.builder === "osm_relation") {
    const isOhm = m.builder === "ohm_relation";
    const rids = m.relation_ids || [];
    const rnames = m.source_names || [];
    const base = isOhm
      ? "https://www.openhistoricalmap.org/relation/"
      : "https://www.openstreetmap.org/relation/";
    const relLinks = rids
      .map((id, i) =>
        `<a href="${base}${id}" target="_blank" rel="noopener">${id}</a>` +
        (rnames[i] ? ` ${rnames[i]}` : ""))
      .join("<br>");
    rows.push([isOhm ? "Relation(s) OHM" : "Relation(s) OSM",
               relLinks || "—"]);
    if (m.is_union) {
      rows.push(["Type", `union de ${rids.length} relations ` +
                         "(groupement COG sans entité unique)"]);
    }
    rows.push(
      ["Période source",
       m.source_start || m.source_end
         ? `${m.source_start || "?"} → ${m.source_end || "ouvert"}` : "—"],
      ["Recouvrement COG",
       m.overlap_jours != null ? `${fmtNum(m.overlap_jours)} j`
                               : "ouvert des deux côtés"],
    );
  }
  const decisionInfo = m.decision
    ? `<p>Décision en sidecar : <b>${m.decision}</b>` +
      (m.horodatage ? ` (${m.horodatage})` : "") +
      (m.note ? `<br>Note : ${m.note}` : "") + "</p>"
    : "";
  $("#detail").innerHTML = `
    <h3 class="det-title">${m.label}
      <span class="status ${st.cls}">${st.txt}</span>
      ${m.needs_review ? '<span class="badge-review">⚠ needs_review</span>' : ""}
    </h3>
    <div class="detail-grid">
      ${rows.map(([k, v]) => `<div class="k">${k}</div><div>${v}</div>`).join("")}
    </div>
    <div class="detail-notes">${m.notes || "(pas de note)"}</div>
    ${decisionInfo}
    <div class="detail-actions">
      <textarea id="det-note" rows="2"
        placeholder="Note de relecture (optionnelle)…">${m.note || ""}</textarea>
      <button class="btn btn-validate" data-dec="validee">✓ Valider</button>
      <button class="btn btn-reject" data-dec="rejetee">✗ Rejeter</button>
      <button class="btn btn-clear" data-dec="">Effacer la décision</button>
    </div>`;
  for (const btn of document.querySelectorAll("[data-dec]")) {
    btn.addEventListener("click", async () => {
      const dec = btn.dataset.dec || null;
      const note = $("#det-note").value;
      await fetch("api/decision", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ key: m.key, decision: dec, note }),
      });
      await refreshDecisions();
      selectEntity(m.key);
    });
  }
}

/* ------------------------------------------------------------------ final */

function openFinalModal() {
  const decided = metas.filter((m) => m.decision).length;
  const undecided = metas.filter((m) => !m.decision).length;
  const reviewUndecided =
    metas.filter((m) => m.needs_review && !m.decision).length;
  $("#final-summary").innerHTML =
    `Entités décidées : <b>${decided}</b>/${metas.length}` +
    (undecided ? ` (<b>${undecided}</b> sans décision` +
      (reviewUndecided ? `, dont <b>${reviewUndecided}</b> needs_review` : "") +
      `)` : "") +
    (finalBlock.horodatage ? `<br>Déjà validée le ${finalBlock.horodatage}.` : "");
  $("#final-note").value = finalBlock.note || "";
  $("#final-modal").hidden = false;
}

async function submitFinal(valide) {
  await fetch("api/final", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ valide, note: $("#final-note").value }),
  });
  $("#final-modal").hidden = true;
  await refreshDecisions();
}

/* -------------------------------------------------------------------- init */

document.addEventListener("DOMContentLoaded", async () => {
  $("#search").addEventListener("input", (e) => {
    currentSearch = e.target.value.trim().toLowerCase();
    renderList();
  });
  $("#flt-builder").addEventListener("change", (e) => {
    currentBuilder = e.target.value;
    renderList();
  });
  $("#flt-review").addEventListener("change", (e) => {
    currentReview = e.target.value;
    renderList();
  });
  $("#flt-decision").addEventListener("change", (e) => {
    currentDecision = e.target.value;
    renderList();
  });
  $("#btn-final").addEventListener("click", openFinalModal);
  $("#final-cancel").addEventListener("click", () => { $("#final-modal").hidden = true; });
  $("#final-confirm").addEventListener("click", () => submitFinal(true));
  await loadAll();
  refreshAllLayer();
});
