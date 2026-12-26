/* global L */
(() => {
  'use strict';

  const state = {
    items: [],
    counts: {},
    filtered: [],
    selectedId: null,
    visibleCount: 250,
    map: null,
    overlay: null,
    sources: new Set(),
    geometryCache: new Map(),
    geometryRequests: new Set(),
  };

  const byId = (id) => document.getElementById(id);
  const esc = (value) => String(value ?? '')
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;')
    .replaceAll("'", '&#39;');
  const apiUrl = (path) => {
    const match = window.location.pathname.match(/^(.*\/proxy\/\d+)(?:\/|$)/);
    return `${match ? match[1] : ''}${path}`;
  };
  const itemById = (id) => state.items.find((item) => item.item_id === id);
  const selected = () => itemById(state.selectedId);
  const statusLabel = (decision) => decision === 'accept' ? 'accepté' : decision === 'reject' ? 'rejeté' : 'à arbitrer';
  const alertLabels = {
    approximation_documentee: 'approximation documentée',
    geom_ponctuelle: 'géométrie ponctuelle',
    geometrie_absente: 'géométrie absente',
    geometrie_invalide: 'géométrie invalide',
    candidat_manquant: 'candidat manquant',
    proposition_sans_candidat: 'proposition sans candidat arbitrable',
    liaison_obsolete: 'liaison obsolète',
    candidat_incomplet: 'candidat incomplet',
    rejet_sans_note: 'rejet sans note',
  };

  function toast(message, error = false) {
    const element = byId('toast');
    element.textContent = message;
    element.classList.toggle('error', error);
    element.classList.remove('hidden');
    window.clearTimeout(toast.timer);
    toast.timer = window.setTimeout(() => element.classList.add('hidden'), 5000);
  }

  async function loadData() {
    const response = await fetch(apiUrl('/api/entities'), { cache: 'no-store' });
    if (!response.ok) {
      const payload = await response.json().catch(() => ({}));
      throw new Error(payload.error || `Erreur HTTP ${response.status}`);
    }
    const payload = await response.json();
    state.items = (payload.items || []).map((item) => {
      if (item.candidate && state.geometryCache.has(item.item_id)) {
        item.candidate.geometry = state.geometryCache.get(item.item_id);
        item.candidate.geometry_loaded = true;
      }
      return item;
    });
    state.counts = payload.counts || {};
    state.sources = new Set(state.items.map((item) => item.candidate?.source).filter(Boolean));
    populateSources();
    applyFilters(false);
    updateProgress();
    renderDashboard();
    await ensureGeometries(state.filtered.slice(0, state.visibleCount), true);
  }

  function applyCachedGeometry(item) {
    if (!item.candidate || !state.geometryCache.has(item.item_id)) return;
    item.candidate.geometry = state.geometryCache.get(item.item_id);
    item.candidate.geometry_loaded = true;
  }

  async function ensureGeometries(items, fitSelected = false) {
    const missing = items.filter((item) => {
      if (!item.candidate || item.candidate.geometry_loaded) return false;
      if (item.candidate.geometry_present === false || item.candidate.geometry_valid === false) {
        state.geometryCache.set(item.item_id, null);
        item.candidate.geometry = null;
        item.candidate.geometry_loaded = true;
        return false;
      }
      if (state.geometryCache.has(item.item_id)) {
        applyCachedGeometry(item);
        return false;
      }
      return !state.geometryRequests.has(item.item_id);
    });
    if (!missing.length) {
      if (fitSelected) renderMap(true);
      return;
    }
    missing.forEach((item) => state.geometryRequests.add(item.item_id));
    const fetchGeometry = async (item) => {
      const response = await fetch(
        apiUrl(`/api/geometry/${encodeURIComponent(item.item_id)}`),
        { cache: 'no-store' },
      );
      if (!response.ok) {
        const payload = await response.json().catch(() => ({}));
        throw new Error(payload.error || `Erreur HTTP ${response.status}`);
      }
      const payload = await response.json();
      const geometry = payload.geometry || null;
      state.geometryCache.set(item.item_id, geometry);
      item.candidate.geometry = geometry;
      item.candidate.geometry_loaded = true;
    };
    try {
      // Keep the stdlib server responsive: at most 50 geometry requests at
      // once, rather than opening one thread per visible row.
      for (let start = 0; start < missing.length; start += 50) {
        await Promise.all(missing.slice(start, start + 50).map(fetchGeometry));
      }
    } catch (error) {
      toast(error.message || String(error), true);
    } finally {
      missing.forEach((item) => state.geometryRequests.delete(item.item_id));
    }
    renderMap(false);
    if (fitSelected) renderMap(true);
  }

  function filtersChanged() {
    applyFilters();
    void ensureGeometries(state.filtered.slice(0, state.visibleCount));
  }

  function populateSources() {
    const select = byId('source-filter');
    const current = select.value;
    select.innerHTML = '<option value="all">Toutes</option>' + [...state.sources].sort()
      .map((source) => `<option value="${esc(source)}">${esc(source)}</option>`).join('');
    select.value = state.sources.has(current) ? current : 'all';
  }

  function updateProgress() {
    const counts = state.counts;
    const total = counts.items ?? state.items.length;
    const decided = (counts.accepted || 0) + (counts.rejected || 0);
    byId('global-progress').textContent = `${decided}/${total} arbitrés · ${counts.undecided || 0} restants`;
  }

  function applyFilters(resetPage = true) {
    const query = byId('search').value.trim().toLocaleLowerCase('fr');
    const status = byId('status-filter').value;
    const source = byId('source-filter').value;
    state.filtered = state.items.filter((item) => {
      const candidate = item.candidate || {};
      const entity = item.entity || {};
      const haystack = [
        entity.label, entity.insee_code, entity.iso3, item.entity_uri,
        item.candidate_id, candidate.source, candidate.source_id,
        ...(item.reasons || []), ...(item.alertes || []), item.note,
      ].join(' ').toLocaleLowerCase('fr');
      if (query && !haystack.includes(query)) return false;
      if (source !== 'all' && candidate.source !== source) return false;
      if (status === 'accept' && item.decision !== 'accept') return false;
      if (status === 'reject' && item.decision !== 'reject') return false;
      if (status === 'undecided' && item.decision !== null) return false;
      if (status === 'alerts' && !(item.alertes || []).length) return false;
      if (status === 'invalid' && item.can_accept) return false;
      return true;
    });
    if (resetPage) state.visibleCount = 250;
    if (state.selectedId && !state.filtered.some((item) => item.item_id === state.selectedId)) {
      state.selectedId = state.filtered[0]?.item_id || null;
    }
    if (!state.selectedId && state.filtered.length) state.selectedId = state.filtered[0].item_id;
    renderList();
    renderMap(false);
    renderDetail();
  }

  function renderList() {
    const visible = state.filtered.slice(0, state.visibleCount);
    byId('list-count').textContent = `${state.filtered.length} élément${state.filtered.length > 1 ? 's' : ''}`;
    byId('show-more').classList.toggle('hidden', state.visibleCount >= state.filtered.length);
    byId('show-more').textContent = `Afficher plus (${state.filtered.length - state.visibleCount} restants)`;
    const list = byId('entity-list');
    if (!visible.length) {
      list.innerHTML = '<div class="empty-detail">Aucun candidat ne correspond aux filtres.</div>';
      return;
    }
    list.innerHTML = visible.map((item) => {
      const entity = item.entity || {};
      const candidate = item.candidate || {};
      const alerts = (item.alertes || []).map((alert) => `<span class="badge alert">${esc(alertLabels[alert] || alert)}</span>`).join('');
      const decision = `<span class="badge ${esc(item.decision || 'pending')}">${esc(statusLabel(item.decision))}</span>`;
      return `<button type="button" class="entity-row ${item.item_id === state.selectedId ? 'selected' : ''}" data-item-id="${esc(item.item_id)}">
        <span class="row-title"><span>${esc(entity.label || item.entity_uri)}</span><span>${esc(entity.insee_code || '')}</span></span>
        <span class="row-meta">${esc(entity.start_date || 'période inconnue')} → ${esc(entity.end_date || 'présent')}<br>${esc(candidate.source || 'source inconnue')} · ${esc(candidate.source_period || 'période source absente')}</span>
        <span class="row-badges">${decision}${alerts}</span>
      </button>`;
    }).join('');
    list.querySelectorAll('[data-item-id]').forEach((row) => {
      row.addEventListener('click', () => selectItem(row.dataset.itemId, false));
    });
  }

  function geometryColor(item) {
    if (item.decision === 'accept') return '#21874a';
    if (item.decision === 'reject') return '#c43245';
    return item.can_accept ? '#3478c9' : '#7b8492';
  }

  function renderMap(fit = false) {
    if (!state.map || !window.L) return;
    if (state.overlay) state.overlay.remove();
    state.overlay = L.featureGroup().addTo(state.map);
    const visible = state.filtered.slice(0, state.visibleCount);
    const selectedItem = selected();
    const items = selectedItem && !visible.some((item) => item.item_id === selectedItem.item_id)
      ? [...visible, selectedItem] : visible;
    let selectedLayer = null;
    items.forEach((item) => {
      if (item.candidate?.geometry_loaded === false) return;
      const geometry = item.candidate?.geometry;
      if (!geometry) return;
      const color = geometryColor(item);
      const layer = L.geoJSON(geometry, {
        style: { color, weight: item.item_id === state.selectedId ? 3 : 1.5, fillColor: color, fillOpacity: 0.18 },
        pointToLayer: (_feature, latlng) => L.circleMarker(latlng, { radius: 5, color, fillColor: color, fillOpacity: 0.65 }),
      });
      layer.annotationItemId = item.item_id;
      layer.bindTooltip(`${esc(item.entity?.label || item.entity_uri)} — ${esc(statusLabel(item.decision))}`);
      layer.on('click', () => selectItem(item.item_id, false));
      state.overlay.addLayer(layer);
      if (item.item_id === state.selectedId) selectedLayer = layer;
    });
    if (fit) fitMap(selectedLayer);
  }

  function fitMap(layer = null) {
    if (!state.map || !window.L) return;
    const target = layer || state.overlay;
    if (!target) return;
    try {
      const bounds = target.getBounds();
      if (bounds.isValid()) state.map.fitBounds(bounds, { padding: [30, 30], maxZoom: 12 });
    } catch (_error) {
      // A point or an empty geometry has no usable bounds; keep the map still.
    }
  }

  function renderDetail() {
    const panel = byId('detail');
    const item = selected();
    if (!item) {
      panel.innerHTML = '<div class="empty-detail">Sélectionne un candidat dans la liste ou sur la carte.</div>';
      return;
    }
    const entity = item.entity || {};
    const candidate = item.candidate;
    const alerts = (item.alertes || []).map((alert) => `<li>${esc(alertLabels[alert] || alert)} <code>${esc(alert)}</code></li>`).join('');
    const bindingComplete = Boolean(item.entity_uri && item.cog_row_hash && item.candidate_id && item.candidate_hash);
    const stale = Boolean(item.stale_binding || item.conflicting_hashes?.length);
    const canDecide = bindingComplete && Boolean(candidate) && !stale;
    const canClear = bindingComplete && Boolean(item.decision);
    const reason = !bindingComplete
      ? 'Cette proposition n’a pas de liaison complète avec un candidat du pipeline : aucune décision ne peut être écrite.'
      : !candidate ? 'Le candidat n’a pas été retrouvé dans la table des candidats.'
        : stale ? 'La liaison entity/COG/candidat est obsolète ou en conflit : accepter ou rejeter est bloqué.' : '';
    const candidateDetails = candidate ? `
      <dl>
        <dt>Source</dt><dd>${esc(candidate.source || '—')} <code>${esc(candidate.source_id || '')}</code></dd>
        <dt>Période</dt><dd>${esc(candidate.source_period || 'absente')}</dd>
        <dt>Temporalité</dt><dd>${item.period_compatible ? 'compatible avec la ligne COG' : 'override humain possible, à justifier dans la note'}</dd>
        <dt>Dates</dt><dd>${esc(candidate.source_start_date || '—')} → ${esc(candidate.source_end_date || 'ouvert')}</dd>
        <dt>Aire</dt><dd>${candidate.area_km2 == null ? '—' : `${Number(candidate.area_km2).toLocaleString('fr-FR')} km²`}</dd>
        <dt>Type</dt><dd>${esc(candidate.geometry_type || '—')} · CRS ${esc(candidate.crs || '—')}</dd>
        <dt>Statut</dt><dd>${esc(candidate.status || '—')} ${candidate.approximation ? '· approximation documentée' : ''}</dd>
        <dt>Méthode</dt><dd>${esc(candidate.derivation || candidate.match_method || '—')}</dd>
        <dt>Hash géométrie</dt><dd><code>${esc(candidate.geometry_hash || '—')}</code></dd>
        <dt>Snapshot source</dt><dd><code>${esc(candidate.source_snapshot || '—')}</code></dd>
        <dt>Hash source</dt><dd><code>${esc(candidate.source_hash || '—')}</code></dd>
      </dl>` : '<p>Aucune géométrie ou aucun candidat associé.</p>';
    panel.innerHTML = `
      <h2 class="detail-title">${esc(entity.label || item.entity_uri)}</h2>
      <div class="detail-subtitle">${esc(entity.insee_code || item.entity_uri)} · ${esc(entity.start_date || '—')} → ${esc(entity.end_date || 'présent')}<br>
        <a href="${esc(item.entity_uri)}" target="_blank" rel="noreferrer">${esc(item.entity_uri)}</a></div>
      <div class="row-badges"><span class="badge ${esc(item.decision || 'pending')}">${esc(statusLabel(item.decision))}</span>
        ${item.can_accept ? '<span class="badge accept">acceptation possible</span>' : '<span class="badge alert">acceptation bloquée</span>'}</div>
      ${alerts ? `<div class="detail-section"><h3>Alertes</h3><ul class="alert-list">${alerts}</ul></div>` : ''}
      <div class="detail-section"><h3>Candidat arbitrable</h3>${candidateDetails}
        <details><summary>Identifiants de liaison</summary><dl>
          <dt>Candidat</dt><dd><code>${esc(item.candidate_id || '—')}</code></dd>
          <dt>Hash candidat</dt><dd><code>${esc(item.candidate_hash || '—')}</code></dd>
          <dt>Hash ligne COG</dt><dd><code>${esc(item.cog_row_hash || '—')}</code></dd>
        </dl></details>
      </div>
      ${item.proposals?.length ? `<div class="detail-section"><h3>Propositions historiques</h3><dl>${item.proposals.map((proposal) => `<dt>${esc(proposal.operation || proposal.proposal_id)}</dt><dd>${esc(proposal.status || '')} ${esc(proposal.reason || '')}</dd>`).join('')}</dl></div>` : ''}
      ${reason ? `<div class="detail-section"><p class="badge alert">${esc(reason)}</p></div>` : ''}
      <div class="detail-section">
        <label class="note-label" for="decision-note">Note de revue</label>
        <textarea id="decision-note" placeholder="Justifie la décision (recommandé pour un rejet)">${esc(item.note || '')}</textarea>
        <div class="decision-actions">
          <button id="accept-decision" type="button" ${!canDecide || !item.can_accept ? 'disabled' : ''} title="${!item.can_accept ? 'Géométrie, provenance ou liaison invalide' : 'Accepter ce candidat'}">Accepter (v)</button>
          <button id="reject-decision" class="danger" type="button" ${!canDecide ? 'disabled' : ''}>Rejeter (r)</button>
          <button id="clear-decision" class="clear" type="button" ${!canClear ? 'disabled' : ''}>Effacer (e)</button>
        </div>
        ${item.decided_at ? `<p class="detail-subtitle">Décidé par ${esc(item.reviewer || '—')} le ${esc(item.decided_at)}</p>` : ''}
      </div>`;
    byId('accept-decision').addEventListener('click', () => saveDecision('accept'));
    byId('reject-decision').addEventListener('click', () => saveDecision('reject'));
    byId('clear-decision').addEventListener('click', () => saveDecision(null));
  }

  function selectItem(id, scroll = true) {
    if (!itemById(id)) return;
    state.selectedId = id;
    renderList();
    renderMap(false);
    renderDetail();
    void ensureGeometries([itemById(id)], true);
    if (scroll) {
      const row = document.querySelector(`[data-item-id="${CSS.escape(id)}"]`);
      row?.scrollIntoView({ block: 'nearest' });
    }
  }

  async function saveDecision(decision) {
    const item = selected();
    if (!item) return;
    const note = byId('decision-note')?.value || '';
    const bindingComplete = Boolean(item.entity_uri && item.cog_row_hash && item.candidate_id && item.candidate_hash);
    if (decision === null && (!bindingComplete || !item.decision)) return;
    if (decision !== null && (item.stale_binding || item.conflicting_hashes?.length)) {
      toast('Décision bloquée : liaison entity/COG/candidat obsolète ou en conflit.', true);
      return;
    }
    if (decision === 'accept' && !item.can_accept) {
      toast('Acceptation bloquée : géométrie, provenance ou liaison incomplète.', true);
      return;
    }
    try {
      const response = await fetch(apiUrl('/api/decision'), {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ item_id: item.item_id, decision, note }),
      });
      const payload = await response.json().catch(() => ({}));
      if (!response.ok) throw new Error(payload.error || `Erreur HTTP ${response.status}`);
      await loadData();
      toast(decision === null ? 'Décision effacée.' : `Décision ${decision === 'accept' ? 'acceptée' : 'rejetée'} enregistrée.`);
    } catch (error) {
      toast(error.message || String(error), true);
    }
  }

  function move(offset) {
    if (!state.filtered.length) return;
    let index = state.filtered.findIndex((item) => item.item_id === state.selectedId);
    index = index < 0 ? 0 : (index + offset + state.filtered.length) % state.filtered.length;
    if (index >= state.visibleCount) state.visibleCount = index + 1;
    selectItem(state.filtered[index].item_id);
  }

  function nextUndecided() {
    if (!state.filtered.length) return;
    const start = Math.max(0, state.filtered.findIndex((item) => item.item_id === state.selectedId));
    for (let offset = 1; offset <= state.filtered.length; offset += 1) {
      const index = (start + offset) % state.filtered.length;
      if (state.filtered[index].decision === null) {
        if (index >= state.visibleCount) state.visibleCount = index + 1;
        selectItem(state.filtered[index].item_id);
        return;
      }
    }
    toast('Tous les éléments filtrés ont une décision.');
  }

  function renderDashboard() {
    const counts = state.counts;
    const rejected = state.items.filter((item) => item.decision === 'reject');
    byId('dashboard-content').innerHTML = `<h2>Tableau de bord</h2><div class="dashboard-grid">
      <div class="dashboard-card"><strong>${counts.items || 0}</strong><small>candidats à arbitrer</small></div>
      <div class="dashboard-card"><strong>${counts.accepted || 0}</strong><small>acceptés</small></div>
      <div class="dashboard-card"><strong>${counts.rejected || 0}</strong><small>rejetés</small></div>
      <div class="dashboard-card"><strong>${counts.undecided || 0}</strong><small>sans décision</small></div>
      <div class="dashboard-card"><strong>${counts.with_geometry || 0}</strong><small>avec géométrie</small></div>
      <div class="dashboard-card"><strong>${counts.without_geometry || 0}</strong><small>sans géométrie</small></div>
    </div>${rejected.length ? `<ul class="dashboard-rejects">${rejected.slice(0, 30).map((item) => `<li>${esc(item.entity?.label || item.entity_uri)} : ${esc(item.note || 'note absente')}</li>`).join('')}</ul>` : ''}`;
  }

  function initialiseMap() {
    if (!window.L) {
      byId('map').innerHTML = '<div class="empty-detail">Leaflet n’a pas pu être chargé.</div>';
      return;
    }
    state.map = L.map('map').setView([46.6, 2.4], 6);
    const plan = L.tileLayer('https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png', {
      maxZoom: 19,
      attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a>',
    }).addTo(state.map);
    const satellite = L.tileLayer('https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/{z}/{y}/{x}', {
      maxZoom: 19,
      attribution: 'Tiles &copy; Esri',
    });
    L.control.layers({ Plan: plan, Satellite: satellite }).addTo(state.map);
  }

  function bindEvents() {
    ['search', 'status-filter', 'source-filter'].forEach((id) => {
      byId(id).addEventListener(id === 'search' ? 'input' : 'change', filtersChanged);
    });
    byId('show-more').addEventListener('click', () => {
      state.visibleCount += 250;
      renderList();
      renderMap(false);
      void ensureGeometries(state.filtered.slice(0, state.visibleCount));
    });
    byId('dashboard-toggle').addEventListener('click', () => byId('dashboard').classList.toggle('hidden'));
    const help = byId('help-dialog');
    byId('help-button').addEventListener('click', () => help.showModal());
    byId('close-help').addEventListener('click', () => help.close());
    document.addEventListener('keydown', (event) => {
      if (help.open) return;
      const tag = document.activeElement?.tagName;
      if (['INPUT', 'TEXTAREA', 'SELECT'].includes(tag)) {
        if (event.key === 'Escape') document.activeElement.blur();
        return;
      }
      if (event.key === '?') { event.preventDefault(); help.showModal(); return; }
      if (event.key === '/') { event.preventDefault(); byId('search').focus(); return; }
      if (event.key === 'j' || event.key === 'ArrowDown') { event.preventDefault(); move(1); return; }
      if (event.key === 'k' || event.key === 'ArrowUp') { event.preventDefault(); move(-1); return; }
      if (event.key === 'n') { event.preventDefault(); nextUndecided(); return; }
      if (event.key === 'v') { event.preventDefault(); saveDecision('accept'); return; }
      if (event.key === 'r') { event.preventDefault(); saveDecision('reject'); return; }
      if (event.key === 'e' || event.key === 'Backspace') { event.preventDefault(); saveDecision(null); }
    });
  }

  initialiseMap();
  bindEvents();
  loadData().catch((error) => {
    byId('entity-list').innerHTML = `<div class="empty-detail">${esc(error.message || error)}</div>`;
    toast(error.message || String(error), true);
  });
})();
