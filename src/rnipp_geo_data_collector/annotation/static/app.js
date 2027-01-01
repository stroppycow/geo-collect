/* global L, vis */
(() => {
  'use strict';

  const state = {
    case: null,
    activeItemId: null,
    returnCase: null,
    navigation: {},
    counts: {},
    sources: new Set(),
    filters: { status: 'all', source: 'all', category: 'all', q: '', includeNonArbitrable: false },
    map: null,
    overlay: null,
    contourLayers: new Map(),
    network: null,
    component: null,
    graphMode: 'qualified',
    graphLayout: 'hierarchical',
    graphVisible: true,
    graphLarge: false,
    graphPlan: null,
    graphNodes: null,
    categories: [],
    selectedNodeId: null,
    selectedNodeIds: new Set(),
    nodeCandidates: new Map(),
    candidateVisibility: new Map(),
    nodeRequestSerials: new Map(),
    geometryCache: new Map(),
    requestSerial: 0,
    componentSerial: 0,
    nodeSerial: 0,
  };

  const COMPARISON_COLORS = ['#7655b5', '#0072b2', '#008b8b', '#c45a9a', '#8a6d1d', '#4c78a8'];
  const MAX_COMPARISON_NODES = 6;
  const MAX_VISIBLE_CONTEXT_CANDIDATES = 12;
  const DEFAULT_CONTEXT_CANDIDATES = 2;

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
  const statusLabel = (decision) => decision === 'accept' ? 'accepté' : decision === 'reject' ? 'rejeté' : 'à arbitrer';
  const shortIdentifier = (value, length = 12) => {
    const text = String(value || '');
    return text.length > length ? `${text.slice(0, length)}…` : text;
  };
  const caseStatusLabels = {
    undecided: 'à arbitrer',
    partial: 'partiellement arbitré',
    accept: 'accepté',
    reject: 'rejeté',
    non_arbitrable: 'non arbitrable',
  };
  const caseStatusLabel = (status) => caseStatusLabels[status] || status || 'à arbitrer';
  const proposalOperationLabels = {
    fusion: 'Fusion',
    division: 'Division',
    renaming: 'Changement de nom',
    changement_de_statut: 'Changement de statut',
    no_successor: 'Pas de successeur',
    replace: 'Remplacement',
    continuity: 'Continuité',
    unknown: 'Événement inconnu',
  };
  const proposalStatusLabels = {
    needs_review: 'à arbitrer',
    incomplete: 'incomplet',
    proposed: 'proposée',
    accepted: 'acceptée',
    rejected: 'rejetée',
  };
  const proposalReasonLabels = {
    'historical filiation requires human review': 'Filiation historique à vérifier manuellement',
    'event is ambiguous or crosses entity types': 'Événement ambigu ou changeant de type d’entité',
    'required successor geometry is missing': 'Géométrie du successeur manquante',
    'no successor event; no geometry deduction is allowed': 'Aucun événement successeur ; aucune déduction géométrique autorisée',
  };

  const methodLabels = {
    department_commune_union: 'Union des communes du département',
    fusion_union: 'Union des communes fusionnées',
    fusion_difference: 'Commune fusionnée moins ses voisines connues',
    division_union: 'Union des entités issues de la division',
    associated_predecessor: 'Commune associée avant la fusion',
    reinstated_commune: 'Commune rétablie : contour actuel repris',
    historical_graph_proposal: 'Proposition historique',
  };

  function methodLabel(candidate) {
    const method = candidate.derivation || candidate.match_method;
    return methodLabels[method] || method || 'méthode inconnue';
  }

  function candidateIsProposal(candidate) {
    return Boolean(candidate && (
      candidate.source === 'cog_graph'
      || String(candidate.source_id || '').startsWith('graph:')
      || String(candidate.derivation || '').includes('historical_graph_proposal')
    ));
  }

  function proposalIdForCandidate(candidate) {
    const match = String(candidate?.source_id || '').match(/^graph:([^:]+):/);
    return match?.[1] || null;
  }

  function activeProposal() {
    const proposals = state.case?.proposals || [];
    return proposals.find((proposal) => proposal.item_id === state.activeItemId) || proposals[0] || null;
  }

  function currentCandidateIsProposal(item = activeProposal()) {
    return Boolean(item?.candidate && (
      candidateIsProposal(item.candidate) || (item.proposals || []).length > 0
    ));
  }

  function candidateHasProposalRole(candidate) {
    const active = activeProposal();
    return candidateIsProposal(candidate) || Boolean(
      candidate
      && active
      && candidate.candidate_id === active.candidate_id
      && currentCandidateIsProposal(active)
    );
  }

  function currentRoleLabel(item = activeProposal()) {
    if (!item?.candidate) return 'Aucun candidat';
    return currentCandidateIsProposal(item) ? 'Proposition' : 'Candidat de source';
  }

  function currentContourLabel() {
    return 'ACTIVE';
  }

  function proposalOperationLabel(operation) {
    return proposalOperationLabels[operation] || operation || 'Proposition';
  }

  function proposalStatusLabel(status) {
    return proposalStatusLabels[status] || status || 'statut inconnu';
  }

  function proposalReasonLabel(reason) {
    return proposalReasonLabels[reason] || reason || '';
  }

  function contourRoleLabel(role) {
    return role === 'proposal' ? 'Proposition' : 'Contour de contexte';
  }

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
    conflit_acceptations: 'plusieurs propositions acceptées',
  };

  function toast(message, error = false) {
    const element = byId('toast');
    element.textContent = message;
    element.classList.toggle('error', error);
    element.classList.remove('hidden');
    window.clearTimeout(toast.timer);
    toast.timer = window.setTimeout(() => element.classList.add('hidden'), 5500);
  }

  async function fetchJson(path, options = {}) {
    const response = await fetch(apiUrl(path), { cache: 'no-store', ...options });
    const payload = await response.json().catch(() => ({}));
    if (!response.ok) throw new Error(payload.error || `Erreur HTTP ${response.status}`);
    return payload;
  }

  function filterQuery() {
    const params = new URLSearchParams({
      status: state.filters.status,
      source: state.filters.source,
      category: state.filters.category || 'all',
      q: state.filters.q,
      include_non_arbitrable: state.filters.includeNonArbitrable ? 'true' : 'false',
    });
    return params.toString();
  }

  function populateSources(sources) {
    state.sources = new Set(sources || []);
    const select = byId('source-filter');
    const current = state.filters.source;
    select.innerHTML = '<option value="all">Toutes les sources</option>' + [...state.sources].sort()
      .map((source) => `<option value="${esc(source)}">${esc(source)}</option>`).join('');
    select.value = state.sources.has(current) ? current : 'all';
    state.filters.source = select.value;
  }

  function populateCategories(categories) {
    state.categories = categories || [];
    const select = byId('category-filter');
    const current = state.filters.category || 'all';
    select.innerHTML = '<option value="all">Toutes les catégories</option>' + state.categories
      .map((category) => `<option value="${esc(category.id)}">${esc(category.label)} (${category.undecided || 0} à arbitrer)</option>`)
      .join('');
    const available = new Set(state.categories.map((category) => category.id));
    if (current !== 'all' && !available.has(current)) state.filters.category = 'all';
    select.value = state.filters.category || 'all';
    renderCategoryNavigation();
  }

  function renderCategoryNavigation() {
    const list = byId('category-list');
    if (!list) return;
    const all = {
      id: 'all',
      label: 'Toutes les catégories',
      cases: state.counts.cases_arbitrable || 0,
      non_arbitrable: state.counts.cases_non_arbitrable || 0,
      undecided: state.counts.undecided_cases || 0,
      historical: state.counts.historical || 0,
    };
    const entries = [all, ...state.categories];
    list.innerHTML = entries.map((category) => {
      const active = (state.filters.category || 'all') === category.id;
      const disabled = category.id !== 'all' && !category.cases && !category.non_arbitrable;
      return `<button type="button" class="category-card ${active ? 'active' : ''}" data-category="${esc(category.id)}" ${disabled ? 'disabled' : ''}>
        <span>${esc(category.label)}</span>
        <strong>${category.undecided || 0} à arbitrer</strong>
        <small>${category.cases || 0} cas arbitrables · ${category.non_arbitrable || 0} sans candidat${category.historical ? ` · ${category.historical} anciennes` : ''}</small>
      </button>`;
    }).join('');
    list.querySelectorAll('[data-category]').forEach((button) => {
      button.addEventListener('click', () => {
        state.filters.category = button.dataset.category || 'all';
        byId('category-filter').value = state.filters.category;
        void loadCase();
      });
    });
    byId('category-summary').textContent = `${state.counts.undecided_cases || 0} cas restants · ${state.categories.length} catégories`;
  }

  function toggleCategoryNavigation() {
    const navigation = document.querySelector('.category-navigation');
    const button = byId('category-toggle');
    const collapsed = navigation.classList.toggle('collapsed');
    button.textContent = collapsed ? 'Afficher' : 'Masquer';
    button.setAttribute('aria-expanded', String(!collapsed));
  }

  function updateProgress() {
    const counts = state.counts;
    const decided = counts.decided_cases || 0;
    const arbitrable = counts.cases_arbitrable || 0;
    const remaining = counts.undecided_cases || 0;
    byId('global-progress').textContent = `${decided}/${arbitrable} cas arbitrés · ${remaining} restants`;
    const navigation = state.navigation || {};
    byId('case-position').textContent = navigation.outside_filters
      ? `Cas hors filtre · ${navigation.total || 0} cas correspondants`
      : navigation.total
        ? `Cas ${navigation.position || 0}/${navigation.total}`
        : 'Aucun cas';
    byId('previous-case').disabled = !navigation.previous_case_id;
    byId('next-case').disabled = !navigation.next_case_id;
  }

  function defaultActiveItemId(caseData) {
    const proposals = caseData?.proposals || [];
    if (!proposals.length) return null;
    const accepted = proposals.find((proposal) => proposal.decision === 'accept');
    if (accepted) return accepted.item_id;
    const acceptable = proposals.find((proposal) => proposal.can_accept);
    if (acceptable) return acceptable.item_id;
    const drawable = proposals.find((proposal) => proposal.candidate?.geometry_present && proposal.candidate?.geometry_valid);
    if (drawable) return drawable.item_id;
    return proposals[0].item_id;
  }

  async function ensureActiveGeometry() {
    const proposal = activeProposal();
    if (!proposal || !proposal.candidate_id) return;
    const cached = state.geometryCache.get(proposal.candidate_id);
    if (cached) {
      proposal.candidate = { ...(proposal.candidate || {}), ...cached };
      return;
    }
    if (proposal.candidate?.geometry) {
      state.geometryCache.set(proposal.candidate_id, {
        geometry: proposal.candidate.geometry,
        geometry_loaded: true,
      });
      return;
    }
    try {
      const payload = await fetchJson(`/api/geometry/${encodeURIComponent(proposal.item_id)}`);
      const detail = { geometry: payload.geometry, geometry_loaded: true };
      state.geometryCache.set(proposal.candidate_id, detail);
      const current = activeProposal();
      if (current && current.item_id === proposal.item_id) {
        current.candidate = { ...(current.candidate || {}), ...detail };
      }
    } catch (error) {
      toast(error.message || String(error), true);
    }
  }

  async function selectProposal(itemId) {
    if (state.activeItemId === itemId) return;
    state.activeItemId = itemId;
    await ensureActiveGeometry();
    renderDetail();
    renderMap(true);
  }

  async function loadCase(caseId = null) {
    const serial = ++state.requestSerial;
    const path = caseId ? `/api/case/${encodeURIComponent(caseId)}` : '/api/case/next';
    try {
      const payload = await fetchJson(`${path}?${filterQuery()}`);
      if (serial !== state.requestSerial) return;
      state.case = payload.case;
      state.navigation = payload.navigation || {};
      state.counts = payload.counts || {};
      state.activeItemId = defaultActiveItemId(state.case);
      state.component = null;
      state.selectedNodeId = null;
      state.selectedNodeIds.clear();
      state.candidateVisibility.clear();
      populateSources(payload.sources || []);
      populateCategories(payload.categories || []);
      await ensureActiveGeometry();
      renderAll();
      if (state.case && state.graphVisible) await loadComponent();
    } catch (error) {
      if (serial === state.requestSerial) toast(error.message || String(error), true);
    }
  }

  async function loadComponent() {
    const caseData = state.case;
    if (!caseData || !state.graphVisible) return;
    const serial = ++state.componentSerial;
    try {
      const payload = await fetchJson(
        `/api/cases/${encodeURIComponent(caseData.case_id)}/component?mode=${encodeURIComponent(state.graphMode)}`,
      );
      if (serial !== state.componentSerial || state.case?.case_id !== caseData.case_id) return;
      state.component = payload;
      renderGraph();
      renderGraphWarning();
      renderTimeline();
    } catch (error) {
      toast(error.message || String(error), true);
    }
  }

  function renderAll() {
    updateProgress();
    renderCategoryNavigation();
    renderDetail();
    renderMap(true);
    renderGraphVisibility();
    renderGraph();
    renderGraphWarning();
    renderTimeline();
    renderNodeDetail();
  }

  function historicalBannerHtml(caseData) {
    const proposals = caseData.historical_proposals || [];
    if (!proposals.length) return '';
    return `<div class="detail-section historical-banner"><h3>Proposition historique</h3>${proposals.map((proposal) => `
      <div class="historical-proposal">
        <div class="proposal-title"><strong>${esc(proposalOperationLabel(proposal.operation))}</strong>
          <span class="status-badge">${esc(proposalStatusLabel(proposal.status))}</span></div>
        ${proposal.reason ? `<p>${esc(proposalReasonLabel(proposal.reason))}</p>` : ''}
        <code title="${esc(proposal.proposal_id || '')}">${esc(shortIdentifier(proposal.proposal_id, 16))}</code>
      </div>`).join('')}</div>`;
  }

  function proposalCardHtml(proposal, index) {
    const candidate = proposal.candidate || {};
    const isActive = proposal.item_id === state.activeItemId;
    const role = candidateIsProposal(candidate) ? 'proposal' : 'source';
    const roleLabel = candidateIsProposal(candidate) ? 'Proposition' : 'Candidat de source';
    const method = methodLabel(candidate);
    const area = candidate.area_km2 == null ? 'aire à la demande' : `${Number(candidate.area_km2).toLocaleString('fr-FR')} km²`;
    const decisionBadge = proposal.decision
      ? `<span class="badge ${esc(proposal.decision)}">${esc(statusLabel(proposal.decision))}</span>`
      : '<span class="badge current">à arbitrer</span>';
    const alerts = (proposal.alertes || []).slice(0, 3)
      .map((alert) => `<span class="chip alert">${esc(alertLabels[alert] || alert)}</span>`).join('');
    return `<button type="button" class="proposal-card ${isActive ? 'active' : ''} role-${role}" data-proposal-id="${esc(proposal.item_id)}">
      <span class="proposal-card-index">P${index + 1}</span>
      <span class="proposal-card-body">
        <span class="proposal-card-title"><span class="role-badge ${role}">${esc(roleLabel)}</span> ${esc(candidate.source || 'source inconnue')} ${decisionBadge}</span>
        <span class="proposal-card-meta">${esc(method)} · ${esc(candidate.source_period || 'période absente')}</span>
        <span class="proposal-card-meta">${esc(candidate.geometry_type || 'géométrie')} · ${esc(area)}</span>
        ${alerts ? `<span class="proposal-card-alerts">${alerts}</span>` : ''}
      </span>
    </button>`;
  }

  function compositionHtml(candidate) {
    const composition = candidate.composition;
    if (!composition || composition.member_count == null) return '';
    const blocking = composition.blocking || [];
    const members = Number(composition.member_count).toLocaleString('fr-FR');
    if (!blocking.length) {
      return `<div class="composition"><strong>Union de ${members} communes</strong><p>Toutes les communes ont un contour.</p></div>`;
    }
    const open = blocking.filter((entry) => entry.status !== 'accept');
    const advice = open.length
      ? 'Ce contour a des trous : il ne peut pas être accepté. Tranche les communes ci-dessous, puis relance la collecte : le département sera recalculé.'
      : 'Toutes les communes bloquantes sont tranchées : relance la collecte pour recalculer ce département.';
    return `<div class="composition incomplete"><strong>Union de ${members} communes · ${open.length} à trancher</strong><p>${advice}</p>${blockingListHtml(blocking)}</div>`;
  }

  function blockingListHtml(entries) {
    const rows = entries.map((entry) => {
      const title = `${esc(entry.label)} <small>${esc(entry.insee_code)} · ${esc(entry.start_date || '—')} → ${esc(entry.end_date || 'présent')}</small>`;
      const status = entry.case_id ? caseStatusLabel(entry.status) : 'aucune proposition';
      return `<li><button type="button" class="secondary" data-blocking-case="${esc(entry.case_id || '')}" ${entry.case_id ? '' : 'disabled'}>${title}</button><span class="badge ${esc(entry.status || '')}">${esc(status)}</span></li>`;
    }).join('');
    return `<ul>${rows}</ul>`;
  }

  // Why the displayed contour cannot be accepted, and what would unlock it.
  function blockedHtml(proposal) {
    const blocked = proposal.blocked;
    if (!blocked) return '';
    const box = (text, list = '') => `<div class="composition incomplete" id="blocked-reason"><strong>Acceptation impossible</strong><p>${text}</p>${list}</div>`;
    if (blocked.reason === 'geometry_missing') return box('Cette proposition n’a pas de contour.');
    if (blocked.reason === 'geometry_invalid') return box('Ce contour est invalide.');
    if (blocked.reason !== 'incomplete') return box('La provenance de ce contour est incomplète.');
    const entities = blocked.entities || [];
    if (!entities.length) return box('Ce contour est incomplet. Aucune décision ici ne peut le débloquer : passe au cas suivant sans rien rejeter.');
    const intro = 'Ce contour vient d’entités plus récentes, et il manque celui du successeur direct :';
    const open = entities.filter((entry) => entry.case_id && entry.status !== 'accept');
    const settled = entities.every((entry) => entry.status === 'accept');
    const advice = settled ? 'Le successeur est tranché : relance la collecte pour débloquer ce cas.'
      : open.length ? 'Ouvre le successeur à arbitrer, puis relance la collecte.'
        : 'Aucune décision ici ne peut débloquer ce cas : passe au suivant sans rien rejeter.';
    return box(intro, `${blockingListHtml(entities)}<p>${advice}</p>`);
  }

  function returnHtml() {
    const target = state.returnCase;
    if (!target || target.id === state.case?.case_id) return '';
    return `<button type="button" class="secondary return-case" data-return-case>← Revenir à ${esc(target.label)}</button>`;
  }

  function activeProposalDetailHtml(proposal) {
    const candidate = proposal.candidate || {};
    const role = candidateIsProposal(candidate) ? 'proposal' : 'source';
    const roleLabel = candidateIsProposal(candidate) ? 'Proposition' : 'Candidat de source';
    const bindingComplete = Boolean(proposal.entity_uri && proposal.cog_row_hash && proposal.candidate_id && proposal.candidate_hash);
    const stale = Boolean(proposal.stale_binding || proposal.conflicting_hashes?.length);
    const canDecide = bindingComplete && Boolean(proposal.candidate_id) && !stale;
    const canClear = bindingComplete && Boolean(proposal.decision);
    const reason = !bindingComplete
      ? 'Cette proposition n’a pas de liaison complète avec un candidat du pipeline : aucune décision ne peut être écrite.'
      : stale ? 'La liaison entity/COG/candidat est obsolète ou en conflit : accepter ou rejeter est bloqué.' : '';
    const acceptedElsewhere = (state.case?.proposals || []).some(
      (other) => other.item_id !== proposal.item_id && other.decision === 'accept',
    );
    const otherUndecided = (state.case?.proposals || []).filter(
      (other) => other.item_id !== proposal.item_id && !other.decision,
    ).length;
    const canBulk = Boolean(proposal.can_accept) && !acceptedElsewhere && otherUndecided > 0 && canDecide;
    const candidateDetails = `
      <details class="technical-details" open><summary>Détails techniques et provenance</summary><dl>
        <dt>Source</dt><dd>${esc(candidate.source || '—')} <code>${esc(candidate.source_id || '')}</code></dd>
        <dt>Période</dt><dd>${esc(candidate.source_period || 'absente')}</dd>
        <dt>Temporalité</dt><dd>${proposal.period_compatible ? 'compatible avec la ligne COG' : 'override humain possible, à justifier dans la note'}</dd>
        <dt>Dates</dt><dd>${esc(candidate.source_start_date || '—')} → ${esc(candidate.source_end_date || 'ouvert')}</dd>
        <dt>Aire</dt><dd>${candidate.area_km2 == null ? 'calcul à la demande' : `${Number(candidate.area_km2).toLocaleString('fr-FR')} km²`}</dd>
        <dt>Type</dt><dd>${esc(candidate.geometry_type || '—')} · CRS ${esc(candidate.crs || '—')}</dd>
        <dt>Statut</dt><dd>${esc(candidate.status || '—')} ${candidate.approximation ? '· approximation documentée' : ''}</dd>
        <dt>Méthode</dt><dd>${esc(methodLabel(candidate))}</dd>
        <dt>Hash géométrie</dt><dd><code>${esc(candidate.geometry_hash || '—')}</code></dd>
        <dt>Snapshot</dt><dd><code>${esc(candidate.source_snapshot || '—')}</code></dd>
        <dt>Hash source</dt><dd><code>${esc(candidate.source_hash || '—')}</code></dd>
        <dt>Géométrie</dt><dd>${candidate.geometry ? 'complète, non simplifiée' : 'non disponible pour affichage'}</dd>
        ${candidate.derivation_detail ? `<dt>Calcul</dt><dd><code>${esc(candidate.derivation_detail)}</code></dd>` : ''}
      </dl></details>`;
    return `<div class="detail-section active-proposal">
      <h3>Proposition sélectionnée <span class="role-badge ${role}">${esc(roleLabel)}</span></h3>
      <p class="candidate-role-note">${esc(candidate.source || 'aucune source')} · ${esc(methodLabel(candidate))}</p>
      ${candidateDetails}
      <details><summary>Identifiants de liaison</summary><dl>
        <dt>Candidat</dt><dd><code>${esc(proposal.candidate_id || '—')}</code></dd>
        <dt>Hash candidat</dt><dd><code>${esc(proposal.candidate_hash || '—')}</code></dd>
        <dt>Hash ligne COG</dt><dd><code>${esc(proposal.cog_row_hash || '—')}</code></dd>
      </dl></details>
      ${reason ? `<p class="badge alert">${esc(reason)}</p>` : blockedHtml(proposal)}
      <label class="note-label" for="decision-note">Note de revue</label>
      <textarea id="decision-note" placeholder="Justifie la décision (recommandé pour un rejet)">${esc(proposal.note || '')}</textarea>
      <div class="decision-actions">
        <button id="accept-decision" type="button" ${!canDecide || !proposal.can_accept || acceptedElsewhere ? 'disabled' : ''} title="${acceptedElsewhere ? 'Une autre proposition de ce cas est déjà acceptée' : ''}">Accepter (v)</button>
        <button id="reject-decision" class="danger" type="button" ${!canDecide ? 'disabled' : ''}>Rejeter (r)</button>
        <button id="clear-decision" class="clear" type="button" ${!canClear ? 'disabled' : ''}>Effacer (e)</button>
      </div>
      ${canBulk ? `<div class="bulk-actions"><button id="bulk-accept" type="button" class="secondary">Accepter et rejeter les ${otherUndecided} autres</button></div>` : ''}
      ${proposal.decided_at ? `<p class="detail-subtitle">Décidé par ${esc(proposal.reviewer || '—')} le ${esc(proposal.decided_at)}</p>` : ''}
    </div>`;
  }

  function renderDetail() {
    const panel = byId('detail');
    const caseData = state.case;
    if (!caseData) {
      panel.innerHTML = '<div class="empty-detail">Aucun cas ne correspond aux filtres.</div>';
      return;
    }
    const entity = caseData.entity || {};
    const proposals = caseData.proposals || [];
    const active = activeProposal();
    const categoryLabel = caseData.category_label || entity.category_label || 'Catégorie à qualifier';
    const alerts = (caseData.alerts || []).map((alert) => `<li>${esc(alertLabels[alert] || alert)} <code>${esc(alert)}</code></li>`).join('');
    const nonArbitrable = proposals.length === 0
      ? `<div class="detail-section non-arbitrable">
          <p class="badge alert">Aucune proposition avec candidat arbitrable pour cette entité.</p>
          ${(caseData.non_arbitrable_reasons || []).length ? `<ul class="alert-list">${caseData.non_arbitrable_reasons.map((reason) => `<li>${esc(reason)}</li>`).join('')}</ul>` : ''}
        </div>`
      : '';
    const listHtml = proposals.length
      ? `<div class="detail-section proposals-section"><h3>Propositions du cas <span>${proposals.length}</span></h3>
          <div class="proposal-cards">${proposals.map((proposal, index) => proposalCardHtml(proposal, index)).join('')}</div>
        </div>`
      : '';
    panel.innerHTML = `
      ${returnHtml()}
      <h2 class="detail-title">${esc(entity.label || caseData.entity_uri)}</h2>
      <div class="detail-subtitle">${esc(entity.insee_code || caseData.entity_uri)} · ${esc(entity.start_date || '—')} → ${esc(entity.end_date || 'présent')}<br>
        <span class="category-badge">${esc(categoryLabel)}</span>${caseData.historical ? '<span class="badge historical">ancienne entité</span>' : ''}${state.navigation?.outside_filters ? '<span class="badge alert">cas ouvert hors des filtres</span>' : ''}<br>
        <a href="${esc(caseData.entity_uri)}" target="_blank" rel="noreferrer">${esc(caseData.entity_uri)}</a></div>
      <div class="case-status-line">
        <span class="badge ${esc(caseData.status)}">${esc(caseStatusLabel(caseData.status))}</span>
        <span class="muted">${proposals.length} proposition${proposals.length > 1 ? 's' : ''} · ${caseData.decided || 0} décidée${(caseData.decided || 0) > 1 ? 's' : ''}</span>
      </div>
      ${proposals.map((proposal) => compositionHtml(proposal.candidate || {})).join('')}
      ${historicalBannerHtml(caseData)}
      ${alerts ? `<div class="detail-section"><h3>Alertes</h3><ul class="alert-list">${alerts}</ul></div>` : ''}
      ${nonArbitrable}
      ${listHtml}
      ${active ? activeProposalDetailHtml(active) : ''}`;
    bindDetailEvents();
  }

  function bindDetailEvents() {
    byId('accept-decision')?.addEventListener('click', () => saveDecision('accept'));
    byId('reject-decision')?.addEventListener('click', () => saveDecision('reject'));
    byId('clear-decision')?.addEventListener('click', () => saveDecision(null));
    byId('bulk-accept')?.addEventListener('click', () => void saveBulkAccept());
    document.querySelectorAll('[data-blocking-case]').forEach((button) => {
      button.addEventListener('click', () => {
        const entity = state.case?.entity || {};
        state.returnCase = { id: state.case?.case_id, label: entity.label || 'ce cas' };
        void loadCase(button.dataset.blockingCase);
      });
    });
    document.querySelector('[data-return-case]')?.addEventListener('click', () => {
      const target = state.returnCase;
      state.returnCase = null;
      void loadCase(target.id);
    });
    document.querySelectorAll('[data-proposal-id]').forEach((button) => {
      button.addEventListener('click', () => void selectProposal(button.dataset.proposalId));
    });
  }

  async function saveDecision(decision) {
    const proposal = activeProposal();
    if (!proposal) return;
    const note = byId('decision-note')?.value || '';
    const bindingComplete = Boolean(proposal.entity_uri && proposal.cog_row_hash && proposal.candidate_id && proposal.candidate_hash);
    if (decision === null && (!bindingComplete || !proposal.decision)) return;
    if (decision !== null && (proposal.stale_binding || proposal.conflicting_hashes?.length)) {
      toast('Décision bloquée : liaison entity/COG/candidat obsolète ou en conflit.', true);
      return;
    }
    if (decision === 'accept' && !proposal.can_accept) {
      toast('Acceptation bloquée : géométrie, provenance ou liaison incomplète.', true);
      return;
    }
    try {
      await fetchJson('/api/decision', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ item_id: proposal.item_id, decision, note }),
      });
      await loadCase(state.case?.case_id || null);
      toast(decision === null ? 'Décision effacée.' : `Décision ${decision === 'accept' ? 'acceptée' : 'rejetée'} enregistrée.`);
    } catch (error) {
      toast(error.message || String(error), true);
    }
  }

  async function saveBulkAccept() {
    const proposal = activeProposal();
    const caseData = state.case;
    if (!proposal || !caseData) return;
    const note = byId('decision-note')?.value || '';
    const otherUndecided = (caseData.proposals || []).filter(
      (other) => other.item_id !== proposal.item_id && !other.decision,
    ).length;
    if (!otherUndecided) return;
    const confirmed = window.confirm(
      `Accepter cette proposition et rejeter les ${otherUndecided} autre${otherUndecided > 1 ? 's' : ''} proposition${otherUndecided > 1 ? 's' : ''} arbitrable${otherUndecided > 1 ? 's' : ''} sans décision ?`,
    );
    if (!confirmed) return;
    try {
      const result = await fetchJson(`/api/cases/${encodeURIComponent(caseData.case_id)}/decision`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ item_id: proposal.item_id, decision: 'accept', note, reject_others: true }),
      });
      await loadCase(caseData.case_id);
      toast(`Proposition acceptée · ${result.rejected_others} autre${result.rejected_others > 1 ? 's' : ''} rejetée${result.rejected_others > 1 ? 's' : ''}.`);
    } catch (error) {
      toast(error.message || String(error), true);
    }
  }

  function initialiseMap() {
    if (!window.L) {
      byId('map').innerHTML = '<div class="empty-detail">Leaflet n’a pas pu être chargé.</div>';
      return;
    }
    state.map = L.map('map', { preferCanvas: true }).setView([46.6, 2.4], 6);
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

  function addGeometry(geometry, color, weight = 2, dashArray = null, options = {}) {
    if (!geometry || !state.overlay) return null;
    const role = options.role || 'context';
    const style = {
      color,
      weight,
      fillColor: color,
      fillOpacity: role === 'current' ? 0.22 : role === 'proposal' ? 0.10 : 0.035,
      opacity: role === 'context' ? 0.72 : 1,
    };
    if (dashArray) style.dashArray = dashArray;
    const label = options.label || '';
    const layer = L.geoJSON(geometry, {
      style,
      pointToLayer: (_feature, latlng) => L.circleMarker(latlng, {
        radius: role === 'current' ? 7 : 5,
        color,
        fillColor: color,
        fillOpacity: role === 'context' ? 0.35 : 0.75,
      }),
      onEachFeature: (_feature, featureLayer) => {
        if (!label) return;
        featureLayer.bindTooltip(
          `<span class="contour-tooltip-label">${esc(label)}</span>`,
          {
            permanent: true,
            direction: 'center',
            className: `contour-tooltip ${role}`,
            opacity: 1,
          },
        );
      },
    });
    if (options.candidateId) state.contourLayers.set(options.candidateId, layer);
    state.overlay.addLayer(layer);
    return layer;
  }

  function comparisonColor(entityKey) {
    const index = [...state.selectedNodeIds].indexOf(entityKey);
    return COMPARISON_COLORS[Math.max(0, index) % COMPARISON_COLORS.length];
  }

  function candidateIsVisible(candidate, index) {
    const visible = state.candidateVisibility.get(candidate.candidate_id);
    return visible === true || (visible === undefined && index < DEFAULT_CONTEXT_CANDIDATES);
  }

  function candidateOrdinal(candidate, entityKey, proposal) {
    const candidates = (state.nodeCandidates.get(entityKey) || [])
      .filter((entry) => candidateHasProposalRole(entry) === proposal)
      .sort((left, right) => String(left.candidate_id || '').localeCompare(String(right.candidate_id || '')));
    const index = candidates.findIndex((entry) => entry.candidate_id === candidate.candidate_id);
    return index < 0 ? 1 : index + 1;
  }

  function contourLabel(candidate, entityKey, fallbackIndex = 0) {
    const active = activeProposal();
    if (active && candidate.candidate_id === active.candidate_id) return currentContourLabel();
    const nodeIndex = Math.max(0, [...state.selectedNodeIds].indexOf(entityKey)) + 1;
    const proposal = candidateHasProposalRole(candidate);
    const ordinal = candidateOrdinal(candidate, entityKey, proposal) || fallbackIndex + 1;
    return `N${nodeIndex}·${proposal ? 'P' : 'C'}${ordinal}`;
  }

  function visibleContextCandidates() {
    const active = activeProposal();
    const currentCandidateId = active?.candidate_id;
    const result = [];
    [...state.selectedNodeIds].forEach((entityKey, nodeIndex) => {
      const candidates = state.nodeCandidates.get(entityKey) || [];
      const node = state.component?.nodes?.find((entry) => entry.id === entityKey);
      candidates.forEach((candidate, index) => {
        if (candidate.candidate_id === currentCandidateId || !candidate.geometry) return;
        if (!candidateIsVisible(candidate, index)) return;
        if (result.length >= MAX_VISIBLE_CONTEXT_CANDIDATES) return;
        const role = candidateHasProposalRole(candidate) ? 'proposal' : 'context';
        result.push({
          entityKey,
          candidate,
          color: comparisonColor(entityKey),
          index,
          nodeIndex: nodeIndex + 1,
          role,
          label: contourLabel(candidate, entityKey, index),
          entityLabel: node?.label || entityKey,
        });
      });
    });
    return result;
  }

  function renderMapLegend(contextCandidates) {
    const legend = byId('map-legend');
    const active = activeProposal();
    const currentColor = active?.decision === 'accept' ? '#21874a' : active?.decision === 'reject' ? '#c43245' : '#e07a1f';
    const currentCandidate = active?.candidate;
    const entries = [
      {
        label: currentContourLabel(),
        role: 'current',
        title: state.case?.entity?.label || state.case?.entity_uri || 'Proposition active',
        subtitle: `${currentRoleLabel(active)} · ${currentCandidate?.source || 'source inconnue'}`,
        color: currentColor,
        candidateId: active?.candidate_id,
        geometry: currentCandidate?.geometry,
      },
      ...contextCandidates.map((entry) => ({
        label: entry.label,
        role: entry.role,
        title: entry.entityLabel,
        subtitle: `${contourRoleLabel(entry.role)} · ${entry.candidate.source || 'source inconnue'}`,
        color: entry.color,
        candidateId: entry.candidate.candidate_id,
        geometry: entry.candidate.geometry,
      })),
    ];
    const roleKey = `<div class="legend-role-key" aria-label="Légende des styles de contours">
      <span><i class="legend-line current"></i>Active</span>
      <span><i class="legend-line proposal"></i>Proposition · pointillés</span>
      <span><i class="legend-line context"></i>Contexte · trait fin</span>
    </div>`;
    const rows = entries.map((entry) => {
      const disabled = !entry.geometry || !entry.candidateId;
      return `<button type="button" class="legend-contour ${entry.role}" data-focus-contour="${esc(entry.candidateId || '')}" ${disabled ? 'disabled' : ''} title="Recentrer sur ce contour">
        <span class="legend-contour-label">${esc(entry.label)}</span>
        <i class="legend-line ${entry.role}" style="--legend-color:${esc(entry.color)}"></i>
        <span class="legend-contour-copy"><strong>${esc(entry.title)}</strong><small>${esc(entry.subtitle)}</small></span>
      </button>`;
    }).join('');
    legend.innerHTML = `<details class="legend-details" open><summary>Contours affichés <span>${entries.length}</span></summary>${roleKey}<div class="legend-contour-list">${rows}</div></details>`;
    legend.querySelectorAll('[data-focus-contour]').forEach((button) => {
      button.addEventListener('click', () => focusContour(button.dataset.focusContour));
    });
  }

  function renderMap(fit = false) {
    if (!state.map || !window.L) return;
    if (state.overlay) state.overlay.remove();
    state.contourLayers.clear();
    state.overlay = L.featureGroup().addTo(state.map);
    const active = activeProposal();
    const currentGeometry = active?.candidate?.geometry;
    const currentColor = active?.decision === 'accept' ? '#21874a' : active?.decision === 'reject' ? '#c43245' : '#e07a1f';
    if (currentGeometry) {
      addGeometry(currentGeometry, currentColor, 4, null, {
        role: 'current',
        label: currentContourLabel(),
        candidateId: active.candidate_id,
      });
    }
    const contextCandidates = visibleContextCandidates();
    contextCandidates.forEach((entry) => {
      const proposal = entry.role === 'proposal';
      addGeometry(entry.candidate.geometry, entry.color, proposal ? 2.5 : 1.5, proposal ? '8 5' : null, {
        role: entry.role,
        label: entry.label,
        candidateId: entry.candidate.candidate_id,
      });
    });
    const currentProposal = Boolean(currentGeometry && currentCandidateIsProposal(active));
    const proposalCount = contextCandidates.filter((entry) => entry.role === 'proposal').length + (currentProposal ? 1 : 0);
    const contextCount = contextCandidates.filter((entry) => entry.role === 'context').length;
    const statusParts = [
      `Proposition active : ${currentRoleLabel(active)}`,
      `${proposalCount} proposition${proposalCount > 1 ? 's' : ''} visible${proposalCount > 1 ? 's' : ''}`,
      `${contextCount} contour${contextCount > 1 ? 's' : ''} de contexte`,
    ];
    if (!state.selectedNodeIds.size) statusParts.push('aucune comparaison');
    byId('geometry-status').textContent = statusParts.join(' · ');
    renderMapLegend(contextCandidates);
    if (fit) fitMap();
  }

  function focusContour(candidateId) {
    const layer = state.contourLayers.get(candidateId);
    if (!layer || !state.map) return;
    try {
      const bounds = layer.getBounds();
      if (bounds.isValid()) state.map.fitBounds(bounds, { padding: [40, 40], maxZoom: 16 });
    } catch (_error) {
      // Point-only and incomplete layers have no useful bounds.
    }
  }

  function clearComparison() {
    state.selectedNodeIds.clear();
    state.selectedNodeId = null;
    state.candidateVisibility.clear();
    renderGraph();
    renderNodeDetail();
    renderMap(true);
  }

  function fitMap() {
    if (!state.map || !state.overlay) return;
    try {
      const bounds = state.overlay.getBounds();
      if (bounds.isValid()) state.map.fitBounds(bounds, { padding: [30, 30], maxZoom: 14 });
    } catch (_error) {
      // Empty and point-only selections have no useful polygon bounds.
    }
  }

  function initialiseGraph() {
    if (!window.vis) {
      byId('graph').innerHTML = '<div class="empty-detail">La bibliothèque de graphe n’a pas pu être chargée.</div>';
      return;
    }
    state.network = new vis.Network(
      byId('graph'),
      { nodes: new vis.DataSet([]), edges: new vis.DataSet([]) },
      graphOptions,
    );
    state.network.on('click', (params) => {
      const nodeId = params.nodes?.[0];
      if (nodeId && !String(nodeId).startsWith('event|')) void selectGraphNode(nodeId);
    });
    state.network.on('zoom', updateGraphScale);
    state.network.on('fit', updateGraphScale);
  }

  function updateGraphScale() {
    const scale = state.network?.getScale?.() || 1;
    byId('graph-scale').textContent = `échelle ${Math.round(scale * 100)} %`;
  }

  function zoomGraph(factor) {
    if (!state.network || !state.graphVisible) return;
    const scale = state.network.getScale();
    state.network.moveTo({ scale: Math.max(0.1, Math.min(5, scale * factor)), animation: false });
    updateGraphScale();
  }

  function renderGraphVisibility(load = false) {
    const panel = byId('graph-panel');
    const button = byId('graph-toggle');
    panel.classList.toggle('graph-collapsed', !state.graphVisible);
    button.textContent = state.graphVisible ? 'Masquer' : 'Afficher';
    button.setAttribute('aria-expanded', String(state.graphVisible));
    button.title = state.graphVisible ? 'Masquer le graphe (g)' : 'Afficher le graphe (g)';
    if (load && state.graphVisible && state.case && !state.component) void loadComponent();
  }

  function toggleGraphVisibility() {
    if (state.graphLarge) setGraphLarge(false);
    state.graphVisible = !state.graphVisible;
    renderGraphVisibility(true);
    if (state.graphVisible) {
      renderGraph();
      renderNodeDetail();
      renderMap(false);
    }
  }

  const GRAPH_MARGIN = 24;
  // Below these scales the text is too small: show a part of the graph.
  const minimumScale = () => (state.graphLarge ? 0.75 : 0.62);
  const graphOptions = {
    physics: { enabled: false },
    layout: { hierarchical: { enabled: false } },
    interaction: { hover: true, zoomView: true, dragView: true, dragNodes: false, tooltipDelay: 150, multiselect: false },
    nodes: { shape: 'box', margin: 6, borderWidth: 1.5, shapeProperties: { borderRadius: 5 } },
    edges: { smooth: false, width: 1.5, arrows: { to: { enabled: true, scaleFactor: 0.55 } } },
  };
  const entityTypeLabels = {
    communes: 'Commune', departements: 'Département', pays: 'Pays', territoire: 'Territoire', territoires: 'Territoire',
    collectivites_outremer: 'Collectivité', districts: 'District', circonscriptions: 'Circonscription',
    arrondissements_municipaux: 'Arrondissement',
  };
  const eventLabels = { continuity: 'Continuité', fusion: 'Fusion', division: 'Division', renaming: 'Changement de nom' };
  const frenchDate = (value) => (value ? value.split('-').reverse().join('/') : null);
  const periodText = (node) => `${frenchDate(node.start_date) || '?'} → ${frenchDate(node.end_date) || 'présent'}`;
  // The graph library reads a small markup of its own in labels.
  const graphText = (value) => String(value ?? '').replaceAll('&', '&amp;').replaceAll('<', '&lt;');
  const clip = (value, length) => (value.length > length ? `${value.slice(0, length - 1)}…` : value);

  function tooltip(html) {
    const element = document.createElement('div');
    element.className = 'graph-tooltip';
    element.innerHTML = html;
    return element;
  }

  function entityColor(node) {
    const selected = state.selectedNodeIds.has(node.id);
    const current = node.id === state.case?.entity_key;
    const background = selected ? '#ede9fe' : current ? '#ffe3bd' : node.case_id ? '#e8f0fc' : '#ffffff';
    const border = selected ? comparisonColor(node.id) : current ? '#d9640a' : node.case_id ? '#2457a6' : '#94a3b8';
    return { background, border, highlight: { background, border }, hover: { background, border } };
  }

  function entityNode(node, position) {
    const type = entityTypeLabels[String(node.entity_type || '').replace(/^insee_/, '')] || '';
    const current = node.id === state.case?.entity_key;
    const sameType = node.entity_type === state.component?.nodes?.find((entry) => entry.id === state.case?.entity_key)?.entity_type;
    const name = sameType || !type ? node.label || node.id : `${type} : ${node.label || node.id}`;
    return {
      id: node.id,
      ...position,
      label: `<b>${graphText(clip(name, 29))}</b>\n${graphText(`${node.insee_code || ''} · ${periodText(node)}`)}`,
      title: tooltip(`<strong>${esc(node.label || node.id)}</strong><br>${esc(type)} ${esc(node.insee_code || '')}<br>${esc(periodText(node))}<br>${node.case_id ? 'Dans la file de revue' : 'Hors de la file de revue'}`),
      widthConstraint: { minimum: CogGraphLayout.ENTITY.width - 12, maximum: CogGraphLayout.ENTITY.width - 12 },
      borderWidth: current ? 3 : 1.5,
      font: { multi: 'html', size: 12, face: 'system-ui, sans-serif', color: '#172033', bold: { size: 13, color: '#172033' } },
      color: entityColor(node),
    };
  }

  function eventNode(event, position) {
    const name = event.qualified ? eventLabels[event.operation] || event.operation || 'Événement' : 'Lien ambigu';
    const changes = event.department_changes.join(', ');
    const background = event.qualified ? '#334155' : '#fff1f2';
    const border = event.qualified ? '#334155' : '#dc2626';
    const color = { background, border, highlight: { background, border }, hover: { background, border } };
    return {
      id: event.id,
      ...position,
      label: `${name}\n${frenchDate(event.date) || 'date inconnue'}`,
      title: tooltip(`<strong>${esc(name)}</strong><br>${esc(frenchDate(event.date) || 'date inconnue')}<br>${event.sources.length} avant → ${event.targets.length} après${changes ? `<br>Changement de département : ${esc(changes)}` : ''}${event.qualified ? '' : '<br>Simple indice, jamais une déduction automatique'}`),
      widthConstraint: { minimum: CogGraphLayout.EVENT.width - 12, maximum: CogGraphLayout.EVENT.width - 12 },
      shapeProperties: { borderRadius: 16, borderDashes: event.qualified ? false : [5, 4] },
      font: { size: 12, face: 'system-ui, sans-serif', color: event.qualified ? '#ffffff' : '#9d2030' },
      color,
    };
  }

  function graphSize() {
    const element = byId('graph');
    return { width: element.clientWidth || 400, height: element.clientHeight || 300 };
  }

  function fitGraph() {
    if (!state.network || !state.graphPlan) return;
    const { width, height } = graphSize();
    const plan = state.graphPlan;
    const scale = Math.min((width - GRAPH_MARGIN) / (plan.width || 1), (height - GRAPH_MARGIN) / (plan.height || 1));
    const readable = scale >= minimumScale();
    const centre = plan.positions.get(state.case?.entity_key);
    if (!readable && centre) {
      // A long chain would become unreadable: show the case at a legible size,
      // without leaving empty space beyond the ends of the graph.
      const zoom = minimumScale();
      const inside = (value, low, high, extent) => {
        const half = (extent - GRAPH_MARGIN) / zoom / 2;
        return high - low <= 2 * half ? (low + high) / 2 : Math.max(low + half, Math.min(high - half, value));
      };
      state.network.moveTo({
        position: {
          x: inside(centre.x, plan.box.left, plan.box.right, width),
          y: inside(centre.y, plan.box.top, plan.box.bottom, height),
        },
        scale: zoom,
        animation: false,
      });
    } else {
      const position = { x: (plan.box.left + plan.box.right) / 2, y: (plan.box.top + plan.box.bottom) / 2 };
      if (plan.positions.size) state.network.moveTo({ position, scale: Math.min(1.25, scale), animation: false });
    }
    byId('graph-partial').textContent = state.graphLarge ? 'vue partielle : glisse le graphe pour voir la suite' : 'vue partielle : glisse le graphe ou agrandis-le';
    byId('graph-partial').classList.toggle('hidden', readable || !centre);
    updateGraphScale();
  }

  function renderGraph() {
    if (!state.network || !window.vis || !state.graphVisible) return;
    const component = state.component;
    const nodes = component?.nodes || [];
    if (component && state.graphPlan?.component === component
      && state.graphPlan.mode === state.graphLayout && state.graphPlan.large === state.graphLarge) {
      // Selecting a node only changes colours: keep the reviewer's view.
      state.graphNodes.update(nodes.map((node) => ({ id: node.id, color: entityColor(node) })));
      return;
    }
    const { width, height } = graphSize();
    const plan = CogGraphLayout.bestLayout(
      component, { chronological: state.graphLayout === 'chronological' }, width - GRAPH_MARGIN, height - GRAPH_MARGIN,
    );
    state.graphPlan = { ...plan, component, mode: state.graphLayout, large: state.graphLarge };
    state.graphNodes = new vis.DataSet([
      ...nodes.map((node) => entityNode(node, plan.positions.get(node.id))),
      ...plan.events.map((event) => eventNode(event, plan.positions.get(event.id))),
    ]);
    const smooth = { enabled: true, type: 'cubicBezier', forceDirection: plan.vertical ? 'vertical' : 'horizontal', roundness: 0.45 };
    const edges = plan.events.flatMap((event) => {
      const style = {
        smooth,
        color: { color: event.qualified ? '#64748b' : '#dc2626', highlight: '#172b4d', hover: '#172b4d' },
        dashes: event.qualified ? false : [6, 5],
      };
      return [
        ...event.sources.map((key) => ({ id: `${event.id}|from|${key}`, from: key, to: event.id, ...style, arrows: { to: { enabled: false } } })),
        ...event.targets.map((key) => ({ id: `${event.id}|to|${key}`, from: event.id, to: key, ...style })),
      ];
    });
    state.network.setData({ nodes: state.graphNodes, edges: new vis.DataSet(edges) });
    fitGraph();
  }

  function setGraphLarge(large) {
    if (state.graphLarge === large) return;
    if (large && !state.graphVisible) { state.graphVisible = true; renderGraphVisibility(true); }
    state.graphLarge = large;
    byId('graph-panel').classList.toggle('graph-large', large);
    document.body.classList.toggle('graph-open', large);
    const button = byId('graph-large');
    button.textContent = large ? 'Réduire' : 'Agrandir';
    button.title = large ? 'Revenir à la carte (Échap)' : 'Afficher le graphe en grand (f)';
    button.setAttribute('aria-pressed', String(large));
    window.requestAnimationFrame(() => {
      const { width, height } = graphSize();
      state.network?.setSize(`${width}px`, `${height}px`);
      state.network?.redraw();
      state.network?.setSize('100%', '100%');
      renderGraph();
    });
  }

  function renderGraphWarning() {
    const warning = byId('graph-warning');
    const component = state.component;
    if (!component || !state.graphVisible) {
      warning.classList.add('hidden');
      return;
    }
    const messages = [];
    if (component.truncated) messages.push(`Affichage partiel : ${component.returned_nodes}/${component.total_nodes} nœuds et ${component.returned_edges}/${component.total_edges} arêtes.`);
    if (state.graphMode === 'all') messages.push('Les liens ambigus sont des indices visuels, jamais des déductions automatiques.');
    warning.textContent = messages.join(' ');
    warning.classList.toggle('hidden', messages.length === 0);
  }

  function renderTimeline() {
    const nodes = state.component?.nodes || [];
    const dates = nodes.map((node) => node.start_date).filter(Boolean).sort();
    byId('graph-timeline').textContent = dates.length
      ? `${nodes.length} entité${nodes.length > 1 ? 's' : ''}, de ${frenchDate(dates[0])} à ${frenchDate(dates[dates.length - 1])}.`
      : '';
  }

  function initialiseCandidateVisibility(entityKey) {
    const candidates = state.nodeCandidates.get(entityKey) || [];
    const currentCandidateId = activeProposal()?.candidate_id;
    let visibleCount = 0;
    candidates.forEach((candidate) => {
      if (state.candidateVisibility.has(candidate.candidate_id)) return;
      const eligible = Boolean(candidate.geometry) && candidate.candidate_id !== currentCandidateId;
      const visible = eligible && visibleCount < DEFAULT_CONTEXT_CANDIDATES;
      state.candidateVisibility.set(candidate.candidate_id, visible);
      if (visible) visibleCount += 1;
    });
  }

  async function selectGraphNode(entityKey) {
    const adding = !state.selectedNodeIds.has(entityKey);
    if (adding && state.selectedNodeIds.size >= MAX_COMPARISON_NODES) {
      toast(`Comparaison limitée à ${MAX_COMPARISON_NODES} nœuds ; retire-en un avant d’en ajouter un autre.`, true);
      return;
    }
    if (adding) state.selectedNodeIds.add(entityKey);
    else state.selectedNodeIds.delete(entityKey);
    state.selectedNodeId = adding ? entityKey : ([...state.selectedNodeIds].at(-1) || null);
    if (adding) initialiseCandidateVisibility(entityKey);
    renderGraph();
    renderNodeDetail();
    renderMap(false);
    if (!adding || state.nodeCandidates.has(entityKey)) {
      renderMap(true);
      return;
    }

    const serial = (state.nodeRequestSerials.get(entityKey) || 0) + 1;
    state.nodeRequestSerials.set(entityKey, serial);
    try {
      const payload = await fetchJson(`/api/entities/${encodeURIComponent(entityKey)}/geometries`);
      if (state.nodeRequestSerials.get(entityKey) !== serial || !state.selectedNodeIds.has(entityKey)) return;
      state.nodeCandidates.set(entityKey, payload.candidates || []);
      initialiseCandidateVisibility(entityKey);
    } catch (error) {
      if (state.selectedNodeIds.has(entityKey)) toast(error.message || String(error), true);
      return;
    }
    if (state.selectedNodeIds.has(entityKey)) {
      renderNodeDetail();
      renderMap(true);
    }
  }

  function candidateChoiceHtml(candidate, index, node) {
    const active = activeProposal();
    const currentCandidateId = active?.candidate_id;
    const current = candidate.candidate_id === currentCandidateId;
    const disabled = !candidate.geometry || !candidate.candidate_id || current;
    const visible = candidateIsVisible(candidate, index) && !disabled;
    const role = candidateHasProposalRole(candidate) ? 'proposal' : 'context';
    const label = current ? currentContourLabel() : contourLabel(candidate, node.id, index);
    const roleText = current ? currentRoleLabel(active) : contourRoleLabel(role);
    const area = candidate.area_km2 == null ? 'aire à la demande' : `${Number(candidate.area_km2).toLocaleString('fr-FR')} km²`;
    const method = methodLabel(candidate);
    return `<label class="candidate-choice ${visible ? 'selected' : ''} role-${role}">
      <input type="checkbox" data-candidate-id="${esc(candidate.candidate_id || '')}" ${visible ? 'checked' : ''} ${disabled ? 'disabled' : ''} aria-label="${esc(`${label} — ${node.label || node.id} — ${roleText}`)}">
      <span class="candidate-choice-content">
        <span class="candidate-choice-title"><strong>${esc(label)}</strong><span class="role-badge ${role}">${esc(roleText)}</span>${current ? '<span class="current-marker">proposition active</span>' : ''}</span>
        <span class="candidate-choice-meta">${esc(node.label || node.id)} · ${esc(candidate.source || 'source')} · ${esc(method)}</span>
        <span class="candidate-choice-meta">${esc(candidate.geometry_type || 'géométrie')} · ${esc(area)}</span>
        <code title="${esc(candidate.candidate_id || '')}">${esc(shortIdentifier(candidate.candidate_id, 16))}</code>
      </span>
    </label>`;
  }

  function candidateGroupHtml(title, entries, node, role) {
    return `<div class="candidate-group ${role}"><h4>${esc(title)} <span>${entries.length}</span></h4>${entries.length
      ? entries.map(({ candidate, index }) => candidateChoiceHtml(candidate, index, node)).join('')
      : '<p class="muted">Aucun contour dans ce groupe.</p>'}</div>`;
  }

  function comparisonNodeHtml(node) {
    const candidates = state.nodeCandidates.get(node.id);
    const indexedCandidates = candidates === undefined ? [] : candidates.map((candidate, index) => ({ candidate, index }));
    const proposalCandidates = indexedCandidates.filter(({ candidate }) => candidateHasProposalRole(candidate));
    const contextCandidates = indexedCandidates.filter(({ candidate }) => !candidateHasProposalRole(candidate));
    const candidateHtml = candidates === undefined
      ? '<p>Chargement des géométries complètes…</p>'
      : candidates.length
        ? `<div class="candidate-group-summary"><strong>${proposalCandidates.length} proposition${proposalCandidates.length > 1 ? 's' : ''}</strong><span>${contextCandidates.length} contour${contextCandidates.length > 1 ? 's' : ''} de contexte / source</span></div>
          ${candidateGroupHtml('Propositions', proposalCandidates, node, 'proposal')}
          ${candidateGroupHtml('Contours de contexte / source', contextCandidates, node, 'context')}`
        : '<p>Aucun candidat avec géométrie pour cette unité.</p>';
    const category = node.category_label || node.category || node.entity_type || '—';
    const caseId = node.case_id || (node.review_item_ids || [])[0];
    return `<section class="comparison-node" style="border-left-color:${esc(comparisonColor(node.id))}">
      <div class="comparison-node-heading"><h3>${esc(node.label || node.id)}</h3><button type="button" class="clear" data-remove-node="${esc(node.id)}">Retirer</button></div>
      <dl>
        <dt>Unité</dt><dd>${esc(node.insee_code || '')} · ${esc(category)}</dd>
        <dt>Période</dt><dd>${esc(node.start_date || '—')} → ${esc(node.end_date || 'présent')}</dd>
        <dt>URI</dt><dd>${node.entity_uri ? `<a href="${esc(node.entity_uri)}" target="_blank" rel="noreferrer">${esc(node.entity_uri)}</a>` : esc(node.id)}</dd>
      </dl>
      <div class="node-actions">
        ${caseId ? `<button type="button" class="secondary" data-case-id="${esc(caseId)}">Ouvrir le cas</button>` : ''}
        <button type="button" class="secondary" data-fit-map>Recentrer la carte</button>
      </div>
      <div class="detail-section candidate-browser"><h3>Propositions et contours du nœud</h3><p class="muted">Les étiquettes <strong>N…·P…</strong> identifient les propositions et <strong>N…·C…</strong> les contours de contexte. Deux candidats sont cochés par défaut.</p>${candidateHtml}</div>
    </section>`;
  }

  function renderNodeDetail() {
    const panel = byId('node-detail');
    const selectedNodes = [...state.selectedNodeIds]
      .map((entityKey) => state.component?.nodes?.find((candidate) => candidate.id === entityKey))
      .filter(Boolean);
    if (!selectedNodes.length) {
      panel.innerHTML = '<div class="empty-detail">Clique sur un nœud pour voir ses propositions et ses contours de contexte, puis sur plusieurs nœuds pour les comparer.</div>';
      return;
    }
    const visibleCandidates = visibleContextCandidates();
    const active = activeProposal();
    const currentProposalVisible = Boolean(active?.candidate?.geometry && currentCandidateIsProposal(active));
    const visibleProposals = visibleCandidates.filter((entry) => entry.role === 'proposal').length + (currentProposalVisible ? 1 : 0);
    const visibleContexts = visibleCandidates.filter((entry) => entry.role === 'context').length;
    panel.innerHTML = `<p class="muted">${selectedNodes.length}/${MAX_COMPARISON_NODES} nœuds · ${visibleProposals} proposition${visibleProposals > 1 ? 's' : ''} et ${visibleContexts} contour${visibleContexts > 1 ? 's' : ''} de contexte affichés · géométries complètes.</p>` + selectedNodes.map(comparisonNodeHtml).join('');
    panel.querySelectorAll('[data-remove-node]').forEach((button) => {
      button.addEventListener('click', () => void selectGraphNode(button.dataset.removeNode));
    });
    panel.querySelectorAll('[data-case-id]').forEach((button) => {
      button.addEventListener('click', () => void loadCase(button.dataset.caseId));
    });
    panel.querySelectorAll('[data-fit-map]').forEach((button) => {
      button.addEventListener('click', () => renderMap(true));
    });
    panel.querySelectorAll('[data-candidate-id]').forEach((input) => {
      input.addEventListener('change', () => {
        if (input.checked && visibleContextCandidates().length >= MAX_VISIBLE_CONTEXT_CANDIDATES) {
          input.checked = false;
          state.candidateVisibility.set(input.dataset.candidateId, false);
          toast(`Comparaison limitée à ${MAX_VISIBLE_CONTEXT_CANDIDATES} contours ; décoche-en un pour en ajouter un autre.`, true);
          return;
        }
        state.candidateVisibility.set(input.dataset.candidateId, input.checked);
        renderMap(true);
      });
    });
  }

  function navigate(id) {
    if (!id) return;
    state.returnCase = null;
    void loadCase(id);
  }

  function bindEvents() {
    let searchTimer;
    byId('search').addEventListener('input', (event) => {
      window.clearTimeout(searchTimer);
      searchTimer = window.setTimeout(() => {
        state.filters.q = event.target.value;
        void loadCase();
      }, 250);
    });
    byId('status-filter').addEventListener('change', (event) => {
      state.filters.status = event.target.value;
      void loadCase();
    });
    byId('source-filter').addEventListener('change', (event) => {
      state.filters.source = event.target.value;
      void loadCase();
    });
    byId('category-filter').addEventListener('change', (event) => {
      state.filters.category = event.target.value;
      void loadCase();
    });
    byId('include-non-arbitrable')?.addEventListener('change', (event) => {
      state.filters.includeNonArbitrable = event.target.checked;
      void loadCase();
    });
    byId('category-toggle').addEventListener('click', toggleCategoryNavigation);
    byId('fit-map').addEventListener('click', () => renderMap(true));
    byId('clear-comparison').addEventListener('click', clearComparison);
    byId('previous-case').addEventListener('click', () => navigate(state.navigation.previous_case_id));
    byId('next-case').addEventListener('click', () => navigate(state.navigation.next_case_id));
    byId('graph-mode').addEventListener('change', (event) => {
      state.graphMode = event.target.value;
      state.component = null;
      state.selectedNodeId = null;
      state.selectedNodeIds.clear();
      state.candidateVisibility.clear();
      renderGraph();
      renderNodeDetail();
      renderMap(false);
      if (state.graphVisible) void loadComponent();
    });
    byId('graph-layout').addEventListener('change', (event) => {
      state.graphLayout = event.target.value;
      renderGraph();
    });
    byId('graph-fit').addEventListener('click', () => {
      fitGraph();
    });
    let resizeTimer;
    window.addEventListener('resize', () => {
      window.clearTimeout(resizeTimer);
      resizeTimer = window.setTimeout(() => { state.graphPlan = null; renderGraph(); }, 200);
    });
    byId('graph-large').addEventListener('click', () => setGraphLarge(!state.graphLarge));
    byId('graph-zoom-in').addEventListener('click', () => zoomGraph(1.25));
    byId('graph-zoom-out').addEventListener('click', () => zoomGraph(0.8));
    byId('graph-toggle').addEventListener('click', toggleGraphVisibility);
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
      if (event.key === 'Escape' && state.graphLarge) { event.preventDefault(); setGraphLarge(false); return; }
      if (event.key === 'f') { event.preventDefault(); setGraphLarge(!state.graphLarge); return; }
      if (event.key === '?') { event.preventDefault(); help.showModal(); return; }
      if (event.key === '/') { event.preventDefault(); byId('search').focus(); return; }
      if (event.key === 'g') { event.preventDefault(); toggleGraphVisibility(); return; }
      if (event.key === '+' || event.key === '=') { event.preventDefault(); zoomGraph(1.25); return; }
      if (event.key === '-') { event.preventDefault(); zoomGraph(0.8); return; }
      if (event.key === 'j' || event.key === 'ArrowDown') { event.preventDefault(); navigate(state.navigation.next_case_id); return; }
      if (event.key === 'k' || event.key === 'ArrowUp') { event.preventDefault(); navigate(state.navigation.previous_case_id); return; }
      if (event.key === 'v') { event.preventDefault(); void saveDecision('accept'); return; }
      if (event.key === 'r') { event.preventDefault(); void saveDecision('reject'); return; }
      if (event.key === 'e' || event.key === 'Backspace') { event.preventDefault(); void saveDecision(null); }
    });
  }

  initialiseMap();
  initialiseGraph();
  bindEvents();
  void loadCase();
})();