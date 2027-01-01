/* Layered layout of the COG movement graph: entities, then events, then
 * entities.  Pure functions, without any DOM or library dependency. */
(() => {
  'use strict';

  const ENTITY = { width: 224, height: 46 };
  const EVENT = { width: 128, height: 38 };
  const GAP = { across: 52, down: 32, lane: 16 };

  const push = (map, key, value) => {
    if (!map.has(key)) map.set(key, []);
    map.get(key).push(value);
  };

  /* One event links all its sources to all its targets, so a single step
   * replaces the bundle of crossing arrows.  When the pairs are more precise
   * than that, one step per target keeps them exact. */
  function buildEvents(edges) {
    const groups = new Map();
    edges.forEach((edge) => push(groups, `${edge.event_uri || edge.id}|${edge.operation}|${edge.qualified}`, edge));
    const events = [];
    groups.forEach((group, groupKey) => {
      const pending = new Set(group);
      while (pending.size) {
        const members = [pending.values().next().value];
        pending.delete(members[0]);
        const keys = new Set([members[0].source, members[0].target]);
        for (let grown = true; grown;) {
          grown = false;
          [...pending].forEach((edge) => {
            if (!keys.has(edge.source) && !keys.has(edge.target)) return;
            keys.add(edge.source); keys.add(edge.target);
            members.push(edge); pending.delete(edge); grown = true;
          });
        }
        const pairs = new Set(members.map((edge) => `${edge.source}>${edge.target}`));
        const sources = new Set(members.map((edge) => edge.source));
        const targets = new Set(members.map((edge) => edge.target));
        const parts = pairs.size === sources.size * targets.size
          ? [members]
          : [...targets].map((target) => members.filter((edge) => edge.target === target));
        parts.forEach((part) => events.push({
          id: `event|${groupKey}|${events.length}`,
          operation: part[0].operation,
          qualified: part[0].qualified === true,
          date: part[0].date,
          event_uri: part[0].event_uri,
          department_changes: [...new Set(part.map((edge) => edge.department_change).filter(Boolean))],
          sources: [...new Set(part.map((edge) => edge.source))],
          targets: [...new Set(part.map((edge) => edge.target))],
        }));
      }
    });
    return events;
  }

  /* Entity column: longest path from the oldest entity, or rank of its start
   * date in the chronological view. */
  function entityColumns(nodes, events, chronological) {
    if (chronological) {
      const dates = [...new Set(nodes.map((node) => node.start_date || ''))].sort();
      return new Map(nodes.map((node) => [node.id, dates.indexOf(node.start_date || '')]));
    }
    const columns = new Map(nodes.map((node) => [node.id, 0]));
    // Bounded passes: an ambiguous loop must not hang the page.
    for (let pass = 0, moved = true; moved && pass < nodes.length; pass += 1) {
      moved = false;
      events.forEach((event) => {
        const after = Math.max(...event.sources.map((key) => columns.get(key) ?? 0)) + 1;
        event.targets.forEach((key) => {
          if (columns.has(key) && !event.sources.includes(key) && columns.get(key) < after && after < nodes.length) {
            columns.set(key, after); moved = true;
          }
        });
      });
    }
    return columns;
  }

  function layout(component, options = {}) {
    const nodes = component?.nodes || [];
    const vertical = options.vertical === true;
    const events = buildEvents(component?.edges || []);
    const columns = entityColumns(nodes, events, options.chronological === true);
    const items = new Map();
    nodes.forEach((node) => items.set(node.id, { id: node.id, size: ENTITY, rank: 2 * columns.get(node.id), links: [] }));
    events.forEach((event) => {
      const first = Math.min(...event.targets.map((key) => columns.get(key) ?? 0));
      items.set(event.id, { id: event.id, size: EVENT, rank: 2 * first - 1, links: [] });
      [...event.sources, ...event.targets].forEach((key) => {
        if (!items.has(key)) return;
        items.get(event.id).links.push(key);
        items.get(key).links.push(event.id);
      });
    });
    const along = (item) => (vertical ? item.size.height : item.size.width);
    const across = (item) => (vertical ? item.size.width : item.size.height);

    const ranks = new Map();
    items.forEach((item) => push(ranks, item.rank, item));
    const ordered = [...ranks.keys()].sort((left, right) => left - right);
    let cursor = 0;
    ordered.forEach((rank) => {
      const row = ranks.get(rank);
      const depth = Math.max(...row.map(along));
      let lane = 0;
      row.forEach((item) => {
        item.main = cursor + depth / 2;
        item.cross = lane + across(item) / 2;
        lane += across(item) + GAP.lane;
      });
      cursor += depth + (vertical ? GAP.down : GAP.across);
    });
    const settle = (row) => {
      row.forEach((item) => {
        const linked = item.links.map((key) => items.get(key).cross);
        item.wanted = linked.length ? linked.reduce((sum, value) => sum + value, 0) / linked.length : item.cross;
      });
      row.sort((left, right) => left.wanted - right.wanted || left.cross - right.cross);
      let edge = -Infinity;
      row.forEach((item) => {
        item.cross = Math.max(item.wanted, edge + across(item) / 2);
        edge = item.cross + across(item) / 2 + GAP.lane;
      });
      const shift = row.reduce((sum, item) => sum + item.wanted - item.cross, 0) / row.length;
      row.forEach((item) => { item.cross += shift; });
    };
    for (let sweep = 0; sweep < 8; sweep += 1) {
      (sweep % 2 ? [...ordered].reverse() : ordered).forEach((rank) => settle(ranks.get(rank)));
    }

    const positions = new Map();
    const box = { left: Infinity, right: -Infinity, top: Infinity, bottom: -Infinity };
    items.forEach((item) => {
      const point = vertical ? { x: item.cross, y: item.main } : { x: item.main, y: item.cross };
      positions.set(item.id, point);
      box.left = Math.min(box.left, point.x - item.size.width / 2);
      box.right = Math.max(box.right, point.x + item.size.width / 2);
      box.top = Math.min(box.top, point.y - item.size.height / 2);
      box.bottom = Math.max(box.bottom, point.y + item.size.height / 2);
    });
    return {
      events, positions, vertical, box,
      width: items.size ? box.right - box.left : 0,
      height: items.size ? box.bottom - box.top : 0,
    };
  }

  /* Pick the direction that stays the largest in the available space. */
  function bestLayout(component, options, width, height) {
    const scale = (result) => Math.min(width / (result.width || 1), height / (result.height || 1));
    const across = layout(component, { ...options, vertical: false });
    const down = layout(component, { ...options, vertical: true });
    const best = scale(down) > scale(across) ? down : across;
    return { ...best, scale: scale(best) };
  }

  window.CogGraphLayout = { ENTITY, EVENT, buildEvents, layout, bestLayout };
})();
