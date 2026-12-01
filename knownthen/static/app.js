const $ = (id) => document.getElementById(id);
const state = { comparison: null, demo: null, selected: null, evidenceMode: 'as_known', evidenceOffset: 0, evidenceRequest: 0, quarantineBatch: null, quarantineInfo: null, quarantineOffset: 0, quarantineRequest: 0 };
const number = (value) => value === null || value === undefined ? '—' : Number(value).toLocaleString('en-US');
const short = (value, n = 12) => String(value || '').slice(0, n);
const readable = (value) => String(value || '').replaceAll('_', ' ');
const time = (value) => String(value || '').replace('T', ' ').replace(/\.000000Z$/, 'Z').replace(/Z$/, ' UTC');
function node(tag, text, className) { const e = document.createElement(tag); if (text !== undefined) e.textContent = text; if (className) e.className = className; return e; }
function notice(message, type = '') { const e = $('notice'); e.textContent = message; e.className = `notice ${type}`; e.hidden = false; }
async function api(path, options = {}) {
  const response = await fetch(path, { ...options, headers: { ...(options.body ? { 'Content-Type': 'application/json' } : {}), ...options.headers } });
  const result = await response.json();
  if (!response.ok) throw new Error(result.error?.message || (Array.isArray(result.detail) ? result.detail.map(x => `${x.loc?.join('.')}: ${x.msg}`).join('; ') : result.detail) || `Request failed (${response.status}).`);
  return result;
}
async function action(button, fn) { button.disabled = true; button.classList.add('loading'); try { await fn(); } catch (error) { notice(error.message, 'error'); } finally { button.disabled = false; button.classList.remove('loading'); } }
function pill(text, type = '') { return node('span', readable(text), `pill ${type}`); }
function cell(row, child, className) { const td = node('td', undefined, className); if (child instanceof Node) td.append(child); else td.textContent = child; row.append(td); return td; }
function noRows(body, columns, text) { const tr = node('tr'); const td = cell(tr, text, 'no-rows'); td.colSpan = columns; body.append(tr); }
async function refreshHealth() {
  const health = await api('/api/health'); $('connection').textContent = 'Ledger connected'; $('connection').classList.add('ready');
  $('metric-quarantine').textContent = number(health.quarantined_rows); $('metric-batches').textContent = number(health.published_batches); $('batch-badge').textContent = number(health.batches);
  return health;
}
function setView(view) {
  document.querySelectorAll('.view').forEach(el => el.hidden = el.id !== `view-${view}`);
  document.querySelectorAll('[data-view]').forEach(el => { const active = el.dataset.view === view; el.classList.toggle('active', active); if (active) el.setAttribute('aria-current', 'page'); else el.removeAttribute('aria-current'); });
  $('view-title').textContent = { replay: 'Replay desk', ingestion: 'Ingestion ledger', history: 'Run history' }[view];
  if (view === 'ingestion') refreshBatches().catch(e => notice(e.message, 'error'));
  if (view === 'history') refreshHistory().catch(e => notice(e.message, 'error'));
}
document.querySelectorAll('[data-view]').forEach(el => el.addEventListener('click', () => setView(el.dataset.view)));

async function renderComparison(comparison, label) {
  state.comparison = comparison; state.selected = null; state.evidenceOffset = 0;
  state.evidenceRequest += 1;
  const count = comparison.changed_cells ?? comparison.changes.length;
  $('metric-requests').textContent = number(comparison.as_known.request_count);
  $('metric-changes').textContent = number(count);
  $('metric-changes-detail').textContent = `of ${number(comparison.compared_cells)} cells compared`;
  $('changed-badge').textContent = number(count);
  $('comparison-caption').textContent = label || 'Same inputs and decisions. Different knowledge cutoffs.';
  $('empty-state').hidden = true; $('comparison-content').hidden = false; $('manifest-strip').hidden = false;
  $('export-report').disabled = false;
  $('manifest-hash').textContent = `SHA-256 ${short(comparison.as_known.manifest.output_sha256, 22)}…`;
  $('comparison-foot').textContent = `${number(comparison.as_known.request_count)} decisions · ${number(comparison.as_known.feature_count)} features · frozen inputs`;
  const body = $('changes-body'); body.replaceChildren();
  if (!count) { noRows(body, 5, 'No value differences under these settings.'); $('evidence-empty').hidden = false; $('evidence-content').hidden = true; }
  comparison.changes.forEach(change => {
    const tr = node('tr'); tr.dataset.key = `${change.request_id}/${change.feature}`;
    const id = node('div'); id.append(node('span', change.request_id, 'table-primary'), node('span', change.feature, 'table-sub'));
    cell(tr, id); cell(tr, number(change.as_known), 'value-as-known'); cell(tr, number(change.event_time), 'value-event'); cell(tr, pill(change.reason, 'warn'));
    const button = node('button', 'Trace ↗', 'trace-button'); button.setAttribute('aria-label', `Trace ${change.feature} for ${change.request_id}`);
    button.addEventListener('click', () => action(button, () => selectChange(change))); cell(tr, button); body.append(tr);
  });
  await refreshHealth();
  if (comparison.changes.length) await selectChange(comparison.changes[0]);
}
async function selectChange(change) {
  state.selected = change; state.evidenceMode = 'as_known'; state.evidenceOffset = 0;
  document.querySelectorAll('#changes-body tr').forEach(tr => tr.classList.toggle('selected', tr.dataset.key === `${change.request_id}/${change.feature}`));
  $('evidence-as-known').textContent = number(change.as_known); $('evidence-event').textContent = number(change.event_time);
  await loadEvidence();
}
function svgNode(tag, attrs, text) { const e = document.createElementNS('http://www.w3.org/2000/svg', tag); Object.entries(attrs || {}).forEach(([k, v]) => e.setAttribute(k, v)); if (text !== undefined) e.textContent = text; return e; }
function drawTimeline(evidence) {
  const container = $('timeline'); container.replaceChildren();
  const candidates = evidence.candidates.slice(0, 6);
  if (!candidates.length) { container.append(node('p', 'No candidate history in this input snapshot.', 'field-help')); return; }
  const cutoff = Date.parse(evidence.decision_at);
  const points = candidates.flatMap(c => [Date.parse(c.event_at), Date.parse(c.known_at)]).filter(Number.isFinite);
  let min = Math.min(cutoff, ...points), max = Math.max(cutoff, ...points); if (max === min) { min -= 3600000; max += 3600000; }
  const span = max - min; min -= span * .06; max += span * .06;
  const x = value => 12 + (value - min) / (max - min) * 276;
  const height = 30 + candidates.length * 20;
  const svg = svgNode('svg', { viewBox: `0 0 300 ${height}`, role: 'img', 'aria-label': 'Circles show event time, squares show known time; vertical line is the decision cutoff.' });
  svg.append(svgNode('line', { x1: x(cutoff), y1: 4, x2: x(cutoff), y2: height - 14, stroke: '#bbc7de', 'stroke-dasharray': '3 3' }));
  candidates.forEach((c, i) => { const y = 12 + i * 20; const a = x(Date.parse(c.event_at)), b = x(Date.parse(c.known_at)); svg.append(svgNode('line', { x1: a, y1: y, x2: b, y2: y, stroke: '#d7dfef', 'stroke-width': 2 })); const circle = svgNode('circle', { cx: a, cy: y, r: 3, fill: '#415be7' }); circle.append(svgNode('title', {}, `${c.record_id} revision ${c.revision}: event ${c.event_at}`)); const square = svgNode('rect', { x: b - 3, y: y - 3, width: 6, height: 6, fill: c.status === 'not_known_yet' ? '#d39b46' : '#7d90b7' }); square.append(svgNode('title', {}, `${c.record_id}: known ${c.known_at}`)); svg.append(circle, square); });
  svg.append(svgNode('text', { x: 12, y: height - 2, fill: '#718199', 'font-size': 7 }, new Date(min).toISOString().slice(5, 10)), svgNode('text', { x: 288, y: height - 2, fill: '#718199', 'font-size': 7, 'text-anchor': 'end' }, new Date(max).toISOString().slice(5, 10)));
  container.append(svg);
}
async function loadEvidence() {
  if (!state.selected) return;
  const requestNumber = ++state.evidenceRequest;
  const run = state.comparison[state.evidenceMode]; const change = state.selected;
  const params = new URLSearchParams({ request_id: change.request_id, feature: change.feature, offset: state.evidenceOffset, limit: 20 });
  const evidence = await api(`/api/runs/${run.run_id}/explain?${params}`);
  if (requestNumber !== state.evidenceRequest) return;
  $('evidence-empty').hidden = true; $('evidence-content').hidden = false;
  $('evidence-entity').textContent = evidence.entity_id; $('evidence-feature').textContent = evidence.feature;
  $('evidence-cutoff').textContent = time(evidence.decision_at);
  $('evidence-strict').classList.toggle('selected', state.evidenceMode === 'as_known'); $('evidence-retro').classList.toggle('selected', state.evidenceMode === 'event_time');
  $('evidence-summary').textContent = `${number(evidence.contributor_count)} contributing records · ${number(evidence.candidate_count)} candidates`;
  drawTimeline(evidence);
  const list = $('candidate-list'); list.replaceChildren();
  evidence.candidates.forEach(c => {
    const entry = node('div', undefined, 'candidate'); const top = node('div', undefined, 'candidate-top');
    top.append(node('strong', c.record_id), pill(c.status, c.status === 'contributing' ? 'good' : c.status === 'not_known_yet' ? 'warn' : ''));
    const meta = node('div', undefined, 'candidate-meta'); meta.append(node('span', `Revision ${c.revision}`), node('span', c.op === 'retract' ? 'Retraction' : `Value ${number(c.value)}`));
    entry.append(top, meta, node('div', `Event: ${time(c.event_at)}`, 'candidate-time'), node('div', `Known: ${time(c.known_at)}`, 'candidate-time'));
    entry.title = `Source: ${c.source}\nSHA-256: ${c.fact_hash}`; list.append(entry);
  });
  $('candidate-pagination').hidden = evidence.candidate_count <= 20;
  $('candidate-page').textContent = `${state.evidenceOffset + 1}–${Math.min(state.evidenceOffset + evidence.candidates.length, evidence.candidate_count)} / ${evidence.candidate_count}`;
  $('candidate-prev').disabled = state.evidenceOffset === 0; $('candidate-next').disabled = state.evidenceOffset + evidence.candidates.length >= evidence.candidate_count;
}
$('evidence-strict').addEventListener('click', () => { state.evidenceMode = 'as_known'; state.evidenceOffset = 0; loadEvidence().catch(e => notice(e.message, 'error')); });
$('evidence-retro').addEventListener('click', () => { state.evidenceMode = 'event_time'; state.evidenceOffset = 0; loadEvidence().catch(e => notice(e.message, 'error')); });
$('candidate-prev').addEventListener('click', () => { state.evidenceOffset = Math.max(0, state.evidenceOffset - 20); loadEvidence().catch(e => notice(e.message, 'error')); });
$('candidate-next').addEventListener('click', () => { state.evidenceOffset += 20; loadEvidence().catch(e => notice(e.message, 'error')); });

document.querySelectorAll('.demo-button').forEach(button => button.addEventListener('click', () => action(button, async () => { const result = await api('/api/demo', { method: 'POST' }); setView('replay'); await renderComparison(result.comparison, 'Synthetic example · late arrivals, corrections, and retractions'); notice(`Example ready. ${result.batch.accepted_rows} facts accepted; ${result.batch.quarantined_rows} invalid rows quarantined.`, 'success'); })));
$('query-toggle').addEventListener('click', () => { $('query-panel').hidden = !$('query-panel').hidden; $('query-toggle').setAttribute('aria-expanded', String(!$('query-panel').hidden)); });
$('compare').addEventListener('click', () => action($('compare'), async () => { const requests = JSON.parse($('requests-json').value); const specs = JSON.parse($('specs-json').value); const comparison = await api('/api/compare', { method: 'POST', body: JSON.stringify({ requests, specs }) }); await renderComparison(comparison); notice('Comparison saved against a frozen set of input batches.', 'success'); }));
$('export-report').addEventListener('click', () => { if (state.comparison) location.href = `/api/runs/${state.comparison.as_known.run_id}/export.json`; });
async function verify(runId) { const result = await api(`/api/runs/${runId}/replay`, { method: 'POST' }); notice(result.matches ? `Replay verified. Output SHA-256 matches ${short(result.original_hash, 20)}…` : 'Replay mismatch. Inspect engine and input versions before using this result.', result.matches ? 'success' : 'error'); }
$('verify-replay').addEventListener('click', () => action($('verify-replay'), () => verify(state.comparison.as_known.run_id)));

async function refreshBatches() {
  const result = await api('/api/batches'); const body = $('batches-body'); body.replaceChildren();
  if (!result.items.length) noRows(body, 6, 'No batches yet. Load the guided example or import a CSV.');
  result.items.forEach(batch => {
    const tr = node('tr'); const identity = node('div'); identity.append(node('span', batch.source, 'table-primary'), node('span', short(batch.batch_id, 18), 'table-sub')); cell(tr, identity);
    cell(tr, pill(batch.status, batch.status === 'blocked' ? 'bad' : batch.quarantined_rows ? 'warn' : 'good'));
    cell(tr, number(batch.accepted_rows)); cell(tr, number(batch.duplicate_rows)); cell(tr, number(batch.quarantined_rows));
    const button = node('button', 'Inspect →', 'text-button'); button.addEventListener('click', () => action(button, async () => { state.quarantineBatch = batch.batch_id; state.quarantineInfo = batch; state.quarantineOffset = 0; await loadQuarantine(); })); cell(tr, button); body.append(tr);
  });
}
async function loadQuarantine() {
  const requestNumber = ++state.quarantineRequest;
  const result = await api(`/api/batches/${state.quarantineBatch}/quarantine?limit=20&offset=${state.quarantineOffset}`);
  if (requestNumber !== state.quarantineRequest) return;
  const batch = state.quarantineInfo;
  $('quarantine-panel').hidden = false; $('quarantine-caption').textContent = `${result.total} quarantined records · ${batch?.withheld_rows || 0} valid rows withheld · batch ${short(state.quarantineBatch, 18)}`;
  const list = $('quarantine-items'); list.replaceChildren();
  if (batch?.errors?.length) { const entry = node('article', undefined, 'quarantine-item'); entry.append(node('h3', 'Batch validation')); const errors = node('ul'); batch.errors.forEach(error => errors.append(node('li', `${error.code}: ${error.message}`))); entry.append(errors); list.append(entry); }
  if (!result.total) list.append(node('p', 'No quarantined rows in this batch.', 'no-rows'));
  result.items.forEach(item => { const div = node('article', undefined, 'quarantine-item'); div.append(node('h3', `CSV record ${item.row_number}`)); const errors = node('ul'); item.errors.forEach(error => errors.append(node('li', `${error.code}: ${error.message}`))); div.append(errors, node('pre', JSON.stringify(item.raw, null, 2))); list.append(div); });
  $('quarantine-page').textContent = result.total ? `${state.quarantineOffset + 1}–${Math.min(state.quarantineOffset + result.items.length, result.total)} of ${result.total}` : '0 records';
  $('quarantine-prev').disabled = state.quarantineOffset === 0; $('quarantine-next').disabled = state.quarantineOffset + result.items.length >= result.total;
}
$('quarantine-prev').addEventListener('click', () => { state.quarantineOffset = Math.max(0, state.quarantineOffset - 20); loadQuarantine().catch(e => notice(e.message, 'error')); });
$('quarantine-next').addEventListener('click', () => { state.quarantineOffset += 20; loadQuarantine().catch(e => notice(e.message, 'error')); });
$('refresh-batches').addEventListener('click', () => action($('refresh-batches'), refreshBatches));
async function refreshHistory() {
  const result = await api('/api/runs'); const body = $('history-body'); body.replaceChildren();
  if (!result.items.length) noRows(body, 5, 'No reconstructions yet. Compare a set of decisions to create runs.');
  result.items.forEach(run => { const tr = node('tr'); cell(tr, short(run.run_id, 18)); cell(tr, pill(run.mode, run.mode === 'as_known' ? 'good' : 'warn')); cell(tr, number(run.request_count)); cell(tr, time(run.created_at)); const actions = node('div', undefined, 'history-actions'); const button = node('button', 'Verify ↻', 'text-button'); button.addEventListener('click', () => action(button, () => verify(run.run_id))); actions.append(button); ['json', 'csv'].forEach(format => { const a = node('a', format.toUpperCase()); a.href = `/api/runs/${run.run_id}/export.${format}`; a.setAttribute('download', ''); actions.append(a); }); cell(tr, actions); body.append(tr); });
}
$('refresh-history').addEventListener('click', () => action($('refresh-history'), refreshHistory));
function download(name, content, type) { const url = URL.createObjectURL(new Blob([content], { type })); const a = node('a'); a.href = url; a.download = name; document.body.append(a); a.click(); a.remove(); setTimeout(() => URL.revokeObjectURL(url), 1000); }
function exampleCsv() { if (state.demo) download('knownthen-synthetic-history.csv', state.demo.csv, 'text/csv'); }
$('download-fixture').addEventListener('click', exampleCsv); $('import-example').addEventListener('click', exampleCsv);
$('import-open').addEventListener('click', () => $('import-dialog').showModal()); $('import-close').addEventListener('click', () => $('import-dialog').close());
$('import-form').addEventListener('submit', event => { event.preventDefault(); action($('import-submit'), async () => { const file = $('import-file').files[0]; if (!file) throw new Error('Choose a CSV file.'); if (file.size > 8 * 1024 * 1024) throw new Error('Choose a CSV smaller than 8 MiB.'); const result = await api('/api/ingest', { method: 'POST', body: JSON.stringify({ source: $('import-source').value, csv: await file.text(), policy: $('import-policy').value }) }); $('import-dialog').close(); setView('ingestion'); await refreshHealth(); await refreshBatches(); notice(`${readable(result.status)}: ${result.accepted_rows} new facts, ${result.duplicate_rows} duplicates, ${result.quarantined_rows} quarantined rows.`, result.status === 'blocked' ? 'error' : 'success'); }); });

Promise.all([refreshHealth(), api('/api/demo/spec')]).then(([, demo]) => { state.demo = demo; $('requests-json').value = JSON.stringify(demo.requests, null, 2); $('specs-json').value = JSON.stringify(demo.specs, null, 2); }).catch(error => { $('connection').textContent = 'Connection unavailable'; notice(error.message, 'error'); });
