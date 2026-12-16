'use strict';
const el = id => document.getElementById(id);
const money = cents => new Intl.NumberFormat('en-US',{style:'currency',currency:'USD'}).format(cents / 100);
const ms = value => value == null ? '–' : value.toLocaleString() + ' ms';
const text = (id, value) => { el(id).textContent = value; };
const escapeText = value => String(value).replace(/[&<>"']/g, ch => ({
  '&':'&amp;', '<':'&lt;', '>':'&gt;', '"':'&quot;', "'":'&#39;'
})[ch]);
const badge = v => '<span class="badge ' + escapeText(v) + '">' + escapeText(v) + '</span>';
let selected, latest, previous, loading = false, sending = false;

function notice(value, error = false) {
  el('notice').hidden = !value;
  el('notice').className = error ? 'error' : '';
  text('notice', value);
}

function lane(title, row, details, base, limit, style) {
  const interval = row ? row.appliedMs - base : null;
  const width = row ? Math.max(2, Math.min(100, 100 * interval / Math.max(1, limit))) : 0;
  return '<div class="step"><span>' + title + '</span><span>' + ms(interval) + '</span></div>' +
    '<div class="rail ' + style + '"><div style="width:' + width + '%"></div></div>' +
    '<small>' + escapeText(row ? details : 'Awaiting receipt') + '</small>';
}

function showTrace(r) {
  if (!r) {
    text('verdict', '');
    el('trace').innerHTML = '<div class="empty">Select an order to see its delivery records.</div>';
    return;
  }
  const {order:o, inventory:i, payment:p, latencyMs, verdict, issues} = r;
  el('verdict').innerHTML = badge(verdict);
  const limit = latencyMs ?? Math.max((i || p)?.appliedMs - o.createdAtMs || 1, 1);
  el('trace').innerHTML =
    '<div class="sub"><b>' + escapeText(o.sku) + ' × ' + o.quantity + '</b><b>' + money(o.totalCents) + '</b></div>' +
    '<div class="id">' + escapeText(o.orderId) + '</div>' +
    lane('Kafka · Inventory', i, i && ('Partition ' + i.partition + ' / Offset ' + i.offset + ' / ' + i.quantity + ' reserved'), o.createdAtMs, limit, '') +
    lane('Artemis · Payment', p, p && (p.status + ' / ' + money(p.totalCents) + ' / Attempt ' + p.deliveries), o.createdAtMs, limit, 'mq') +
    '<hr><span class="detail-label">Correlation ID</span><div class="id">' + escapeText(o.correlationId) + '</div>' +
    '<span class="detail-label" style="margin-top:10px">Event ID</span><div class="id">' + escapeText(o.eventId) + '</div>' +
    (issues.length ? '<p class="error">' + escapeText(issues.join(' · ')) + '</p>' : '') +
    '<button type="button" class="replay" id="replay">Check idempotency</button>';
  el('replay').disabled = sending;
  el('replay').onclick = () => send(o);
}

function render(force = false) {
  if (!latest) return;
  const d = latest;
  const filter = el('filter').value;
  const filtered = d.results.filter(r => filter === 'all' || filter === r.verdict.toLowerCase() ||
    (filter === 'issues' && !['PASS','PENDING'].includes(r.verdict)));
  const active = filtered.find(r => r.order.orderId === selected) || filtered[0];
  selected = active?.order.orderId;
  const signature = JSON.stringify([d, filter, selected]);
  if (!force && previous === signature) return;
  previous = signature;
  for (const id of ['sampled','passed','failed']) text(id, d[id]);
  el('failed').classList.toggle('error', d.failed > 0);
  text('pending', d.pending + ' pending');
  text('p95', ms(d.p95Ms));
  text('target', 'Target ≤ ' + ms(d.targetMs));
  text('unsent', 'Outbox · ' + d.unsent + ' unsent');
  text('retries', d.retries + ' publish failures to date');
  el('empty').hidden = filtered.length > 0;
  text('empty', d.sampled ? 'No results match this filter.' : 'Send a test order to start tracing messages.');
  el('rows').innerHTML = filtered.map(({order:o, verdict, latencyMs}) =>
    '<tr class="' + (o.orderId === selected ? 'selected' : '') + '">' +
      '<td><button class="key">' + escapeText(o.orderId.slice(0,8)) + '</button></td><td>' + escapeText(o.sku) +
      '</td><td>' + money(o.totalCents) + '</td><td>' + ms(latencyMs) + '</td><td>' + badge(verdict) + '</td></tr>').join('');
  [...el('rows').rows].forEach((row, index) => row.onclick = () => {
    selected = filtered[index].order.orderId;
    render();
  });
  showTrace(active);
}

async function refresh() {
  if (loading) return;
  loading = true;
  try {
    const response = await fetch('/api/quality', {cache:'no-store', signal:AbortSignal.timeout(8000)});
    if (!response.ok) throw new Error(response.status);
    latest = await response.json();
    render();
    el('led').className = 'good';
    text('live', 'Live · ' + new Date().toLocaleTimeString());
  } catch {
    el('led').className = '';
    text('live', 'Offline · retrying');
    if (!latest) text('empty', 'Waiting for the API to connect.');
  } finally { loading = false; }
}

async function send(old) {
  if (sending) return;
  sending = true;
  el('send').disabled = true;
  if (el('replay')) el('replay').disabled = true;
  try {
    const types = [['AUDIO-12',4999], ['CASE-03',899], ['DOCK-25',2999], ['CABLE-07',1299]];
    const [sku, unitPriceCents] = types[Math.floor(Math.random()*types.length)];
    const order = old ? { orderId:old.orderId, sku:old.sku, quantity:old.quantity, unitPriceCents:old.unitPriceCents } :
      { orderId:crypto.randomUUID(), sku, quantity:1 + Math.floor(Math.random()*3), unitPriceCents };
    const response = await fetch('/api/orders', {method:'POST', headers:{'Content-Type':'application/json'},
      body:JSON.stringify(order), signal:AbortSignal.timeout(10000)});
    if (response.status !== (old ? 200 : 202)) throw new Error('Unexpected status ' + response.status);
    const result = await response.json();
    if (old && result.eventId !== old.eventId) throw new Error('A different event ID was returned.');
    selected = order.orderId;
    el('filter').value = 'all';
    notice(old ? 'Repeated submission returned the original event ID.' : 'Order ' + selected.slice(0,8) + ' accepted for delivery.');
    await refresh();
  } catch (err) { notice('Unable to confirm submission. ' + err.message, true); }
  finally {
    sending = false;
    el('send').disabled = false;
    if (el('replay')) el('replay').disabled = false;
  }
}
el('filter').onchange = () => render(true);
el('send').onclick = () => send();
refresh();
setInterval(refresh, 3000);
