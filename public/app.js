'use strict';

const SVG_NS = 'http://www.w3.org/2000/svg';

function el(tag, attrs = {}, text = null) {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    node.setAttribute(k, String(v));
  }
  if (text !== null) node.textContent = text;
  return node;
}

function svgEl(tag, attrs = {}) {
  const node = document.createElementNS(SVG_NS, tag);
  for (const [k, v] of Object.entries(attrs)) {
    node.setAttribute(k, String(v));
  }
  return node;
}

function formatTime(iso) {
  if (!iso) return '—';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return '—';
  return d.toLocaleTimeString([], { hour12: false });
}

function setPill(id, text, kind) {
  const node = document.getElementById(id);
  node.textContent = text;
  node.className = `pill pill-${kind}`;
}

function renderChart(containerId, rangeId, readings, field, color, unit, threshold = null) {
  const box = document.getElementById(containerId);
  const rangeLabel = document.getElementById(rangeId);
  box.textContent = '';

  const points = readings.filter((r) => typeof r[field] === 'number').slice(-35);
  if (points.length === 0) {
    rangeLabel.textContent = 'No data';
    box.appendChild(el('div', { class: 'muted center' }, 'Waiting for readings…'));
    return;
  }

  const values = points.map((p) => p[field]);
  let minVal = Math.min(...values);
  let maxVal = Math.max(...values);
  if (threshold !== null) {
    minVal = Math.min(minVal, threshold);
    maxVal = Math.max(maxVal, threshold);
  }
  const pad = Math.max((maxVal - minVal) * 0.15, field === 'batteryV' ? 0.05 : 0.4);
  minVal -= pad;
  maxVal += pad;

  const latest = values[values.length - 1];
  rangeLabel.textContent = `Latest ${latest}${unit} · ${Math.min(...values)}–${Math.max(...values)}${unit}`;

  const w = 360;
  const h = 132;
  const padL = 8;
  const padR = 8;
  const padT = 10;
  const padB = 14;
  const plotW = w - padL - padR;
  const plotH = h - padT - padB;

  const xOf = (i) =>
    points.length === 1 ? padL + plotW / 2 : padL + (i / (points.length - 1)) * plotW;
  const yOf = (v) => padT + ((maxVal - v) / (maxVal - minVal || 1)) * plotH;

  const svg = svgEl('svg', { viewBox: `0 0 ${w} ${h}`, preserveAspectRatio: 'none' });

  for (let i = 0; i <= 2; i++) {
    const y = padT + (i / 2) * plotH;
    svg.appendChild(
      svgEl('line', { x1: padL, y1: y, x2: w - padR, y2: y, stroke: '#e8edf4', 'stroke-width': 1 })
    );
  }

  if (threshold !== null && threshold >= minVal && threshold <= maxVal) {
    const ty = yOf(threshold);
    svg.appendChild(
      svgEl('line', {
        x1: padL,
        y1: ty,
        x2: w - padR,
        y2: ty,
        stroke: '#dc2626',
        'stroke-width': 1.2,
        'stroke-dasharray': '4 3',
      })
    );
  }

  if (points.length > 1) {
    const d = points
      .map((p, i) => `${i === 0 ? 'M' : 'L'}${xOf(i).toFixed(1)},${yOf(p[field]).toFixed(1)}`)
      .join(' ');
    svg.appendChild(
      svgEl('path', {
        d,
        fill: 'none',
        stroke: color,
        'stroke-width': 2.2,
        'stroke-linejoin': 'round',
        'stroke-linecap': 'round',
      })
    );
  }

  points.forEach((p, i) => {
    const cx = xOf(i).toFixed(1);
    const cy = yOf(p[field]).toFixed(1);
    const dot = svgEl('circle', {
      cx,
      cy,
      r: p.buffered ? 3.8 : 2.3,
      fill: p.buffered ? '#d97706' : color,
      stroke: '#ffffff',
      'stroke-width': 1,
    });
    const title = svgEl('title');
    title.textContent = `seq=${p.seq}: ${p[field]}${unit}${p.buffered ? ' (buffered)' : ''}`;
    dot.appendChild(title);
    svg.appendChild(dot);
  });

  box.appendChild(svg);
}

function renderDevices(devices) {
  const grid = document.getElementById('devices-grid');
  grid.textContent = '';

  if (!devices || devices.length === 0) {
    grid.appendChild(
      el('div', { class: 'empty-card' }, 'Waiting for the first device telemetry packet…')
    );
    return;
  }

  for (const dev of devices) {
    const card = el('div', { class: 'device-card' });
    const head = el('div', { class: 'device-head' });
    head.appendChild(el('span', { class: 'device-id' }, dev.deviceId));

    const isOnline = dev.status === 'online';
    const badgeText = isOnline
      ? 'ONLINE'
      : dev.statusReason === 'lwt-unexpected-disconnect'
        ? 'OFFLINE (LWT)'
        : 'OFFLINE';
    head.appendChild(
      el('span', { class: `pill pill-${isOnline ? 'ok' : 'err'}` }, badgeText)
    );
    card.appendChild(head);

    const last = dev.lastReading || {};
    const metrics = el('div', { class: 'metrics-row' });

    const addMetric = (label, value) => {
      const m = el('div', { class: 'metric' });
      m.appendChild(el('div', { class: 'metric-label' }, label));
      m.appendChild(el('div', { class: 'metric-val' }, value));
      metrics.appendChild(m);
    };

    addMetric('Temp', last.tempC !== undefined ? `${last.tempC}°C` : '—');
    addMetric('Humidity', last.humidityPct !== undefined ? `${last.humidityPct}%` : '—');
    addMetric('Battery', last.batteryV !== undefined ? `${last.batteryV}V` : '—');
    card.appendChild(metrics);

    const batPct = typeof last.batteryPct === 'number' ? Math.max(0, Math.min(100, last.batteryPct)) : 0;
    const bar = el('div', { class: 'bat-bar' });
    const fill = el('div', {
      class: `bat-fill${dev.lowBattery ? ' low' : ''}`,
    });
    fill.style.width = `${batPct}%`;
    bar.appendChild(fill);
    card.appendChild(bar);

    const meta = el('div', { class: 'device-meta' });
    meta.appendChild(el('span', {}, `Battery: ${batPct}%`));
    meta.appendChild(el('span', {}, `RSSI: ${last.rssiDbm ?? '—'} dBm`));
    meta.appendChild(
      el(
        'span',
        {},
        `Power: ${last.powerMode === 'power-save' ? `Power-Save (${last.sleepIntervalSec}s)` : `Normal (${last.sleepIntervalSec || 60}s)`}`
      )
    );
    meta.appendChild(el('span', {}, `Recovered: ${dev.bufferedRecovered || 0}`));
    meta.appendChild(el('span', {}, `Seen: ${formatTime(dev.lastSeenAt)}`));
    card.appendChild(meta);

    grid.appendChild(card);
  }
}

function renderReadings(readings) {
  const tbody = document.getElementById('readings-tbody');
  tbody.textContent = '';

  const rows = readings.slice(-14).reverse();
  if (rows.length === 0) {
    const tr = el('tr');
    tr.appendChild(el('td', { colspan: 8, class: 'muted center' }, 'No readings yet.'));
    tbody.appendChild(tr);
    return;
  }

  for (const r of rows) {
    const tr = el('tr');
    tr.appendChild(el('td', {}, `#${r.seq}`));
    tr.appendChild(el('td', {}, formatTime(r.timestamp)));
    tr.appendChild(el('td', {}, r.deviceId));
    tr.appendChild(el('td', {}, `${r.tempC}°C`));
    tr.appendChild(el('td', {}, `${r.humidityPct}%`));
    tr.appendChild(el('td', {}, r.batteryV !== undefined ? `${r.batteryV}V (${r.batteryPct}%)` : '—'));

    const modeTd = el('td');
    modeTd.appendChild(
      el(
        'span',
        { class: `pill pill-${r.powerMode === 'power-save' ? 'warn' : 'muted'}` },
        r.powerMode === 'power-save' ? 'Power-Save' : 'Normal'
      )
    );
    tr.appendChild(modeTd);

    const delTd = el('td');
    delTd.appendChild(
      el(
        'span',
        { class: `pill pill-${r.buffered ? 'warn' : 'ok'}` },
        r.buffered ? (r.dup ? 'BUFFERED · DUP' : 'BUFFERED') : 'LIVE'
      )
    );
    tr.appendChild(delTd);

    tbody.appendChild(tr);
  }
}

function renderEvents(events) {
  const list = document.getElementById('events-list');
  list.textContent = '';

  if (!events || events.length === 0) {
    list.appendChild(el('li', { class: 'muted' }, 'Waiting for events…'));
    return;
  }

  for (const ev of events.slice(0, 16)) {
    const li = el('li', { class: `event-item ${ev.type || 'info'}` });
    li.appendChild(el('span', { class: 'event-time' }, formatTime(ev.timestamp)));
    li.appendChild(document.createTextNode(ev.message));
    list.appendChild(li);
  }
}

function renderBanner(snapshot) {
  const banner = document.getElementById('alert-banner');
  const offlineDevs = (snapshot.devices || []).filter((d) => d.status === 'offline');
  const lowBatDevs = (snapshot.devices || []).filter((d) => d.lowBattery);

  if (!snapshot.brokerConnected) {
    banner.textContent = 'Alert: Ingest service is disconnected from the MQTT broker. Reconnecting with backoff…';
    banner.className = 'banner banner-err';
    return;
  }
  if (offlineDevs.length > 0) {
    const names = offlineDevs.map((d) => d.deviceId).join(', ');
    banner.textContent = `Offline alert (MQTT LWT): ${names} disconnected unexpectedly. Readings are buffered on-device until reconnect.`;
    banner.className = 'banner banner-err';
    return;
  }
  if (lowBatDevs.length > 0) {
    const names = lowBatDevs.map((d) => d.deviceId).join(', ');
    banner.textContent = `Low battery warning: ${names} dropped below ${snapshot.lowBatteryV}V and switched to power-save sleep mode.`;
    banner.className = 'banner banner-warn';
    return;
  }
  banner.className = 'banner hidden';
}

function renderState(snapshot) {
  setPill(
    'broker-pill',
    snapshot.brokerConnected ? 'Broker: Connected' : 'Broker: Offline',
    snapshot.brokerConnected ? 'ok' : 'err'
  );

  const onlineCount = (snapshot.devices || []).filter((d) => d.status === 'online').length;
  const totalCount = (snapshot.devices || []).length;
  document.getElementById('stat-devices').textContent = `${onlineCount}/${totalCount}`;
  document.getElementById('stat-devices-sub').textContent =
    totalCount === 0 ? 'Waiting for LWT/status' : `${onlineCount} online via MQTT LWT`;
  document.getElementById('stat-readings').textContent = String(snapshot.totals?.readings ?? 0);
  document.getElementById('stat-buffered').textContent = String(snapshot.totals?.bufferedRecovered ?? 0);
  document.getElementById('stat-dupes').textContent = String(snapshot.totals?.duplicatesIgnored ?? 0);
  document.getElementById('last-updated').textContent = `Updated ${formatTime(snapshot.updatedAt)}`;

  const outageBtn = document.getElementById('outage-btn');
  if (snapshot.simulationAvailable) {
    outageBtn.classList.remove('hidden');
  }

  renderBanner(snapshot);
  renderDevices(snapshot.devices || []);
  renderChart('chart-temp', 'temp-range', snapshot.readings || [], 'tempC', '#2563eb', '°C');
  renderChart('chart-hum', 'hum-range', snapshot.readings || [], 'humidityPct', '#0d9488', '%');
  renderChart(
    'chart-bat',
    'bat-range',
    snapshot.readings || [],
    'batteryV',
    '#7c3aed',
    'V',
    snapshot.lowBatteryV
  );
  renderReadings(snapshot.readings || []);
  renderEvents(snapshot.events || []);
}

document.getElementById('outage-btn').addEventListener('click', async () => {
  const btn = document.getElementById('outage-btn');
  btn.disabled = true;
  btn.textContent = 'Outage Active…';
  try {
    await fetch('/api/simulate/outage?ms=6000', { method: 'POST' });
  } finally {
    setTimeout(() => {
      btn.disabled = false;
      btn.textContent = 'Simulate Outage (6s)';
    }, 6500);
  }
});

function connectStream() {
  const source = new EventSource('/api/events');
  source.addEventListener('open', () => setPill('sse-pill', 'Stream: Live', 'ok'));
  source.addEventListener('state', (event) => {
    setPill('sse-pill', 'Stream: Live', 'ok');
    renderState(JSON.parse(event.data));
  });
  source.addEventListener('error', () => {
    setPill('sse-pill', 'Stream: Reconnecting…', 'warn');
  });
}

fetch('/api/state')
  .then((r) => r.json())
  .then(renderState)
  .catch(() => {});

connectStream();
