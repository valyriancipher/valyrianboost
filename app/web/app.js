const $ = (id) => document.getElementById(id);

let latestState = null;
let sliderSyncPausedUntil = 0;

function formatBytes(bytes) {
  if (!bytes || bytes <= 0) return '0 B';
  const units = ['B', 'KB', 'MB', 'GB', 'TB'];
  let i = 0;
  let v = bytes;
  while (v >= 1024 && i < units.length - 1) { v /= 1024; i++; }
  return v.toFixed(i === 0 ? 0 : (v >= 100 ? 1 : 2)) + ' ' + units[i];
}

function formatSpeed(bps) {
  if (!bps || bps <= 0) return '0 KB/s';
  const mbps = (bps * 8) / 1e6;
  if (mbps >= 1) return mbps.toFixed(2) + ' Mbps';
  return (bps / 1024).toFixed(1) + ' KB/s';
}

function formatEta(sec) {
  if (!sec || !isFinite(sec) || sec <= 0) return '—';
  const s = Math.round(sec);
  if (s < 60) return `${s}s`;
  const m = Math.floor(s / 60);
  if (m < 60) return `${m}m ${s % 60}s`;
  return `${Math.floor(m / 60)}h ${m % 60}m`;
}

async function postJson(path, payload) {
  const res = await fetch(path, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload || {})
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(data.error || `Request failed (${res.status})`);
  return data;
}

function drawChart(history, baselineMbps) {
  const canvas = $('speedChart');
  if (!canvas) return;
  const rect = canvas.getBoundingClientRect();
  const dpr = window.devicePixelRatio || 1;
  const w = Math.max(200, Math.floor(rect.width));
  const h = Math.max(120, Math.floor(rect.height));
  if (canvas.width !== w * dpr || canvas.height !== h * dpr) {
    canvas.width = w * dpr;
    canvas.height = h * dpr;
  }

  const ctx = canvas.getContext('2d');
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  ctx.clearRect(0, 0, w, h);

  const padL = 44, padR = 12, padT = 14, padB = 22;
  const plotW = w - padL - padR;
  const plotH = h - padT - padB;

  let maxVal = Math.max(10, baselineMbps * 1.3 || 0);
  for (const pt of history) {
    if (pt.raw > maxVal) maxVal = pt.raw;
    if (pt.smooth > maxVal) maxVal = pt.smooth;
  }
  maxVal = Math.ceil(maxVal * 1.15 / 5) * 5;

  ctx.strokeStyle = 'rgba(148,163,184,0.12)';
  ctx.lineWidth = 1;
  ctx.fillStyle = '#8ea0ba';
  ctx.font = '11px ui-monospace, Menlo, Consolas, monospace';
  ctx.textAlign = 'right';
  ctx.textBaseline = 'middle';

  const steps = 4;
  for (let i = 0; i <= steps; i++) {
    const y = padT + (plotH * i) / steps;
    const val = maxVal * (1 - i / steps);
    ctx.beginPath();
    ctx.moveTo(padL, y);
    ctx.lineTo(w - padR, y);
    ctx.stroke();
    ctx.fillText(val.toFixed(0), padL - 7, y);
  }

  ctx.textAlign = 'left';
  ctx.fillText('Mbps', 4, padT);

  const toX = (idx, count) => count <= 1 ? padL : padL + (idx / (count - 1)) * plotW;
  const toY = (val) => padT + plotH - (Math.min(val, maxVal) / maxVal) * plotH;

  if (baselineMbps > 0) {
    const by = toY(baselineMbps);
    ctx.save();
    ctx.strokeStyle = 'rgba(251, 191, 36, 0.8)';
    ctx.lineWidth = 1.5;
    ctx.setLineDash([6, 5]);
    ctx.beginPath();
    ctx.moveTo(padL, by);
    ctx.lineTo(w - padR, by);
    ctx.stroke();
    ctx.restore();
  }

  if (!history.length) return;

  ctx.beginPath();
  history.forEach((pt, idx) => {
    const x = toX(idx, history.length);
    const y = toY(pt.raw);
    if (idx === 0) ctx.moveTo(x, y);
    else ctx.lineTo(x, y);
  });
  ctx.strokeStyle = 'rgba(148, 163, 184, 0.55)';
  ctx.lineWidth = 1.4;
  ctx.stroke();

  const grad = ctx.createLinearGradient(0, padT, 0, padT + plotH);
  grad.addColorStop(0, 'rgba(16, 185, 129, 0.34)');
  grad.addColorStop(1, 'rgba(16, 185, 129, 0.01)');

  ctx.beginPath();
  history.forEach((pt, idx) => {
    const x = toX(idx, history.length);
    const y = toY(pt.smooth);
    if (idx === 0) ctx.moveTo(x, y);
    else ctx.lineTo(x, y);
  });
  const lastX = toX(history.length - 1, history.length);
  ctx.lineTo(lastX, padT + plotH);
  ctx.lineTo(padL, padT + plotH);
  ctx.closePath();
  ctx.fillStyle = grad;
  ctx.fill();

  ctx.beginPath();
  history.forEach((pt, idx) => {
    const x = toX(idx, history.length);
    const y = toY(pt.smooth);
    if (idx === 0) ctx.moveTo(x, y);
    else ctx.lineTo(x, y);
  });
  ctx.strokeStyle = '#10b981';
  ctx.lineWidth = 2.4;
  ctx.stroke();
}

function makeButton(label, className, onClick) {
  const btn = document.createElement('button');
  btn.type = 'button';
  btn.className = className;
  btn.textContent = label;
  btn.addEventListener('click', onClick);
  return btn;
}

function renderJobs(jobs) {
  const list = $('jobsList');
  list.textContent = '';

  if (!jobs || jobs.length === 0) {
    const empty = document.createElement('div');
    empty.className = 'empty-state';
    const p = document.createElement('p');
    p.textContent = 'No downloads yet.';
    const s = document.createElement('span');
    s.className = 'muted xs';
    s.textContent = 'Paste a direct file URL above, or click Run 1× vs N× Benchmark to see parallel chunk acceleration offline.';
    empty.appendChild(p);
    empty.appendChild(s);
    list.appendChild(empty);
    return;
  }

  for (const job of jobs) {
    const item = document.createElement('div');
    item.className = 'job-item';

    const top = document.createElement('div');
    top.className = 'job-top';

    const info = document.createElement('div');
    const title = document.createElement('div');
    title.className = 'job-title';
    title.textContent = job.fileName + ' ';

    const tag = document.createElement('span');
    tag.className = `status-tag st-${job.status}`;
    tag.textContent = job.status;
    title.appendChild(tag);

    const pct = job.totalBytes > 0 ? Math.min(100, (job.downloadedBytes / job.totalBytes) * 100) : 0;
    const meta = document.createElement('div');
    meta.className = 'job-meta mono';
    const parts = [
      `${formatBytes(job.downloadedBytes)} / ${job.totalBytes > 0 ? formatBytes(job.totalBytes) : 'Unknown'} (${pct.toFixed(1)}%)`,
      `${formatSpeed(job.smoothedSpeedBps)}`,
      `${job.connections} stream${job.connections > 1 ? 's' : ''}`,
      `Buf: ${formatBytes(job.bufferedBytes)}`,
      job.status === 'downloading' ? `ETA: ${formatEta(job.etaSeconds)}` : `${job.elapsedSeconds.toFixed(1)}s`
    ];
    if (job.retries > 0) parts.push(`Retries: ${job.retries}`);
    meta.textContent = parts.join('  ·  ');

    info.appendChild(title);
    info.appendChild(meta);

    if (job.error) {
      const err = document.createElement('div');
      err.className = 'inline-error';
      err.textContent = job.error;
      info.appendChild(err);
    }

    const actions = document.createElement('div');
    actions.className = 'job-actions';
    if (job.status === 'downloading' || job.status === 'probing') {
      actions.appendChild(makeButton('Pause', 'mini-btn', () => jobAction(job.id, 'pause')));
      actions.appendChild(makeButton('Cancel', 'mini-btn danger', () => jobAction(job.id, 'cancel')));
    } else if (job.status === 'paused') {
      actions.appendChild(makeButton('Resume', 'mini-btn', () => jobAction(job.id, 'resume')));
      actions.appendChild(makeButton('Remove', 'mini-btn danger', () => jobAction(job.id, 'remove')));
    } else if (job.status === 'error') {
      actions.appendChild(makeButton('Retry', 'mini-btn', () => jobAction(job.id, 'retry')));
      actions.appendChild(makeButton('Remove', 'mini-btn danger', () => jobAction(job.id, 'remove')));
    } else {
      actions.appendChild(makeButton('Remove', 'mini-btn danger', () => jobAction(job.id, 'remove')));
    }

    top.appendChild(info);
    top.appendChild(actions);
    item.appendChild(top);

    const track = document.createElement('div');
    track.className = 'progress-track';
    const fill = document.createElement('div');
    fill.className = 'progress-fill' + (job.status === 'paused' ? ' paused' : (job.status === 'error' ? ' error' : ''));
    fill.style.width = `${job.status === 'completed' ? 100 : pct}%`;
    track.appendChild(fill);
    item.appendChild(track);

    if (job.segments && job.segments.length > 0) {
      const strip = document.createElement('div');
      strip.className = 'seg-strip';
      strip.style.gridTemplateColumns = `repeat(${job.segments.length}, minmax(0, 1fr))`;

      for (const seg of job.segments) {
        const cell = document.createElement('div');
        cell.className = 'seg-cell';
        const segPct = seg.len > 0 ? Math.min(100, (seg.dl / seg.len) * 100) : (seg.st === 'done' ? 100 : 0);
        cell.title = `Stream ${seg.i + 1}: ${segPct.toFixed(0)}% · ${formatSpeed(seg.bps)} · ${seg.st}`;
        const sf = document.createElement('div');
        sf.className = 'seg-fill' + (seg.st === 'done' ? ' done' : seg.st === 'retrying' ? ' retrying' : seg.st === 'error' ? ' error' : '');
        sf.style.width = `${segPct}%`;
        cell.appendChild(sf);
        strip.appendChild(cell);
      }
      item.appendChild(strip);
    }

    list.appendChild(item);
  }
}

function renderBench(bench) {
  const box = $('benchBox');
  if (!bench || bench.status === 'idle') {
    box.hidden = true;
    return;
  }
  box.hidden = false;
  $('benchBadge').textContent = bench.status === 'done' ? `${bench.speedup.toFixed(1)}× faster` : bench.status.toUpperCase();
  $('benchLabelN').textContent = `${bench.streams} Streams (ValyrianBoost)`;
  const maxB = Math.max(bench.singleMbps || 0, bench.multiMbps || 0, 1);
  $('benchBar1').style.width = `${((bench.singleMbps || 0) / maxB) * 100}%`;
  $('benchBarN').style.width = `${((bench.multiMbps || 0) / maxB) * 100}%`;
  $('benchVal1').textContent = `${(bench.singleMbps || 0).toFixed(1)} Mbps`;
  $('benchValN').textContent = `${(bench.multiMbps || 0).toFixed(1)} Mbps`;
  $('benchNote').textContent = bench.note || '';
}

function renderState(s) {
  latestState = s;

  $('connPill').className = 'status-pill online';
  $('connText').textContent = 'Engine Connected';

  $('kpiSmooth').textContent = s.currentSmoothMbps.toFixed(2);
  $('kpiRaw').textContent = s.currentRawMbps.toFixed(2);
  $('kpiScore').textContent = Math.round(s.probe.stabilityScore);

  const latText = s.probe.status === 'online'
    ? `RTT ${s.probe.latencyMs.toFixed(0)}ms · Jitter ${s.probe.jitterMs.toFixed(1)}ms`
    : (s.probe.status === 'paused' ? 'Probe paused' : 'Probe unreachable (offline?)');
  $('kpiProbeMeta').textContent = latText;
  $('probeDetail').textContent = `Loss ${s.probe.lossPercent.toFixed(1)}% · ${s.probe.sent - s.probe.failed}/${s.probe.sent} ok`;

  $('kpiBuffer').textContent = s.totalBufferedMb.toFixed(2);
  $('kpiStreams').textContent = s.activeStreams;
  $('downloadsDirText').textContent = s.downloadsDir;

  if (s.baselineMbps > 0) {
    $('kpiBaselineText').textContent = `Original: ${s.baselineMbps.toFixed(1)} Mbps`;
    if (s.currentSmoothMbps > 0.05) {
      const ratio = s.currentSmoothMbps / s.baselineMbps;
      $('kpiGain').textContent = `${ratio.toFixed(2)}×`;
    } else {
      $('kpiGain').textContent = 'Ready';
    }
  } else {
    $('kpiBaselineText').textContent = 'Original: Not set';
    $('kpiGain').textContent = '—';
  }

  document.querySelectorAll('.mode-btn').forEach((btn) => {
    btn.classList.toggle('active', btn.dataset.mode === s.mode);
  });

  if (Date.now() > sliderSyncPausedUntil) {
    $('connSlider').value = s.connections;
    $('connSliderVal').textContent = `${s.connections} stream${s.connections > 1 ? 's' : ''}`;
    $('bufSlider').value = s.bufferKb;
    $('bufSliderVal').textContent = `${(s.bufferKb / 1024).toFixed(2)} MB`;
    $('probeToggle').checked = !!s.probe.enabled;
  }

  drawChart(s.history || [], s.baselineMbps || 0);
  renderBench(s.bench);
  renderJobs(s.jobs || []);
}

async function poll() {
  try {
    const res = await fetch('/api/state', { cache: 'no-store' });
    if (!res.ok) throw new Error('HTTP ' + res.status);
    const data = await res.json();
    renderState(data);
  } catch {
    $('connPill').className = 'status-pill offline';
    $('connText').textContent = 'Server Disconnected';
  }
}

async function jobAction(id, action) {
  try {
    await postJson('/api/job-action', { id, action });
    poll();
  } catch (err) {
    console.error(err);
  }
}

document.querySelectorAll('.mode-btn').forEach((btn) => {
  btn.addEventListener('click', async () => {
    await postJson('/api/settings', { mode: btn.dataset.mode });
    poll();
  });
});

$('connSlider').addEventListener('input', (e) => {
  sliderSyncPausedUntil = Date.now() + 1200;
  const v = Number(e.target.value);
  $('connSliderVal').textContent = `${v} stream${v > 1 ? 's' : ''}`;
});
$('connSlider').addEventListener('change', (e) => {
  postJson('/api/settings', { connections: Number(e.target.value) }).then(poll);
});

$('bufSlider').addEventListener('input', (e) => {
  sliderSyncPausedUntil = Date.now() + 1200;
  const v = Number(e.target.value);
  $('bufSliderVal').textContent = `${(v / 1024).toFixed(2)} MB`;
});
$('bufSlider').addEventListener('change', (e) => {
  postJson('/api/settings', { bufferKb: Number(e.target.value) }).then(poll);
});

$('probeToggle').addEventListener('change', (e) => {
  postJson('/api/settings', { probeEnabled: e.target.checked }).then(poll);
});

$('setBaselineBtn').addEventListener('click', async () => {
  const current = latestState && latestState.baselineMbps > 0 ? latestState.baselineMbps.toFixed(1) : '';
  const input = prompt('Enter your original single-connection / baseline speed in Mbps (e.g. 5 or 12.5):', current);
  if (input === null) return;
  const val = parseFloat(input);
  if (!isNaN(val) && val >= 0) {
    await postJson('/api/settings', { baselineMbps: val });
    poll();
  }
});

$('downloadForm').addEventListener('submit', async (e) => {
  e.preventDefault();
  const errEl = $('formError');
  errEl.hidden = true;
  const url = $('urlInput').value.trim();
  const fileName = $('nameInput').value.trim();
  try {
    await postJson('/api/download', {
      url,
      fileName,
      connections: Number($('connSlider').value),
      bufferKb: Number($('bufSlider').value)
    });
    $('urlInput').value = '';
    $('nameInput').value = '';
    poll();
  } catch (err) {
    errEl.textContent = err.message;
    errEl.hidden = false;
  }
});

$('selfTestBtn').addEventListener('click', async () => {
  const streams = Math.max(2, Number($('connSlider').value) || 8);
  await postJson('/api/selftest', { streams });
  poll();
});

$('openFolderBtn').addEventListener('click', () => {
  postJson('/api/open-folder', {}).catch(() => {});
});

window.addEventListener('resize', () => {
  if (latestState) drawChart(latestState.history || [], latestState.baselineMbps || 0);
});

poll();
setInterval(poll, 400);
