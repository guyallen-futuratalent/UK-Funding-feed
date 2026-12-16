// Reads new SH01 (share allotment) filings from the Companies House filings stream
// and sends them to the n8n UK funding tracker webhook.
// Picks up from the last position saved in state.json, so nothing is missed between runs.
import { readFileSync, writeFileSync, existsSync } from 'node:fs';

const KEY = process.env.CH_STREAM_KEY;
const WEBHOOK = process.env.N8N_WEBHOOK_URL;
if (!KEY || !WEBHOOK) { console.error('Missing CH_STREAM_KEY or N8N_WEBHOOK_URL secret'); process.exit(1); }

const MAX_MS = 12 * 60 * 1000;   // never read for longer than 12 minutes
const IDLE_MS = 45 * 1000;        // stop if no events arrive for 45 seconds
const STATE = 'state.json';
const start = Date.now();

const state = existsSync(STATE) ? JSON.parse(readFileSync(STATE, 'utf8')) : {};
let lastTimepoint = state.timepoint || null;

async function open(tp) {
  const url = 'https://stream.companieshouse.gov.uk/filings' + (tp ? `?timepoint=${tp}` : '');
  const controller = new AbortController();
  const res = await fetch(url, {
    headers: { Authorization: 'Basic ' + Buffer.from(KEY + ':').toString('base64') },
    signal: controller.signal,
  });
  return { res, controller };
}

let { res, controller } = await open(lastTimepoint);
if (res.status === 416) {
  console.warn('Saved position is too old for Companies House to replay; starting from now.');
  controller.abort();
  ({ res, controller } = await open(null));
}
if (!res.ok) { console.error(`Stream returned ${res.status} ${res.statusText}`); process.exit(1); }

const found = [];
let seen = 0, buffer = '', lastEventAt = Date.now(), caughtUp = false;
const decoder = new TextDecoder();
const reader = res.body.getReader();

const idleCheck = setInterval(() => {
  if (Date.now() - lastEventAt > IDLE_MS || Date.now() - start > MAX_MS) controller.abort();
}, 5000);

try {
  while (true) {
    const { value, done } = await reader.read();
    if (done) break;
    buffer += decoder.decode(value, { stream: true });
    const lines = buffer.split('\n');
    buffer = lines.pop();
    for (const line of lines) {
      if (!line.trim()) continue; // heartbeat
      let ev;
      try { ev = JSON.parse(line); } catch { continue; }
      seen++;
      lastEventAt = Date.now();
      if (ev.event && ev.event.timepoint) lastTimepoint = ev.event.timepoint;
      const d = ev.data || {};
      if (d.type === 'SH01') {
        const m = String(ev.resource_uri || '').match(/\/company\/([A-Z0-9]+)\/filing-history\/([^/]+)/i);
        if (m) found.push({
          company_number: m[1],
          transaction_id: m[2],
          filing_date: d.date || null,
          allotment_date: (d.description_values && d.description_values.date) || null,
          capital: (d.description_values && d.description_values.capital) || null,
          companies_house_link: `https://find-and-update.company-information.service.gov.uk/company/${m[1]}/filing-history`,
        });
      }
      const pub = ev.event && Date.parse(ev.event.published_at);
      if (pub && pub >= start - 60 * 1000) caughtUp = true;
    }
    if (caughtUp) break;
  }
} catch (e) {
  if (e.name !== 'AbortError') throw e;
} finally {
  clearInterval(idleCheck);
  controller.abort();
}

console.log(`Read ${seen} filing events, found ${found.length} SH01 filings, caught up: ${caughtUp}`);

// Send to n8n in batches; only save the new position once n8n has accepted everything.
for (let i = 0; i < found.length; i += 100) {
  const r = await fetch(WEBHOOK, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ filings: found.slice(i, i + 100) }),
  });
  if (!r.ok) { console.error(`n8n webhook returned ${r.status}; position not saved, will retry next run`); process.exit(1); }
}

if (lastTimepoint) writeFileSync(STATE, JSON.stringify({ timepoint: lastTimepoint, saved_at: new Date().toISOString() }, null, 2) + '\n');
