// Reads only the active tab's title and URL (no page scraping), posts a
// one-row batch to the local API, then polls the contact until it is enriched.
const API = 'http://localhost:8080';
const $ = (id) => document.getElementById(id);

function nameFromTitle(title) {
  // "(3) Jane Doe - VP Sales - Acme | LinkedIn" -> "Jane Doe"
  return title.replace(/^\(\d+\)\s*/, '').split(/\s[|\-–]\s/)[0].trim();
}

async function init() {
  const [tab] = await chrome.tabs.query({ active: true, currentWindow: true });
  const url = tab?.url || '';
  $('url').value = url;
  if (/linkedin\.com\/in\//.test(url)) $('name').value = nameFromTitle(tab.title || '');
  else $('status').textContent = 'Tip: open a linkedin.com/in/... profile. You can still type a name.';
  const { domain } = await chrome.storage.local.get('domain');
  if (domain) $('domain').value = domain;
}

function render(contact) {
  const t = $('out');
  t.replaceChildren();
  const fields = contact.result?.fields || {};
  for (const [k, v] of Object.entries(fields)) {
    const tr = document.createElement('tr');
    const a = document.createElement('td'); a.className = 'k'; a.textContent = k.replace(/_/g, ' ');
    const b = document.createElement('td');
    b.textContent = v.value + ' ';
    const c = document.createElement('span'); c.className = 'conf';
    c.textContent = `${Math.round(v.confidence * 100)}% · ${v.sources.join('+')}`;
    b.appendChild(c);
    tr.append(a, b);
    t.appendChild(tr);
  }
}

async function enrich() {
  const name = $('name').value.trim();
  const domain = $('domain').value.trim();
  if (!name || !domain) { $('status').textContent = 'Name and company domain are required.'; return; }
  await chrome.storage.local.set({ domain });
  $('go').disabled = true;
  $('status').textContent = 'Submitting…';
  try {
    const li = /linkedin\.com\/in\//.test($('url').value) ? $('url').value : undefined;
    const body = { contacts: [{ name, company_domain: domain, linkedin_url: li }] };
    const key = 'ext-' + btoa(unescape(encodeURIComponent(name + '|' + domain))).slice(0, 40);
    const res = await fetch(`${API}/v1/batches`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'Idempotency-Key': key },
      body: JSON.stringify(body),
    });
    const data = await res.json();
    if (!res.ok) throw new Error(data.error || res.status);
    const id = data.contact_ids[0];
    $('status').textContent = data.replayed ? 'Already submitted - fetching result…' : 'Queued - enriching…';
    for (let i = 0; i < 40; i++) {
      const c = await (await fetch(`${API}/v1/contacts/${id}`)).json();
      if (c.status === 'enriched' || c.status === 'synced') {
        $('status').textContent = `${c.status} · confidence ${Math.round(c.result.confidence * 100)}% · ${c.attempts} attempt(s)`;
        render(c);
        return;
      }
      if (c.status === 'dead') throw new Error('dead-lettered: ' + (c.last_error || ''));
      await new Promise((r) => setTimeout(r, 500));
    }
    $('status').textContent = 'Still processing - try again shortly.';
  } catch (e) {
    $('status').textContent = 'Error: ' + e.message + ' (is the API running on :8080?)';
  } finally {
    $('go').disabled = false;
  }
}

$('go').addEventListener('click', enrich);
init();
