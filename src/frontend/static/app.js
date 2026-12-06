// Plain JS client for the gateway in src/frontend/gateway.py. Every call hits a real node.
const $ = (s) => document.querySelector(s);
const holds = {};   // property_id -> txn_id of holds made from this page

async function api(path, body) {
  const opt = body ? { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) } : {};
  const r = await fetch(path, opt);
  const data = await r.json();
  if (!r.ok) throw new Error(data.error + (data.code ? ` (${data.code})` : ""));
  return data;
}

function say(text, cls = "ok") { const m = $("#msg"); m.textContent = text; m.className = "msg " + cls; }
const esc = (v) => String(v ?? "").replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));

async function loadProperties() {
  const props = await api("/api/properties");
  $("#props tbody").innerHTML = props.map((p) => `
    <tr>
      <td>${p.id}</td><td>${esc(p.name)}</td><td>$${p.price}</td>
      <td class="${p.available ? "ok" : "bad"}">${p.available ? "available" : "unavailable"}</td>
      <td>${esc(p.held_by || "")}</td>
      <td>
        <button class="ghost small" data-act="check" data-id="${p.id}">Check</button>
        <button class="ghost small" data-act="hold" data-id="${p.id}" ${p.available ? "" : "disabled"}>Hold</button>
      </td>
    </tr>`).join("");
  const sel = $("#book-prop"), keep = sel.value;
  sel.innerHTML = props.map((p) => `<option value="${p.id}">${p.id} ${esc(p.name)} ($${p.price})</option>`).join("");
  if (keep) sel.value = keep;
  renderHolds(props);
}

function renderHolds(props) {
  const byId = Object.fromEntries(props.map((p) => [String(p.id), p]));
  for (const id of Object.keys(holds)) if (!byId[id] || byId[id].held_by !== holds[id]) delete holds[id];
  const items = Object.entries(holds);
  $("#holds").innerHTML = items.length ? items.map(([id, txn]) => `
    <li><span>${id} ${esc(byId[id].name)} held by ${txn}</span>
    <button class="ghost small" data-act="release" data-id="${id}">Release</button></li>`).join("")
    : '<li class="hint">No holds from this page.</li>';
}

async function loadBookings() {
  const rows = await api("/api/bookings");
  rows.sort((a, b) => (b.created_at || "").localeCompare(a.created_at || ""));
  $("#bookings tbody").innerHTML = rows.length ? rows.map((r) => `
    <tr><td>${r.reservation_id}</td><td>${r.property_id} ${esc(r.property_name)}</td><td>${esc(r.guest_name)}</td>
    <td>${r.nights}</td><td>$${r.amount}</td><td class="${r.status === "confirmed" ? "ok" : "bad"}">${r.status}</td>
    <td>${r.txn_id || ""}</td><td>${(r.created_at || "").replace("T", " ").slice(0, 19)}</td></tr>`).join("")
    : '<tr><td colspan="8" class="hint">No bookings yet.</td></tr>';
}

async function loadStatus() {
  const s = await api("/api/status");
  const res = s.reservation || {};
  $("#primary").textContent = "primary: " + (res.property_primary || s.gateway.property_primary || "?");
  $("#replicas tbody").innerHTML = s.replicas.map((r) => `
    <tr><td>${r.name}</td><td>${r.port}</td>
    <td class="${r.role === "primary" ? "ok" : r.role === "down" ? "bad" : ""}">${r.role}</td>
    <td>${r.epoch ?? ""}</td><td>${r.seq ?? ""}</td><td>${r.digest ?? (r.error || "")}</td></tr>`).join("");
  $("#res-status").textContent = res.error ? res.error : JSON.stringify({
    name: res.name, dependencies: res.dependencies, failures: res.failures,
    property_primary: res.property_primary, failovers: (res.failovers || []).length, lc: res.lc }, null, 2);
  $("#faults").innerHTML = (s.faults || []).slice().reverse().map((f) =>
    `<li>lc ${esc(f.lc)} ${esc(f.node)} ${esc(f.old)} -> <span class="${f.new === "ALIVE" ? "ok" : f.new === "DEAD" ? "bad" : "warn"}">${esc(f.new)}</span></li>`).join("")
    || '<li class="hint">No transitions yet.</li>';
  const pays = Array.isArray(s.payments) ? s.payments : [];
  $("#payments").innerHTML = pays.slice().reverse().map((p) =>
    `<li>${p.txn_id} $${p.amount} card ${esc(p.card_last4)} <span class="${p.status === "charged" ? "ok" : "warn"}">${p.status}</span></li>`).join("")
    || `<li class="hint">${s.payments && s.payments.error ? esc(s.payments.error) : "No payments yet."}</li>`;
}

async function refreshAll() {
  try { await Promise.all([loadProperties(), loadBookings(), loadStatus()]); }
  catch (e) { say(e.message, "bad"); }
}

document.addEventListener("click", async (ev) => {
  const b = ev.target.closest("button[data-act]");
  if (!b) return;
  const id = b.dataset.id;
  try {
    if (b.dataset.act === "check") {
      $("#check-out").textContent = JSON.stringify(await api(`/api/availability?id=${id}`), null, 2);
    } else if (b.dataset.act === "hold") {
      const r = await api("/api/holds", { property_id: Number(id) });
      holds[id] = r.txn_id; say(`Held ${id} as ${r.txn_id}`);
    } else if (b.dataset.act === "release") {
      const r = await api("/api/holds/release", { property_id: Number(id), txn_id: holds[id] });
      say(r.released ? `Released ${id}` : `${id} was not held by that transaction`, r.released ? "ok" : "warn");
    }
  } catch (e) { say(e.message, "bad"); }
  refreshAll();
});

$("#book").addEventListener("submit", async (ev) => {
  ev.preventDefault();
  const f = Object.fromEntries(new FormData(ev.target));
  f.property_id = Number(f.property_id); f.nights = Number(f.nights);
  try {
    const r = await api("/api/bookings", f);
    $("#book-out").textContent = JSON.stringify(r, null, 2);
    if (r.status === "accepted") say(`Booked ${r.reservation.reservation_id}, charged $${r.payment.amount}`);
    else say(`Booking ${r.status}: ${r.reason || r.message || ""}`, "warn");
  } catch (e) { say(e.message, "bad"); }
  refreshAll();
});

$("#refresh").addEventListener("click", refreshAll);
refreshAll();
setInterval(() => loadStatus().catch((e) => say(e.message, "bad")), 2000);
