const $ = (sel) => document.querySelector(sel);

async function getJSON(url) {
  const resp = await fetch(url);
  if (!resp.ok) throw new Error(`${url} -> ${resp.status}`);
  return resp.json();
}

async function sendJSON(method, url, body) {
  const resp = await fetch(url, {
    method,
    headers: { "Content-Type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  if (!resp.ok) {
    let detail = await resp.text();
    try { detail = JSON.stringify((await JSON.parse(detail)).detail ?? detail); } catch (_) { /* keep text */ }
    throw new Error(`${method} ${url} -> ${resp.status}: ${detail}`);
  }
  return resp.json();
}

function fmt(ts) {
  if (ts == null) return "—";
  return new Date(ts * 1000).toLocaleString();
}

function badge(status) {
  if (status == null) return '<span class="muted">—</span>';
  return `<span class="badge badge-${status}">${status}</span>`;
}

function escCell(a) {
  const status = a.escalation_status;
  if (status == null) return '<span class="muted">未计时</span>';
  const deadline = status === "scheduled"
    ? `<br><span class="muted">期限 ${fmt(a.escalation_deadline_ts)}</span>`
    : "";
  return `${badge(status)}${deadline}`;
}

async function refresh() {
  const [alertsData, notifData, escData, settings] = await Promise.all([
    getJSON("/api/alerts"),
    getJSON("/api/notifications"),
    getJSON("/api/escalations"),
    getJSON("/api/settings"),
  ]);

  if (document.activeElement !== $("#ack-timeout")) {
    $("#ack-timeout").value = settings.ack_timeout_seconds;
  }

  const s = alertsData.silence;
  $("#silence-state").innerHTML = s.active
    ? `<span class="silence-on">🔕 静默中，剩余 ${Math.ceil(s.remaining_seconds)} 秒</span>（截止 ${fmt(s.until_ts)}，原因：${s.reason || "未填写"}）`
    : '<span class="silence-off">🔔 通知正常</span>';

  $("#alerts-table tbody").innerHTML = alertsData.alerts.map((a) => `
    <tr>
      <td><code>${escapeHtml(a.fingerprint)}</code></td>
      <td>${a.current_seq}</td>
      <td>${badge(a.status)}</td>
      <td>${a.round}</td>
      <td>${escapeHtml(a.summary)}</td>
      <td>${badge(a.firing_notify_status)}</td>
      <td>${badge(a.recovery_notify_status)}</td>
      <td>${a.acknowledged_at == null
          ? '<span class="muted">未确认</span>'
          : `<span class="ack-on">✓ 已确认</span><br><span class="muted">${fmt(a.acknowledged_at)}</span>`}
      </td>
      <td>${escCell(a)}</td>
      <td>${fmt(a.updated_at)}</td>
      <td><button class="ack-btn" data-fp="${escapeHtml(a.fingerprint)}"
            data-round="${a.round}">确认本轮（r${a.round}）</button></td>
    </tr>`).join("") || '<tr><td colspan="11" class="muted">暂无告警</td></tr>';

  $("#escalations-table tbody").innerHTML = escData.escalations.map((e) => `
    <tr>
      <td><code>${escapeHtml(e.fingerprint)}</code></td>
      <td>${e.round}</td>
      <td>${badge(e.status)}</td>
      <td>${fmt(e.deadline_ts)}</td>
      <td>${e.notification_no ? `<code>${escapeHtml(e.notification_no)}</code>` : "—"}</td>
      <td>${fmt(e.created_at)}</td>
      <td>${fmt(e.updated_at)}</td>
    </tr>`).join("") || '<tr><td colspan="7" class="muted">暂无升级记录</td></tr>';

  $("#notifications-table tbody").innerHTML = notifData.notifications.map((n) => `
    <tr>
      <td><code>${escapeHtml(n.notification_no)}</code></td>
      <td>${escapeHtml(n.fingerprint)}</td>
      <td>${n.round}</td>
      <td>${badge(n.kind)}</td>
      <td>${badge(n.status)}</td>
      <td>${escapeHtml(n.summary)}</td>
      <td>${n.attempts}</td>
      <td>${n.last_error ? escapeHtml(n.last_error) : "—"}</td>
      <td>${fmt(n.enqueued_at)}</td>
      <td>${fmt(n.delivered_at)}</td>
    </tr>`).join("") || '<tr><td colspan="10" class="muted">暂无通知</td></tr>';
}

function escapeHtml(s) {
  return String(s).replace(/[&<>"']/g, (c) =>
    ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
}

$("#silence-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  try {
    await sendJSON("POST", "/api/silence", {
      duration_seconds: Number($("#duration").value),
      reason: $("#reason").value,
    });
  } catch (err) { alert("设置失败: " + err.message); }
  refresh();
});

$("#clear-silence").addEventListener("click", async () => {
  await fetch("/api/silence", { method: "DELETE" });
  refresh();
});

$("#settings-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  try {
    await sendJSON("PUT", "/api/settings", {
      ack_timeout_seconds: Number($("#ack-timeout").value),
    });
    alert("确认时限已保存（仅影响后续新触发的轮次）");
  } catch (err) { alert("保存失败: " + err.message); }
  refresh();
});

// Event delegation: ack buttons are re-rendered every refresh.
document.addEventListener("click", async (e) => {
  const btn = e.target.closest(".ack-btn");
  if (!btn) return;
  try {
    const result = await sendJSON(
      "POST",
      `/api/alerts/${encodeURIComponent(btn.dataset.fp)}/acknowledge`,
      { round: Number(btn.dataset.round) },
    );
    if (result.cancelled) alert("已确认，并取消了尚未投递的备班升级");
  } catch (err) { alert("确认失败: " + err.message); }
  refresh();
});

refresh();
setInterval(refresh, 2000);
