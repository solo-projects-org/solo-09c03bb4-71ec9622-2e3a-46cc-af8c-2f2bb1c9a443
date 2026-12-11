/* 流式编辑台 front-end: vanilla JS, no build step. */
"use strict";

const $ = (id) => document.getElementById(id);

const state = {
  files: [],
  streamId: null,
  streamStatus: "idle",
  pollTimer: null,
  pushing: false,
  editingPath: null, // null = new file mode
};

const LIMIT_FILE = 256 * 1024;

/* ------------------------------------------------------------- HTTP */
async function api(path, options = {}) {
  const opts = { headers: {}, ...options };
  if (options.body !== undefined && !(options.body instanceof Uint8Array) && typeof options.body !== "string") {
    opts.headers["Content-Type"] = "application/json";
    opts.body = JSON.stringify(options.body);
  }
  let resp;
  try {
    resp = await fetch(path, opts);
  } catch (netErr) {
    throw { status: 0, body: { message: "网络错误: " + netErr.message } };
  }
  const ctype = resp.headers.get("content-type") || "";
  let body = null;
  if (ctype.includes("application/json")) {
    try { body = await resp.json(); } catch { body = null; }
  } else {
    body = await resp.text();
  }
  if (!resp.ok) {
    throw { status: resp.status, body: body || { message: resp.statusText } };
  }
  return body;
}

function esc(s) {
  return String(s == null ? "" : s);
}
function fmtBytes(n) {
  if (n == null) return "—";
  if (n < 1024) return n + " B";
  if (n < 1024 * 1024) return (n / 1024).toFixed(1) + " KiB";
  return (n / 1024 / 1024).toFixed(2) + " MiB";
}
function setMsg(el, text, kind) {
  el.textContent = text || "";
  el.className = "inline-msg" + (kind ? " " + kind : "");
}

/* ------------------------------------------------------------- files */
async function loadFiles() {
  try {
    const data = await api("/api/files");
    state.files = data.files || [];
    renderFileList();
  } catch (e) {
    renderFileError(e);
  }
}

function renderFileError(e) {
  const box = $("file-list");
  box.innerHTML = "";
  const d = document.createElement("div");
  d.className = "file-empty";
  d.textContent = "文件列表加载失败: " + (e.body && e.body.message ? e.body.message : e.status);
  box.appendChild(d);
}

function renderFileList() {
  const box = $("file-list");
  box.innerHTML = "";
  if (!state.files.length) {
    const d = document.createElement("div");
    d.className = "file-empty";
    d.textContent = "工作区为空 —— 点击「＋ 新建」创建 UTF-8 文件";
    box.appendChild(d);
    return;
  }
  for (const f of state.files) {
    const row = document.createElement("div");
    row.className = "file-row";

    const path = document.createElement("span");
    path.className = "path";
    path.title = f.path;
    path.textContent = f.path;

    const size = document.createElement("span");
    size.className = "size";
    size.textContent = fmtBytes(f.size);
    if (f.size > LIMIT_FILE) size.style.color = "var(--danger)";

    const edit = document.createElement("button");
    edit.className = "btn-link";
    edit.textContent = "编辑";
    edit.dataset.testid = "file-edit-" + f.path;
    edit.addEventListener("click", () => openEditor(f.path));

    const del = document.createElement("button");
    del.className = "btn-link danger";
    del.textContent = "删除";
    del.addEventListener("click", () => deleteFile(f.path));

    row.append(path, size, edit, del);
    box.appendChild(row);
  }
}

function openNewEditor() {
  state.editingPath = null;
  $("editor-title").textContent = "新建文件";
  const input = $("file-path-input");
  input.value = "";
  input.disabled = false;
  $("file-content-input").value = "";
  updateSizeHint();
  $("file-editor").hidden = false;
  input.focus();
  setMsg($("file-msg"), "");
}

async function openEditor(path) {
  try {
    const data = await api("/api/files/" + encodeURIComponent(path), {
      headers: { Accept: "application/json" },
    });
    state.editingPath = path;
    $("editor-title").textContent = "编辑文件: " + path;
    const input = $("file-path-input");
    input.value = path;
    input.disabled = true;
    $("file-content-input").value = data.content || "";
    updateSizeHint();
    $("file-editor").hidden = false;
    setMsg($("file-msg"), "");
  } catch (e) {
    setMsg($("file-msg"), "打开失败: " + (e.body && e.body.message), "err");
  }
}

function closeEditor() {
  $("file-editor").hidden = true;
  state.editingPath = null;
}

function updateSizeHint() {
  const bytes = new TextEncoder().encode($("file-content-input").value).length;
  const hint = $("file-size-hint");
  hint.textContent = bytes + " 字节 / 上限 262144";
  hint.classList.toggle("over", bytes > LIMIT_FILE);
}

async function saveFile() {
  const path = $("file-path-input").value.trim();
  const content = $("file-content-input").value;
  if (!path) { setMsg($("file-msg"), "请填写路径", "err"); return; }
  const bytes = new TextEncoder().encode(content).length;
  if (bytes > LIMIT_FILE) {
    setMsg($("file-msg"), "内容 " + bytes + " 字节，超过 256 KiB 上限", "err");
    return;
  }
  const btn = $("file-save-btn");
  btn.disabled = true;
  try {
    await api("/api/files/" + encodeURIComponent(path), {
      method: "PUT",
      body: content,
      headers: { "Content-Type": "text/plain; charset=utf-8" },
    });
    setMsg($("file-msg"), "已保存 " + path + "（" + bytes + " 字节，原子写回）", "ok");
    await loadFiles();
    if (!state.editingPath) {
      // keep editor open for continued editing of the now-existing file
      state.editingPath = path;
      $("file-path-input").disabled = true;
      $("editor-title").textContent = "编辑文件: " + path;
    }
  } catch (e) {
    const m = e.body && e.body.message ? e.body.message : e.status;
    setMsg($("file-msg"), "保存失败(" + e.status + "): " + m, "err");
  } finally {
    btn.disabled = false;
  }
}

async function deleteFile(path) {
  if (!window.confirm("确认删除工作区文件 " + path + " ?")) return;
  try {
    await api("/api/files/" + encodeURIComponent(path), { method: "DELETE" });
    if (state.editingPath === path) closeEditor();
    await loadFiles();
  } catch (e) {
    window.alert("删除失败: " + (e.body && e.body.message ? e.body.message : e.status));
  }
}

/* ------------------------------------------------------------- streams */
function setStreamControls(open) {
  $("stream-query-btn").disabled = !state.streamId;
  $("stream-merge-btn").disabled = !open;
  $("stream-cancel-btn").disabled = !open;
  $("push-whole-btn").disabled = !open || state.pushing;
  $("push-split-btn").disabled = !open || state.pushing;
  $("push-random-btn").disabled = !open || state.pushing;
  $("push-resume-btn").disabled = !open || state.pushing;
  $("resume-fill-btn").disabled = !state.streamId || state.pushing;
}

function renderStatus(s) {
  state.streamStatus = s.status;
  $("stream-id").textContent = "流 " + s.id + (s.released ? "（快照已释放）" : "");
  const pill = $("stream-status-pill");
  pill.textContent = s.status;
  pill.className = "status-pill status-" + s.status;

  $("stat-bytes").textContent = s.bytes_received.toLocaleString();
  const confirmed = s.confirmed_offset != null ? s.confirmed_offset : s.bytes_received;
  const minResume = s.min_resumable_offset != null ? s.min_resumable_offset : 0;
  const confirmedEl = $("stat-confirmed");
  confirmedEl.textContent = confirmed.toLocaleString();
  confirmedEl.title = "可重推起点 ≥ " + minResume + "（保留最近 1 MiB 重叠窗口）";
  $("stat-explain").textContent = s.explain_bytes.toLocaleString();
  $("stat-blocks").textContent = s.blocks.toLocaleString();
  $("stat-ok").textContent = s.items_ok.toLocaleString();
  $("stat-rej").textContent = s.items_rejected.toLocaleString();
  const fatalEl = $("stat-fatal");
  if (s.fatal) {
    fatalEl.textContent = s.fatal;
    fatalEl.parentElement.classList.add("fatal-on");
  } else {
    fatalEl.textContent = "—";
    fatalEl.parentElement.classList.remove("fatal-on");
  }
  renderItems(s.recent_items || []);
  setStreamControls(s.status === "open");
}

function renderItems(items) {
  const tb = $("items-tbody");
  tb.innerHTML = "";
  if (!items.length) {
    const tr = document.createElement("tr");
    tr.className = "empty-row";
    const td = document.createElement("td");
    td.colSpan = 5;
    td.textContent = "开流并推送后，每个 <ed> 块对应一条记录";
    tr.appendChild(td);
    tb.appendChild(tr);
    return;
  }
  // newest first in table
  for (const it of [...items].reverse()) {
    const tr = document.createElement("tr");

    const seq = document.createElement("td");
    seq.className = "num";
    seq.textContent = it.seq;

    const st = document.createElement("td");
    const tag = document.createElement("span");
    if (it.status === "ok") {
      tag.className = "tag tag-ok";
      tag.textContent = "ok";
    } else if (it.kind === "oversize_body") {
      tag.className = "tag tag-bad";
      tag.textContent = "坏项";
    } else {
      tag.className = "tag tag-rejected";
      tag.textContent = "拒绝";
    }
    st.appendChild(tag);

    const p = document.createElement("td");
    p.className = "path-cell";
    p.textContent = it.path || "—";

    const reason = document.createElement("td");
    if (it.reason) {
      const r = document.createElement("span");
      r.className = "reason";
      r.textContent = it.reason;
      reason.appendChild(r);
    } else {
      reason.textContent = "—";
    }

    const detail = document.createElement("td");
    detail.className = "detail";
    let d = it.detail || "";
    if (it.status === "ok") {
      d = "start=" + it.start + " · " + it.size_before + "→" + it.size_after + " B";
    }
    detail.textContent = d;

    tr.append(seq, st, p, reason, detail);
    tb.appendChild(tr);
  }
}

function showBanner(kind, htmlOrNode) {
  const b = $("result-banner");
  b.hidden = false;
  b.className = "banner " + kind;
  b.innerHTML = "";
  if (typeof htmlOrNode === "string") b.textContent = htmlOrNode;
  else b.appendChild(htmlOrNode);
}
function clearBanner() {
  const b = $("result-banner");
  b.hidden = true;
  b.innerHTML = "";
}

async function openStream() {
  clearBanner();
  stopPolling();
  setMsg($("stream-msg"), "正在开流并构建快照…");
  try {
    const s = await api("/api/streams", { method: "POST" });
    state.streamId = s.id;
    saveHistory(s.id);
    renderStatus(s);
    setMsg($("stream-msg"), "快照已锁定，可推送字节", "ok");
    startPolling();
  } catch (e) {
    setMsg($("stream-msg"), "开流失败: " + (e.body && e.body.message), "err");
  }
}

function startPolling() {
  stopPolling();
  state.pollTimer = setInterval(pollStatus, 600);
}
function stopPolling() {
  if (state.pollTimer) { clearInterval(state.pollTimer); state.pollTimer = null; }
}

async function pollStatus() {
  if (!state.streamId) return;
  try {
    const s = await api("/api/streams/" + state.streamId);
    renderStatus(s);
    if (s.status !== "open") stopPolling();
  } catch (e) {
    if (e.status === 404) { stopPolling(); setMsg($("stream-msg"), "流不存在或已过期", "err"); }
  }
}

async function refreshItems() {
  if (!state.streamId) return;
  try {
    const data = await api("/api/streams/" + state.streamId + "/items?limit=300&tail=1");
    renderItems(data.items || []);
  } catch (e) { /* ignore */ }
}

async function pushBytes(mode) {
  if (!state.streamId || state.pushing) return;
  const text = $("stream-payload").value;
  const bytes = new TextEncoder().encode(text);
  if (bytes.length === 0) { setMsg($("push-msg"), "没有可推送的字节", "err"); return; }

  let slices;
  if (mode === "whole") {
    slices = [bytes];
  } else if (mode === "split") {
    const n = Math.max(1, parseInt($("split-size").value || "4", 10));
    slices = [];
    for (let i = 0; i < bytes.length; i += n) slices.push(bytes.subarray(i, Math.min(i + n, bytes.length)));
  } else {
    slices = randomSlices(bytes);
  }

  state.pushing = true;
  setStreamControls(true);
  const prog = $("push-progress");
  prog.hidden = false;
  prog.max = slices.length;
  prog.value = 0;
  setMsg($("push-msg"), "推送中 0/" + slices.length + " 片（共 " + bytes.length + " 字节）…");
  try {
    for (let i = 0; i < slices.length; i++) {
      await api("/api/streams/" + state.streamId + "/push", {
        method: "POST",
        body: slices[i],
        headers: { "Content-Type": "application/octet-stream" },
      });
      prog.value = i + 1;
      if (i % 20 === 0 || i === slices.length - 1) {
        setMsg($("push-msg"), "推送中 " + (i + 1) + "/" + slices.length + " 片…");
      }
    }
    setMsg($("push-msg"), "推送完成：" + slices.length + " 片，" + bytes.length + " 字节", "ok");
    await pollStatus();
    await refreshItems();
  } catch (e) {
    reportPushError(e);
  } finally {
    state.pushing = false;
    prog.hidden = true;
    setStreamControls(state.streamStatus === "open");
  }
}

async function resumeFromOffset() {
  if (!state.streamId || state.pushing) return;
  const text = $("stream-payload").value;
  const bytes = new TextEncoder().encode(text);
  if (bytes.length === 0) { setMsg($("push-msg"), "没有可推送的字节", "err"); return; }
  const offset = parseInt($("resume-offset").value || "0", 10);
  if (!Number.isInteger(offset) || offset < 0) {
    setMsg($("push-msg"), "偏移必须是非负整数", "err");
    return;
  }
  state.pushing = true;
  setStreamControls(true);
  const prog = $("push-progress");
  prog.hidden = false;
  prog.max = 1;
  prog.value = 0;
  setMsg($("push-msg"), "按 offset=" + offset + " 重推 " + bytes.length + " 字节（重叠核对，新字节只生效一次）…");
  try {
    const body = await api("/api/streams/" + state.streamId + "/push?offset=" + offset, {
      method: "POST",
      body: bytes,
      headers: { "Content-Type": "application/octet-stream" },
    });
    prog.value = 1;
    setMsg($("push-msg"),
      "重推完成：已确认偏移 " + body.confirmed_offset + "（请求体 " + bytes.length + " 字节，重叠已跳过）", "ok");
    await pollStatus();
    await refreshItems();
  } catch (e) {
    reportPushError(e);
  } finally {
    state.pushing = false;
    prog.hidden = true;
    setStreamControls(state.streamStatus === "open");
  }
}

function reportPushError(e) {
  const b = e.body || {};
  const m = b.message ? b.message : e.status;
  if (e.status === 409 && b.confirmed_offset != null) {
    setMsg($("push-msg"),
      "推送被拒(409 " + (b.error || "conflict") + ")：流状态不变；已确认偏移=" + b.confirmed_offset +
      "，可重推起点=" + b.min_resumable_offset + " — " + m, "err");
    const inp = $("resume-offset");
    if (inp) inp.value = String(b.min_resumable_offset != null ? b.min_resumable_offset : b.confirmed_offset);
  } else {
    setMsg($("push-msg"), "推送失败: " + m, "err");
  }
  if (e.status === 409) { pollStatus(); }
}

function randomSlices(bytes) {
  const cuts = new Set([0, bytes.length]);
  const count = Math.min(bytes.length, 2 + Math.floor(Math.random() * 12));
  for (let i = 0; i < count; i++) cuts.add(1 + Math.floor(Math.random() * (bytes.length - 1)));
  const sorted = [...cuts].sort((a, b) => a - b);
  const slices = [];
  for (let i = 0; i < sorted.length - 1; i++) slices.push(bytes.subarray(sorted[i], sorted[i + 1]));
  return slices;
}

async function finishStream(action) {
  if (!state.streamId) return;
  clearBanner();
  const url = "/api/streams/" + state.streamId + "/" + (action === "cancel" ? "cancel" : "finish");
  try {
    const body = action === "cancel"
      ? await api(url, { method: "POST", body: {} })
      : await api(url, { method: "POST", body: { action: "merge" } });
    stopPolling();
    renderStatus(body);
    if (action === "cancel") {
      showBanner("info", "流已取消，快照沙箱已释放，工作区未改动。");
      setMsg($("stream-msg"), "已取消并释快照", "ok");
    } else if (body.status === "merged") {
      const wrap = document.createElement("div");
      const h = document.createElement("h4");
      h.textContent = "✅ 合入成功";
      const ul = document.createElement("ul");
      for (const f of body.merged_files || []) {
        const li = document.createElement("li");
        li.textContent = "原子写回: " + f;
        ul.appendChild(li);
      }
      const cnt = document.createElement("div");
      cnt.textContent = "说明字节 " + body.explain_bytes + " · 成功 " + body.items_ok +
        " · 拒绝 " + body.items_rejected + " · 坏项 " + body.bad_items;
      wrap.append(h, ul, cnt);
      showBanner("ok", wrap);
      setMsg($("stream-msg"), "合入完成", "ok");
      await loadFiles();
      await refreshItems();
    } else if (body.status === "invalid") {
      showBanner("err", "⚠️ 流已作废（" + body.reason + "）：未执行任何合入，快照已释放。");
      setMsg($("stream-msg"), "流作废: " + body.reason, "err");
    }
  } catch (e) {
    stopPolling();
    if (e.status === 409 && e.body && e.body.conflicts) {
      renderStatus(e.body);
      const wrap = document.createElement("div");
      const h = document.createElement("h4");
      h.textContent = "⛔ 409 冲突：以下文件自开流快照后已被改动，工作区保持原态";
      const ul = document.createElement("ul");
      for (const c of e.body.conflicts) {
        const li = document.createElement("li");
        li.textContent = c.path + "（快照 " + (c.snapshot ? c.snapshot.sha256.slice(0, 12) : "缺失") +
          " → 当前 " + (c.current ? c.current.sha256.slice(0, 12) : "缺失") + "）";
        ul.appendChild(li);
      }
      wrap.append(h, ul);
      showBanner("warn", wrap);
      setMsg($("stream-msg"), "合入被拒：存在冲突文件", "err");
    } else {
      showBanner("err", "收尾失败(" + e.status + "): " + (e.body && e.body.message ? e.body.message : ""));
    }
  }
}

/* ------------------------------------------------------------- example */
async function loadExample() {
  const btn = $("example-btn");
  btn.disabled = true;
  try {
    clearBanner();
    // 1) 种子文件 a=x<y, b=1
    await api("/api/files/a", { method: "PUT", body: "x<y", headers: { "Content-Type": "text/plain" } });
    await api("/api/files/b", { method: "PUT", body: "1", headers: { "Content-Type": "text/plain" } });
    await loadFiles();
    // 2) 开流（锁快照）
    const s = await api("/api/streams", { method: "POST" });
    state.streamId = s.id;
    saveHistory(s.id);
    renderStatus(s);
    startPolling();
    // 3) 开流后通过文件能力把 b 改为 2（与流所改文件无关，合入只核所改文件）
    await api("/api/files/b", { method: "PUT", body: "2", headers: { "Content-Type": "text/plain" } });
    await loadFiles();
    // 4) 推送含散落 '<' 与实体的指令块（仅一片，外层恰好 1 个说明字节）
    const payload = "<<ed><p>a</p><o>&lt;</o><n>-</n></ed>";
    $("stream-payload").value = payload;
    const bytes = new TextEncoder().encode(payload);
    await api("/api/streams/" + s.id + "/push", {
      method: "POST", body: bytes, headers: { "Content-Type": "application/octet-stream" },
    });
    const after = await api("/api/streams/" + s.id);
    renderStatus(after);
    await refreshItems();
    // 5) 合入
    const merged = await api("/api/streams/" + s.id + "/finish", { method: "POST", body: { action: "merge" } });
    stopPolling();
    renderStatus(merged);
    await loadFiles();
    const aRaw = await api("/api/files/a?raw=1");
    const bRaw = await api("/api/files/b?raw=1");
    const aText = typeof aRaw === "string" ? aRaw : (aRaw.content || "");
    const bText = typeof bRaw === "string" ? bRaw : (bRaw.content || "");
    const checks = [
      ["说明字节 == 1", merged.explain_bytes === 1, "实际 " + merged.explain_bytes],
      ["a 条目 ok", (merged.items || []).some((i) => i.path === "a" && i.status === "ok") || merged.items_ok >= 1,
        "ok=" + merged.items_ok + " rejected=" + merged.items_rejected],
      ["文件 a == x-y", aText === "x-y", "实际 " + JSON.stringify(aText)],
      ["文件 b == 2", bText === "2", "实际 " + JSON.stringify(bText)],
    ];
    const wrap = document.createElement("div");
    const h = document.createElement("h4");
    h.textContent = "规格示例验证结果";
    const ul = document.createElement("ul");
    for (const [name, ok, detail] of checks) {
      const li = document.createElement("li");
      li.style.color = ok ? "#b8f5d6" : "#ffc4cc";
      li.textContent = (ok ? "✅ " : "❌ ") + name + (ok ? "" : "（" + detail + "）");
      ul.appendChild(li);
    }
    wrap.append(h, ul);
    showBanner(checks.every((c) => c[1]) ? "ok" : "err", wrap);
    setMsg($("stream-msg"), "示例完成：explain=1, a→x-y(ok), b=2", "ok");
  } catch (e) {
    showBanner("err", "示例执行失败: " + (e.body && e.body.message ? e.body.message : e.status));
  } finally {
    btn.disabled = false;
  }
}

/* ------------------------------------------------------------- history */
function saveHistory(id) {
  try {
    const raw = JSON.parse(localStorage.getItem("gsb_stream_history") || "[]");
    raw.unshift({ id, t: Date.now() });
    localStorage.setItem("gsb_stream_history", JSON.stringify(raw.slice(0, 20)));
  } catch { /* storage unavailable */ }
}

/* ------------------------------------------------------------- metrics */
async function pollMetrics() {
  try {
    const m = await api("/api/metrics");
    $("metrics-rss").textContent = "RSS " + (m.rss_bytes / 1024 / 1024).toFixed(1) + " MiB";
    $("metrics-sessions").textContent = "流 " + m.sessions_active + " 活跃 / " + m.sessions_total;
    $("health-dot").className = "dot dot-ok";
    $("metrics-rss").title = "峰值 " + fmtBytes(m.rss_max_bytes) + " · 线程 " + m.threads;
  } catch {
    $("health-dot").className = "dot dot-bad";
  }
}

/* ------------------------------------------------------------- wiring */
function init() {
  $("files-refresh-btn").addEventListener("click", loadFiles);
  $("file-new-btn").addEventListener("click", openNewEditor);
  $("file-save-btn").addEventListener("click", saveFile);
  $("file-cancel-edit-btn").addEventListener("click", closeEditor);
  $("file-content-input").addEventListener("input", updateSizeHint);

  $("stream-open-btn").addEventListener("click", openStream);
  $("stream-query-btn").addEventListener("click", pollStatus);
  $("items-refresh-btn").addEventListener("click", refreshItems);
  $("stream-merge-btn").addEventListener("click", () => finishStream("merge"));
  $("stream-cancel-btn").addEventListener("click", () => finishStream("cancel"));

  $("push-whole-btn").addEventListener("click", () => pushBytes("whole"));
  $("push-split-btn").addEventListener("click", () => pushBytes("split"));
  $("push-random-btn").addEventListener("click", () => pushBytes("random"));
  $("push-resume-btn").addEventListener("click", resumeFromOffset);
  $("resume-fill-btn").addEventListener("click", () => {
    const el = $("stat-confirmed");
    const v = el ? parseInt(el.textContent.replace(/[^0-9]/g, ""), 10) : 0;
    $("resume-offset").value = String(v || 0);
  });

  $("example-btn").addEventListener("click", loadExample);

  loadFiles();
  pollMetrics();
  setInterval(pollMetrics, 5000);
}

document.addEventListener("DOMContentLoaded", init);
