const state = { apiManifest: null, accounts: [], origins: [], policies: [], participants: [], cursors: [], media: [], operationEvents: [], service: null, messages: [], dailySchedule: null, dailyDelivery: null, dailySummaryJobs: [], dailyPackageRuns: [], dailySummaryRuns: [], dailySummaryRecords: [], dailyMessagePoints: [], expandedOrigins: {}, manageOrigins: false, selectedOrigins: {}, manageSummaries: false, selectedSummaries: {} };
let messageRefreshTimer = null;
let dailyRefreshTimer = null;
let messageRefreshInFlight = false;
let originSelectionAnchor = null;
let originDragState = null;
let ignoreNextOriginClick = false;
const MEDIA_CONTENT_PATH = '/sync/media-files/content';
const CONTRACT_HASH_KEY = 'teleMessApiContractHash';
const mediaObjectUrls = new Map();
const $ = (id) => document.getElementById(id);
const PREVIEW_MODE = Boolean(window.__TELE_MESS_PREVIEW__?.enabled) || new URLSearchParams(window.location.search).get('preview') === '1';
const tokenInput = $('token');
tokenInput.value = PREVIEW_MODE ? '' : (sessionStorage.getItem('teleMessToken') || '');
function tokenValue() {
  return tokenInput.value.trim();
}
function headers() {
  const token = tokenValue();
  return token ? { 'Authorization': `Bearer ${token}` } : {};
}
function requireToken() {
  if (PREVIEW_MODE || tokenValue()) return;
  throw new Error('API token required: enter server.token from config.yml, then click Use for this tab');
}
function setStatus(text, kind='') {
  const node = $('status');
  node.className = `status ${kind}`.trim();
  node.textContent = text;
}
async function api(path, options={}) {
  if (PREVIEW_MODE) return window.__TELE_MESS_PREVIEW__.api(path, options);
  requireToken();
  const opts = { ...options, headers: { ...headers(), ...(options.headers || {}) } };
  if (opts.body && !opts.headers['Content-Type']) opts.headers['Content-Type'] = 'application/json';
  const response = await fetch(path, opts);
  const text = await response.text();
  if (!response.ok) throw new Error(`${response.status} ${text}`);
  return text ? JSON.parse(text) : {};
}
function updateApiManifest(manifest) {
  state.apiManifest = manifest || null;
  if (PREVIEW_MODE) return '';
  const nextHash = manifest?.contract_hash;
  if (!nextHash) return '';
  const previousHash = localStorage.getItem(CONTRACT_HASH_KEY);
  localStorage.setItem(CONTRACT_HASH_KEY, nextHash);
  if (previousHash && previousHash !== nextHash) {
    return `API contract updated ${previousHash.slice(0, 8)} -> ${nextHash.slice(0, 8)}; refresh clients before writes`;
  }
  return '';
}
function formData(form) {
  const data = {};
  for (const [key, value] of new FormData(form).entries()) data[key] = value;
  for (const input of form.querySelectorAll('input[type=checkbox]')) data[input.name] = input.checked;
  return data;
}
function numberFields(data, fields) {
  for (const field of fields) if (data[field] !== undefined && data[field] !== '') data[field] = Number(data[field]);
  return data;
}
function rawText(value) { return value === null || value === undefined || value === '' ? '-' : String(value); }
function escapeHtml(value) {
  return rawText(value).replace(/[&<>"']/g, char => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[char]));
}
function text(value) { return escapeHtml(value); }
function attr(value) { return escapeHtml(value); }
function pill(value) {
  const cls = value === 'authorized' || value === true ? 'ok' : value === 'needs_login' || value === 'pending_auth' || value === 'code_sent' ? 'warn' : '';
  return `<span class="pill ${cls}">${text(value)}</span>`;
}
function fillTable(id, rows, emptyCols) {
  $(id).innerHTML = rows.length ? rows.join('') : `<tr><td colspan="${emptyCols}" class="muted">No rows</td></tr>`;
}
function originKey(accountId, originId, topicId=0) {
  return `${accountId}:${originId}:${topicId || 0}`;
}
function originPayload(accountId, originId, topicId=0) {
  return { account_id: accountId, origin_id: Number(originId), topic_id: Number(topicId || 0) };
}
function originEntryFromRow(row) {
  if (!row?.dataset?.key) return null;
  return {
    key: row.dataset.key,
    payload: originPayload(row.dataset.account, row.dataset.origin, row.dataset.topic),
  };
}
function visibleOriginEntries() {
  return [...document.querySelectorAll('#origins-body tr[data-key]')].map(originEntryFromRow).filter(Boolean);
}
function originRangeEntries(fromKey, toKey) {
  const entries = visibleOriginEntries();
  const fromIndex = entries.findIndex(entry => entry.key === fromKey);
  const toIndex = entries.findIndex(entry => entry.key === toKey);
  if (fromIndex < 0 || toIndex < 0) return entries.filter(entry => entry.key === toKey);
  const start = Math.min(fromIndex, toIndex);
  const end = Math.max(fromIndex, toIndex);
  return entries.slice(start, end + 1);
}
function selectionFromEntries(entries, base={}) {
  const selected = { ...base };
  for (const entry of entries) selected[entry.key] = entry.payload;
  return selected;
}
function selectOriginRange(fromKey, toKey, additive=false) {
  const base = additive ? state.selectedOrigins : {};
  state.selectedOrigins = selectionFromEntries(originRangeEntries(fromKey, toKey), base);
}
function selectOriginRowKey(key, event) {
  const entry = visibleOriginEntries().find(item => item.key === key);
  if (!entry) return;
  const additive = event?.ctrlKey || event?.metaKey;
  if (event?.shiftKey && originSelectionAnchor) {
    selectOriginRange(originSelectionAnchor, key, additive);
  } else if (additive) {
    state.selectedOrigins = { ...state.selectedOrigins };
    if (state.selectedOrigins[key]) delete state.selectedOrigins[key];
    else state.selectedOrigins[key] = entry.payload;
    originSelectionAnchor = key;
  } else if (state.selectedOrigins[key]) {
    state.selectedOrigins = { ...state.selectedOrigins };
    delete state.selectedOrigins[key];
    if (!Object.keys(state.selectedOrigins).length) originSelectionAnchor = null;
  } else {
    state.selectedOrigins = { [key]: entry.payload };
    originSelectionAnchor = key;
  }
  renderOrigins();
}
function toggleOriginRowKey(key, event) {
  const entry = visibleOriginEntries().find(item => item.key === key);
  if (!entry) return;
  if (event?.shiftKey && originSelectionAnchor) {
    selectOriginRange(originSelectionAnchor, key, true);
  } else {
    state.selectedOrigins = { ...state.selectedOrigins };
    if (state.selectedOrigins[key]) delete state.selectedOrigins[key];
    else state.selectedOrigins[key] = entry.payload;
    originSelectionAnchor = key;
  }
  renderOrigins();
}
function clearOriginSelection() {
  state.selectedOrigins = {};
  originSelectionAnchor = null;
  originDragState = null;
  ignoreNextOriginClick = false;
  document.body?.classList.remove('origin-dragging');
}
function normalized(value) {
  return value === null || value === undefined ? '' : String(value).toLowerCase();
}
function originTags(item) {
  return (item.effective_backup_policy ?? item.backup_policy)?.tags || '';
}
function splitTags(value) {
  return String(value || '').split(',').map(tag => tag.trim()).filter(Boolean);
}
function uniqueTags(tags) {
  const seen = new Set();
  const result = [];
  for (const tag of tags) {
    const key = tag.toLowerCase();
    if (seen.has(key)) continue;
    seen.add(key);
    result.push(tag);
  }
  return result;
}
function allTags() {
  return uniqueTags([
    ...state.policies.flatMap(item => splitTags(item.tags)),
    ...state.origins.flatMap(item => splitTags(originTags(item))),
    ...state.dailyMessagePoints.flatMap(item => Array.isArray(item.tags) ? item.tags : splitTags(item.tags_csv)),
  ]).sort((a, b) => a.localeCompare(b));
}
function refreshTagSuggestions() {
  const list = $('tag-suggestions');
  if (!list) return;
  list.innerHTML = allTags().map(tag => `<option value="${attr(tag)}"></option>`).join('');
}
function renderTags(value, removable=false) {
  const tags = Array.isArray(value) ? value : splitTags(value);
  if (!tags.length) return '<span class="muted">-</span>';
  return tags.map((tag, index) => `<span class="tag-chip" data-tag-index="${index}"><span>${text(tag)}</span>${removable ? `<button type="button" class="tag-remove" data-tag-remove="${index}" aria-label="Remove ${attr(tag)}">x</button>` : ''}</span>`).join('');
}
function originBackupState(item) {
  if (item.archived_at || item.policy_source === 'archived') return 'off';
  return (item.effective_backup_policy ?? item.backup_policy)?.enabled ? 'on' : 'off';
}
function originLastMessageValue(item) {
  return item.last_message_at || '';
}
function messageChatLabel(item) {
  if (item.topic_id) return item.origin_title || item.chat_title || item.chat_id;
  return item.chat_title || item.chat_id;
}
function originTitle(accountId, originId, topicId=0) {
  const origin = state.origins.find(item => item.account_id === accountId && item.origin_id === originId && (item.topic_id ?? 0) === (topicId || 0));
  return origin?.title || originId;
}
function cursorOriginLabel(item) {
  return item.origin_title || originTitle(item.account_id, item.origin_id, item.topic_id);
}
function mediaChatLabel(item) {
  return item.chat_title || originTitle(item.account_id, item.chat_id, 0);
}
function operationSubjectLabel(item) {
  return item.subject?.label || item.subject_label || item.subject_id || '-';
}
function operationSubjectDetail(item) {
  const subject = item.subject || {};
  const details = [];
  if (subject.type) details.push(subject.type);
  if (subject.id) details.push(subject.id);
  if (subject.chat_id && subject.message_id) details.push(`${subject.chat_id}/${subject.message_id}`);
  if (subject.origin_type) details.push(subject.origin_type);
  const textSnippet = subject.text ? String(subject.text).slice(0, 120) : '';
  return `${details.map(text).join(' · ')}${textSnippet ? `<div class="muted">${text(textSnippet)}</div>` : ''}`;
}
function operationErrorSummary(item) {
  const error = item.error || {};
  const parts = [error.code || item.error_code, error.type || item.error_type, error.auth_state || item.auth_state].filter(Boolean);
  return parts.length ? parts.join(' / ') : item.message || '-';
}
function operationErrorDetail(item) {
  const error = item.error || item.raw_json || {};
  const message = error.message || item.message || '';
  const summary = operationErrorSummary(item);
  const raw = JSON.stringify(error, null, 2);
  return `<details><summary>${text(summary)}</summary><div>${text(message)}</div><pre>${text(raw)}</pre></details>`;
}
function mediaKey(item) {
  return [item.source, item.account_id, item.chat_id, item.message_id, item.file_index ?? 0].map(value => encodeURIComponent(String(value ?? ''))).join('|');
}
function allMediaItems() {
  return [...state.media, ...state.messages.flatMap(item => item.media_files || [])];
}
function findMediaItem(key) {
  return allMediaItems().find(item => mediaKey(item) === key);
}
function mediaFilename(item) {
  const path = rawText(item.file_path);
  const name = path.split(/[\/]/).filter(Boolean).pop();
  return name && name !== '-' ? name : `media-${item.message_id}-${item.file_index ?? 0}`;
}
function formatBytes(value) {
  const size = Number(value);
  if (!Number.isFinite(size) || size < 0) return '-';
  if (size < 1024) return `${size} B`;
  if (size < 1024 * 1024) return `${(size / 1024).toFixed(1)} KB`;
  if (size < 1024 * 1024 * 1024) return `${(size / 1024 / 1024).toFixed(1)} MB`;
  return `${(size / 1024 / 1024 / 1024).toFixed(1)} GB`;
}
function mediaPreviewCell(item) {
  const key = mediaKey(item);
  const label = item.preview_kind === 'file' ? 'Open' : 'Preview';
  return `<div class="media-preview" data-media-preview="${attr(key)}"><div class="media-actions"><button data-action="preview-media" data-media-key="${attr(key)}">${label}</button><span class="muted">${text(item.preview_kind || 'file')}</span></div></div>`;
}
function mediaAccessUrl(item) {
  if (item.access_url) return item.access_url;
  const params = new URLSearchParams({
    source: item.source || 'telegram',
    account_id: item.account_id || '',
    chat_id: item.chat_id ?? '',
    message_id: item.message_id ?? '',
    file_index: item.file_index ?? 0,
  });
  return `${MEDIA_CONTENT_PATH}?${params.toString()}`;
}
function messageMediaCell(item) {
  const media = item.media_files || [];
  if (!media.length) return '<span class="muted">-</span>';
  return `<div class="media-actions">${media.map(mediaPreviewCell).join('')}</div>`;
}
async function mediaObjectUrl(item) {
  const key = mediaKey(item);
  if (mediaObjectUrls.has(key)) return mediaObjectUrls.get(key);
  const response = PREVIEW_MODE ? window.__TELE_MESS_PREVIEW__.mediaResponse(item) : await fetch(mediaAccessUrl(item), { headers: headers() });
  if (!response.ok) throw new Error(`${response.status} ${await response.text()}`);
  const url = URL.createObjectURL(await response.blob());
  mediaObjectUrls.set(key, url);
  return url;
}
function mediaElementHtml(item, url) {
  const name = mediaFilename(item);
  if (item.preview_kind === 'image') return `<img src="${attr(url)}" alt="${attr(name)}" loading="lazy"><div class="media-name muted" title="${attr(name)}">${text(name)}</div>`;
  if (item.preview_kind === 'video') return `<video src="${attr(url)}" controls preload="metadata"></video><div class="media-name muted" title="${attr(name)}">${text(name)}</div>`;
  if (item.preview_kind === 'audio') return `<audio src="${attr(url)}" controls preload="metadata"></audio><div class="media-name muted" title="${attr(name)}">${text(name)}</div>`;
  return `<div class="media-actions"><a href="${attr(url)}" target="_blank" rel="noopener">Open</a><span class="media-name muted" title="${attr(name)}">${text(name)}</span></div>`;
}
async function previewMedia(button) {
  const item = findMediaItem(button.dataset.mediaKey);
  if (!item) throw new Error('Media record not found');
  const container = button.closest('[data-media-preview]');
  if (!container) throw new Error('Media preview container not found');
  button.disabled = true;
  button.textContent = 'Loading';
  const url = await mediaObjectUrl(item);
  container.innerHTML = mediaElementHtml(item, url);
}
async function openMedia(button) {
  const item = findMediaItem(button.dataset.mediaKey);
  if (!item) throw new Error('Media record not found');
  const url = await mediaObjectUrl(item);
  window.open(url, '_blank', 'noopener');
}
function syncOverviewHeights() {
  const service = $('service-panel');
  const recent = $('recent-panel');
  if (!service || !recent) return;
  const wide = window.matchMedia('(min-width: 921px)').matches;
  if (!wide || service.offsetParent === null || recent.offsetParent === null) {
    recent.style.height = '';
    return;
  }
  const height = Math.ceil(service.getBoundingClientRect().height);
  if (height > 0) recent.style.height = `${height}px`;
}
function originPath() {
  const params = new URLSearchParams();
  const q = $('origin-filter')?.value.trim();
  if (q) params.set('account_id', q);
  if ($('show-archived')?.checked) params.set('include_archived', 'true');
  const suffix = params.toString();
  return suffix ? `/manage/origins?${suffix}` : '/manage/origins';
}
function summaryRecordsPath() {
  const params = new URLSearchParams();
  if ($('show-deleted-summaries')?.checked) params.set('include_deleted', 'true');
  const suffix = params.toString();
  return suffix ? `/manage/daily-summary-records?${suffix}` : '/manage/daily-summary-records';
}
function messagePointsPath() {
  const params = new URLSearchParams();
  const filters = {
    date: $('point-date-filter')?.value,
    tag: $('point-tag-filter')?.value.trim(),
    importance_min: $('point-importance-filter')?.value,
    origin_important: $('point-origin-important-filter')?.value,
    account_id: $('point-account-filter')?.value.trim(),
    q: $('point-search')?.value.trim(),
  };
  for (const [key, value] of Object.entries(filters)) if (value !== undefined && value !== '') params.set(key, value);
  params.set('limit', '200');
  return `/manage/daily-message-points?${params.toString()}`;
}
async function loadOrigins() {
  const data = await api(originPath());
  state.origins = data.items || [];
  clearOriginSelection();
  refreshTagSuggestions();
  renderOrigins();
  renderSummary();
  renderRaw();
}
async function loadAll() {
  try {
    setStatus('Loading');
    const [apiManifest, service, accounts, origins, policies, participants, cursors, operationEvents, media, messages, dailySchedule, dailyDelivery, summaryJobs, packageRuns, summaryRuns, summaryRecords, messagePoints] = await Promise.all([
      api('/manage/api-manifest'), api('/sync/state'), api('/manage/accounts'), api(originPath()), api('/manage/backup-policies'),
      api('/manage/participants'), api('/manage/capture-cursors'), api('/manage/operation-events'), api('/sync/media-files'),
      api('/sync/messages?latest=true&limit=100&include_media=true'), api('/manage/daily-package-schedule'),
      api('/manage/daily-summary-delivery'),
      api('/manage/daily-summary-jobs'), api('/manage/daily-package-runs'), api('/manage/daily-summary-runs'), api(summaryRecordsPath()),
      api(messagePointsPath())
    ]);
    const contractWarning = updateApiManifest(apiManifest);
    state.service = service;
    state.accounts = accounts.items || [];
    state.origins = origins.items || [];
    clearOriginSelection();
    state.policies = policies.items || [];
    state.participants = participants.items || [];
    state.cursors = cursors.items || [];
    state.operationEvents = operationEvents.items || [];
    state.media = media.items || [];
    state.messages = messages.items || [];
    state.dailySchedule = dailySchedule.item || null;
    state.dailyDelivery = dailyDelivery.item || null;
    state.dailySummaryJobs = summaryJobs.items || [];
    state.dailyPackageRuns = packageRuns.items || [];
    state.dailySummaryRuns = summaryRuns.items || [];
    state.dailySummaryRecords = summaryRecords.items || [];
    state.dailyMessagePoints = messagePoints.items || [];
    clearSummarySelection();
    refreshTagSuggestions();
    renderAll();
    startMessageAutoRefresh();
    startDailyAutoRefresh();
    setStatus(contractWarning || 'Loaded', contractWarning ? 'warn' : 'ok');
  } catch (error) { setStatus(String(error), 'error'); }
}
async function loadMessages(options={}) {
  if (messageRefreshInFlight) return;
  messageRefreshInFlight = true;
  const previousTop = state.messages[0]?.event_seq;
  try {
    const data = await api('/sync/messages?latest=true&limit=100&include_media=true');
    state.messages = data.items || [];
    renderMessages(previousTop);
    if (!options.silent) setStatus('Messages loaded', 'ok');
  } finally {
    messageRefreshInFlight = false;
  }
}
async function loadDaily() {
  const [schedule, delivery, summaryJobs, packageRuns, summaryRuns, summaryRecords, messagePoints] = await Promise.all([
    api('/manage/daily-package-schedule'),
    api('/manage/daily-summary-delivery'),
    api('/manage/daily-summary-jobs'),
    api('/manage/daily-package-runs'),
    api('/manage/daily-summary-runs'),
    api(summaryRecordsPath()),
    api(messagePointsPath()),
  ]);
  state.dailySchedule = schedule.item || null;
  state.dailyDelivery = delivery.item || null;
  state.dailySummaryJobs = summaryJobs.items || [];
  state.dailyPackageRuns = packageRuns.items || [];
  state.dailySummaryRuns = summaryRuns.items || [];
  state.dailySummaryRecords = summaryRecords.items || [];
  state.dailyMessagePoints = messagePoints.items || [];
  clearSummarySelection();
  refreshTagSuggestions();
  renderDaily();
  renderRaw();
  startDailyAutoRefresh();
  setStatus('Daily runs loaded', 'ok');
}
async function loadMessagePoints() {
  const data = await api(messagePointsPath());
  state.dailyMessagePoints = data.items || [];
  refreshTagSuggestions();
  renderMessagePoints();
  renderRaw();
  setStatus(`${state.dailyMessagePoints.length} message points loaded`, 'ok');
}
function startMessageAutoRefresh() {
  if (messageRefreshTimer || !tokenValue()) return;
  if (PREVIEW_MODE) return;
  messageRefreshTimer = window.setInterval(() => {
    if (!tokenValue()) return;
    loadMessages({ silent: true }).catch(error => setStatus(String(error), 'error'));
  }, 10000);
}
function stopMessageAutoRefresh() {
  if (!messageRefreshTimer) return;
  window.clearInterval(messageRefreshTimer);
  messageRefreshTimer = null;
}
function startDailyAutoRefresh() {
  const active = (state.dailySummaryJobs || []).some(item => ['running', 'queued', 'cancel_requested'].includes(item.status));
  if (!active || !tokenValue()) {
    stopDailyAutoRefresh();
    return;
  }
  if (dailyRefreshTimer) return;
  if (PREVIEW_MODE) return;
  dailyRefreshTimer = window.setInterval(() => {
    if (!tokenValue()) return;
    loadDaily().catch(error => setStatus(String(error), 'error'));
  }, 2000);
}
function stopDailyAutoRefresh() {
  if (!dailyRefreshTimer) return;
  window.clearInterval(dailyRefreshTimer);
  dailyRefreshTimer = null;
}
function renderAll() {
  renderSummary(); renderMessages(); renderAccounts(); renderOrigins(); renderDaily(); renderParticipants(); renderCursors(); renderOperationEvents(); renderMedia(); renderRaw();
}
function renderSummary() {
  const manifest = state.apiManifest || {};
  const contract = manifest.contract_hash ? `${manifest.contract_version} / ${manifest.contract_hash}` : '-';
  const docs = manifest.markdown_url ? `<a href="${attr(manifest.markdown_url)}" target="_blank" rel="noopener">API</a> <a href="${attr(manifest.openapi_url)}" target="_blank" rel="noopener">OpenAPI</a>` : '-';
  const html = [
    `<div><span class="muted">Schema</span> ${text(state.service?.schema_version)}</div>`,
    `<div><span class="muted">API contract</span> ${text(contract)}</div>`,
    `<div><span class="muted">API docs</span> ${docs}</div>`,
    `<div><span class="muted">Messages</span> ${text(state.service?.message_count)}</div>`,
    `<div><span class="muted">Last event</span> ${text(state.service?.last_event_seq)}</div>`,
    `<div><span class="muted">Accounts</span> ${state.accounts.length}</div>`,
    `<div><span class="muted">Origins</span> ${state.origins.length}</div>`,
    `<div><span class="muted">Participants</span> ${state.participants.length}</div>`
  ].join('');
  $('summary').innerHTML = html;
  requestAnimationFrame(syncOverviewHeights);
}
function renderAccounts() {
  fillTable('accounts-body', state.accounts.map(item => `<tr>
    <td>${text(item.account_id)}</td><td>${pill(item.auth_state)}</td><td>${text(item.session_name)}</td><td>${text(item.auth_updated_at || item.updated_at)}</td>
    <td class="actions"><button data-account="${attr(item.account_id)}" data-action="select-account">Select</button><button class="danger" data-account="${attr(item.account_id)}" data-action="delete-account">Delete</button></td>
  </tr>`), 5);
}
function renderOrigins() {
  renderOriginHead();
  const visibleOrigins = filteredOrigins();
  const topicsByParent = {};
  const parentKeys = new Set();
  const parents = [];
  const orphanTopics = [];
  for (const item of visibleOrigins) {
    const topicId = item.topic_id ?? 0;
    const key = `${item.account_id}:${item.origin_id}:0`;
    if (!topicId) {
      parents.push(item);
      parentKeys.add(key);
    } else {
      (topicsByParent[key] ||= []).push(item);
    }
  }
  for (const item of visibleOrigins) {
    const topicId = item.topic_id ?? 0;
    const key = `${item.account_id}:${item.origin_id}:0`;
    if (topicId && !parentKeys.has(key)) {
      orphanTopics.push(item);
    }
  }
  const rows = [];
  for (const item of parents) {
    const key = originKey(item.account_id, item.origin_id, 0);
    const children = topicsByParent[key] || [];
    rows.push(originRow(item, children.length, Boolean(item.topic_id ?? 0)));
    if (children.length && state.expandedOrigins[key]) {
      for (const child of children) rows.push(originRow(child, 0, true));
    }
  }
  for (const item of orphanTopics) rows.push(originRow(item, 0, true));
  fillTable('origins-body', rows, state.manageOrigins ? 10 : 9);
  updateOriginBulk();
}
function filteredOrigins() {
  const search = normalized($('origin-search')?.value);
  const type = $('origin-type-filter')?.value || '';
  const backup = $('origin-backup-filter')?.value || '';
  const tag = normalized($('origin-tag-filter')?.value);
  const sort = $('origin-sort')?.value || 'last_desc';
  const items = state.origins.filter(item => {
    if (type && item.origin_type !== type) return false;
    if (backup && originBackupState(item) !== backup) return false;
    if (tag && !normalized(originTags(item)).includes(tag)) return false;
    if (search) {
      const haystack = [
        item.account_id,
        item.origin_id,
        item.topic_id,
        item.title,
        item.username,
        item.origin_type,
        originTags(item),
      ].map(normalized).join(' ');
      if (!haystack.includes(search)) return false;
    }
    return true;
  });
  return items.sort((a, b) => compareOrigins(a, b, sort));
}
function compareOrigins(a, b, sort) {
  const textCompare = (left, right) => normalized(left).localeCompare(normalized(right));
  if (sort === 'last_asc') return textCompare(originLastMessageValue(a), originLastMessageValue(b)) || textCompare(a.title, b.title);
  if (sort === 'title_asc') return textCompare(a.title, b.title) || Number(a.origin_id) - Number(b.origin_id);
  if (sort === 'account_asc') return textCompare(a.account_id, b.account_id) || textCompare(a.title, b.title);
  if (sort === 'type_asc') return textCompare(a.origin_type, b.origin_type) || textCompare(a.title, b.title);
  if (sort === 'backup_desc') return textCompare(originBackupState(b), originBackupState(a)) || textCompare(a.title, b.title);
  return textCompare(originLastMessageValue(b), originLastMessageValue(a)) || textCompare(a.title, b.title);
}
function renderOriginHead() {
  $('origins-head').innerHTML = `<tr>${state.manageOrigins ? '<th>Select</th>' : ''}<th>Account</th><th>Origin</th><th>Type</th><th>Title</th><th>Important</th><th>Last message</th><th>Tags</th><th>Backup</th><th>Actions</th></tr>`;
}
function originRow(item, childCount, isTopic) {
  const effectivePolicy = item.effective_backup_policy ?? item.backup_policy;
  const topicId = item.topic_id ?? 0;
  const parentKey = originKey(item.account_id, item.origin_id, 0);
  const rowKey = originKey(item.account_id, item.origin_id, topicId);
  const expanded = Boolean(state.expandedOrigins[parentKey]);
  const toggle = childCount ? `<button class="tree-toggle" data-action="toggle-origin" data-key="${attr(parentKey)}">${expanded ? '-' : '+'}</button>` : '<span class="tree-spacer"></span>';
  const policyTags = originTags(item);
  const inheritedTag = item.policy_source === 'parent' ? ' <span class="muted">inherited</span>' : '';
  const backup = (item.archived_at || item.policy_source === 'archived')
    ? pill('removed')
    : `${pill(effectivePolicy?.enabled ? 'on' : 'off')}${inheritedTag}`;
  const removeLabel = item.archived_at ? 'Restore' : 'Remove';
  const removeAction = item.archived_at ? 'restore-origin' : 'remove-origin';
  const rowClass = [
    item.archived_at ? 'removed-row' : '',
    isTopic ? 'topic-row' : '',
    state.manageOrigins ? 'origin-manage-row' : '',
    state.selectedOrigins[rowKey] ? 'origin-selected' : '',
  ].filter(Boolean).join(' ');
  const selectCell = state.manageOrigins ? `<td><input class="origin-select" type="checkbox" data-action="select-origin-row" data-key="${attr(rowKey)}" data-account="${attr(item.account_id)}" data-origin="${attr(item.origin_id)}" data-topic="${attr(topicId)}" ${state.selectedOrigins[rowKey] ? 'checked' : ''}></td>` : '';
  const importantLabel = item.important ? pill('important') : '<span class="muted">-</span>';
  const importantAction = item.important ? 'Uncheck important' : 'Check important';
  return `<tr class="${attr(rowClass)}" data-key="${attr(rowKey)}" data-account="${attr(item.account_id)}" data-origin="${attr(item.origin_id)}" data-topic="${attr(topicId)}">${selectCell}<td>${text(item.account_id)}</td><td><div class="tree-cell">${toggle}<span>${text(item.origin_id)}${topicId ? `/${text(topicId)}` : ''}</span></div></td><td>${text(item.origin_type)}</td><td>${text(item.title)}${childCount ? ` <span class="muted">(${text(childCount)} topics)</span>` : ''}</td><td>${importantLabel}</td><td>${text(item.last_message_at)}</td><td><div class="tag-list">${renderTags(policyTags)}</div></td><td>${backup}</td><td class="actions"><button data-origin="${attr(item.origin_id)}" data-topic="${attr(topicId)}" data-account="${attr(item.account_id)}" data-important="${attr(!item.important)}" data-action="toggle-important">${importantAction}</button><button data-origin="${attr(item.origin_id)}" data-topic="${attr(topicId)}" data-account="${attr(item.account_id)}" data-action="edit-policy">Policy</button><button data-origin="${attr(item.origin_id)}" data-topic="${attr(topicId)}" data-account="${attr(item.account_id)}" data-action="select-origin">Select</button><button data-origin="${attr(item.origin_id)}" data-topic="${attr(topicId)}" data-account="${attr(item.account_id)}" data-action="delete-policy">Clear policy</button><button class="danger" data-origin="${attr(item.origin_id)}" data-topic="${attr(topicId)}" data-account="${attr(item.account_id)}" data-action="${removeAction}">${removeLabel}</button></td></tr>`;
}
function updateOriginBulk() {
  const bulk = $('origin-bulk');
  if (!bulk) return;
  bulk.classList.toggle('hidden', !state.manageOrigins);
  const manageButton = document.querySelector('[data-action="toggle-origin-manage"]');
  if (manageButton) manageButton.textContent = state.manageOrigins ? 'Done' : 'Manage';
  const count = Object.keys(state.selectedOrigins).length;
  $('origin-selection').textContent = `${count} selected`;
}
function visibleOriginPayloads() {
  return visibleOriginEntries().map(entry => entry.payload);
}
function selectedOriginPayloads() {
  return Object.values(state.selectedOrigins);
}
function renderParticipants() {
  fillTable('participants-body', state.participants.map(item => `<tr><td>${text(item.account_id)}</td><td>${text(item.origin_id)}</td><td>${text(item.username || item.user_id)}</td><td>${text(item.display_name)}</td><td>${text(item.role)}</td><td class="actions"><button class="danger" data-account="${attr(item.account_id)}" data-origin="${attr(item.origin_id)}" data-user="${attr(item.user_id)}" data-action="delete-participant">Delete</button></td></tr>`), 6);
}
function renderCursors() {
  fillTable('cursors-body', state.cursors.map(item => `<tr><td>${text(item.account_id)}</td><td title="${attr(item.origin_id)}">${text(cursorOriginLabel(item))}</td><td>${text(item.topic_id)}</td><td>${text(item.last_message_id)}</td><td>${text(item.last_backfill_at)}</td></tr>`), 5);
}
function renderOperationEvents() {
  fillTable('operation-events-body', state.operationEvents.map(item => `<tr><td>${text(item.occurred_at)}</td><td>${text(item.account_id)}</td><td>${text(item.operation)}</td><td>${pill(item.status)}</td><td title="${attr(item.subject_id)}"><div>${text(operationSubjectLabel(item))}</div><div class="muted">${operationSubjectDetail(item)}</div></td><td>${operationErrorDetail(item)}</td><td class="actions"><button class="danger" data-action="delete-operation-event" data-event-id="${attr(item.id)}">Delete</button></td></tr>`), 7);
}
function renderMedia() {
  fillTable('media-body', state.media.map(item => `<tr><td>${text(item.account_id)}</td><td title="${attr(item.chat_id)}">${text(mediaChatLabel(item))}</td><td>${text(item.message_id)}</td><td class="media-cell">${mediaPreviewCell(item)}</td><td>${text(item.media_kind)}</td><td>${text(formatBytes(item.file_size))}</td><td title="${attr(item.file_path)}">${text(item.file_path)}</td></tr>`), 7);
}
function renderMessages(previousTop) {
  fillTable('messages-body', state.messages.map(item => `<tr><td>${text(item.event_seq)}</td><td>${text(item.account_id)}</td><td title="${attr(item.chat_id)}">${text(messageChatLabel(item))}</td><td>${text(item.message_id)}</td><td>${text((item.text || '').slice(0, 120))}</td><td class="media-cell">${messageMediaCell(item)}</td></tr>`), 6);
  const nextTop = state.messages[0]?.event_seq;
  if (previousTop && nextTop && previousTop !== nextTop) {
    const wrap = $('messages-body').closest('.table-wrap');
    if (wrap) wrap.scrollTop = 0;
  }
  requestAnimationFrame(syncOverviewHeights);
}
function renderDaily() {
  const schedule = state.dailySchedule || {};
  const form = $('daily-schedule-form');
  if (form) {
    form.enabled.checked = Boolean(schedule.enabled);
    form.time_of_day.value = schedule.time_of_day || '08:00';
    form.timezone.value = schedule.timezone || 'Asia/Tokyo';
    form.scope.value = JSON.stringify(schedule.scope || {}, null, 2);
    form.activate_systemd.checked = false;
  }
  const raw = $('daily-schedule-raw');
  if (raw) raw.textContent = JSON.stringify(schedule, null, 2);
  const delivery = state.dailyDelivery || schedule.delivery || {};
  const deliveryForm = $('daily-delivery-form');
  if (deliveryForm) {
    deliveryForm.enabled.checked = Boolean(delivery.enabled);
    deliveryForm.account_id.value = delivery.account_id || '';
    deliveryForm.origin_id.value = delivery.origin_id ?? '';
    deliveryForm.topic_id.value = delivery.topic_id ?? 0;
  }
  const deliveryRaw = $('daily-delivery-raw');
  if (deliveryRaw) deliveryRaw.textContent = JSON.stringify(delivery, null, 2);
  renderSummaryRecordHead();
  fillTable('daily-summary-jobs-body', (state.dailySummaryJobs || []).map(summaryJobRow), 6);
  fillTable('daily-package-runs-body', (state.dailyPackageRuns || []).map(item => `<tr><td>${text(item.run_id)}</td><td>${pill(item.status)}</td><td>${text(item.date)}<div class="muted">${text(item.timezone)}</div></td><td>${progressCell(item)}</td><td>${text(item.origin_count)}</td><td>${text(item.message_count)}</td><td title="${attr(item.output_dir)}">${text(item.package_md_path || item.output_dir)}</td></tr>`), 7);
  fillTable('daily-summary-runs-body', (state.dailySummaryRuns || []).map(item => `<tr><td>${text(item.run_id)}</td><td>${pill(item.status)}</td><td>${text(item.package_run_id)}</td><td>${text(item.provider)}</td><td>${progressCell(item)}</td><td>${text(item.group_count)}</td><td>${text(item.image_count)}</td><td title="${attr(item.output_dir)}">${text(item.summary_path || item.output_dir)}</td></tr>`), 8);
  fillTable('daily-summary-records-body', (state.dailySummaryRecords || []).map(summaryRecordRow), state.manageSummaries ? 9 : 8);
  renderMessagePoints();
  updateSummaryBulk();
}
function summaryJobRow(item) {
  const active = ['running', 'queued', 'cancel_requested'].includes(item.status);
  const cancelButton = active ? `<button class="danger" data-action="cancel-summary-job" data-job="${attr(item.job_id)}">Cancel</button>` : '<span class="muted">-</span>';
  return `<tr><td>${text(item.job_id)}<div class="muted">${text(item.started_at)}</div></td><td>${pill(item.status)}</td><td>${progressCell(item)}</td><td>${text(item.package_run_id)}</td><td>${text(item.summary_run_id)}</td><td class="actions">${cancelButton}</td></tr>`;
}
function progressCell(item) {
  const total = Number(item.progress_total || 0);
  const current = Number(item.progress_current || 0);
  const label = item.progress_label || item.progress?.label || '-';
  const counts = total ? `${current}/${total}` : '-';
  return `<div>${text(counts)}</div><div class="muted">${text(label)}</div>`;
}
function renderSummaryRecordHead() {
  $('daily-summary-records-head').innerHTML = `<tr>${state.manageSummaries ? '<th>Select</th>' : ''}<th>Summary</th><th>Kind</th><th>Date</th><th>Tags</th><th>State</th><th>Content</th><th>Path</th><th>Actions</th></tr>`;
}
function summaryRecordType(item) {
  return item.record_type || item.content_json?.record_type || (item.important ? 'important_origin' : 'summary');
}
function summaryRecordRow(item) {
  const selected = Boolean(state.selectedSummaries[item.summary_id]);
  const selectCell = state.manageSummaries ? `<td><input class="summary-select" type="checkbox" data-action="select-summary-row" data-summary="${attr(item.summary_id)}" ${selected ? 'checked' : ''}></td>` : '';
  const statePill = item.deleted ? pill('deleted') : pill(item.important ? 'important' : 'normal');
  const action = item.deleted ? 'restore-summary-record' : 'delete-summary-record';
  const actionLabel = item.deleted ? 'Restore' : 'Delete';
  const rowClass = item.deleted ? 'deleted-row' : '';
  return `<tr class="${attr(rowClass)}" data-summary="${attr(item.summary_id)}">${selectCell}<td>${text(item.summary_id)}<div class="muted">${text(item.provider)}</div></td><td>${pill(summaryRecordType(item))}</td><td>${text(item.date)}<div class="muted">${text(item.timezone)}</div></td><td>${text((item.tags || []).join(', '))}</td><td>${statePill}</td><td>${text(item.content_preview)}</td><td title="${attr(item.summary_path)}">${text(item.summary_path)}</td><td class="actions"><button class="${item.deleted ? '' : 'danger'}" data-action="${action}" data-summary="${attr(item.summary_id)}">${actionLabel}</button></td></tr>`;
}
function pointContentCell(item) {
  const content = String(item.content || '');
  if (content.length <= 180) return `<div class="point-content">${text(content)}</div>`;
  return `<details><summary>${text(`${content.slice(0, 180)}...`)}</summary><div class="point-content">${text(content)}</div></details>`;
}
function telegramPointLink(item) {
  const candidates = [item.telegram_deeplink, item.permalink];
  for (const candidate of candidates) {
    const url = String(candidate || '').trim();
    if (!/^tg:\/\//i.test(url) && !/^https:\/\/t\.me\//i.test(url)) continue;
    return `<a href="${attr(url)}" target="_blank" rel="noopener">Open</a>`;
  }
  return '<span class="muted">-</span>';
}
function messagePointRow(item) {
  const score = item.importance_score ?? '-';
  const originId = item.origin_id ?? '-';
  const topicId = item.topic_id || 0;
  const messageId = item.message_id ?? '-';
  const originState = item.origin_important ? `<div>${pill('important origin')}</div>` : '';
  return `<tr><td>${text(item.occurred_at || item.date)}<div class="muted">${text(item.timezone)}</div></td><td><div class="tag-list">${renderTags(item.tags || item.tags_csv)}</div></td><td>${pill(score)}<div class="muted">${text(item.importance_reason)}</div></td><td>${pointContentCell(item)}</td><td>${text(item.origin_title || originId)}${originState}<div class="muted">${text(`${item.account_id || '-'} / ${originId} / ${topicId} / msg ${messageId}`)}</div></td><td>${telegramPointLink(item)}</td><td>${text(item.run_id)}<div class="muted">${text(item.point_id)}</div></td></tr>`;
}
function renderMessagePoints() {
  fillTable('daily-message-points-body', (state.dailyMessagePoints || []).map(messagePointRow), 7);
}
function updateSummaryBulk() {
  const bulk = $('summary-bulk');
  if (!bulk) return;
  bulk.classList.toggle('hidden', !state.manageSummaries);
  const manageButton = document.querySelector('[data-action="toggle-summary-manage"]');
  if (manageButton) manageButton.textContent = state.manageSummaries ? 'Done' : 'Manage';
  $('summary-selection').textContent = `${Object.keys(state.selectedSummaries).length} selected`;
}
function clearSummarySelection() {
  state.selectedSummaries = {};
}
function visibleSummaryIds() {
  return (state.dailySummaryRecords || []).map(item => item.summary_id).filter(Boolean);
}
function selectedSummaryIds() {
  return Object.keys(state.selectedSummaries);
}
function renderRaw() { $('raw').textContent = JSON.stringify(state, null, 2); }
function parseScopeJson(value) {
  const textValue = String(value || '').trim();
  if (!textValue) return {};
  const parsed = JSON.parse(textValue);
  if (!parsed || Array.isArray(parsed) || typeof parsed !== 'object') throw new Error('Scope JSON must be an object');
  return parsed;
}
function dailyRunPayload(form) {
  const data = formData(form);
  const payload = {};
  for (const key of ['date', 'timezone', 'account_id', 'tags', 'package_run_id']) {
    if (data[key]) payload[key] = data[key];
  }
  if (data.origin_id) payload.origin_id = Number(data.origin_id);
  if (data.topic_id) payload.topic_id = Number(data.topic_id);
  if (data.tag_groups) payload.tag_groups = String(data.tag_groups).split(';').map(item => item.trim()).filter(Boolean);
  if (data.background !== undefined) payload.background = Boolean(data.background);
  return payload;
}
function setupTagEditor(editor, initialTags='') {
  if (!editor) return;
  const chips = editor.querySelector('[data-tag-chips]');
  const input = editor.querySelector('[data-tag-input]');
  const hidden = editor.querySelector('input[name="tags"]');
  let tags = uniqueTags(splitTags(initialTags));
  const clearPending = () => {
    editor.dataset.backspaceArmed = '';
    chips.querySelectorAll('.pending-remove').forEach(chip => chip.classList.remove('pending-remove'));
  };
  const render = () => {
    hidden.value = tags.join(',');
    chips.innerHTML = renderTags(tags, true);
  };
  const markPending = () => {
    const last = chips.querySelector('.tag-chip:last-child');
    chips.querySelectorAll('.pending-remove').forEach(chip => chip.classList.remove('pending-remove'));
    if (last) last.classList.add('pending-remove');
  };
  const addFromInput = () => {
    const next = splitTags(input.value);
    if (!next.length) return false;
    tags = uniqueTags([...tags, ...next]);
    input.value = '';
    clearPending();
    render();
    return true;
  };
  editor.addEventListener('click', () => input.focus());
  chips.addEventListener('click', event => {
    const button = event.target.closest('[data-tag-remove]');
    if (!button) return;
    tags.splice(Number(button.dataset.tagRemove), 1);
    clearPending();
    render();
    input.focus();
  });
  input.addEventListener('keydown', event => {
    if (event.key === 'Enter') {
      event.preventDefault();
      addFromInput();
      return;
    }
    if (event.key === 'Backspace' && input.value === '') {
      event.preventDefault();
      if (editor.dataset.backspaceArmed === '1') {
        tags.pop();
        clearPending();
        render();
      } else if (tags.length) {
        editor.dataset.backspaceArmed = '1';
        markPending();
      }
      return;
    }
    clearPending();
  });
  input.addEventListener('input', clearPending);
  input.addEventListener('blur', addFromInput);
  render();
}
async function post(path, data, method='POST') {
  setStatus('Saving');
  const result = await api(path, { method, body: JSON.stringify(data) });
  await loadAll();
  setStatus('Saved', 'ok');
  return result;
}
async function removeRecord(path, data) {
  setStatus('Deleting');
  const result = await api(path, { method: 'DELETE', body: JSON.stringify(data) });
  await loadAll();
  setStatus('Deleted', 'ok');
  return result;
}
async function setOriginRemoved(data, removed) {
  setStatus(removed ? 'Removing' : 'Restoring');
  const result = await api('/manage/origins/archive', { method: 'PATCH', body: JSON.stringify({ ...data, archived: removed }) });
  await loadAll();
  setStatus(removed ? 'Removed' : 'Restored', 'ok');
  return result;
}
async function bulkSetOriginsRemoved(removed) {
  const items = selectedOriginPayloads();
  if (!items.length) throw new Error('Select at least one origin first');
  if (!confirm(`${removed ? 'Remove' : 'Restore'} ${items.length} selected origins?`)) return;
  setStatus(removed ? 'Removing selected origins' : 'Restoring selected origins');
  for (const item of items) {
    await api('/manage/origins/archive', { method: 'PATCH', body: JSON.stringify({ ...item, archived: removed }) });
  }
  clearOriginSelection();
  await loadAll();
  setStatus(removed ? 'Selected origins removed' : 'Selected origins restored', 'ok');
}
async function bulkClearPolicies() {
  const items = selectedOriginPayloads();
  if (!items.length) throw new Error('Select at least one origin first');
  if (!confirm(`Clear backup policies for ${items.length} selected origins?`)) return;
  setStatus('Clearing selected policies');
  for (const item of items) {
    await api('/manage/backup-policies', { method: 'DELETE', body: JSON.stringify(item) });
  }
  clearOriginSelection();
  await loadAll();
  setStatus('Selected policies cleared', 'ok');
}
async function setSummaryRecordsDeleted(summaryIds, deleted) {
  if (!summaryIds.length) throw new Error('Select at least one summary first');
  setStatus(deleted ? 'Deleting summaries' : 'Restoring summaries');
  const result = await api('/manage/daily-summary-records', {
    method: 'PATCH',
    body: JSON.stringify({ summary_ids: summaryIds, deleted }),
  });
  await loadDaily();
  setStatus(`${result.item?.changed_rows || 0} summaries ${deleted ? 'deleted' : 'restored'}`, 'ok');
  return result;
}
async function bulkSetSummariesDeleted(deleted) {
  const ids = selectedSummaryIds();
  if (!ids.length) throw new Error('Select at least one summary first');
  if (!confirm(`${deleted ? 'Delete' : 'Restore'} ${ids.length} selected summaries?`)) return;
  await setSummaryRecordsDeleted(ids, deleted);
}
function selectedAccount() { return document.querySelector('#account-form [name=account_id]').value.trim(); }
function selectedOriginAccount() {
  const filtered = $('origin-filter').value.trim() || selectedAccount();
  if (filtered) return filtered;
  return state.accounts.length === 1 ? state.accounts[0].account_id : '';
}
function isOriginSelectionTarget(target) {
  return target.closest('button, a, input:not(.origin-select), select, textarea, label, .actions, .policy-row');
}
function applyOriginDragSelection(toKey) {
  if (!originDragState) return;
  selectOriginRange(originDragState.startKey, toKey, false);
  if (originDragState.additive) {
    state.selectedOrigins = { ...originDragState.baseSelection, ...state.selectedOrigins };
  }
  renderOrigins();
}
document.addEventListener('mousedown', (event) => {
  if (!state.manageOrigins || event.button !== 0) return;
  const row = event.target.closest('#origins-body tr[data-key]');
  if (!row || isOriginSelectionTarget(event.target)) return;
  const entry = originEntryFromRow(row);
  if (!entry) return;
  originDragState = {
    startKey: entry.key,
    baseSelection: { ...state.selectedOrigins },
    additive: event.ctrlKey || event.metaKey,
    dragged: false,
    lastKey: entry.key,
  };
});
document.addEventListener('mouseover', (event) => {
  if (!originDragState) return;
  const row = event.target.closest('#origins-body tr[data-key]');
  if (!row) return;
  const entry = originEntryFromRow(row);
  if (!entry || entry.key === originDragState.lastKey) return;
  originDragState.lastKey = entry.key;
  originDragState.dragged = true;
  ignoreNextOriginClick = true;
  document.body.classList.add('origin-dragging');
  applyOriginDragSelection(entry.key);
});
document.addEventListener('mouseup', () => {
  if (!originDragState) return;
  originSelectionAnchor = originDragState.startKey;
  originDragState = null;
  document.body.classList.remove('origin-dragging');
});
document.addEventListener('click', (event) => {
  if (!state.manageOrigins) return;
  const checkbox = event.target.closest('[data-action="select-origin-row"]');
  if (checkbox) {
    event.preventDefault();
    event.stopPropagation();
    toggleOriginRowKey(checkbox.dataset.key, event);
    return;
  }
  const row = event.target.closest('#origins-body tr[data-key]');
  if (!row || isOriginSelectionTarget(event.target)) return;
  if (ignoreNextOriginClick) {
    ignoreNextOriginClick = false;
    event.preventDefault();
    return;
  }
  selectOriginRowKey(row.dataset.key, event);
});
document.addEventListener('click', (event) => {
  const checkbox = event.target.closest('[data-action="select-summary-row"]');
  if (!checkbox) return;
  const summaryId = checkbox.dataset.summary;
  if (!summaryId) return;
  if (checkbox.checked) state.selectedSummaries[summaryId] = true;
  else delete state.selectedSummaries[summaryId];
  updateSummaryBulk();
});
document.addEventListener('click', async (event) => {
  const target = event.target.closest('button');
  if (!target) return;
  const action = target.dataset.action;
  try {
    if (target.id === 'save-token') {
      if (PREVIEW_MODE) {
        setStatus('Token input is disabled in offline preview mode', 'warn');
        return;
      }
      sessionStorage.setItem('teleMessToken', tokenValue());
      setStatus(tokenValue() ? 'Token available for this tab' : 'Token cleared', tokenValue() ? 'ok' : 'warn');
      if (tokenValue()) await loadAll();
      else { stopMessageAutoRefresh(); stopDailyAutoRefresh(); }
    }
    else if (target.id === 'refresh' || action === 'load') await loadAll();
    else if (action === 'load-messages') await loadMessages();
    else if (action === 'load-participants') { const data = await api('/manage/participants'); state.participants = data.items || []; renderParticipants(); }
    else if (action === 'load-cursors') { const data = await api('/manage/capture-cursors'); state.cursors = data.items || []; renderCursors(); }
    else if (action === 'load-operation-events') { const data = await api('/manage/operation-events'); state.operationEvents = data.items || []; renderOperationEvents(); }
    else if (action === 'load-media') { const data = await api('/sync/media-files'); state.media = data.items || []; renderMedia(); }
    else if (action === 'load-daily') await loadDaily();
    else if (action === 'load-message-points') await loadMessagePoints();
    else if (action === 'load-raw') renderRaw();
    else if (action === 'preview-media') await previewMedia(target);
    else if (action === 'open-media') await openMedia(target);
    else if (action === 'delete-operation-event') { if (confirm(`Delete operation event ${target.dataset.eventId}?`)) await removeRecord('/manage/operation-events', { id: Number(target.dataset.eventId) }); }
    else if (action === 'select-account') { document.querySelector('#account-form [name=account_id]').value = target.dataset.account; document.querySelector('#origin-filter').value = target.dataset.account; await loadOrigins(); }
    else if (action === 'select-origin') { document.querySelector('#participant-refresh-form [name=account_id]').value = target.dataset.account; document.querySelector('#participant-refresh-form [name=origin_id]').value = target.dataset.origin; }
    else if (action === 'delete-account') { if (confirm(`Delete account ${target.dataset.account}? Stored messages are kept.`)) await removeRecord('/manage/accounts', { account_id: target.dataset.account }); }
    else if (action === 'remove-origin' || action === 'restore-origin') { const removed = action === 'remove-origin'; if (confirm(`${removed ? 'Remove' : 'Restore'} origin ${target.dataset.origin}/${target.dataset.topic || 0}?`)) await setOriginRemoved(originPayload(target.dataset.account, target.dataset.origin, target.dataset.topic), removed); }
    else if (action === 'toggle-important') { await post('/manage/origins/important', { account_id: target.dataset.account, origin_id: Number(target.dataset.origin), topic_id: Number(target.dataset.topic || 0), important: target.dataset.important === 'true' }, 'PATCH'); }
    else if (action === 'delete-policy') { if (confirm(`Clear backup policy for ${target.dataset.origin}/${target.dataset.topic || 0}?`)) await removeRecord('/manage/backup-policies', { account_id: target.dataset.account, origin_id: Number(target.dataset.origin), topic_id: Number(target.dataset.topic || 0) }); }
    else if (action === 'delete-participant') { if (confirm(`Delete participant ${target.dataset.user}?`)) await removeRecord('/manage/participants', { account_id: target.dataset.account, origin_id: Number(target.dataset.origin), user_id: Number(target.dataset.user) }); }
    else if (action === 'auth-status') await post('/manage/accounts/auth/status', { account_id: selectedAccount() });
    else if (action === 'request-code') { const f = $('account-form'); await post('/manage/accounts/auth/request-code', { account_id: f.account_id.value, phone: f.phone.value }); }
    else if (action === 'submit-code') { const f = $('account-form'); await post('/manage/accounts/auth/submit-code', { account_id: f.account_id.value, phone: f.phone.value, code: f.code.value, password: f.password.value }); }
    else if (action === 'discover-selected') await post('/manage/discover-origins', { account_id: selectedAccount(), include_topics: true, topic_limit: 500 });
    else if (action === 'filter-origins' || action === 'reload-origins') { await loadOrigins(); setStatus('Origins loaded', 'ok'); }
    else if (action === 'refresh-origins') { const accountId = selectedOriginAccount(); if (!accountId) throw new Error('Select or enter an account first'); await post('/manage/discover-origins', { account_id: accountId, include_topics: true, topic_limit: 500 }); }
    else if (action === 'toggle-origin') { state.expandedOrigins[target.dataset.key] = !state.expandedOrigins[target.dataset.key]; renderOrigins(); }
    else if (action === 'toggle-origin-manage') { state.manageOrigins = !state.manageOrigins; clearOriginSelection(); renderOrigins(); }
    else if (action === 'select-visible-origins') { for (const item of visibleOriginPayloads()) state.selectedOrigins[originKey(item.account_id, item.origin_id, item.topic_id)] = item; renderOrigins(); }
    else if (action === 'clear-origin-selection') { clearOriginSelection(); renderOrigins(); }
    else if (action === 'bulk-remove-origins') await bulkSetOriginsRemoved(true);
    else if (action === 'bulk-restore-origins') await bulkSetOriginsRemoved(false);
    else if (action === 'bulk-clear-policies') await bulkClearPolicies();
    else if (action === 'toggle-summary-manage') { state.manageSummaries = !state.manageSummaries; clearSummarySelection(); renderDaily(); }
    else if (action === 'select-visible-summaries') { for (const id of visibleSummaryIds()) state.selectedSummaries[id] = true; renderDaily(); }
    else if (action === 'clear-summary-selection') { clearSummarySelection(); renderDaily(); }
    else if (action === 'bulk-delete-summaries') await bulkSetSummariesDeleted(true);
    else if (action === 'bulk-restore-summaries') await bulkSetSummariesDeleted(false);
    else if (action === 'delete-summary-record') { if (confirm(`Delete summary ${target.dataset.summary}?`)) await setSummaryRecordsDeleted([target.dataset.summary], true); }
    else if (action === 'restore-summary-record') { await setSummaryRecordsDeleted([target.dataset.summary], false); }
    else if (action === 'cancel-summary-job') { if (confirm(`Cancel summary job ${target.dataset.job}?`)) { await api('/manage/daily-summary-jobs/cancel', { method: 'PATCH', body: JSON.stringify({ job_id: target.dataset.job }) }); await loadDaily(); setStatus('Summary job cancel requested', 'warn'); } }
    else if (action === 'edit-policy') openPolicy(target);
  } catch (error) { setStatus(String(error), 'error'); }
});
document.querySelectorAll('.tab').forEach(button => button.addEventListener('click', () => {
  document.querySelectorAll('.tab').forEach(tab => tab.classList.remove('active'));
  button.classList.add('active');
  document.querySelectorAll('.view').forEach(view => view.classList.add('hidden'));
  $(`view-${button.dataset.view}`).classList.remove('hidden');
  requestAnimationFrame(syncOverviewHeights);
}));
window.addEventListener('resize', syncOverviewHeights);
window.addEventListener('beforeunload', () => {
  stopDailyAutoRefresh();
  for (const url of mediaObjectUrls.values()) URL.revokeObjectURL(url);
});
$('account-form').addEventListener('submit', async (event) => { event.preventDefault(); try { await post('/manage/accounts', formData(event.target)); } catch (error) { setStatus(String(error), 'error'); } });
$('daily-schedule-form').addEventListener('submit', async (event) => {
  event.preventDefault();
  try {
    const data = formData(event.target);
    const payload = { enabled: Boolean(data.enabled), time_of_day: data.time_of_day, timezone: data.timezone, scope: parseScopeJson(data.scope), activate_systemd: Boolean(data.activate_systemd) };
    const result = await api('/manage/daily-package-schedule', { method: 'PATCH', body: JSON.stringify(payload) });
    state.dailySchedule = result.item;
    await loadDaily();
    setStatus('Daily schedule saved', result.item?.last_error ? 'warn' : 'ok');
  } catch (error) { setStatus(String(error), 'error'); }
});
$('daily-delivery-form').addEventListener('submit', async (event) => {
  event.preventDefault();
  try {
    const data = numberFields(formData(event.target), ['origin_id', 'topic_id']);
    const payload = {
      enabled: Boolean(data.enabled),
      account_id: data.account_id || null,
      origin_id: data.origin_id === '' ? null : data.origin_id,
      topic_id: data.topic_id === '' ? 0 : data.topic_id,
    };
    const result = await api('/manage/daily-summary-delivery', { method: 'PATCH', body: JSON.stringify(payload) });
    state.dailyDelivery = result.item;
    renderDaily();
    renderRaw();
    setStatus('Daily summary delivery saved', 'ok');
  } catch (error) { setStatus(String(error), 'error'); }
});
$('daily-package-form').addEventListener('submit', async (event) => {
  event.preventDefault();
  try {
    const result = await api('/manage/daily-packages', { method: 'POST', body: JSON.stringify(dailyRunPayload(event.target)) });
    await loadDaily();
    setStatus(`Package ${result.item?.run_id || ''} ${result.item?.status || ''}`, result.item?.status === 'failed' ? 'error' : 'ok');
  } catch (error) { setStatus(String(error), 'error'); }
});
$('daily-summary-form').addEventListener('submit', async (event) => {
  event.preventDefault();
  try {
    const result = await api('/manage/daily-summaries', { method: 'POST', body: JSON.stringify(dailyRunPayload(event.target)) });
    await loadDaily();
    setStatus(`Summary ${result.item?.run_id || ''} ${result.item?.status || ''}`, result.item?.status === 'failed' ? 'error' : 'ok');
  } catch (error) { setStatus(String(error), 'error'); }
});
$('daily-summary-job-form').addEventListener('submit', async (event) => {
  event.preventDefault();
  try {
    const result = await api('/manage/daily-summary-jobs', { method: 'POST', body: JSON.stringify(dailyRunPayload(event.target)) });
    await loadDaily();
    setStatus(`Summary job ${result.item?.job_id || ''} ${result.item?.status || ''}`, result.item?.status === 'failed' ? 'error' : 'ok');
  } catch (error) { setStatus(String(error), 'error'); }
});
$('message-points-filter-form').addEventListener('submit', async (event) => {
  event.preventDefault();
  try { await loadMessagePoints(); } catch (error) { setStatus(String(error), 'error'); }
});
$('participant-refresh-form').addEventListener('submit', async (event) => { event.preventDefault(); try { await post('/manage/participants/refresh', numberFields(formData(event.target), ['origin_id','limit'])); } catch (error) { setStatus(String(error), 'error'); } });
$('participant-form').addEventListener('submit', async (event) => { event.preventDefault(); try { await post('/manage/participants', numberFields(formData(event.target), ['origin_id','user_id'])); } catch (error) { setStatus(String(error), 'error'); } });
$('show-archived').addEventListener('change', async () => { try { await loadOrigins(); setStatus('Origins loaded', 'ok'); } catch (error) { setStatus(String(error), 'error'); } });
$('show-deleted-summaries').addEventListener('change', async () => { try { await loadDaily(); } catch (error) { setStatus(String(error), 'error'); } });
['origin-search', 'origin-type-filter', 'origin-backup-filter', 'origin-tag-filter', 'origin-sort'].forEach(id => {
  const input = $(id);
  if (input) input.addEventListener('input', renderOrigins);
  if (input) input.addEventListener('change', renderOrigins);
});
function openPolicy(button) {
  refreshTagSuggestions();
  const accountId = button.dataset.account;
  const originId = Number(button.dataset.origin);
  const topicId = Number(button.dataset.topic || 0);
  document.querySelectorAll('.policy-row').forEach(row => row.remove());
  const policy = state.policies.find(item => item.account_id === accountId && item.origin_id === originId && item.topic_id === topicId) || {};
  const origin = state.origins.find(item => item.account_id === accountId && item.origin_id === originId && item.topic_id === topicId);
  const row = document.createElement('tr');
  row.className = 'policy-row';
  const cell = document.createElement('td');
  cell.colSpan = state.manageOrigins ? 10 : 9;
  const form = $('policy-template').content.firstElementChild.cloneNode(true);
  form.account_id.value = accountId; form.origin_id.value = originId; form.topic_id.value = topicId;
  form.enabled.checked = policy.enabled ?? origin?.backup_policy?.enabled ?? false;
  form.capture_text.checked = policy.capture_text ?? origin?.backup_policy?.capture_text ?? true;
  form.capture_media_metadata.checked = policy.capture_media_metadata ?? origin?.backup_policy?.capture_media_metadata ?? true;
  form.download_media.checked = policy.download_media ?? origin?.backup_policy?.download_media ?? false;
  form.download_stickers.checked = policy.download_stickers ?? origin?.backup_policy?.download_stickers ?? false;
  setupTagEditor(form.querySelector('[data-tag-editor]'), policy.tags ?? origin?.backup_policy?.tags ?? '');
  form.addEventListener('submit', async (event) => { event.preventDefault(); try { await post('/manage/backup-policies', numberFields(formData(form), ['origin_id','topic_id']), 'PATCH'); row.remove(); } catch (error) { setStatus(String(error), 'error'); } });
  cell.appendChild(form); row.appendChild(cell); button.closest('tr').after(row);
}
if (PREVIEW_MODE) {
  tokenInput.disabled = true;
  const saveBtn = $('save-token');
  if (saveBtn) saveBtn.disabled = true;
  const badge = document.createElement('span');
  badge.className = 'pill warn';
  badge.id = 'preview-badge';
  badge.textContent = 'Preview mode (sanitized offline fixtures)';
  const tokenRow = document.querySelector('.token-row');
  if (tokenRow) tokenRow.prepend(badge);
  setStatus('Preview mode (sanitized offline fixtures)', 'warn');
  loadAll();
} else if (tokenValue()) loadAll();
else setStatus('Enter server.token from config.yml, then click Use for this tab', 'warn');
