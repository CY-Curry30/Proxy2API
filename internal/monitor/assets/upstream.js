// Shared by subscription and node edit forms, including batch edits.
const upstreamEditors = new Map();
let upstreamDialogContext = null;
let upstreamDialogToken = 0;

function upstreamEditorMarkup(id, allowInheritance) {
  return `<section class="upstream-editor" id="${id}" aria-label="前置代理">
    <div class="upstream-config">
      <header class="upstream-heading">
        <strong data-up="title">前置代理</strong>
        <label data-up="switch-label" for="${id}-enabled" hidden>使用前置代理</label>
        <input id="${id}-enabled" class="upstream-switch" type="checkbox" role="switch" aria-controls="${id}-targets ${id}-fields" data-up="enabled" hidden/>
        <button type="button" class="source-link" data-up="modify" aria-expanded="false" aria-controls="${id}-actions" hidden>修改配置</button>
      </header>
      <div data-up="effective" class="upstream-hint" role="status"></div>
      <fieldset class="upstream-sources" id="${id}-actions" data-up="action-fields" aria-label="前置代理连接方式" hidden>
        <div>
          <label><input type="radio" name="${id}-action" value="inherit"/>${allowInheritance ? '跟随订阅' : '关闭代理'}</label>
          ${allowInheritance ? '<label><input type="radio" name="' + id + '-action" value="direct"/>强制直连</label>' : ''}
          <label><input type="radio" name="${id}-action" value="set"/>自定义代理</label>
        </div>
      </fieldset>
      <p data-up="hint" class="upstream-hint" role="status"></p>
      <div id="${id}-fields" data-up="proxy-fields" hidden>
        <fieldset class="upstream-sources" data-up="source-fields">
          <legend>前置代理来源</legend>
          <div>
            <label><input type="radio" name="${id}-source" data-up="source-node" checked/>从已有节点选择</label>
            <label><input type="radio" name="${id}-source" data-up="source-manual"/>手动填写地址</label>
          </div>
        </fieldset>
        <div data-up="node" hidden>
          <div class="upstream-filters">
            <div class="form-group">
              <label for="${id}-subscription">来源订阅</label>
              <select id="${id}-subscription" data-up="subscription-filter"><option value="">全部来源</option></select>
            </div>
            <div class="form-group">
              <label for="${id}-search">筛选节点</label>
              <input id="${id}-search" type="search" data-up="name-filter" placeholder="输入节点名称"/>
            </div>
          </div>
          <div class="form-group">
            <label for="${id}-candidate">前置节点</label>
            <select id="${id}-candidate" data-up="candidate"><option value="">请选择前置节点</option></select>
            <p class="upstream-hint" data-up="candidate-status" role="status"></p>
            <button type="button" class="btn btn-sm" data-up="retry" hidden>重新加载节点</button>
          </div>
        </div>
        <div class="form-group" data-up="manual">
          <label for="${id}-uri">前置代理 URI</label>
          <textarea id="${id}-uri" data-up="uri" rows="2" spellcheck="false" placeholder="socks5://主机:端口"></textarea>
        </div>
        <div class="upstream-options">
          <label><input type="checkbox" data-up="insecure"/>跳过前置代理证书验证</label>
          <div data-up="test-fields">
            <button type="button" class="btn btn-sm" data-up="test">测试前置连通性</button>
            <span data-up="test-status" role="status" aria-live="polite"></span>
          </div>
        </div>
      </div>
    </div>
    <section class="source-projects" id="${id}-targets" data-up="project-fields" aria-labelledby="${id}-projects-title" hidden>
      <div class="source-project-heading project-heading-with-hint">
        <div class="project-heading-meta">
          <h3 id="${id}-projects-title">适用项目</h3>
          <p class="source-hint" data-up="project-hint"></p>
        </div>
        <input id="${id}-project-search" class="setting-input source-project-search" type="search" data-up="project-search" placeholder="搜索名称或 ID" aria-label="搜索适用项目" aria-controls="${id}-projects" autocomplete="off" spellcheck="false"/>
      </div>
      <div class="source-project-picker">
        <div class="source-project-list">
          <div id="${id}-projects" data-up="projects" class="checkbox-grid"></div>
          <p class="source-hint source-project-empty" data-up="project-empty" role="status" hidden></p>
        </div>
        <div class="source-project-footer">
          <div class="source-project-actions">
            <span class="source-project-count" data-up="project-count" aria-live="polite">已选 0 / 0</span>
            <button type="button" class="source-link" data-up="project-select">全选<span hidden>匹配项</span></button>
            <button type="button" class="source-link" data-up="project-invert">反选<span hidden>匹配项</span></button>
            <button type="button" class="source-link" data-up="project-clear">清空<span hidden>匹配项</span></button>
          </div>
        </div>
      </div>
    </section>
    <p data-up="error" role="alert"></p>
  </section>`;
}
// Only proxy edits create a mutation. Changing the parent form's project membership
// can rebuild the target picker but must never copy a saved route to another project.
function upstreamFormValue(id) {
  const {action} = upstreamEditors.get(id);
  if (action !== 'set') return action;
  const el = key => upstreamElement(id, key);
  const fromNode = el('source-node').checked;
  return JSON.stringify([action, fromNode, fromNode ? el('candidate').value : el('uri').value.trim(), el('insecure').checked]);
}

function changedUpstreamDraft(id) {
  const state = upstreamEditors.get(id);
  if (state && state.scope !== currentProjectID) throw new Error('项目视图已切换，请重新打开编辑窗口');
  if (!state?.ready || state.action === 'keep' || state.initial === upstreamFormValue(id)) return null;
  return readUpstreamEditor(id);
}

function upstreamRouteLabel(proxy) {
  if (!proxy?.uri || proxy.disabled) return '直连';
  return (proxy.name || '手动前置代理') + (proxy.skip_cert_verify ? ' · 跳过证书验证' : '');
}

function showSavedUpstreams(id, entries) {
  const {subscriptionNode} = upstreamEditors.get(id);
  const list = upstreamElement(id, 'effective');
  list.replaceChildren();
  for (const {project, action, proxy} of entries) {
    const row = document.createElement('div');
    row.className = 'upstream-route';
    const name = document.createElement('span');
    name.textContent = project.name || project.id;
    const route = document.createElement('span');
    if (action === 'direct') route.textContent = '强制直连';
    else {
      const origin = action === 'set' ? '自定义代理 · ' : subscriptionNode ? '跟随订阅 · ' : '';
      route.textContent = origin + upstreamRouteLabel(proxy);
    }
    row.append(name, route);
    list.appendChild(row);
  }
}

function upstreamElement(id, key) {
  return document.getElementById(id)?.querySelector('[data-up="' + key + '"]');
}
function invalidateUpstreamTest(id) {
  const state = upstreamEditors.get(id);
  if (!state) return;
  state.revision++;
  upstreamElement(id, 'test-status').textContent = '';
  upstreamElement(id, 'error').textContent = '';
}
function loadUpstreamFields(id, proxy = {}) {
  const state = upstreamEditors.get(id);
  const el = key => upstreamElement(id, key);
  // A saved reference that no longer matches a candidate is still a usable manual endpoint.
  const candidate = state.candidates.find(item => item.id === proxy.source_node_id && item.uri === proxy.uri);
  state.savedProxy = proxy;
  el('uri').value = proxy.uri || '';
  el('insecure').checked = !!proxy.skip_cert_verify;
  el(candidate || !proxy.uri ? 'source-node' : 'source-manual').checked = true;
  el('subscription-filter').value = candidate ? candidate.subscription_id || 'manual' : '';
  el('name-filter').value = '';
  if (state.candidateState === 'loaded') filterUpstreamCandidates(id);
  el('candidate').value = candidate?.id || '';
}

function updateUpstreamProjectSearch(id) {
  const search = upstreamElement(id, 'project-search');
  const grid = upstreamElement(id, 'projects');
  if (!search || !grid) return;
  const matches = filterProjectRows(search, grid, upstreamElement(id, 'project-empty'));
  grid.hidden = !matches;
  const total = grid.childElementCount;
  const selected = grid.querySelectorAll('input:checked').length;
  upstreamElement(id, 'project-count').textContent = '已选 ' + selected + ' / ' + total + (search.value.trim() ? ' · 匹配 ' + matches : '');
  const editable = Array.from(grid.querySelectorAll('label:not([hidden]) input')).some(box => !box.disabled);
  for (const action of ['select', 'invert', 'clear']) {
    const button = upstreamElement(id, 'project-' + action);
    button.disabled = !editable;
    button.querySelector('span').hidden = !search.value.trim();
  }
}

function upstreamProjectEntry(state, project) {
  const field = state.kind === 'subscription' ? 'subscriptions' : 'nodes';
  const saved = state.configs[project.id]?.[field]?.[state.keys[0]];
  if (saved?.uri && !saved.disabled) return {project, action: 'set', proxy: saved};
  if (state.subscriptionNode && saved?.disabled) return {project, action: 'direct'};
  return {project, action: 'inherit', proxy: state.subscriptionNode ? state.inherited[project.id] : undefined};
}

function refreshUpstreamProjects(id, reset = false) {
  const state = upstreamEditors.get(id);
  if (!state?.ready || state.scope !== currentProjectID) return;
  const eligible = state.projectIDs ? new Set(state.projectIDs()) : null;
  const projects = projectsCache.filter(p => !eligible || eligible.has(p.id));
  const ids = projects.map(p => p.id);
  if (!reset && state.ids && sameProjectSelection(state.ids, ids)) return;

  const grid = upstreamElement(id, 'projects');
  const checked = new Set(Array.from(grid.querySelectorAll('input:checked'), box => box.value));
  const dirty = !reset && state.initial !== undefined && state.initial !== upstreamFormValue(id);
  const entries = projects.map(project => upstreamProjectEntry(state, project));
  state.ids = ids;
  if (!dirty) {
    state.initial = undefined;
    // An unconfigured project also counts, even when all configured routes are identical.
    const modes = new Set(entries.map(({action, proxy}) => JSON.stringify([action, proxy])));
    state.mixed = !state.batch && modes.size > 1;
    state.expanded = false;
    state.action = state.batch ? 'set' : state.mixed ? 'keep' : entries[0]?.action || 'inherit';
    state.initialAction = state.action;
    loadUpstreamFields(id, !state.batch && state.action === 'set' ? entries[0].proxy : undefined);
    upstreamElement(id, 'project-search').value = '';
  }
  showSavedUpstreams(id, state.mixed ? entries : []);
  grid.innerHTML = projects.map(project => {
    const locked = project.id === state.scope || ids.length === 1;
    const selected = locked || (dirty ? checked.has(project.id)
      : !state.scope && !state.mixed && !state.batch);
    return sourceProjectOption(project, selected, project.status === 'running' ? '' : '（已停止）', locked);
  }).join('');
  if (ids.length <= 1) upstreamElement(id, 'project-search').value = '';
  invalidateUpstreamTest(id);
  syncUpstreamEditor(id);
  if (!dirty) state.initial = upstreamFormValue(id);
}

function upstreamHint(id, state) {
  if (!state.ids.length) {
    if (!projectsCache.length) return '创建项目后即可设置前置代理。';
    return state.kind === 'subscription' ? '请先选择使用此订阅的项目。' : '请先选择节点的可用项目。';
  }
  if (state.action === 'keep') return state.expanded ? '选择连接方式和适用项目，未修改的项目保留原配置。' : '';
  if (state.action === 'direct') return '忽略订阅的前置代理，始终直连。';
  if (state.action === 'set') return '';
  if (state.batch) return '清除节点的独立配置，订阅节点跟随订阅，其他节点直连。';
  if (!state.subscriptionNode) return state.ids.length === 1 && state.initialAction === 'set'
    ? '保存后将清除该项目的前置代理。' : '';
  const selected = upstreamElement(id, 'projects').querySelectorAll('input:checked');
  if (!selected.length) return '使用各项目的订阅设置，订阅未配置时直连。';
  const routes = new Set(Array.from(selected, box => upstreamRouteLabel(state.inherited[box.value])));
  if (routes.size > 1) return '所选项目将分别使用各自的订阅设置。';
  const [route] = routes;
  return route === '直连' ? '订阅未设置前置代理，当前直连。' : '跟随订阅 · ' + route;
}

function syncUpstreamEditor(id) {
  const state = upstreamEditors.get(id);
  if (!state.ready) return;
  const el = key => upstreamElement(id, key);
  const editing = state.action === 'set';
  const useSwitch = !state.subscriptionNode && !state.batch && !state.mixed;
  el('title').hidden = useSwitch;
  el('switch-label').hidden = el('enabled').hidden = !useSwitch;
  el('enabled').checked = editing;
  el('enabled').disabled = !state.ids.length && !editing;
  el('modify').hidden = !state.mixed;
  el('modify').textContent = state.expanded ? '取消修改' : '修改配置';
  el('modify').setAttribute('aria-expanded', String(state.expanded));
  el('action-fields').hidden = useSwitch || (state.mixed && !state.expanded);
  for (const radio of el('action-fields').querySelectorAll('input')) radio.checked = radio.value === state.action;
  el('hint').textContent = upstreamHint(id, state);

  const fromNode = el('source-node').checked;
  el('proxy-fields').hidden = !editing;
  el('node').hidden = !fromNode;
  el('manual').hidden = fromNode;
  syncUpstreamTargets(id);
  if (editing && fromNode && state.candidateState === 'idle') loadUpstreamCandidates(id);
}

function syncUpstreamTargets(id) {
  const state = upstreamEditors.get(id);
  const changed = state.initial !== undefined && state.initial !== upstreamFormValue(id);
  const show = state.batch || state.expanded || state.action === 'set' || changed;
  upstreamElement(id, 'project-fields').hidden = !state.ids.length || !show;
  upstreamElement(id, 'project-hint').textContent = state.action === 'inherit' && !state.subscriptionNode && !state.batch
    ? '仅清除勾选项目的前置代理。' : '修改仅应用到勾选的项目。';
  updateUpstreamProjectSearch(id);
}

function filterUpstreamCandidates(id) {
  const state = upstreamEditors.get(id);
  const el = (key) => upstreamElement(id, key);
  const select = el('candidate');
  const previous = select.value;
  const group = el('subscription-filter').value;
  const query = el('name-filter').value.trim().toLowerCase();
  const options = [];
  for (const item of state.candidates) {
    const source = item.subscription_id || 'manual';
    if ((group && group !== source) || !item.name.toLowerCase().includes(query)) continue;
    const title = group ? item.name : state.sourceNames.get(source) + ' · ' + item.name;
    options.push(new Option(title, item.id));
  }
  select.replaceChildren(new Option('请选择前置节点', ''), ...options);
  select.value = previous;
  if (!select.value) select.selectedIndex = 0;
  select.disabled = !options.length;
  let hint = '';
  if (state.candidateState === 'loading') hint = '正在加载可选节点…';
  else if (state.candidateState === 'error') hint = '加载节点失败，可重试或手动填写地址。';
  else if (!state.candidates.length) hint = '暂无可选节点，可手动填写代理地址。';
  else if (!options.length) hint = '没有匹配的节点，请更换来源或修改筛选条件。';
  else hint = '保存所选节点当前的地址和凭据。';
  el('candidate-status').textContent = hint;
  el('retry').hidden = state.candidateState !== 'error';
}

async function loadUpstreamCandidates(id) {
  const state = upstreamEditors.get(id);
  const editor = document.getElementById(id);
  state.candidateState = 'loading';
  filterUpstreamCandidates(id);
  try {
    const response = await nativeFetch('/api/upstreams/candidates?scope=global');
    if (!response.ok) throw new Error('加载前置节点失败');
    const data = await response.json();
    if (upstreamEditors.get(id) !== state || !editor.isConnected) return;
    state.candidates = (data.nodes || []).filter(item => !state.excluded.has(item.id));
    // Two distinct subscriptions may have the same display name (often just a hostname).
    const sources = new Map();
    for (const item of state.candidates) sources.set(item.subscription_id || 'manual', item.subscription_name || '非订阅节点');
    const counts = new Map();
    for (const name of sources.values()) counts.set(name, (counts.get(name) || 0) + 1);
    const groups = upstreamElement(id, 'subscription-filter');
    groups.replaceChildren(new Option('全部来源', ''));
    for (const [key, name] of [...sources].sort((a, b) => a[1].localeCompare(b[1], 'zh-CN') || a[0].localeCompare(b[0]))) {
      const label = counts.get(name) > 1 && key !== 'manual' ? name + ' · ' + key.slice(0, 8) : name;
      state.sourceNames.set(key, label);
      groups.add(new Option(label, key));
    }
    state.candidateState = 'loaded';
  } catch {
    if (upstreamEditors.get(id) !== state || !editor.isConnected) return;
    state.candidateState = 'error';
  }
  filterUpstreamCandidates(id);
  syncUpstreamEditor(id);
}
async function mountUpstreamEditor(host, id, {
  scope = currentProjectID, kind = 'node', keys = [], inherited = {}, subscriptionNode = false, projectIDs,
} = {}) {
  const batch = keys.length > 1;
  host.innerHTML = upstreamEditorMarkup(id, subscriptionNode || batch);
  const state = {
    scope, kind, keys, inherited, subscriptionNode, projectIDs, batch,
    candidates: [],
    candidateState: 'idle',
    sourceNames: new Map(),
    configs: {},
    excluded: new Set(kind === 'node' ? keys : []),
    revision: 0,
    ready: false,
  };
  upstreamEditors.set(id, state);
  const editor = document.getElementById(id);
  editor.inert = true;
  const projectSearch = upstreamElement(id, 'project-search');
  enhanceProjectSearch(projectSearch);
  projectSearch.addEventListener('input', () => updateUpstreamProjectSearch(id));
  for (const action of ['select', 'invert', 'clear']) {
    upstreamElement(id, 'project-' + action).addEventListener('click', () => {
      upstreamElement(id, 'projects').querySelectorAll('label:not([hidden]) input:not(:disabled)').forEach(box => { box.checked = action === 'invert' ? !box.checked : action === 'select'; });
      invalidateUpstreamTest(id);
      syncUpstreamEditor(id);
    });
  }
  upstreamElement(id, 'modify').addEventListener('click', () => {
    if (state.expanded) return refreshUpstreamProjects(id, true);
    state.expanded = true;
    invalidateUpstreamTest(id);
    syncUpstreamEditor(id);
  });
  editor.addEventListener('input', (event) => {
    if (event.target === projectSearch) return;
    if (event.target === upstreamElement(id, 'uri')) syncUpstreamTargets(id);
    invalidateUpstreamTest(id);
  });
  editor.addEventListener('change', (event) => {
    if (event.target === projectSearch) return;
    if (event.target === upstreamElement(id, 'enabled')) state.action = event.target.checked ? 'set' : 'inherit';
    if (event.target.name === id + '-action') state.action = event.target.value;
    if (event.target === upstreamElement(id, 'subscription-filter')) filterUpstreamCandidates(id);
    invalidateUpstreamTest(id);
    syncUpstreamEditor(id);
  });
  upstreamElement(id, 'name-filter').addEventListener('input', () => {
    filterUpstreamCandidates(id);
    syncUpstreamEditor(id);
  });
  upstreamElement(id, 'retry').addEventListener('click', () => loadUpstreamCandidates(id));
  upstreamElement(id, 'test').addEventListener('click', () => testUpstreamEditor(id));
  try {
    if (keys.length === 1) {
      upstreamElement(id, 'effective').textContent = '正在读取前置配置…';
      const response = await nativeFetch('/api/upstreams?scope=global');
      const data = await response.json();
      if (upstreamEditors.get(id) !== state || !editor.isConnected) return;
      if (!response.ok) throw new Error(data.error || '加载前置配置失败');
      state.configs = data.projects || {};
      // Only saved node references require the candidate list before initial rendering.
      if (projectsCache.some(project => {
        const entry = upstreamProjectEntry(state, project);
        return entry.action === 'set' && entry.proxy.source_node_id;
      })) {
        await loadUpstreamCandidates(id);
        if (upstreamEditors.get(id) !== state || !editor.isConnected) return;
      }
    }
    state.ready = true;
    refreshUpstreamProjects(id);
    editor.inert = false;
  } catch (error) {
    if (upstreamEditors.get(id) === state && editor.isConnected) {
      state.ready = false;
      upstreamElement(id, 'effective').textContent = '';
      upstreamElement(id, 'error').textContent = error.message;
    }
  }
}

function readUpstreamEditor(id) {
  const state = upstreamEditors.get(id);
  if (!state?.ready) throw new Error('前置代理配置尚未加载完成');
  if (state.scope !== currentProjectID) throw new Error('项目视图已切换，请重新打开前置代理设置');
  const action = state.action;
  if (action === 'keep') throw new Error('请选择连接方式');
  const project_ids = Array.from(upstreamElement(id, 'projects').querySelectorAll('input:checked'), c => c.value);
  if (!project_ids.length) throw new Error('请至少选择一个前置代理适用项目');
  let proxy = {};
  if (action === 'set') {
    if (upstreamElement(id, 'source-node').checked) {
      const candidate = state.candidates.find((n) => n.id === upstreamElement(id, 'candidate').value);
      if (!candidate) throw new Error('请选择一个前置节点');
      proxy = { uri: candidate.uri, name: candidate.name, source_node_id: candidate.id };
    } else {
      const uri = upstreamElement(id, 'uri').value.trim();
      if (!uri) throw new Error('请输入前置代理 URI');
      proxy = { uri, name: uri === state.savedProxy.uri && state.savedProxy.name ? state.savedProxy.name : '手动前置代理' };
    }
    proxy.skip_cert_verify = upstreamElement(id, 'insecure').checked;
  }
  return { action, project_ids, proxy };
}
async function testUpstreamEditor(id) {
  const state = upstreamEditors.get(id);
  const button = upstreamElement(id, 'test');
  const status = upstreamElement(id, 'test-status');
  const revision = state?.revision;
  try {
    const draft = readUpstreamEditor(id);
    if (draft.action !== 'set') throw new Error('请先设置前置代理');
    button.disabled = true;
    status.textContent = '正在测试当前前置代理…';
    const payload = { ...draft };
    if (state.kind === 'node' && state.keys.length) {
      payload.kind = 'node';
      payload.node_ids = state.keys;
    } else if (state.kind === 'subscription') {
      const url =
        id === 'subscriptionUpstreamEditor'
          ? document.getElementById('subscriptionURL').value.trim()
          : state.keys[0];
      if (url) {
        payload.kind = 'subscription';
        payload.subscription_url = url;
      }
    }
    const endpoint = state.scope
      ? '/api/projects/' + encodeURIComponent(state.scope) + '/upstreams/test'
      : '/api/upstreams/test?scope=global';
    const response = await nativeFetch(endpoint, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    });
    const result = await response.json();
    if (
      upstreamEditors.get(id) !== state ||
      state.revision !== revision ||
      state.scope !== currentProjectID ||
      !status.isConnected
    )
      return;
    if (!response.ok) throw new Error(result.error || '测试失败');
    status.textContent = result.ok
      ? '连通成功 · ' + result.latency_ms + ' ms · ' + new Date(result.tested_at).toLocaleTimeString()
      : '连通失败：' + (result.error || '未知错误');
    status.title = '仅验证所选前置代理到测试目标的连通性；完整节点链路请在监控看板探测。';
  } catch (error) {
    if (
      status?.isConnected &&
      upstreamEditors.get(id) === state &&
      state?.revision === revision &&
      state?.scope === currentProjectID
    )
      status.textContent = error.message;
  } finally {
    if (button?.isConnected) button.disabled = false;
  }
}
async function showBatchNodeEdit() {
  const keys = [...selectedConfigNodeIDs];
  if (!keys.length) return;
  if (keys.length === 1) {
    const node = configNodes.find((item) => item.id === keys[0]);
    if (node) return showEditNodeModal(node.name);
    return;
  }
  const scope = currentProjectID, token = ++upstreamDialogToken;
  upstreamDialogContext = {keys, scope, token};
  document.getElementById('upstreamModalTitle').textContent = '批量编辑节点';
  document.getElementById('upstreamSelectedNodeCount').textContent = keys.length;
  document.getElementById('upstreamModalOverlay').classList.add('show');
  await mountUpstreamEditor(document.getElementById('upstreamModalBody'), 'upstreamDialogEditor', {scope, keys});
}
function sameProjectSelection(a, b) {
  return a.length === b.length && a.every((id) => b.includes(id));
}

async function saveEditedUpstream(payload) {
  const response = await fetch(globalScopePath('/api/upstreams'), {
    method: 'PUT',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  });
  const result = await response.json();
  if (!response.ok || result.error) throw new Error(result.error || '前置代理保存失败');
}

async function saveUpstreamDialog(event) {
  event.preventDefault();
  const context = upstreamDialogContext;
  const button = document.getElementById('upstreamSaveButton');
  try {
    const draft = readUpstreamEditor('upstreamDialogEditor');
    const payload = { ...draft, kind: 'node', node_ids: context.keys };
    button.disabled = true;
    showFullscreenLoading('保存前置代理中…', '正在校验项目范围并更新实际连接路径');
    await saveEditedUpstream(payload);
    if (upstreamDialogContext?.token === context.token)
      document.getElementById('upstreamModalOverlay').classList.remove('show');
    showToast('前置代理配置已生效');
    await Promise.all([loadConfigNodes(), loadSubscriptionsPage(), refresh()]);
  } catch (error) {
    showToast(error.message, 'error');
  } finally {
    button.disabled = false;
    hideFullscreenLoading();
  }
}
