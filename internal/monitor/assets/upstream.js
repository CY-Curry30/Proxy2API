// Shared by subscription and node edit forms, including batch edits.
const upstreamEditors = new Map();
let upstreamDialogContext = null;
let upstreamDialogToken = 0;

function upstreamEditorMarkup(id, kind, newNode) {
  const subscription = kind === 'subscription';
  return `<section class="upstream-editor" id="${id}" aria-label="前置代理">
    <div class="upstream-config">
      <header class="upstream-heading">
        <div>
          <label for="${id}-enabled">使用前置代理</label>
          <p class="upstream-hint">${newNode && !projectsCache.length ? '创建项目后即可设置前置代理。' : '为所选项目的节点指定连接时使用的代理。'}</p>
        </div>
        <input id="${id}-enabled" class="upstream-switch" type="checkbox" role="switch" aria-controls="${id}-fields" data-up="enabled" ${newNode && !projectsCache.length ? 'disabled' : ''}/>
      </header>
      <div data-up="effective" class="upstream-hint" role="status"></div>
      <div class="form-group" data-up="action-fields" hidden>
        <label for="${id}-action" data-up="action-label">连接方式</label>
        <select id="${id}-action" data-up="action">
          <option value="set">设置前置代理</option>
          ${subscription || newNode ? '' : '<option value="direct">使用直连</option>'}
          <option value="inherit">${subscription || newNode ? '无前置代理' : '继承订阅设置'}</option>
        </select>
      </div>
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
        <div class="form-group">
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
    <section class="source-projects" data-up="project-fields" aria-labelledby="${id}-projects-title" ${newNode ? 'hidden' : ''}>
      <div class="source-project-heading project-heading-with-hint">
        <div class="project-heading-meta">
          <h3 id="${id}-projects-title">前置代理使用项目</h3>
          <p class="source-hint" data-up="project-hint"></p>
        </div>
        <input id="${id}-project-search" class="setting-input source-project-search" type="search" data-up="project-search" placeholder="搜索名称或 ID" aria-label="搜索前置代理使用项目" aria-controls="${id}-projects" autocomplete="off" spellcheck="false"/>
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
function upstreamFormValue(id) {
  const el = (key) => upstreamElement(id, key);
  const action = el('action').value;
  const selected = Array.from(el('projects').querySelectorAll('input:checked'), (box) => box.value);
  const source = action === 'set' ? (el('source-node').checked ? 'node' : 'manual') : '';
  const endpoint = source === 'manual' ? el('uri').value.trim() : source === 'node' ? el('candidate').value : '';
  return JSON.stringify([action, selected, source, endpoint, action === 'set' && el('insecure').checked]);
}

function changedUpstreamDraft(id) {
  const state = upstreamEditors.get(id);
  if (state && state.scope !== currentProjectID) throw new Error('项目视图已切换，请重新打开编辑窗口');
  if (state && (state.kind === 'subscription' || !state.keys.length) && upstreamElement(id, 'action').value === 'inherit' && !state.entries.some(entry => entry.explicit)) return null;
  if (!state?.ready || state.initial === upstreamFormValue(id) || upstreamElement(id, 'action').value === 'keep') return null;
  return readUpstreamEditor(id);
}

function showSavedUpstreams(id, entries, mixed) {
  const list = upstreamElement(id, 'effective');
  for (const {project, explicit, inherited} of entries) {
    const proxy = explicit || inherited;
    const label = document.createElement('label');
    const origin = explicit ? (explicit.disabled ? '显式直连' : '已设置') : inherited ? '继承订阅' : '直连';
    label.textContent = (project.name || project.id) + ' · ' + origin;
    if (proxy?.uri && !proxy.disabled) {
      label.textContent += ' · ' + (proxy.name || '手动前置代理') + (proxy.skip_cert_verify ? ' · 跳过证书验证' : '');
      if (mixed) {
        const input = document.createElement('input');
        input.readOnly = true;
        input.setAttribute('aria-label', label.textContent);
        input.value = proxy.uri;
        label.appendChild(input);
      }
    }
    list.appendChild(label);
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
function loadUpstreamFields(id, proxy) {
  const state = upstreamEditors.get(id);
  state.manualURI = state.savedURI = proxy.uri || '';
  state.manualName = proxy.name || '';
  state.draftInsecure = !!proxy.skip_cert_verify;
  // An unavailable or changed source node still has a saved endpoint.
  const candidate = state.candidates.find((item) =>
    item.id === proxy.source_node_id && item.uri === proxy.uri && !state.excluded.has(item.id));
  upstreamElement(id, candidate ? 'source-node' : 'source-manual').checked = true;
  if (candidate) {
    upstreamElement(id, 'subscription-filter').value = candidate.subscription_id || 'manual';
    upstreamElement(id, 'name-filter').value = '';
    filterUpstreamCandidates(id);
  }
  upstreamElement(id, 'candidate').value = candidate?.id || '';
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

function syncNewNodeUpstreamProjects(id) {
  const state = upstreamEditors.get(id);
  if (!state || state.kind !== 'node' || state.keys.length) return;
  const available = new Set(selectedNodeProjectIDs());
  const projects = (projectsCache || []).filter(project => available.has(project.id));
  const ids = projects.map(project => project.id);
  if (state.nodeProjectIDs && sameProjectSelection(state.nodeProjectIDs, ids)) return;
  const grid = upstreamElement(id, 'projects');
  const checked = new Set(Array.from(grid.querySelectorAll('input:checked'), box => box.value));
  const previous = new Set(state.nodeProjectIDs || []);
  grid.innerHTML = projects.map(project => {
    const current = project.id === state.scope;
    return sourceProjectOption(project, current || checked.has(project.id) || !previous.has(project.id),
      project.status === 'running' ? '' : '（已停止）', current && state.lockCurrentProject);
  }).join('');
  state.nodeProjectIDs = ids;
  upstreamElement(id, 'project-hint').textContent = projects.length
    ? '仅列出项目可用范围内的项目。' : '请先在项目可用范围中选择项目。';
  invalidateUpstreamTest(id);
}

function syncUpstreamEditor(id) {
  const state = upstreamEditors.get(id);
  syncNewNodeUpstreamProjects(id);
  updateUpstreamProjectSearch(id);
  const el = (key) => upstreamElement(id, key);
  const action = el('action').value;
  const editing = action === 'set';
  // In global view a selection can span projects with different subscription routes.
  // Only put a single inherited URI in the main field when its value is unambiguous.
  let preview;
  if (action === 'inherit' || action === 'keep') {
    const selected = new Set(Array.from(el('projects').querySelectorAll('input:checked'), (box) => box.value));
    const routes = state.entries
      .filter(({project}) => state.scope ? project.id === state.scope : selected.has(project.id))
      .map(({explicit, inherited}) => action === 'keep' ? explicit || inherited : inherited);
    const first = routes[0];
    if (first?.uri && !first.disabled && routes.every((route) =>
      route?.uri === first.uri && !route.disabled && !!route.skip_cert_verify === !!first.skip_cert_verify)) {
      preview = first;
    }
  }
  if (preview && (action === 'keep' || !state.manualURI)) loadUpstreamFields(id, preview);
  const fromNode = el('source-node').checked;
  const editNode = state.kind === 'node' && state.keys.length > 0;
  const multiple = state.mixed || state.keys.length > 1;
  el('enabled').checked = editing;
  el('enabled').hidden = !!multiple;
  el('action-fields').hidden = !multiple && (!editNode || editing);
  el('action-label').textContent = multiple ? '连接方式' : '关闭后连接方式';
  el('action').querySelector('[value="set"]').hidden = !multiple && !editing;
  if (action === 'inherit' || action === 'direct') state.inactiveAction = action;
  if (state.kind === 'subscription') {
    el('project-fields').hidden = !editing && !state.entries.some(entry => entry.explicit);
  } else if (!state.keys.length) {
    el('project-fields').hidden = !editing;
  }
  el('proxy-fields').hidden = !editing && !preview;
  el('source-fields').hidden = !editing;
  el('node').hidden = !editing || !fromNode;
  el('test-fields').hidden = !editing;
  const uri = el('uri');
  uri.readOnly = !editing || fromNode;
  if (!editing) {
    uri.value = preview?.uri || '';
  } else if (fromNode) {
    const candidate = state.candidates.find((item) => item.id === el('candidate').value);
    uri.value = candidate?.uri || '';
  } else if (uri.value !== state.manualURI) {
    uri.value = state.manualURI;
  }
  el('insecure').disabled = !editing;
  el('insecure').checked = editing ? state.draftInsecure : !!preview?.skip_cert_verify;
  if (editing && fromNode && state.candidateState === 'idle') loadUpstreamCandidates(id);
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
async function mountUpstreamEditor(host, id, { scope = currentProjectID, kind = 'node', keys = [], inherited = {} } = {}) {
  const creating = !keys.length;
  const newNode = creating && kind === 'node';
  const creatingSubscription = creating && kind === 'subscription';
  host.innerHTML = upstreamEditorMarkup(id, kind, newNode);
  const state = {
    scope,
    lockCurrentProject: !!scope,
    kind,
    keys,
    candidates: [],
    candidateState: 'idle',
    sourceNames: new Map(),
    entries: [],
    manualURI: '',
    draftInsecure: false,
    excluded: new Set(kind === 'node' ? keys : []),
    revision: 0,
    ready: false,
  };
  upstreamEditors.set(id, state);
  const editor = document.getElementById(id);
  editor.inert = !creating;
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
  editor.addEventListener('input', (event) => {
    if (event.target === projectSearch) return;
    if (event.target === upstreamElement(id, 'uri') && !event.target.readOnly) state.manualURI = event.target.value;
    if (event.target === upstreamElement(id, 'insecure')) state.draftInsecure = event.target.checked;
    invalidateUpstreamTest(id);
  });
  editor.addEventListener('change', (event) => {
    if (event.target === projectSearch) return;
    if (event.target === upstreamElement(id, 'enabled')) {
      upstreamElement(id, 'action').value = event.target.checked ? 'set' : state.inactiveAction || 'inherit';
      if (creatingSubscription && event.target.checked && !upstreamElement(id, 'projects').querySelector('input:checked:not(:disabled)')) {
        const selected = new Set(selectedSubscriptionProjectIds(''));
        for (const box of upstreamElement(id, 'projects').querySelectorAll('input')) box.checked = box.disabled || selected.has(box.value);
      }
    }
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
  upstreamElement(id, 'projects').innerHTML = (newNode ? [] : projectsCache || [])
    .map(project => sourceProjectOption(project, project.id === scope,
      project.status === 'running' ? '' : '（已停止）', project.id === scope && state.lockCurrentProject))
    .join('');
  const projectHint = upstreamElement(id, 'project-hint');
  const projectGrid = upstreamElement(id, 'projects');
  if (!projectGrid.childElementCount) {
    projectHint.textContent = '请先在项目管理中创建项目，再设置前置代理。';
  } else {
    projectHint.textContent = creatingSubscription ? '勾选的项目会使用此订阅及其前置代理。' : '修改仅应用到勾选的项目。';
  }
  upstreamElement(id, 'action').value = keys.length > 1 ? 'set' : 'inherit';
  syncUpstreamEditor(id);
  if (creating) {
    state.ready = true;
    state.initial = upstreamFormValue(id);
    return;
  }
  upstreamElement(id, 'effective').textContent = '正在读取前置配置…';
  try {
    const [, configResponse] = await Promise.all([
      loadUpstreamCandidates(id),
      nativeFetch('/api/upstreams?scope=global'),
    ]);
    const configData = await configResponse.json();
    if (upstreamEditors.get(id) !== state || !editor.isConnected) return;
    if (!configResponse.ok) throw new Error(configData.error || '加载前置配置失败');
    upstreamElement(id, 'effective').replaceChildren();
    state.configs = configData.projects || {};
    filterUpstreamCandidates(id);
    const field = kind === 'subscription' ? 'subscriptions' : 'nodes';
    const action = upstreamElement(id, 'action');
    const entries = (projectsCache || []).filter((p) => !scope || p.id === scope).map((project) => ({
      project, explicit: state.configs[project.id]?.[field]?.[keys[0]], inherited: inherited[project.id],
    }));
    state.entries = entries;
    const configured = entries.filter((entry) => entry.explicit || entry.inherited);
    let value;
    if (keys.length === 1) {
      const modes = new Set(configured.map((entry) => JSON.stringify([!!entry.explicit, entry.explicit || entry.inherited])));
      showSavedUpstreams(id, entries, modes.size > 1);
      if (modes.size > 1) {
        state.mixed = true;
        action.add(new Option('保留各项目当前配置', 'keep'), 0);
        action.value = 'keep';
      } else if (configured.length) {
        value = configured[0].explicit;
        action.value = !value || (value.disabled && kind === 'subscription') ? 'inherit' : value.disabled ? 'direct' : 'set';
        if (!scope) {
          const selected = new Set(configured.map((entry) => entry.project.id));
          for (const box of upstreamElement(id, 'projects').querySelectorAll('input')) box.checked = selected.has(box.value);
        }
        // An inherited endpoint can seed an explicit override without creating one on save.
        value = value || configured[0].inherited;
      }
    }
    if (value) {
      loadUpstreamFields(id, value);
      upstreamElement(id, 'test-status').textContent = '已保存配置，本次尚未测试';
    }
    syncUpstreamEditor(id);
    state.ready = true;
    editor.inert = false;
    state.initial = upstreamFormValue(id);
  } catch (error) {
    if (upstreamEditors.get(id) === state && editor.isConnected) {
      upstreamElement(id, 'effective').textContent = '';
      upstreamElement(id, 'test-status').textContent = '加载失败';
      upstreamElement(id, 'error').textContent = error.message;
    }
  }
}
function readUpstreamEditor(id) {
  const state = upstreamEditors.get(id);
  if (!state?.ready) throw new Error('前置代理配置尚未加载完成');
  if (state.scope !== currentProjectID) throw new Error('项目视图已切换，请重新打开前置代理设置');
  const action = upstreamElement(id, 'action').value;
  syncNewNodeUpstreamProjects(id);
  const project_ids = Array.from(upstreamElement(id, 'projects').querySelectorAll('input:checked'), c => c.value);
  if (state.lockCurrentProject && !project_ids.includes(state.scope)) project_ids.push(state.scope);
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
      proxy = { uri, name: uri === state.savedURI && state.manualName ? state.manualName : '手动前置代理' };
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
    const endpoint = state.lockCurrentProject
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
