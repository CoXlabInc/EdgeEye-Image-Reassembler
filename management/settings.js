const $ = id => document.getElementById(id);
const form = $('settings');
let revision;
let initialConnection;
let dirty = false;
let busy = false;
let latest;
let pollRunning = false;

async function request(path = '/api/settings', method = 'GET', body) {
    const options = method === 'GET' ? {} : {
        method, headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body),
    };
    const result = await fetch(path, options);
    const data = await result.json();
    if (!result.ok) throw new Error(data.error || 'Could not load settings.');
    return data;
}

function notice(text, isError = false) {
    $('message').textContent = text;
    $('message').dataset.error = String(isError);
    $('message').hidden = !text;
}

function updateButtons() {
    const applying = ['checking', 'starting', 'restoring'].includes(latest?.job?.phase);
    $('apply').disabled = busy || applying || (!dirty && !latest?.pending) || revision !== latest?.revision;
    $('reload').disabled = busy;
}

function edited() {
    dirty = true;
    updateButtons();
}

function renderStatus(data) {
    latest = data;
    $('service-status').textContent = 'Streamer: ' + data.workers.streamer + ' · Reassembler: ' + data.workers.reassembler;
    const status = {
        checking: 'Checking connections…', starting: 'Starting services with the new settings…',
        restoring: 'Restoring the previous settings…',
    };
    $('pending').textContent = status[data.job?.phase] || data.job?.message ||
        (data.pending ? 'Connection changes are pending.' : 'Connection settings are up to date.');
    updateButtons();
}

function writeUrl(input, saved, clear) {
    input.dataset.hidden = String(!!saved?.hidden);
    input.value = saved?.hidden ? '' : (saved?.value || '');
    input.placeholder = saved?.hidden ? saved.value + ' (saved credentials hidden)' : input.dataset.placeholder || '';
    if (clear) {
        clear.checked = false;
        clear.closest('label').hidden = !saved?.hidden;
    }
}

function readUrl(input, clear) {
    if (clear?.checked) return '';
    return input.dataset.hidden === 'true' && !input.value.trim() ? undefined : input.value.trim();
}

function row(template, parent) {
    const element = $(template).content.firstElementChild.cloneNode(true);
    parent.append(element);
    element.querySelector('[data-remove]').onclick = () => {
        element.remove();
        edited();
    };
    return element;
}

function addProfile({ id = '', sessions = 0 } = {}) {
    const item = row('profile-row', $('profiles'));
    item.querySelector('[data-id]').value = id;
    item.querySelector('[data-sessions]').value = String(sessions);
}

function addHeader(parent, saved, app) {
    const item = row('header-row', parent);
    const name = item.querySelector('[data-name]');
    const value = item.querySelector('[data-value]');
    const reveal = item.querySelector('[data-reveal]');
    let showingSaved = false;
    name.value = saved?.name || '';
    if (saved) {
        value.placeholder = 'Saved value';
        value.dataset.saved = saved.name;
    }
    function matchesSaved() {
        return saved && !value.dataset.edited && name.value.trim().toLowerCase() === saved.name.toLowerCase() &&
            (!app || app.input.value.trim() === app.id);
    }
    function setVisible(visible) {
        if (!visible && showingSaved) {
            value.value = '';
            showingSaved = false;
        }
        value.type = visible ? 'text' : 'password';
        value.placeholder = !visible && matchesSaved() ? 'Saved value' : '';
        reveal.dataset.visible = String(visible);
        const label = visible ? 'Hide header value' : 'Show header value';
        reveal.setAttribute('aria-label', label);
        reveal.title = label;
    }

    value.oninput = () => {
        value.dataset.edited = 'true';
        showingSaved = false;
    };
    name.oninput = () => {
        if (!matchesSaved() && showingSaved) setVisible(false);
    };
    reveal.onclick = async () => {
        if (value.type === 'text') {
            setVisible(false);
            return;
        }
        if (matchesSaved()) {
            const requestedRevision = revision;
            reveal.disabled = true;
            try {
                const result = await request('/api/settings/header-value', 'POST', {
                    revision: requestedRevision, name: saved.name, appId: app?.id,
                });
                if (!item.isConnected || revision !== requestedRevision || value.disabled || !matchesSaved()) return;
                value.value = result.value;
                showingSaved = true;
            } catch (error) {
                if (item.isConnected) notice(error.message, true);
                return;
            } finally {
                reveal.disabled = false;
            }
        }
        setVisible(true);
    };
}

function readHeaders(parent) {
    return [...parent.children].map(item => {
        const name = item.querySelector('[data-name]').value.trim();
        const value = item.querySelector('[data-value]');
        const keep = value.dataset.saved?.toLowerCase() === name.toLowerCase() && !value.dataset.edited;
        return { name, value: keep ? undefined : value.value };
    });
}

function addApp(saved) {
    const item = row('app-row', $('apps'));
    const id = item.querySelector('[data-id]');
    id.value = saved?.id || '';
    item.querySelector('[data-folder]').value = saved?.saveDir || '';
    writeUrl(item.querySelector('[data-url]'), saved?.url, item.querySelector('[data-clear-url]'));
    const custom = item.querySelector('[data-custom-headers]');
    custom.checked = Array.isArray(saved?.headers);
    const controls = item.querySelector('[data-header-controls]');
    const headers = item.querySelector('[data-headers]');
    for (const header of saved?.headers || []) addHeader(headers, header, { id: saved.id, input: id });
    function maskHeaders() {
        for (const button of headers.querySelectorAll('[data-reveal][data-visible="true"]')) button.click();
    }
    function renderHeaders() {
        if (!custom.checked) maskHeaders();
        controls.hidden = !custom.checked;
        controls.querySelectorAll('input').forEach(input => { input.disabled = !custom.checked; });
    }
    id.oninput = maskHeaders;
    custom.onchange = renderHeaders;
    item.querySelector('[data-add-header]').onclick = () => { addHeader(headers); edited(); };
    renderHeaders();
}

function fill(data) {
    revision = data.revision;
    dirty = false;
    const { upload, draft } = data;
    const fields = {
        'mqtt-url': draft.mqttUrl, 'mqtt-user': draft.mqttUser, 'mqtt-password': '',
        gateway: draft.gatewayPrefixes, devaddr: draft.devaddrPrefix, mode: upload.mode,
        'save-dir': upload.saveDir, timezone: draft.timeZone, locale: draft.locale,
    };
    Object.entries(fields).forEach(([id, value]) => { $(id).value = value; });
    $('mqtt-password').placeholder = draft.mqttPasswordSet ? 'Saved password' : '';
    $('clear-password').checked = false;
    $('clear-password').closest('label').hidden = !draft.mqttPasswordSet;
    $('tls').checked = upload.tlsVerify;
    $('timestamp').checked = upload.timestamp;
    $('bbox').checked = upload.bbox;
    writeUrl($('upload-url'), upload.url, $('clear-upload-url'));
    writeUrl($('redis-url'), draft.redisUrl);
    for (const id of ['profiles', 'headers', 'apps']) $(id).replaceChildren();
    draft.profiles.forEach(addProfile);
    upload.headers.forEach(header => addHeader($('headers'), header));
    upload.apps.forEach(addApp);
    initialConnection = readConnection();
    form.hidden = false;
    renderStatus(data);
}

function readConnection() {
    return {
        mqttUrl: $('mqtt-url').value, mqttUser: $('mqtt-user').value,
        mqttPassword: $('clear-password').checked ? '' : $('mqtt-password').value || undefined,
        profiles: [...$('profiles').children].map(item => ({
            id: item.querySelector('[data-id]').value,
            sessions: Number(item.querySelector('[data-sessions]').value),
        })),
        gatewayPrefixes: $('gateway').value, devaddrPrefix: $('devaddr').value,
        redisUrl: readUrl($('redis-url')), timeZone: $('timezone').value, locale: $('locale').value,
    };
}

function edits() {
    return {
        revision,
        upload: {
            url: readUrl($('upload-url'), $('clear-upload-url')),
            headers: readHeaders($('headers')), mode: Number($('mode').value),
            tlsVerify: $('tls').checked, timestamp: $('timestamp').checked, bbox: $('bbox').checked,
            saveDir: $('save-dir').value,
            apps: [...$('apps').children].map(item => ({
                id: item.querySelector('[data-id]').value,
                url: readUrl(item.querySelector('[data-url]'), item.querySelector('[data-clear-url]')),
                saveDir: item.querySelector('[data-folder]').value,
                headers: item.querySelector('[data-custom-headers]').checked ? readHeaders(item.querySelector('[data-headers]')) : null,
            })),
        },
        connection: readConnection(),
    };
}

async function operate(action) {
    if (busy) return;
    busy = true;
    form.inert = true;
    updateButtons();
    try {
        await action();
    } catch (error) {
        notice(error.message, true);
    } finally {
        busy = false;
        form.inert = false;
        updateButtons();
    }
}

$('upload-url').dataset.placeholder = $('upload-url').placeholder;
$('redis-url').dataset.placeholder = $('redis-url').placeholder;
form.addEventListener('input', edited);
$('add-profile').onclick = () => { addProfile(); edited(); };
$('add-header').onclick = () => { addHeader($('headers')); edited(); };
$('add-app').onclick = () => { addApp(); edited(); };
$('reload').onclick = () => operate(async () => {
    if (dirty && !confirm('Discard unsaved changes?')) return;
    fill(await request());
    notice('');
});
form.onsubmit = event => {
    event.preventDefault();
    void operate(async () => {
        const editedSettings = dirty;
        const body = editedSettings ? edits() : { revision };
        if (latest.pending || (editedSettings && JSON.stringify(body.connection) !== JSON.stringify(initialConnection))) {
            const changingRedis = latest.changingRedis || (editedSettings && body.connection.redisUrl !== initialConnection.redisUrl);
            const warning = changingRedis ? ' Switching Redis leaves existing captures and dashboard data on the previous server.' : '';
            if (!confirm('Apply the connection settings? Reception or live streams may pause.' + warning)) return;
        }
        const result = await request('/api/settings/apply', 'POST', body);
        fill(result);
        notice(result.job ? (editedSettings ? 'Upload and storage settings are active.' : '') : 'Settings applied.');
    });
};

void operate(async () => fill(await request()));
setInterval(async () => {
    if (busy || pollRunning) return;
    pollRunning = true;
    try {
        const data = await request();
        if (busy) return;
        if (!dirty && revision !== data.revision) fill(data);
        else {
            if (dirty && revision !== data.revision) notice('Settings changed elsewhere. Reload before applying.', true);
            renderStatus(data);
        }
    } catch (error) {
        if (!latest) notice(error.message, true);
    } finally {
        pollRunning = false;
    }
}, 1500);
