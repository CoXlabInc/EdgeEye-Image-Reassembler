import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import fs from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';

const base = 'http://127.0.0.1:8081';
const directory = await fs.mkdtemp(path.join(tmpdir(), 'edgeeye-settings-test-'));
process.env.EDGEEYE_SETTINGS_DIR = directory;
const { read, write } = await import('../management/state.mjs');
const env = {
    ...process.env, MQTT_URL: 'tcp://broker:1883', MQTT_USER: 'user', MQTT_PASS: 'old-mqtt-password',
    REDIS_URL: 'redis://:old-redis-password@redis:6379', DEVICE_PROFILES: '',
    UPLOAD_HEADERS: '{"X-API-Key":"old-header-token"}', UPLOAD_URL: 'https://example.com/upload?token=old-url-token',
    UPLOAD_TLS_VERIFY: 'true', SAVE_DIR: '/data/existing', LANG: 'en_US.UTF-8', TZ: 'UTC',
    APP_UPLOAD: '{"app-one":{"headers":{"X-API-Key":"old-app-header-token"}},"app-inherits":{}}',
};

let server;
let logs = '';
function start() {
    server = spawn(process.execPath, [new URL('../management/server.mjs', import.meta.url).pathname], {
        env, stdio: ['ignore', 'pipe', 'pipe'],
    });
    server.stdout.on('data', chunk => { logs += chunk; });
    server.stderr.on('data', chunk => { logs += chunk; });
}
async function stop() {
    if (server.exitCode === null && server.signalCode === null) {
        const closed = once(server, 'exit');
        server.kill();
        await closed;
    }
}
async function waitFor(fn) {
    for (let i = 0; i < 60; i++) {
        const result = await fn();
        if (result) return result;
        await delay(75);
    }
    throw new Error('Timed out waiting for settings state.\n' + logs);
}
async function api(suffix = '', method = 'GET', body, origin = base) {
    const reply = await fetch(base + '/api/settings' + suffix, method === 'GET' ? {} : {
        method, headers: { 'Content-Type': 'application/json', Origin: origin }, body: JSON.stringify(body),
    });
    return { status: reply.status, data: await reply.json(), cacheControl: reply.headers.get('cache-control') };
}
const uploadEdit = upload => ({
    ...upload, url: undefined, apps: upload.apps.map(app => ({ ...app, url: undefined })),
});
const phase = match => waitFor(async () => {
    const result = await api().catch(error => {
        if (error.cause?.code === 'ECONNREFUSED') return null;
        throw error;
    });
    return result?.data.job?.phase === match ? result.data : null;
});
function resourceReady(role, generation, state = 'ready') {
    const status = read(role, {});
    status.runtime = { generation, state };
    write(role, status);
}
function probeReady(role, id, state = 'ready') {
    const status = read(role, {});
    status.probe = { id, state, message: state === 'error' ? 'Connection failed.' : undefined };
    write(role, status);
}

try {
    start();
    const initial = await waitFor(async () => {
        try { return (await api()).data; } catch { return null; }
    });
    assert.equal(initial.upload.url.hidden, true);
    assert.equal(initial.draft.redisUrl.hidden, true);
    assert.equal(initial.draft.mqttPasswordSet, true);
    assert.doesNotMatch(JSON.stringify(initial), /old-(?:mqtt|redis|header|url|app)-/);
    assert.match(await (await fetch(base + '/settings')).text(), /ChirpStack device profiles/);
    assert.equal((await api('/apply', 'POST', { revision: initial.revision }, 'http://other.example')).status, 403);
    const header = { revision: initial.revision, name: 'x-api-key' };
    const globalValue = await api('/header-value', 'POST', header);
    assert.equal(globalValue.status, 200);
    assert.equal(globalValue.cacheControl, 'no-store');
    assert.deepEqual(globalValue.data, { value: 'old-header-token' });
    const overrideValue = await api('/header-value', 'POST', { ...header, appId: 'app-one' });
    assert.equal(overrideValue.status, 200);
    assert.deepEqual(overrideValue.data, { value: 'old-app-header-token' });
    assert.equal((await api('/header-value', 'POST', { ...header, appId: 'app-inherits' })).status, 404);
    assert.equal((await api('/header-value', 'POST', header, 'http://other.example')).status, 403);
    assert.equal((await api('/header-value')).status, 404);
    assert.equal(read('settings').revision, initial.revision);

    const before = read('settings');
    const immediate = await api('/apply', 'POST', {
        revision: initial.revision,
        upload: { ...uploadEdit(initial.upload), tlsVerify: false },
        connection: { ...initial.draft, redisUrl: undefined },
    });
    assert.equal(immediate.status, 200);
    assert.equal(immediate.data.job, null);
    assert.equal(immediate.data.upload.tlsVerify, false);
    assert.deepEqual(read('settings').generations, before.generations);
    assert.equal((await api('/header-value', 'POST', header)).status, 409);

    const patch = {
        revision: immediate.data.revision,
        upload: { ...uploadEdit(immediate.data.upload), mode: 3 },
        connection: { ...initial.draft, redisUrl: undefined, mqttUrl: 'mqtt://new-broker:1883',
            profiles: [{ id: 'test-profile', sessions: 2 }] },
    };
    assert.equal((await api('/apply', 'POST', { ...patch, connection: { ...patch.connection, mqttUrl: 'invalid' } })).status, 400);
    assert.equal(read('settings').upload.mode, before.upload.mode);
    assert.equal((await api('/apply', 'POST', { ...patch, upload: { ...patch.upload, saveDir: '../../private' } })).status, 400);
    const submitted = await api('/apply', 'POST', patch);
    assert.equal(submitted.status, 202);
    assert.equal(submitted.data.job.phase, 'checking');
    assert.equal(submitted.data.pending, true);
    assert.equal(submitted.data.upload.mode, 3);
    assert.equal(submitted.data.active.mqttUrl, 'tcp://broker:1883');
    assert.equal(read('settings').upload.headers[0].value, 'old-header-token');
    assert.equal(read('settings').upload.saveDir, '/data/existing');
    const first = read('settings').job;
    assert.deepEqual(first.roles, ['reassembler']);
    probeReady('reassembler', first.id, 'error');
    const rejected = await phase('error');
    assert.equal(rejected.active.mqttUrl, 'tcp://broker:1883');
    assert.equal(rejected.upload.mode, 3);
    assert.equal((await api('/apply', 'POST', patch)).status, 409);

    assert.equal((await api('/apply', 'POST', { revision: rejected.revision })).status, 202);
    const second = read('settings').job;
    probeReady('reassembler', second.id);
    await phase('starting');
    resourceReady('reassembler', second.id);
    const applied = await phase('applied');
    assert.equal(applied.active.mqttUrl, 'mqtt://new-broker:1883');

    const draft = await api('', 'PUT', {
        revision: applied.revision,
        upload: uploadEdit(applied.upload),
        connection: { ...applied.draft, redisUrl: 'redis://other-redis:6379' },
    });
    assert.equal(draft.data.changingRedis, true);
    await api('/apply', 'POST', { revision: draft.data.revision });
    const switchJob = read('settings').job;
    assert.deepEqual(switchJob.roles, ['streamer', 'reassembler']);
    probeReady('streamer', switchJob.id);
    probeReady('reassembler', switchJob.id);
    await phase('starting');
    await stop();
    const interrupted = read('settings');
    interrupted.job.deadline = 0;
    write('settings', interrupted);
    start();
    await phase('restoring');
    const { restoreId } = read('settings').job;
    resourceReady('streamer', restoreId);
    resourceReady('reassembler', restoreId);
    const restored = await phase('error');
    assert.equal(restored.active.redisUrl.value, initial.active.redisUrl.value);
    assert.equal(restored.upload.tlsVerify, false);
    assert.equal(restored.pending, true);
    assert.equal((await fs.stat(path.join(directory, 'settings.json'))).mode & 0o777, 0o600);
    assert.doesNotMatch(logs, /old-(?:mqtt|redis|header|url|app)-/);
    console.log('Settings API: legacy import, masks, individual header reveal, single apply, revisions, validation, worker apply, persisted rollback');
} finally {
    await stop();
    await fs.rm(directory, { recursive: true, force: true });
}
