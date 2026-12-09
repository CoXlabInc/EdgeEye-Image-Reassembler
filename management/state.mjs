import fs from 'node:fs';
import path from 'node:path';
import { randomUUID } from 'node:crypto';

const directory = process.env.EDGEEYE_SETTINGS_DIR || '/settings-data';
export const roles = ['streamer', 'reassembler'];

export function read(name, fallback = null) {
    try {
        return JSON.parse(fs.readFileSync(path.join(directory, name + '.json'), 'utf8'));
    } catch (error) {
        if (error.code === 'ENOENT') return fallback;
        throw error;
    }
}

export function write(name, value) {
    const target = path.join(directory, name + '.json');
    const temporary = target + '.' + randomUUID();
    try {
        fs.writeFileSync(temporary, JSON.stringify(value) + '\n', { mode: 0o600, flag: 'wx' });
        fs.renameSync(temporary, target);
    } finally {
        fs.rmSync(temporary, { force: true });
    }
}

export function bootstrap() {
    if (read('settings')) return;
    const env = process.env;
    const connection = {
        redisUrl: env.REDIS_URL || 'redis://redis:6379',
        mqttUrl: env.MQTT_URL || 'tcp://mosquitto:1883',
        mqttUser: (env.MQTT_USER || '').trim(),
        mqttPassword: (env.MQTT_PASS || '').trim(),
        profiles: (env.DEVICE_PROFILES || '').split(',').filter(s => s.trim()).map(row => {
            const [id, count] = row.split(':');
            return { id: id.trim(), sessions: Number(count?.trim() || 0) };
        }),
        gatewayPrefixes: env.GATEWAY_TOPIC_PREFIX || 'kr920',
        devaddrPrefix: env.SESSION_DEVADDR_PREFIX || 'fe000000/7',
        timeZone: env.TZ || 'UTC',
        locale: env.LANG || 'en_US.UTF-8',
    };
    const overlays = (env.UPLOAD_OVERLAY || 'timestamp,bbox').toLowerCase().split(',').map(s => s.trim());
    const upload = {
        url: env.UPLOAD_URL || '',
        headers: legacyHeaders(legacyJson('UPLOAD_HEADERS')),
        tlsVerify: env.UPLOAD_TLS_VERIFY !== 'false',
        mode: [1, 2, 3].includes(Number(env.DET_UPLOAD_MODE)) ? Number(env.DET_UPLOAD_MODE) : 2,
        timestamp: overlays.includes('timestamp'),
        bbox: overlays.some(s => s === 'bbox' || s === 'det'),
        saveDir: env.SAVE_DIR || '',
        apps: Object.entries(legacyJson('APP_UPLOAD')).filter(([, app]) => app && typeof app === 'object').map(([id, app]) => ({
            id, url: app.url || '', headers: app.headers ? legacyHeaders(app.headers) : null,
            saveDir: app.save_dir ? path.resolve('/root', app.save_dir) : '',
        })),
    };
    write('settings', {
        revision: 1, upload, connection, draft: connection,
        generations: { streamer: randomUUID(), reassembler: randomUUID() }, job: null,
    });
}

function legacyJson(key) {
    try {
        const value = JSON.parse(process.env[key] || '{}');
        if (value && typeof value === 'object' && !Array.isArray(value)) return value;
    } catch {
        // The settings page can repair an invalid imported value.
    }
    console.error('Could not import', key);
    return {};
}

function legacyHeaders(headers) {
    return Object.entries(headers).map(([name, value]) => ({ name, value: String(value) }));
}

export const activeJob = job => ['checking', 'starting', 'restoring'].includes(job?.phase);

export function changedRoles(current, next) {
    if (JSON.stringify(current) === JSON.stringify(next)) return [];
    return ['redisUrl', 'timeZone', 'locale'].some(key => current[key] !== next[key])
        ? roles : ['reassembler'];
}

function setGeneration(state, job, generation) {
    for (const role of job.roles) state.generations[role] = generation;
}

export function apply(draft, current) {
    const affected = changedRoles(current, draft);
    if (!affected.length) return null;
    return {
        id: randomUUID(), phase: 'checking', roles: affected,
        deadline: Date.now() + 15000, previous: current,
    };
}

function finish(state, phase, message) {
    const { id } = state.job;
    state.job = { id, phase, message };
    state.revision++;
    write('settings', state);
}

export function advance() {
    const state = read('settings');
    if (!activeJob(state?.job)) return;
    const job = state.job;
    const statuses = job.roles.map(role => read(role, {}));
    const expired = Date.now() >= job.deadline;
    if (job.phase === 'checking') {
        const results = statuses.map(status => status.probe?.id === job.id ? status.probe : null);
        const failed = results.find(result => result?.state === 'error');
        if (failed || expired) {
            finish(state, 'error', failed?.message || 'Connection checks timed out.');
        } else if (results.every(result => result?.state === 'ready')) {
            job.phase = 'starting';
            job.deadline = Date.now() + 30000;
            state.connection = state.draft;
            setGeneration(state, job, job.id);
            write('settings', state);
        }
        return;
    }
    const generation = job.phase === 'starting' ? job.id : job.restoreId;
    const ready = statuses.every(({ runtime }) =>
        runtime?.generation === generation && ['ready', 'waiting'].includes(runtime.state));
    if (job.phase === 'starting' && ready) {
        finish(state, 'applied', 'Connection settings applied.');
    } else if (job.phase === 'starting' && expired) {
        job.phase = 'restoring';
        job.restoreId = randomUUID();
        job.deadline = Date.now() + 30000;
        state.connection = job.previous;
        setGeneration(state, job, job.restoreId);
        write('settings', state);
    } else if (job.phase === 'restoring' && (ready || expired)) {
        finish(state, 'error', ready ? 'New services did not become ready. Restored the previous settings.'
            : 'Previous settings restored. One or more services are still unavailable.');
    }
}
