import { spawn } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { tmpdir } from 'node:os';
import { setTimeout as delay } from 'node:timers/promises';
import { read, write } from './state.mjs';

const role = process.argv[2];
if (!['streamer', 'reassembler'].includes(role)) throw new Error('Unknown worker role');
const scratch = fs.mkdtempSync(path.join(tmpdir(), 'edgeeye-worker-'));
let sequence = 0;
let runtime;
let probe;
let shuttingDown = false;
let nextStart = 0;
let serialized;
const status = {};
process.on('SIGTERM', () => { shuttingDown = true; });
process.on('SIGINT', () => { shuttingDown = true; });

function spawnWorker(connection, check) {
    const readyFile = path.join(scratch, String(sequence++));
    const env = {
        ...process.env,
        TZ: connection.timeZone, LANG: connection.locale, REDIS_URL: connection.redisUrl,
        MQTT_URL: connection.mqttUrl, MQTT_USER: connection.mqttUser, MQTT_PASS: connection.mqttPassword,
        DEVICE_PROFILES: connection.profiles.map(row => row.id + ':' + row.sessions).join(','),
        GATEWAY_TOPIC_PREFIX: connection.gatewayPrefixes, SESSION_DEVADDR_PREFIX: connection.devaddrPrefix,
        EDGEEYE_WORKER_READY: readyFile, EDGEEYE_WORKER_PROBE: check ? '1' : '0',
    };
    const command = role === 'streamer' ? [process.execPath, 'app.js'] : ['python3', '-u', 'EdgeEye.py', '--managed'];
    const child = spawn(command[0], command.slice(1), { env, stdio: check ? 'ignore' : 'inherit' });
    const worker = { child, readyFile, ended: false };
    worker.done = new Promise(resolve => {
        const end = code => {
            worker.ended = true;
            worker.code = code;
            resolve();
        };
        child.once('exit', end);
        child.once('error', () => end(1));
    });
    return worker;
}

function readyStatus(worker) {
    try {
        return fs.readFileSync(worker.readyFile, 'utf8');
    } catch (error) {
        if (error.code !== 'ENOENT') throw error;
        return '';
    }
}

async function stop(worker) {
    if (!worker) return;
    if (!worker.ended) {
        worker.child.kill('SIGTERM');
        await Promise.race([worker.done, delay(1500)]);
        if (!worker.ended) worker.child.kill('SIGKILL');
        await worker.done;
    }
    fs.rmSync(worker.readyFile, { force: true });
}

function report() {
    const next = JSON.stringify(status);
    if (next === serialized) return;
    write(role, status);
    serialized = next;
}

async function updateProbe(settings) {
    const job = settings.job;
    const checking = job?.phase === 'checking' && job.roles.includes(role);
    if (probe && (!checking || job.id !== probe.id)) {
        await stop(probe);
        probe = null;
    }
    if (!checking || status.probe?.id === job.id && !probe) return;
    if (!probe) {
        probe = spawnWorker(settings.draft, true);
        probe.id = job.id;
        probe.deadline = Date.now() + 10500;
        status.probe = { id: job.id, state: 'checking' };
    }
    const result = readyStatus(probe);
    if (result === 'ready' || probe.ended || Date.now() >= probe.deadline) {
        const success = result === 'ready';
        const connection = role === 'streamer' ? 'Redis' : 'MQTT or Redis';
        status.probe = {
            id: job.id, state: success ? 'ready' : 'error',
            message: success ? undefined : connection + ' connection check failed.',
        };
        await stop(probe);
        probe = null;
    }
}

async function updateRuntime(settings) {
    const generation = settings.generations[role];
    if (runtime && (runtime.generation !== generation || runtime.ended)) {
        const sameGeneration = runtime.generation === generation;
        await stop(runtime);
        runtime = null;
        nextStart = sameGeneration ? Date.now() + 2000 : 0;
    }
    if (role === 'reassembler' && !settings.connection.profiles.length) {
        status.runtime = { generation, state: 'waiting' };
        return;
    }
    const job = settings.job;
    if (role === 'reassembler' && ['starting', 'restoring'].includes(job?.phase) && job.roles.includes('streamer')) {
        const streamer = read('streamer')?.runtime;
        if (streamer?.generation !== settings.generations.streamer || streamer.state !== 'ready') {
            if (!runtime) {
                status.runtime = { generation, state: 'starting' };
                return;
            }
        }
    }
    if (!runtime && Date.now() >= nextStart) {
        runtime = spawnWorker(settings.connection, false);
        runtime.generation = generation;
    }
    status.runtime = { generation, state: runtime ? (readyStatus(runtime) || 'starting') : 'unavailable' };
}

try {
    report();
    while (!shuttingDown) {
        const settings = read('settings');
        if (settings) {
            await updateRuntime(settings);
            await updateProbe(settings);
            report();
        }
        await delay(400);
    }
} finally {
    await Promise.all([stop(runtime), stop(probe)]);
    fs.rmSync(scratch, { recursive: true, force: true });
    write(role, {});
}
