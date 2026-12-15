// Run in the streamer image against a dedicated disposable Redis.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import fs from 'node:fs/promises';
import http from 'node:http';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import redis from 'redis';

assert.ok(process.env.REDIS_URL, 'A dedicated test Redis is required');
const client = redis.createClient({ url: process.env.REDIS_URL });
const eui = '0123456789abcdef';
const uploads = [];
const server = http.createServer(async (req, res) => {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    uploads.push({
        method: req.method, url: req.url, authorization: req.headers.authorization,
        contentType: req.headers['content-type'], body: JSON.parse(Buffer.concat(chunks)),
    });
    if (req.url === '/disconnect') req.socket.destroy();
    else res.writeHead(req.url === '/reject' ? 503 : 200).end('test response');
});

const directory = await fs.mkdtemp(path.join(tmpdir(), 'edgeeye-failure-'));
let app;
let stdout = '';
let stderr = '';
async function until(check, message) {
    const deadline = Date.now() + 10000;
    while (Date.now() < deadline) {
        if (check()) return;
        await delay(25);
    }
    assert.fail(`${message}\n${stdout}\n${stderr}`);
}

try {
    await client.connect();
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    const origin = `http://127.0.0.1:${server.address().port}`;
    const headers = [{ name: 'Authorization', value: 'Bearer failure-test' }];
    const settings = {
        url: '', headers: [], tlsVerify: true,
        apps: ['capture-app', 'reject', 'disconnect'].map(id => ({ id, url: `${origin}/${id}`, headers })),
    };
    const setMode = mode => fs.writeFile(path.join(directory, 'settings.json'),
        JSON.stringify({ upload: { ...settings, mode } }));
    await setMode(1);
    app = spawn(process.execPath, ['app.js', '--port', '18082'], {
        cwd: '/root', env: { ...process.env, EDGEEYE_SETTINGS_DIR: directory },
        stdio: ['ignore', 'pipe', 'pipe'],
    });
    app.stdout.on('data', data => { stdout += data; });
    app.stderr.on('data', data => { stderr += data; });
    await until(() => stdout.includes('started on port 18082'), 'streamer failed to start');

    const report = (category, sub_code, description, system_voltage) => ({
        failure: { category, sub_code, description }, system_voltage,
    });
    const encoding = report(1, 35, 'JPEG or video encoding', 12);
    const busy = report(2, 2, 'Busy', 0);
    const unknown = report(240, 0, 'Unknown failure code', 0.001);
    const publish = (app_id, data) => client.publish(`EdgeEye:updated:${eui}`,
        'failure:' + JSON.stringify({ app_id, data }));
    const expected = (id, data) => ({
        method: 'POST', url: `/${id}`, authorization: 'Bearer failure-test',
        contentType: 'application/json', body: { deviceId: eui, data },
    });

    await publish('capture-app', encoding);
    await publish('capture-app', encoding);
    await until(() => uploads.length >= 2, 'duplicate receipts did not both upload');
    assert.deepEqual(uploads, [expected('capture-app', encoding), expected('capture-app', encoding)]);

    await setMode(2);
    await publish('capture-app', busy);
    await until(() => uploads.length >= 3, 'Busy upload missing');
    assert.deepEqual(uploads[2], expected('capture-app', busy));

    await setMode(3);
    await publish('capture-app', unknown);
    await until(() => uploads.length >= 4, 'unknown code upload missing');
    assert.deepEqual(uploads[3], expected('capture-app', unknown));

    await publish('without-url', unknown);
    await publish('reject', encoding);
    await publish('disconnect', encoding);
    await until(() => stderr.includes('Failure report upload failed (503)') &&
        stderr.includes('Failure report upload fetch failed'), 'HTTP errors were not logged to stderr');
    await delay(300);
    assert.deepEqual(uploads.slice(4).sort((a, b) => a.url.localeCompare(b.url)),
        [expected('disconnect', encoding), expected('reject', encoding)]);
    assert.equal(stderr.match(/Failure report upload failed \(503\)/g)?.length, 1);
    assert.equal(stderr.match(/Failure report upload fetch failed/g)?.length, 1);
    console.log('Failure report uploads passed: app routing, modes 1/2/3, duplicates, Busy, unknown codes and stderr');
} finally {
    if (app && app.exitCode === null && app.signalCode === null) {
        const exited = once(app, 'exit');
        app.kill('SIGTERM');
        await exited;
    }
    if (client.isOpen) await client.quit();
    await new Promise(resolve => server.close(resolve));
    await fs.rm(directory, { recursive: true, force: true });
}
