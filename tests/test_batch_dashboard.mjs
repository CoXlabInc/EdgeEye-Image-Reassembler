// Run in the streamer image against a dedicated disposable Redis.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { setTimeout as delay } from 'node:timers/promises';
import redis from 'redis';

assert.ok(process.env.REDIS_URL, 'A dedicated test Redis is required');
const client = redis.createClient({ url: process.env.REDIS_URL });
const port = 18084;
const base = `http://127.0.0.1:${port}`;
let app;
let stdout = '';
let stderr = '';
let controller;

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
    app = spawn(process.execPath, ['app.js', '--port', String(port)], {
        cwd: '/root', env: { ...process.env }, stdio: ['ignore', 'pipe', 'pipe'],
    });
    app.stdout.on('data', data => { stdout += data; });
    app.stderr.on('data', data => { stderr += data; });
    await until(() => stdout.includes(`started on port ${port}`), 'streamer failed to start');

    const empty = await (await fetch(base + '/')).text();
    assert.match(empty, /<h2>LoRaWAN Image Reassembly Status<\/h2>/);
    assert.match(empty, /<h2>HaLow Image Batch Upload Status<\/h2>/);
    assert.match(empty, /No batch uploads/);

    const now = Math.floor(Date.now() / 1000);
    const devices = [
        {
            dev_eui: '0011223344556677', pending_count: 2, pending_bytes: 1024,
            oldest: now - 30, priority: 3, received: now - 5, grant_id: 123,
            grant_issued: now - 5, grant_expires: now + 315, result: null, status: 'uploading',
        },
        {
            dev_eui: '8899aabbccddeeff', pending_count: 1, pending_bytes: 2048,
            oldest: now - 10, priority: 0, received: now - 2, grant_id: null,
            grant_issued: null, grant_expires: null, result: null, status: 'waiting',
        },
    ];
    await client.set('EdgeEye:batch:status', JSON.stringify({ devices }));
    const rendered = await (await fetch(base + '/')).text();
    assert.match(rendered, /HaLow Image Batch Upload Status/);
    assert.match(rendered, /0011223344556677/);
    assert.match(rendered, /1,024/);
    assert.match(rendered, /2,048/);
    assert.match(rendered, /Uploading/);
    assert.match(rendered, /Waiting/);

    controller = new AbortController();
    const stream = await fetch(base + '/stream', { signal: controller.signal });
    assert.equal(stream.status, 200);
    const reader = stream.body.getReader();
    const decoder = new TextDecoder();
    let buffer = '';
    async function readUntil(pattern) {
        const deadline = Date.now() + 5000;
        while (Date.now() < deadline) {
            const chunk = await Promise.race([reader.read(), delay(1000).then(() => null)]);
            if (!chunk) continue;
            if (chunk.done) break;
            buffer += decoder.decode(chunk.value, { stream: true });
            if (pattern.test(buffer)) return;
        }
        assert.fail(`SSE update missing\n${buffer}\n${stdout}\n${stderr}`);
    }
    await readUntil(/"batchHtml"/);

    const completed = devices.map(device => device.dev_eui === '0011223344556677'
        ? { ...device, status: 'completed', result: 0 } : device);
    await client.set('EdgeEye:batch:status', JSON.stringify({ devices: completed }));
    await client.publish('EdgeEye:updated:batch', 'batch');
    buffer = '';
    await readUntil(/Completed/);

    console.log('Batch dashboard passed: SSR table, status rendering and SSE updates');
} finally {
    controller?.abort();
    if (app && app.exitCode === null && app.signalCode === null) {
        const exited = once(app, 'exit');
        app.kill('SIGTERM');
        await exited;
    }
    if (client.isOpen) {
        await client.del('EdgeEye:batch:status');
        await client.quit();
    }
}
