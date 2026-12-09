// Run in the streamer image against a dedicated disposable Redis.
import assert from 'node:assert/strict';
import http from 'node:http';
import { spawn, execFileSync } from 'node:child_process';
import redis from 'redis';

assert.ok(process.env.REDIS_URL, 'A dedicated test Redis is required');
const client = redis.createClient({ url: process.env.REDIS_URL });
client.on('error', () => {});
const uploads = [];
const server = http.createServer(async (req, res) => {
    try {
        const chunks = [];
        for await (const chunk of req) chunks.push(chunk);
        const body = Buffer.concat(chunks);
        if (req.headers['content-type'].startsWith('application/json')) {
            uploads.push({ kind: 'metadata', ...JSON.parse(body) });
        } else {
            const request = new Request('http://localhost/', { method: 'POST', headers: req.headers, body });
            const form = await request.formData();
            uploads.push({ kind: 'video', deviceId: form.get('deviceId'),
                data: JSON.parse(form.get('data')),
                video: Buffer.from(await form.get('video').arrayBuffer()),
                thumbnail: form.get('video_thumbnail') });
        }
        res.end('ok');
    } catch (error) { res.writeHead(500).end(String(error)); }
});
let app;
let logs = '';
async function until(check, message) {
    const deadline = Date.now() + 10000;
    while (Date.now() < deadline) {
        if (await check()) return;
        await new Promise(resolve => setTimeout(resolve, 25));
    }
    throw new Error(message + '\n' + logs);
}
async function stop() {
    if (app && app.exitCode === null) {
        app.kill('SIGTERM');
        await new Promise(resolve => app.once('exit', resolve));
    }
    app = null;
}
try {
    await client.connect();
    await new Promise(resolve => server.listen(18083, '127.0.0.1', resolve));
    const video = execFileSync('ffmpeg', ['-v', 'error', '-f', 'lavfi', '-i', 'color=c=navy:s=64x64:r=5',
        '-t', '0.4', '-c:v', 'mpeg4', '-q:v', '4', '-movflags', 'frag_keyframe+empty_moov', '-f', 'mp4', 'pipe:1']);
    const det = [{ x: 0.2, y: 0.3, w: 0.1, h: 0.2, class: 7, score: 0.9 }];
    for (const mode of [1, 2, 3]) {
        uploads.length = 0;
        logs = '';
        const eui = '123456789abcdef' + mode;
        const base = `ImageToRtsp:${eui}`;
        const time = '2026-11-14T01:00:00Z';
        await client.multi().set(`${base}:sense_time`, time).set(`${base}:app_id`, 'test')
            .set(`${base}:det`, JSON.stringify(det)).set(`${base}:ext_triggered`, '1').exec();
        app = spawn(process.execPath, ['app.js', '--port', '18082', '--redis', process.env.REDIS_URL,
            '--upload-url', 'http://127.0.0.1:18083/', '--det-upload-mode', String(mode)],
            { cwd: '/root', stdio: ['ignore', 'pipe', 'pipe'] });
        app.stdout.on('data', data => { logs += data; });
        app.stderr.on('data', data => { logs += data; });
        await until(async () => {
            try { return (await fetch('http://127.0.0.1:18082/')).ok; } catch { return false; }
        }, 'streamer failed to start');
        const publishMetadata = metadata => client.publish(`EdgeEye:updated:${eui}`,
            'metadata:' + JSON.stringify({ app_id: 'test', sense_time: time, ...metadata }));
        await publishMetadata({ det, ext_triggered: true });
        if (mode > 1) {
            await until(() => uploads.length === 1, 'early metadata upload missing');
            assert.deepEqual(uploads[0].data.det, det);
            assert.equal(uploads[0].data.ext_triggered, true);
        }
        const key = `${base}:video:1794262684`;
        await client.set(key, video);
        await client.set(`${key}:upload:ready`, JSON.stringify({ app_id: 'test', sense_time: time,
            det, system_voltage: 12, ext_triggered: true, video_bytes: video.length }));
        await client.publish(`EdgeEye:updated:${eui}`, 'video:1794262684');
        await until(() => uploads.length === (mode === 1 ? 1 : 2), 'video upload missing');
        const result = uploads.at(-1);
        assert.equal(result.kind, 'video');
        assert.equal(result.deviceId, eui);
        assert.deepEqual(result.video, video);
        assert.ok(result.thumbnail);
        assert.equal(result.data.ext_triggered, mode === 3 ? undefined : true);
        assert.equal(result.data.system_voltage, 12);
        assert.deepEqual(result.data.det, mode === 3 ? undefined : det);
        // A trigger alone follows the same mode, independent of stale Redis DET.
        const nextKey = `${base}:video:1794262685`;
        const before = uploads.length;
        await publishMetadata({ ext_triggered: true });
        if (mode > 1) {
            await until(() => uploads.length === before + 1, 'external trigger metadata upload missing');
            assert.equal(uploads.at(-1).kind, 'metadata');
            assert.deepEqual(uploads.at(-1).data, { ext_triggered: true });
        }
        await client.set(nextKey, video);
        await client.set(`${nextKey}:upload:ready`, JSON.stringify({ app_id: 'test', sense_time: time, ext_triggered: true }));
        await client.publish(`EdgeEye:updated:${eui}`, 'video:1794262685');
        await until(() => uploads.length === before + (mode === 1 ? 1 : 2), 'video without DET missing');
        assert.equal(uploads.at(-1).kind, 'video');
        assert.deepEqual(uploads.at(-1).data, mode === 3 ? {} : { ext_triggered: true });
        await stop();
    }
    console.log('Video metadata uploads passed: modes 1/2/3, DET and external triggers, intact MP4 and thumbnail');
} finally {
    await stop();
    if (client.isOpen) await client.quit();
    await new Promise(resolve => server.close(resolve));
}
