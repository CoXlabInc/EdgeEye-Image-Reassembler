// Run inside the streamer image with an isolated Redis (see README).
import assert from 'node:assert/strict';
import http from 'node:http';
import { spawn, execFileSync } from 'node:child_process';
import redis from 'redis';
import sharp from 'sharp';

const redisUrl = process.env.REDIS_URL;
assert.ok(redisUrl, 'REDIS_URL must point to an isolated test Redis');
const client = redis.createClient({ url: redisUrl });
client.on('error', () => {});
const uploads = [];
const uploadServer = http.createServer(async (req, res) => {
    try {
        const chunks = [];
        for await (const chunk of req) chunks.push(chunk);
        const body = Buffer.concat(chunks);
        if (req.headers['content-type'].startsWith('application/json')) {
            uploads.push({ kind: 'metadata', ...JSON.parse(body.toString()) });
        } else {
            const request = new Request('http://localhost/upload', { method: 'POST', headers: req.headers, body });
            const form = await request.formData();
            const snap = form.get('snap');
            if (snap) {
                const jpeg = await sharp(Buffer.from(await snap.arrayBuffer())).metadata();
                uploads.push({ kind: 'snap', data: JSON.parse(form.get('data')), jpeg });
            } else {
                const video = Buffer.from(await form.get('video').arrayBuffer());
                const thumbnail = form.get('video_thumbnail');
                const jpeg = thumbnail ? await sharp(Buffer.from(await thumbnail.arrayBuffer())).metadata() : null;
                uploads.push({ kind: 'video', data: JSON.parse(form.get('data')), video, jpeg });
            }
        }
        res.end('ok');
    } catch (error) {
        console.error(error);
        res.writeHead(500).end(String(error));
    }
});
let app;
let stream;
let logs = '';
async function until(test, message) {
    const deadline = Date.now() + 10000;
    while (Date.now() < deadline) {
        if (await test()) return;
        await new Promise(resolve => setTimeout(resolve, 25));
    }
    throw new Error(message + '\n' + logs);
}
try {
    await client.connect();
    await new Promise(resolve => uploadServer.listen(18081, '127.0.0.1', resolve));
    const eui = '0123456789abcdef';
    const base = `ImageToRtsp:${eui}`;
    const orientation = { roll: -36.23, pitch: 0, heading: null };
    const jpeg = await sharp({ create: { width: 320, height: 240, channels: 3, background: 'navy' } }).jpeg().toBuffer();
    const det = [{ x: 0.5, y: 0.5, w: 0.2, h: 0.2, class: 7, score: 0.9 }];
    const timestamp = '2026-11-10T01:00:00Z';
    await client.multi()
        .set(`${base}:sense_time`, timestamp)
        .set(`${base}:sense_time:last`, timestamp)
        .set(`${base}:app_id`, 'test')
        .set(`${base}:ext_triggered`, '1')
        .set(`${base}:orientation`, JSON.stringify(orientation))
        .set(`${base}:orientation:last`, JSON.stringify(orientation))
        .set(`${base}:det`, JSON.stringify(det))
        .set(`${base}:det:last`, JSON.stringify(det))
        .set(`${base}:image`, jpeg)
        .set(`${base}:image:last`, jpeg)
        .exec();
    app = spawn(process.execPath, ['--experimental-json-modules', 'app.js',
        '--port', '18080', '--redis', redisUrl, '--upload-url', 'http://127.0.0.1:18081/upload',
        '--det-upload-mode', '3', '--upload-overlay', 'none'], { cwd: '/root', stdio: ['ignore', 'pipe', 'pipe'] });
    app.stdout.on('data', data => { logs += data; });
    app.stderr.on('data', data => { logs += data; });
    await until(async () => {
        try { return (await fetch('http://127.0.0.1:18080/')).ok; } catch { return false; }
    }, 'streamer did not start');
    const html = await (await fetch('http://127.0.0.1:18080/')).text();
    assert.doesNotMatch(html, /<th>(Roll|Pitch|Heading)<\/th>/);
    assert.match(html, /data-device="0123456789abcdef">Metadata<\/button>/);
    const metadataUrl = `http://127.0.0.1:18080/${eui}/metadata`;
    const legacyMetadata = await (await fetch(metadataUrl)).json();
    assert.deepEqual(legacyMetadata.current.orientation, orientation);
    assert.deepEqual(legacyMetadata.current.det, det);
    assert.deepEqual(legacyMetadata.last_snap.orientation, orientation);
    assert.equal(legacyMetadata.last_video, null);
    assert.equal((await fetch(metadataUrl, { method: 'POST' })).status, 405);
    assert.equal((await fetch('http://127.0.0.1:18080/fedcba9876543210/metadata')).status, 404);
    const epoch = 1794262684;
    await client.set(`PP:EdgeEye:active_epoch:${eui}`, String(epoch));
    await client.set(`PP:EdgeEye:state:${eui}:${epoch}`, JSON.stringify({
        app_id: 'test', f_port: 1, sense_time: timestamp, system_voltage: 3.3,
        orientation, det, ext_triggered: true, received: 400, reassembled_bytes: 300,
        total_size: jpeg.length, per_session: { s0: 1 }, meta: [{}],
    }));
    const inProgress = await (await fetch(metadataUrl)).json();
    assert.equal(inProgress.current.system_voltage, 3.3);
    assert.equal(inProgress.current.reassembled_bytes, 300);
    assert.deepEqual(inProgress.current.per_session, { s0: 1 });
    const sseAbort = new AbortController();
    const sse = await fetch('http://127.0.0.1:18080/stream', { signal: sseAbort.signal });
    const reader = sse.body.getReader();
    let text = '';
    while (!text.includes('data: ')) text += new TextDecoder().decode((await reader.read()).value);
    assert.match(text, /Metadata/);
    assert.doesNotMatch(text, /-36\.23°/);
    sseAbort.abort();
    // An active viewer must not duplicate the metadata upload.
    stream = http.get(`http://127.0.0.1:18080/${eui}`, response => response.resume());
    stream.on('error', () => {});
    await until(async () => {
        const reply = await client.sendCommand(['PUBSUB', 'NUMSUB', `EdgeEye:updated:${eui}`]);
        return Number(reply[1]) > 0;
    }, 'image viewer did not subscribe');
    const publishMetadata = metadata => client.publish(`EdgeEye:updated:${eui}`,
        'metadata:' + JSON.stringify({ app_id: 'test', sense_time: timestamp, ...metadata }));
    await publishMetadata({ orientation, ext_triggered: true });
    await until(() => uploads.length === 1, 'external trigger metadata upload missing');
    assert.equal(uploads[0].kind, 'metadata');
    assert.deepEqual(uploads[0].data.orientation, orientation);
    assert.equal(uploads[0].data.ext_triggered, true);
    assert.equal(uploads[0].data.det, undefined);
    const snapOrientation = { roll: 0, pitch: -1.25, heading: 359.99 };
    const snap = { app_id: 'test', sense_time: timestamp, system_voltage: 3.3, orientation: snapOrientation,
        ext_triggered: true, image_bytes: jpeg.length, transfer_sec: 1.2, bytes_per_sec: 200 };
    await client.set(`${base}:upload:ready`, JSON.stringify(snap));
    const snapSnapshot = { ...snap, reassembly_id: epoch, f_port: 1 };
    await client.set(`${base}:metadata:snap`, JSON.stringify(snapSnapshot));
    await client.del(`PP:EdgeEye:state:${eui}:${epoch}`);
    await client.publish(`EdgeEye:updated:${eui}`, 'updated');
    await until(() => uploads.length === 2, 'snap upload missing');
    assert.equal(uploads[1].kind, 'snap');
    assert.deepEqual(uploads[1].data.orientation, snapOrientation);
    assert.equal(uploads[1].data.system_voltage, 3.3);
    assert.equal(uploads[1].data.ext_triggered, undefined);
    assert.equal(uploads[1].data.det, undefined);
    assert.equal(uploads[1].jpeg.width, 320);
    assert.equal(uploads[1].jpeg.height, 240);
    assert.equal(await client.exists(`${base}:upload:ready`), 0);
    const afterUpload = await (await fetch(metadataUrl)).json();
    assert.equal(afterUpload.current, null);
    assert.deepEqual(afterUpload.last_snap, snapSnapshot);
    await client.del(`${base}:orientation`);
    await client.set(`${base}:upload:ready`, JSON.stringify({ app_id: 'test', sense_time: timestamp, orientation: null, ext_triggered: false }));
    await client.publish(`EdgeEye:updated:${eui}`, 'updated');
    await until(() => uploads.length === 3, 'legacy snap upload missing');
    assert.equal(uploads[2].data.orientation, undefined);
    assert.equal(uploads[2].data.ext_triggered, false);
    stream.destroy();
    stream = null;
    await until(async () => {
        const reply = await client.sendCommand(['PUBSUB', 'NUMSUB', `EdgeEye:updated:${eui}`]);
        return Number(reply[1]) === 0;
    }, 'image viewer did not unsubscribe');
    // A normal DET must explicitly upload false, not omit it as a falsy value.
    await publishMetadata({ det, ext_triggered: false });
    await until(() => uploads.length === 4, 'normal detection upload missing');
    assert.equal(uploads[3].data.ext_triggered, false);
    const video = execFileSync('ffmpeg', ['-v', 'error', '-f', 'lavfi', '-i', 'color=c=navy:s=64x64:r=5',
        '-t', '0.4', '-c:v', 'mpeg4', '-q:v', '4', '-movflags', 'frag_keyframe+empty_moov', '-f', 'mp4', 'pipe:1']);
    for (const triggered of [false, true]) {
        const epoch = triggered ? '1794262685' : '1794262684';
        const key = `${base}:video:${epoch}`;
        const before = uploads.length;
        await client.set(key, video);
        await client.set(`${key}:upload:ready`, JSON.stringify({ app_id: 'test', sense_time: timestamp,
            system_voltage: 3.3, ext_triggered: triggered, video_bytes: video.length }));
        await client.publish(`EdgeEye:updated:${eui}`, `video:${epoch}`);
        await until(() => uploads.length === before + 1, 'video upload missing');
        const result = uploads.at(-1);
        assert.equal(result.kind, 'video');
        assert.equal(result.data.ext_triggered, triggered ? undefined : false);
        assert.deepEqual(result.video, video);
        assert.equal(result.jpeg.width, 64);
    }
    const videoOnly = 'fedcba9876543210';
    const videoSnapshot = { f_port: 6, reassembly_id: epoch, sense_time: timestamp, ext_triggered: false,
        app_id: 'test', system_voltage: 3.3, video_bytes: video.length, det };
    await client.set(`ImageToRtsp:${videoOnly}:sense_time:video`, timestamp);
    await client.set(`ImageToRtsp:${videoOnly}:metadata:video`, JSON.stringify(videoSnapshot));
    const videoMetadata = await (await fetch(`http://127.0.0.1:18080/${videoOnly}/metadata`)).json();
    assert.deepEqual(videoMetadata.last_video, videoSnapshot);
    assert.equal(videoMetadata.last_snap, null);
    const dashboard = await (await fetch('http://127.0.0.1:18080/')).text();
    assert.match(dashboard, /data-device="fedcba9876543210">Metadata<\/button>/);
    assert.doesNotMatch(dashboard, /data-url="\/fedcba9876543210/);
    console.log('Dashboard/SSE metadata and external-trigger true/false DET/Snap/Video uploads passed');
} finally {
    stream?.destroy();
    if (app && app.exitCode === null) {
        app.kill('SIGTERM');
        await new Promise(resolve => app.once('exit', resolve));
    }
    if (client.isOpen) await client.quit();
    await new Promise(resolve => uploadServer.close(resolve));
}
