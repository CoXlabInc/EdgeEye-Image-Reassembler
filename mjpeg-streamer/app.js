// -*- mode: js; js-indent-level: 4; indent-tabs-mode:nil; -*-

import os from 'os';
import http from 'http';
import fs from 'fs/promises';
import path from 'path';
import { execFile } from 'child_process';
import { promisify } from 'util';
import sharp from 'sharp';

import { Command } from 'commander';
const program = new Command();

import redis from 'redis';
import { Agent } from 'undici';
import pjson from './package.json' with { type: 'json' }

program
    .version(pjson.version)
    .description(pjson.description)
    .option('-r --redis <URL>', 'Redis URL (default redis://localhost)')
    .option('-p --port <n>', 'port number (default 8080)', parseInt)
    .option('-u --upload-url <URL>', 'Upload URL for composed images')
    .option('-H --upload-headers <JSON>', 'JSON string of HTTP headers for upload')
    .option('-M --det-upload-mode <n>', 'Detection and external trigger upload mode (1=with media, 2=early and with media, 3=early only)', parseInt)
    .option('-O --upload-overlay <items>', 'Upload snap overlay (comma-separated: timestamp,bbox,none)')
    .option('-s --save-dir <path>', 'Save directory for completed images (default empty = disabled)')
    .option('-v --version', 'show version')
    .parse(process.argv);

const redisUrl = program.opts().redis || process.env.REDIS_URL || 'redis://localhost';
const port = program.opts().port || 8080;
const uploadUrl = program.opts().uploadUrl || process.env.UPLOAD_URL || '';
const uploadHeaders = program.opts().uploadHeaders || process.env.UPLOAD_HEADERS || '';
const insecureUploadDispatcher = new Agent({ connect: { rejectUnauthorized: false } });
const detUploadMode = program.opts().detUploadMode || parseInt(process.env.DET_UPLOAD_MODE) || 2;
const uploadOverlayStr = program.opts().uploadOverlay || process.env.UPLOAD_OVERLAY || 'timestamp,bbox';
const overlayParts = uploadOverlayStr.toLowerCase().split(',').map(s => s.trim());
const uploadOverlay = {
    timestamp: overlayParts.includes('timestamp'),
    bbox: overlayParts.includes('bbox') || overlayParts.includes('det'),
};
const saveDir = program.opts().saveDir || process.env.SAVE_DIR || '';
const appUploadConfigs = process.env.APP_UPLOAD ? JSON.parse(process.env.APP_UPLOAD) : {};
const settingsDirectory = process.env.EDGEEYE_SETTINGS_DIR;
const workerReady = process.env.EDGEEYE_WORKER_READY;
const workerProbe = process.env.EDGEEYE_WORKER_PROBE === '1';

let reportedWorkerState;
async function reportWorker(state) {
    if (!workerReady || reportedWorkerState === state) return;
    reportedWorkerState = state;
    await fs.writeFile(workerReady + '.tmp', state, { mode: 0o600 });
    await fs.rename(workerReady + '.tmp', workerReady);
}

async function getUploadConfig(appId) {
    if (settingsDirectory) {
        const { upload } = JSON.parse(await fs.readFile(path.join(settingsDirectory, 'settings.json'), 'utf8'));
        const app = upload.apps.find(record => record.id === appId);
        return {
            url: app?.url || upload.url,
            headers: Object.fromEntries((app?.headers ?? upload.headers).map(({ name, value }) => [name, value])),
            dir: app?.saveDir || upload.saveDir,
            mode: upload.mode, tlsVerify: upload.tlsVerify,
            overlay: { timestamp: upload.timestamp, bbox: upload.bbox },
        };
    }

    const app = appId && Object.hasOwn(appUploadConfigs, appId) ? appUploadConfigs[appId] : null;
    return {
        url: app?.url || uploadUrl,
        headers: app?.headers ?? uploadHeaders,
        dir: app?.save_dir || saveDir,
        mode: detUploadMode, tlsVerify: process.env.UPLOAD_TLS_VERIFY !== 'false', overlay: uploadOverlay,
    };
}

function uploadRequestHeaders(headers) {
    return new Headers(typeof headers === 'string' ? JSON.parse(headers || '{}') : headers);
}

async function prepareSaveDirectory(dir) {
    if (!settingsDirectory || path.isAbsolute(dir)) {
        await fs.mkdir(dir, { recursive: true });
        return dir;
    }
    let directory = process.env.EDGEEYE_MEDIA_DIR || '/data/media';
    if (dir === '.') return directory;
    for (const part of dir.split('/')) {
        if (!part || part === '.' || part === '..') throw new Error('Invalid save folder');
        directory = path.join(directory, part);
        await fs.mkdir(directory).catch(error => {
            if (error.code !== 'EEXIST') throw error;
        });
        if (!(await fs.lstat(directory)).isDirectory()) throw new Error('Invalid save folder');
    }
    return directory;
}
const boundaryID = "boundary_id";
const HEX16_RE = /^[a-f0-9]{16}$/;

// Fetch errors can echo the complete URL. Keep structured diagnostics and only
// include fixed messages that cannot contain configuration values.
const safeFetchMessages = new Set([
    'fetch failed',
    'bad port',
    'unknown scheme',
    'URL scheme must be a HTTP(S) scheme',
    'redirect count exceeded',
    'unexpected redirect',
    'proxy authentication required',
    'other side closed',
]);

// Primary Redis client for data fetching
var redisClient = redis.createClient({
    url: redisUrl,
    socket: workerProbe ? { connectTimeout: 8000, reconnectStrategy: false } : undefined,
});
redisClient.on('error', error => console.error('Redis error:', error.code || error.name));

try {
    await redisClient.connect();
    console.log('Redis connected');
} catch(error) {
    console.error('Redis connect fail');
    console.error(error.code || error.name);
    process.exit(1);
}

// Uploads run independently of MJPEG viewers.
const globalSub = redisClient.duplicate();
globalSub.on('error', error => console.error('Redis subscriber error:', error.code || error.name));
await globalSub.connect();
if (workerProbe) {
    await redisClient.ping();
    await globalSub.pSubscribe('EdgeEye:updated:*', () => {});
    await reportWorker('ready');
    await Promise.all([redisClient.disconnect(), globalSub.disconnect()]);
    process.exit(0);
}
await globalSub.pSubscribe('EdgeEye:updated:*', async (message, channel) => {
    const device = channel.replace('EdgeEye:updated:', '');
    if (message.startsWith('metadata:')) {
        try {
            await postCaptureMetadata(device, JSON.parse(message.slice('metadata:'.length)));
        } catch (error) {
            console.error(`[${device}] Early metadata upload failed: ${error.message}`);
        }
    } else if (message.startsWith('failure:')) {
        try {
            await postFailureReport(device, JSON.parse(message.slice('failure:'.length)));
        } catch (error) {
            console.error(`[${device}] Failure report upload failed: ${error.message}`);
        }
    } else if (/^video:\d+$/.test(message)) {
        doUploadVideo(device, message.slice(6)).catch(e =>
            console.error(`[${device}] Video handling failed: ${e.message}`));
    } else if (message === 'updated') {
        doUpload(device).catch(error => console.error(`[${device}] Snap handling failed: ${error.message}`));
    }
});

function buildComposites(metadata, timestampStr, detections, overlay = { timestamp: true, bbox: true }) {
    const composites = [];
    if (overlay.timestamp) {
        const fontSize = Math.max(10, Math.floor(metadata.height * 0.09));
        const timestampSvg = `<svg width="${metadata.width}" height="${fontSize + 8}" xmlns="http://www.w3.org/2000/svg">
<text x="2" y="${fontSize}" fill="white" font-size="${fontSize}" font-family="monospace" stroke="black" stroke-width="0.5">${timestampStr}</text>
</svg>`;
        composites.push({
            input: Buffer.from(timestampSvg),
            top: 0,
            left: 0
        });
    }
    if (overlay.bbox && detections && detections.length > 0) {
        const colors = ["#00ff00", "#ff0000", "#00ffff", "#ffff00", "#ff00ff", "#0000ff", "#ffffff"];
        let svgParts = [`<svg width="${metadata.width}" height="${metadata.height}" xmlns="http://www.w3.org/2000/svg">`];
        for (let k = 0; k < detections.length; k++) {
            const d = detections[k];
            const px = d.x * metadata.width;
            const py = d.y * metadata.height;
            const pw = d.w * metadata.width;
            const ph = d.h * metadata.height;
            const color = colors[k % colors.length];
            const scorePct = Math.round(d.score * 100);
            svgParts.push(`<rect x="${px - pw/2}" y="${py - ph/2}" width="${pw}" height="${ph}" stroke="${color}" stroke-width="2" fill="none"/>`);
            svgParts.push(`<text x="${px - pw/2 + 2}" y="${py - ph/2 - 4}" fill="${color}" font-size="13" font-family="monospace">${d.class}(${scorePct}%)</text>`);
        }
        svgParts.push('</svg>');
        composites.push({
            input: Buffer.from(svgParts.join('')),
            top: 0,
            left: 0
        });
    }
    return composites;
}

// True once a JPEG holds everything up to its first scan (SOS). Before that, as at the start of
// an image still being received, there is nothing to draw and decoding it only fails.
function jpegHeaderComplete(buf) {
    if (buf.length < 4 || buf[0] !== 0xFF || buf[1] !== 0xD8) return false;
    let i = 2;
    while (i + 4 <= buf.length) {
        if (buf[i] !== 0xFF) return false;
        const marker = buf[i + 1];
        if (marker === 0xFF) { i++; continue; }  // fill byte before a marker
        const len = buf.readUInt16BE(i + 2);
        if (marker === 0xDA) return i + 2 + len <= buf.length;
        i += 2 + len;
    }
    return false;
}

async function fetchAndSendImage(res, bufferKey, timestampKey, mjpeg, detKey) {
    if (res.writableEnded) return;

    let buffer = await redisClient.GET(redis.commandOptions({ returnBuffers: true }), bufferKey);
    
    if (!buffer || buffer.length === 0) {
        buffer = await redisClient.GET(redis.commandOptions({ returnBuffers: true }), bufferKey + ':last');
    } else if (!jpegHeaderComplete(buffer)) {
        // The image being received has not got past its header yet. A live stream keeps its
        // current frame; a single request gets the last complete image instead.
        if (mjpeg) return 0;
        buffer = await redisClient.GET(redis.commandOptions({ returnBuffers: true }), bufferKey + ':last');
        timestampKey += ':last';
        if (detKey) detKey += ':last';
    }

    if (buffer && buffer.length > 0) {
        try {
            let image = sharp(buffer, { failOn: 'none' });
            const metadata = await image.metadata();
            
            let rawTimestamp = await redisClient.GET(timestampKey);
            let timestampStr = "Unknown";
            if (rawTimestamp) {
                const date = new Date(rawTimestamp);
                timestampStr = date.toLocaleString('sv-SE', { timeZone: Intl.DateTimeFormat().resolvedOptions().timeZone });
            }

            let detections = null;
            if (detKey) {
                let rawDet = await redisClient.GET(detKey);
                if (rawDet) detections = JSON.parse(rawDet);
            }

            const composites = buildComposites(metadata, timestampStr, detections);
            const processedBuffer = await image.composite(composites).jpeg().toBuffer();

            if (mjpeg) {
                res.write('Content-Type: image/jpeg\r\n');
                res.write(`Content-Length: ${processedBuffer.length}\r\n\r\n`);
                res.write(processedBuffer, 'binary');
                res.write('\r\n--' + boundaryID + '\r\n');
                return processedBuffer.length;
            } else {
                res.writeHead(200, { 'Content-Type': 'image/jpeg' });
                res.end(processedBuffer, 'binary');
                return processedBuffer.length;
            }
        } catch (e) {
            console.error(`Image processing error: ${e.message}`);
        }
    }
    return 0;
}

function appendCaptureMetadata(data, meta, includeEarlyMetadata) {
    if (includeEarlyMetadata && meta.det) data.det = meta.det;
    if (typeof meta.ext_triggered === 'boolean' && (includeEarlyMetadata || !meta.ext_triggered)) {
        data.ext_triggered = meta.ext_triggered;
    }
}

function describeFetchError(error) {
    const { name, message, code, errno, syscall, hostname, address, port, socket, cause, errors } = error;
    const details = { name, code, errno, syscall, hostname, address, port };
    if (safeFetchMessages.has(message)) details.message = message;
    if (socket) {
        const { remoteAddress, remotePort, bytesWritten, bytesRead } = socket;
        details.socket = { remoteAddress, remotePort, bytesWritten, bytesRead };
    }
    if (cause instanceof Error) details.cause = describeFetchError(cause);
    if (Array.isArray(errors)) details.errors = errors.map(describeFetchError);
    return details;
}

async function fetchUpload(device, kind, url, options, tlsVerify) {
    const started = performance.now();
    try {
        return await fetch(url, { ...options, dispatcher: tlsVerify ? undefined : insecureUploadDispatcher });
    } catch (error) {
        const target = typeof url === 'string' && URL.canParse(url) ? new URL(url) : null;
        const details = {
            method: options.method,
            origin: target?.origin,
            elapsed_ms: Math.round(performance.now() - started),
            tls_verify: tlsVerify,
            error: describeFetchError(error),
        };
        if (!target) details.url_error = 'Invalid URL';
        else if (target.username || target.password) details.url_error = 'URL contains credentials';
        console.error(`[${device}] ${kind} upload fetch failed: ${JSON.stringify(details)}`);
        return null;
    }
}

async function postFailureReport(device, report) {
    const { url, headers, tlsVerify } = await getUploadConfig(report.app_id);
    if (!url) return;

    const requestHeaders = uploadRequestHeaders(headers);
    requestHeaders.set('Content-Type', 'application/json');
    const body = JSON.stringify({ deviceId: device, data: report.data });
    const resp = await fetchUpload(device, 'Failure report', url,
        { method: 'POST', headers: requestHeaders, body }, tlsVerify);
    if (!resp) return;
    if (!resp.ok) console.error(`[${device}] Failure report upload failed (${resp.status})`);
    await resp.body?.cancel().catch(() => {});
}

async function postCaptureMetadata(device, meta) {
    const { url, headers, mode, tlsVerify } = await getUploadConfig(meta.app_id);
    if (!url || mode < 2) return;
    const body = { deviceId: device };

    appendTimestamp(body, device, meta.sense_time);

    const dataPayload = {};
    if (meta.orientation) dataPayload.orientation = meta.orientation;
    appendCaptureMetadata(dataPayload, meta, true);
    body.data = dataPayload;

    console.log(`[${device}] Early metadata body: ${JSON.stringify(body)}`);

    const requestHeaders = uploadRequestHeaders(headers);
    requestHeaders.set('Content-Type', 'application/json');
    const resp = await fetchUpload(device, 'Early metadata', url,
        { method: 'POST', headers: requestHeaders, body: JSON.stringify(body) }, tlsVerify);
    if (!resp) return;
    if (resp.ok) {
        console.log(`[${device}] Early metadata uploaded`);
    } else {
        const text = await resp.text();
        console.error(`[${device}] Early metadata upload failed (${resp.status}): ${text}`);
    }
}

function appendTimestamp(target, device, senseTime) {
    try {
        const st = new Date(senseTime);
        if (st instanceof Date && !isNaN(st)) {
            if (st.getFullYear() >= 2020) {
                if (typeof target.append === 'function') {
                    target.append('_timestamp', senseTime);  // FormData
                } else {
                    target._timestamp = senseTime;  // plain object
                }
            } else {
                console.log(`[${device}] Skipping _timestamp: year ${st.getFullYear()} is too far in the past`);
            }
        } else {
            console.log(`[${device}] Skipping _timestamp: failed to parse '${senseTime}'`);
        }
    } catch (e) {
        console.log(`[${device}] Skipping _timestamp: ${e.message}`);
    }
}

async function postComposite(device, meta, senseTime, config) {
    const [jpegBuffer, detRaw] = await Promise.all([
        redisClient.GET(redis.commandOptions({ returnBuffers: true }), `ImageToRtsp:${device}:image:last`),
        redisClient.GET(`ImageToRtsp:${device}:det:last`),
    ]);
    if (!jpegBuffer) return;

    const { url, headers, mode, overlay, tlsVerify } = config;
    const includeEarlyMetadata = mode !== 3;
    const detections = includeEarlyMetadata && overlay.bbox && detRaw ? JSON.parse(detRaw) : null;

    const image = sharp(jpegBuffer, { failOn: 'none' });
    const metadata = await image.metadata();
    const date = new Date(senseTime);
    const timestampStr = date.toLocaleString('sv-SE', { timeZone: Intl.DateTimeFormat().resolvedOptions().timeZone });
    const composites = buildComposites(metadata, timestampStr, detections, overlay);
    const composed = await image.composite(composites).jpeg().toBuffer();

    const dataPayload = {};
    if (meta.system_voltage) dataPayload.system_voltage = meta.system_voltage;
    if (meta.orientation) dataPayload.orientation = meta.orientation;
    if (meta.transfer_sec) dataPayload.transfer_sec = meta.transfer_sec;
    if (meta.image_bytes) dataPayload.image_bytes = meta.image_bytes;
    if (meta.bytes_per_sec) dataPayload.bytes_per_sec = meta.bytes_per_sec;
    appendCaptureMetadata(dataPayload, meta, includeEarlyMetadata);

    const form = new FormData();
    form.append('snap', new Blob([composed]), 'image.jpg');
    form.append('deviceId', device);
    appendTimestamp(form, device, senseTime);
    form.append('data', JSON.stringify(dataPayload));
    console.log(`[${device}] Composite data payload: ${JSON.stringify({...dataPayload, _timestamp: senseTime})}`);

    const resp = await fetchUpload(device, 'Snap', url,
        { method: 'POST', headers: uploadRequestHeaders(headers), body: form }, tlsVerify);
    if (!resp) return;
    if (resp.ok) {
        console.log(`[${device}] Composite uploaded`);
    } else {
        const text = await resp.text();
        console.error(`[${device}] Composite upload failed (${resp.status}): ${text}`);
    }
}

async function saveImages(device, senseTime, hasDet, config) {
    if (!config.dir) return;
    const dir = await prepareSaveDirectory(config.dir);
    const jpegBuffer = await redisClient.GET(
        redis.commandOptions({ returnBuffers: true }),
        `ImageToRtsp:${device}:image:last`
    );
    if (!jpegBuffer) return;

    const ts = new Date(senseTime).toISOString().replace(/[:.]/g, '-');
    const filepath = path.join(dir, `${device}_${ts}_det.jpg`);

    if (hasDet && config.overlay.bbox) {
        const detRaw = await redisClient.GET(`ImageToRtsp:${device}:det:last`);
        const detections = detRaw ? JSON.parse(detRaw) : null;
        const image = sharp(jpegBuffer, { failOn: 'none' });
        const metadata = await image.metadata();
        const timestampStr = new Date(senseTime).toLocaleString('sv-SE', {
            timeZone: Intl.DateTimeFormat().resolvedOptions().timeZone
        });
        const composites = buildComposites(metadata, timestampStr, detections, config.overlay);
        const composed = await image.composite(composites).jpeg().toBuffer();
        await fs.writeFile(filepath, composed);
    } else {
        await fs.writeFile(filepath, jpegBuffer);
    }
    console.log(`[${device}] Saved ${filepath}`);
}

async function doUpload(device) {
    const metaRaw = await redisClient.getDel(`ImageToRtsp:${device}:upload:ready`);
    if (!metaRaw) return;
    const meta = JSON.parse(metaRaw);
    const appId = meta.app_id;
    const config = await getUploadConfig(appId);
    const senseTime = meta.sense_time || "Unknown";
    const hasDet = meta.det && meta.det.length > 0;
    console.log(`[${device}] Upload triggered (app=${appId}, mode=${config.mode})`);

    await saveImages(device, senseTime, hasDet, config).catch(e =>
        console.error(`[${device}] Save failed: ${e.message}`)
    );

    if (!config.url) return;

    try {
        await postComposite(device, meta, senseTime, config);
    } catch (e) {
        console.error(`[${device}] Upload error: ${e.message}`);
    }
}

const execFileAsync = promisify(execFile);

// First frame of the MP4 as a JPEG for IOTOWN's `{videoField}_thumbnail`, or null.
// ffmpeg reads a temp file since the moov box may follow the media data (no pipe).
async function makeVideoThumbnail(device, video) {
    let tmpDir;
    try {
        tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), 'edgeeye-'));
        const input = path.join(tmpDir, 'video.mp4');
        const output = path.join(tmpDir, 'thumbnail.jpg');
        await fs.writeFile(input, video);
        await execFileAsync('ffmpeg', [
            '-nostdin', '-hide_banner', '-loglevel', 'error',
            '-i', input, '-frames:v', '1', '-q:v', '4', '-update', '1', output,
        ], { timeout: 30000 });
        return await fs.readFile(output);
    } catch (e) {
        console.error(`[${device}] Video thumbnail failed, uploading without it: ${e.message}`);
        return null;
    } finally {
        if (tmpDir) await fs.rm(tmpDir, { recursive: true, force: true }).catch(() => {});
    }
}

async function doUploadVideo(device, epoch) {
    const videoKey = `ImageToRtsp:${device}:video:${epoch}`;
    const metaRaw = await redisClient.getDel(`${videoKey}:upload:ready`);
    if (!metaRaw) return;
    const meta = JSON.parse(metaRaw);
    const video = await redisClient.GET(redis.commandOptions({ returnBuffers: true }), videoKey);
    if (!video) return;
    const senseTime = meta.sense_time || 'Unknown';
    const { url, headers, mode, tlsVerify, dir: saveFolder } = await getUploadConfig(meta.app_id);
    if (saveFolder) {
        try {
            const dir = await prepareSaveDirectory(saveFolder);
            const ts = new Date(senseTime).toISOString().replace(/[:.]/g, '-');
            await fs.writeFile(path.join(dir, `${device}_${ts}_${epoch}.mp4`), video);
        } catch (e) {
            console.error(`[${device}] Video save failed: ${e.message}`);
        }
    }
    if (!url) return;
    const data = {};
    for (const key of ['system_voltage', 'transfer_sec', 'video_bytes', 'bytes_per_sec']) {
        if (meta[key] != null) data[key] = meta[key];
    }
    appendCaptureMetadata(data, meta, mode !== 3);
    const thumbnail = await makeVideoThumbnail(device, video);
    const form = new FormData();
    form.append('video', new Blob([video], { type: 'video/mp4' }), 'video.mp4');
    if (thumbnail) form.append('video_thumbnail', new Blob([thumbnail], { type: 'image/jpeg' }), 'video_thumbnail.jpg');
    form.append('deviceId', device);
    appendTimestamp(form, device, senseTime);
    form.append('data', JSON.stringify(data));
    const resp = await fetchUpload(device, 'Video', url,
        { method: 'POST', headers: uploadRequestHeaders(headers), body: form }, tlsVerify);
    if (!resp) return;
    if (!resp.ok) console.error(`[${device}] Video upload failed (${resp.status}): ${await resp.text()}`);
    else console.log(`[${device}] Video uploaded${thumbnail ? ' with thumbnail' : ''}`);
}

function readJson(value) {
    if (!value) return null;
    try {
        return JSON.parse(value);
    } catch {
        return null;
    }
}

function legacyCapture([sense_time, det, orientation, extTriggered]) {
    if ([sense_time, det, orientation, extTriggered].every(value => value === null)) return null;
    return {
        sense_time, det: readJson(det), orientation: readJson(orientation),
        ext_triggered: extTriggered === null ? null : extTriggered === '1',
    };
}

async function getDeviceMetadata(device) {
    const base = `ImageToRtsp:${device}`;
    const fields = ['metadata:snap', 'metadata:video', 'sense_time', 'det', 'orientation', 'ext_triggered',
        'sense_time:last', 'det:last', 'orientation:last', 'ext_triggered:last'];
    const [epoch, snap, video, ...legacy] = await redisClient.mGet([
        `PP:EdgeEye:active_epoch:${device}`, ...fields.map(field => `${base}:${field}`),
    ]);
    const state = epoch && readJson(await redisClient.get(`PP:EdgeEye:state:${device}:${epoch}`));
    const lastSnap = readJson(snap) || legacyCapture(legacy.slice(4));
    const lastVideo = readJson(video);
    const current = state ? {
        reassembly_id: Number(epoch), f_port: state.f_port ?? null,
        app_id: state.app_id ?? null, sense_time: state.sense_time ?? null,
        system_voltage: state.system_voltage ?? null, ext_triggered: state.ext_triggered ?? null,
        orientation: state.orientation ?? null, det: state.det ?? null,
        total_size: state.total_size, received: state.received,
        reassembled_bytes: state.reassembled_bytes ?? null, per_session: state.per_session ?? {},
        fragments_received: state.meta?.length ?? 0,
    } : (snap || video ? null : legacyCapture(legacy.slice(0, 4)));
    if (!current && !lastSnap && !lastVideo) return null;
    return { dev_eui: device, current, last_snap: lastSnap, last_video: lastVideo };
}

async function gatherDeviceData() {
    const deviceSet = new Set();
    let cursor = 0;
    do {
        const reply = await redisClient.SCAN(cursor, { MATCH: 'ImageToRtsp:*:sense_time*', TYPE: 'string' });
        cursor = reply.cursor;
        for (const key of reply.keys) {
            const m = key.match(/^ImageToRtsp:([a-f0-9]{16}):sense_time(?::video)?$/);
            if (m) deviceSet.add(m[1]);
        }
    } while (cursor !== 0);

    const rows = (await Promise.all([...deviceSet].map(async (devEui) => {
        const [snapTime, videoTime, hasImage, hasLast, activeEpoch] = await Promise.all([
            redisClient.GET(`ImageToRtsp:${devEui}:sense_time`),
            redisClient.GET(`ImageToRtsp:${devEui}:sense_time:video`),
            redisClient.EXISTS(`ImageToRtsp:${devEui}:image`),
            redisClient.EXISTS(`ImageToRtsp:${devEui}:image:last`),
            redisClient.GET(`PP:EdgeEye:active_epoch:${devEui}`),
        ]);

        let progress = null;
        if (activeEpoch) {
            const state = readJson(await redisClient.GET(`PP:EdgeEye:state:${devEui}:${activeEpoch}`));
            if (state?.total_size > 0) {
                const received = state.reassembled_bytes ?? state.received;
                progress = Math.min(100, Math.round((received / state.total_size) * 100));
            }
        }
        const senseTime = (videoTime || '') > (snapTime || '') ? videoTime : snapTime;
        return { devEui, senseTime, hasImage: !!hasImage, hasLast: !!hasLast, progress };
    }))).sort((a, b) => (b.senseTime || '').localeCompare(a.senseTime || ''));
    return rows;
}

async function gatherBatchData() {
    const raw = await redisClient.GET('EdgeEye:batch:status');
    if (!raw) return [];
    try {
        const data = JSON.parse(raw);
        return Array.isArray(data?.devices) ? data.devices : [];
    } catch {
        return [];
    }
}

function formatBatchTimestamp(seconds) {
    if (!Number.isFinite(seconds)) return '—';
    return new Date(seconds * 1000).toISOString().replace('T', ' ').replace(/\.\d+Z$/, ' UTC');
}

function buildBatchRows(rows, esc) {
    if (rows.length === 0) {
        return '<tr><td colspan="7" style="text-align:center;color:#999;padding:24px">No batch uploads</td></tr>';
    }
    const labels = { waiting: 'Waiting', uploading: 'Uploading', completed: 'Completed', expired: 'Expired' };
    let html = '';
    for (const r of rows) {
        const count = Number.isFinite(r.pending_count) ? String(r.pending_count) : '<span class="muted">&mdash;</span>';
        const bytes = Number.isFinite(r.pending_bytes) ? Number(r.pending_bytes).toLocaleString('en-US') : '<span class="muted">&mdash;</span>';
        const oldest = formatBatchTimestamp(r.oldest);
        const priority = Number.isFinite(r.priority) ? String(r.priority) : '<span class="muted">&mdash;</span>';
        const status = typeof r.status === 'string' ? r.status : '';
        const label = labels[status] || status || '—';
        const expires = formatBatchTimestamp(r.grant_expires);
        html += '<tr>\n<td class="eui">' + esc(r.dev_eui || '') + '</td>\n' +
            '<td>' + count + '</td>\n' +
            '<td>' + bytes + '</td>\n' +
            '<td>' + (oldest === '—' ? '<span class="muted">&mdash;</span>' : esc(oldest)) + '</td>\n' +
            '<td>' + priority + '</td>\n' +
            '<td><span class="batch-status status-' + esc(status) + '">' + esc(label) + '</span></td>\n' +
            '<td>' + (expires === '—' ? '<span class="muted">&mdash;</span>' : esc(expires)) + '</td>\n' +
            '</tr>';
    }
    return html;
}

async function handleRoot(res, showSettings) {
    const [rows, batchRows] = await Promise.all([gatherDeviceData(), gatherBatchData()]);

    const esc = s => String(s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;');

    let html = `<!DOCTYPE html><html lang="en"><head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>EdgeEye Image Reassembler</title>
<style>
body{font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif;margin:20px;background:#fafafa}
h1{color:#333;font-weight:500}
h2{color:#333;font-weight:500;font-size:1.1rem;margin:24px 0 10px}
.table-scroll{overflow-x:auto}
table{border-collapse:collapse;width:100%;max-width:1200px;background:#fff;box-shadow:0 1px 3px rgba(0,0,0,.1);border-radius:4px}
th,td{text-align:left;padding:10px 14px;border-bottom:1px solid #eee}
th{background:#f5f5f5;font-weight:600;color:#555}
tr:hover{background:#f9f9f9}
.eui{font-family:monospace;font-size:.9em}
.progress-bar{background:#e0e0e0;border-radius:4px;height:14px;width:120px;display:inline-block;vertical-align:middle}
.progress-fill{background:#4caf50;height:14px;border-radius:4px}
.check{color:#4caf50;font-weight:bold}
.muted{color:#bbb}
.batch-status{display:inline-block;padding:2px 7px;border-radius:10px;font-size:.85em;font-weight:600;background:#eee;color:#555}
.status-uploading{background:#e3f2fd;color:#1565c0}
.status-waiting{background:#fff8e1;color:#8d6e00}
.status-completed{background:#e8f5e9;color:#2e7d32}
.status-expired{background:#fdecea;color:#b71c1c}
a{color:#1976d2;text-decoration:none;margin-right:8px}
a:hover{text-decoration:underline}
.actions{white-space:nowrap}
.metadata-button,.dialog-close{font:inherit;cursor:pointer;color:#1976d2;background:white;border:1px solid #ccd9e3;border-radius:5px;padding:4px 9px}
.metadata-button:hover,.dialog-close:hover{background:#edf5fc}
.overlay{display:none;position:fixed;top:0;left:0;width:100%;height:100%;background:rgba(0,0,0,.85);z-index:1000}
.overlay img{position:absolute;top:50%;left:50%;transform:translate(-50%,-50%);max-width:95vw;max-height:95vh;border-radius:4px;box-shadow:0 4px 20px rgba(0,0,0,.5)}
.overlay .close{position:absolute;top:16px;right:24px;color:#fff;font-size:36px;cursor:pointer;line-height:1;font-weight:bold}
#metadata-popup{box-sizing:border-box;width:min(44rem,calc(100% - 32px));max-height:85vh;border:1px solid #d7dfe7;border-radius:10px;padding:18px}
#metadata-popup::backdrop{background:rgba(0,0,0,.55)}
.metadata-heading{display:flex;align-items:center;justify-content:space-between;gap:12px}
.metadata-heading h2{font-size:1.1rem;margin:0;overflow-wrap:anywhere}
#metadata-json{max-height:65vh;overflow:auto;padding:12px;margin:14px 0 0;border-radius:6px;background:#f4f6f8;color:#233747;font-size:.9rem}
</style></head><body>
<h1>EdgeEye Image Reassembler</h1>
${showSettings ? '<nav><a href="/settings">Settings</a></nav>' : ''}
<h2>LoRaWAN Image Reassembly Status</h2>
<div class="table-scroll"><table id="devices"><thead><tr><th>DevEUI</th><th>Last Activity</th><th>Reassembly</th><th>View</th></tr></thead><tbody>`;

    html += buildRows(rows, esc);

    html += `</tbody></table></div>

<h2>HaLow Image Batch Upload Status</h2>
<div class="table-scroll"><table id="batch"><thead><tr><th>DevEUI</th><th>Pending count</th><th>Pending bytes</th><th>Oldest</th><th>Priority</th><th>Status</th><th>Grant expires</th></tr></thead><tbody>`;
    html += buildBatchRows(batchRows, esc);
    html += `</tbody></table></div>

<div id="popup" class="overlay" onclick="closePopup()">
  <span class="close">&times;</span>
  <img id="popupImg" src="" alt="">
</div>

<dialog id="metadata-popup" aria-labelledby="metadata-title">
  <div class="metadata-heading">
    <h2 id="metadata-title">Metadata</h2>
    <form method="dialog"><button type="submit" class="dialog-close">Close</button></form>
  </div>
  <pre id="metadata-json" aria-live="polite"></pre>
</dialog>

<script>
function showPopup(url){
  document.getElementById('popupImg').src=url;
  document.getElementById('popup').style.display='block';
}
function closePopup(){
  document.getElementById('popupImg').src='';
  document.getElementById('popup').style.display='none';
}
const metadataPopup = document.getElementById('metadata-popup');
let metadataRequest;
metadataPopup.addEventListener('close', () => {
  if (!metadataPopup.open) metadataRequest?.abort();
});
async function showMetadata(device) {
  metadataRequest?.abort();
  const request = new AbortController();
  metadataRequest = request;
  const output = document.getElementById('metadata-json');
  document.getElementById('metadata-title').textContent = 'Metadata · ' + device;
  output.textContent = 'Loading metadata…';
  if (!metadataPopup.open) metadataPopup.showModal();
  try {
    const response = await fetch('/' + device + '/metadata', { signal: request.signal });
    if (!response.ok) throw new Error(response.status === 404 ? 'No metadata available.' : 'Could not load metadata.');
    const data = await response.json();
    if (!request.signal.aborted) output.textContent = JSON.stringify(data, null, 2);
  } catch (error) {
    if (!request.signal.aborted) output.textContent = error.message;
  }
}
(function(){
var es=new EventSource('/stream');
es.onmessage=function(e){
  try{var d=JSON.parse(e.data);
  var tb=document.querySelector('#devices tbody');
  if(tb)tb.innerHTML=d.html;
  var bt=document.querySelector('#batch tbody');
  if(bt&&typeof d.batchHtml==='string')bt.innerHTML=d.batchHtml;
  }catch(x){}
};
es.onerror=function(){var t=setTimeout(function(){es.close()},3e4)};
})();
</script>
</body></html>`;
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
    res.end(html);
}

// Reusable row builder — used by both SSR and SSE
function buildRows(rows, esc) {
    if (rows.length === 0) {
        return '<tr><td colspan="4" style="text-align:center;color:#999;padding:24px">No devices found</td></tr>';
    }
    let html = '';
    for (const r of rows) {
        const pct = r.progress !== null
            ? '<div class="progress-bar"><div class="progress-fill" style="width:' + r.progress + '%"></div></div> ' + r.progress + '%'
            : '<span class="muted">&mdash;</span>';
        const ts = r.senseTime ? esc(r.senseTime) : '<span class="muted">&mdash;</span>';
        const live = r.hasImage ? `<a href="#" onclick="showPopup(this.dataset.url)" data-url="/${r.devEui}">Live</a>` : '';
        const last = r.hasLast ? `<a href="#" onclick="showPopup(this.dataset.url)" data-url="/${r.devEui}/last">Last</a>` : '';
        html += '<tr>\n<td class="eui">' + r.devEui + '</td>\n' +
            '<td>' + ts + '</td>\n' +
            '<td>' + pct + '</td>\n' +
            `<td class="actions">${live}${last}<button type="button" class="metadata-button" onclick="showMetadata(this.dataset.device)" data-device="${r.devEui}">Metadata</button></td>\n` +
            '</tr>';
    }
    return html;
}

async function handleStream(res) {
    res.writeHead(200, {
        'Content-Type': 'text/event-stream',
        'Cache-Control': 'no-cache',
        'Connection': 'keep-alive',
    });
    res.write('\n');

    const subscriber = redisClient.duplicate();
    await subscriber.connect();

    const esc = s => String(s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;');

    const send = async () => {
        if (res.writableEnded) return;
        try {
            const [data, batchRows] = await Promise.all([gatherDeviceData(), gatherBatchData()]);
            const html = buildRows(data, esc);
            const batchHtml = buildBatchRows(batchRows, esc);
            res.write('data: ' + JSON.stringify({ html, batchHtml }) + '\n\n');
        } catch (e) {
            console.error('SSE send error:', e.message);
        }
    };

    await send();

    await subscriber.pSubscribe('EdgeEye:updated:*', async message => {
        if (!message.startsWith('failure:')) await send();
    });

    const heartbeat = setInterval(() => {
        if (res.writableEnded) { clearInterval(heartbeat); return; }
        res.write(': hb\n\n');
    }, 30000);

    res.on('close', async () => {
        clearInterval(heartbeat);
        try {
            await subscriber.pUnsubscribe();
            await subscriber.disconnect();
        } catch (_) {}
    });
}

/**
 * create a server to serve out the motion jpeg images
 */
var server = http.createServer(async (req, res) => {
    let uri = req.url.split('?');
    let path = uri[0].split('/').slice(1);
    let params = new URLSearchParams(uri[1]);
    
    if (path[0] === 'settings' || path[0] === 'api') {
        res.writeHead(404).end('Not Found');
    } else if (!redisClient.isReady) {
        res.writeHead(503).end('Redis unavailable');
    } else if (path.length === 0 || (path.length === 1 && path[0] === '')) {
        await handleRoot(res, req.headers['x-edgeeye-settings'] === '1');
    } else if (path.length === 1 && path[0] === 'stream') {
        await handleStream(res);
    } else if (path.length >= 1 && path[0] !== 'healthcheck' && path[0] !== '') {
        const device = path[0].toLowerCase();
        if (!HEX16_RE.test(device)) {
            res.statusCode = 400;
            res.end('Invalid device EUI');
            return;
        }
        if (path.length === 2 && path[1] === 'metadata') {
            if (req.method !== 'GET') {
                res.writeHead(405, { Allow: 'GET' }).end('Method Not Allowed');
                return;
            }
            try {
                const metadata = await getDeviceMetadata(device);
                res.writeHead(metadata ? 200 : 404, {
                    'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store',
                }).end(JSON.stringify(metadata || { error: 'No metadata available.' }));
            } catch (error) {
                console.error(`[${device}] Metadata lookup failed: ${error.code || error.name}`);
                res.writeHead(503).end('Metadata unavailable');
            }
            return;
        }
        const exists = await redisClient.EXISTS(`ImageToRtsp:${device}:image`);
        const lastExists = await redisClient.EXISTS(`ImageToRtsp:${device}:image:last`);
        if (!exists && !lastExists) {
            res.statusCode = 404;
            res.end('Device not found');
            return;
        }
        const isLastRequest = path.length === 2 && path[1] === 'last';
        
        let bufferKey = `ImageToRtsp:${device}:image`;
        let timestampKey = `ImageToRtsp:${device}:sense_time`;
        let detKey = params.get('det') === 'true' ? `ImageToRtsp:${device}:det` : null;

        if (isLastRequest) {
            bufferKey += ':last';
            timestampKey += ':last';
            if (detKey) detKey += ':last';
        }

        let mjpeg = params.get('mjpeg') !== 'false';

        if (mjpeg) {
            res.writeHead(200, {
                'Content-Type': 'multipart/x-mixed-replace;boundary="' + boundaryID + '"',
                'Connection': 'keep-alive',
                'Cache-Control': 'no-cache, no-store, max-age=0, must-revalidate',
                'Pragma': 'no-cache'
            });
            res.write('--' + boundaryID + '\r\n');

            // Send initial frame
            await fetchAndSendImage(res, bufferKey, timestampKey, true, detKey);

            // Setup Pub/Sub for live updates
            const subscriber = redisClient.duplicate();
            await subscriber.connect();
            
            const updateChannel = `EdgeEye:updated:${device}`;
            let heartbeatTimer = null;

            const sendHeartbeat = async () => {
                if (res.writableEnded) return;
                const size = await fetchAndSendImage(res, bufferKey, timestampKey, true, detKey);
                if (size) console.log(`[${device}] Heartbeat frame sent: ${size} bytes`);
                resetHeartbeat();
            };

            const resetHeartbeat = () => {
                if (heartbeatTimer) clearTimeout(heartbeatTimer);
                heartbeatTimer = setTimeout(sendHeartbeat, 10000); // 10s heartbeat
            };

            await subscriber.subscribe(updateChannel, async (message) => {
                if (message === "updated") {
                    const size = await fetchAndSendImage(res, bufferKey, timestampKey, true, detKey);
                    if (size) console.log(`[${device}] Updated frame sent: ${size} bytes`);
                    resetHeartbeat();
                    doUpload(device).catch(error => console.error(`[${device}] Snap handling failed: ${error.message}`));
                }
            });

            resetHeartbeat();

            res.on('close', async () => {
                console.log(`Client disconnected for ${device}`);
                if (heartbeatTimer) clearTimeout(heartbeatTimer);
                await subscriber.unsubscribe(updateChannel);
                await subscriber.disconnect();
            });

        } else {
            // Single image request
            const size = await fetchAndSendImage(res, bufferKey, timestampKey, false, detKey);
            if (!size && !res.writableEnded) {
                // Nothing could be drawn: answer rather than leave the request hanging.
                res.statusCode = 503;
                res.end('Image not ready');
            }
        }
    } else {
        res.statusCode = 404;
        res.end('Not Found');
    }
});

server.on('error', function(e) {
    console.error(`Server error: ${e.message}`);
    process.exit(1);
});

server.listen(port, async () => {
    await reportWorker('ready');
    if (workerReady) {
        setInterval(() => {
            reportWorker(redisClient.isReady && globalSub.isReady ? 'ready' : 'starting')
                .catch(error => console.error('Worker status:', error.code || error.name));
        }, 1000).unref();
    }
    console.log(`${pjson.name} started on port ${port}`);
});
