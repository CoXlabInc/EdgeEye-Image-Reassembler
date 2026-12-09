import http from 'node:http';
import { readFileSync } from 'node:fs';
import { activeJob, advance, apply, bootstrap, read, roles, write } from './state.mjs';
import { publicSettings, validateConnection, validateUpload } from './validation.mjs';

bootstrap();
const assets = new Map([
    ['/settings', ['settings.html', 'text/html; charset=utf-8']],
    ['/settings/style.css', ['settings.css', 'text/css; charset=utf-8']],
    ['/settings/app.js', ['settings.js', 'text/javascript; charset=utf-8']],
].map(([route, [file, type]]) => [route, [readFileSync(new URL(file, import.meta.url)), type]]));

function response(res, status, data) {
    res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify(data));
}

function view(state = read('settings')) {
    const workers = Object.fromEntries(roles.map(role => [role, read(role)?.runtime?.state || 'starting']));
    return publicSettings(state, workers);
}

function error(status, message) {
    return Object.assign(new Error(message), { status });
}

async function readBody(req) {
    if (!/^application\/json\s*(?:;|$)/i.test(req.headers['content-type'] || '')) {
        throw error(415, 'Send JSON settings.');
    }
    const host = req.headers['x-forwarded-host'] || req.headers.host;
    const scheme = req.headers['x-forwarded-proto'] || 'http';
    if (!['http', 'https'].includes(scheme) || req.headers.origin !== scheme + '://' + host) {
        throw error(403, 'Open the settings page through its configured proxy.');
    }
    const chunks = [];
    let bytes = 0;
    for await (const chunk of req.iterator({ destroyOnReturn: false })) {
        bytes += chunk.length;
        if (bytes > 256 * 1024) throw error(413, 'The settings request is too large.');
        chunks.push(chunk);
    }
    try {
        const body = JSON.parse(Buffer.concat(chunks));
        if (!body || typeof body !== 'object' || Array.isArray(body)) throw new Error();
        return body;
    } catch {
        throw error(400, 'The settings request must be a JSON object.');
    }
}

function requireRevision(state, revision) {
    if (revision !== state.revision) throw error(409, 'Settings changed. Reload the form and try again.');
}

function requireCurrent(state, revision) {
    if (activeJob(state.job)) throw error(409, 'A connection change is already being applied.');
    requireRevision(state, revision);
}

function updateDraft(state, body) {
    try {
        const upload = validateUpload(body.upload, state.upload);
        const connection = validateConnection(body.connection, state.draft);
        state.upload = upload;
        state.draft = connection;
    } catch (cause) {
        throw error(400, cause.message);
    }
}

const server = http.createServer(async (req, res) => {
    res.setHeader('Cache-Control', 'no-store');
    res.setHeader('X-Content-Type-Options', 'nosniff');
    res.setHeader('Content-Security-Policy', "default-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'");
    const route = req.url.split('?')[0];
    try {
        if (route === '/settings/favicon.ico' && req.method === 'GET') return res.writeHead(204).end();
        if (assets.has(route) && req.method === 'GET') {
            const [body, type] = assets.get(route);
            return res.writeHead(200, { 'Content-Type': type }).end(body);
        }
        if (route === '/api/settings' && req.method === 'GET') return response(res, 200, view());
        if (route === '/api/settings/header-value' && req.method === 'POST') {
            const { revision, name, appId } = await readBody(req);
            const state = read('settings');
            requireRevision(state, revision);
            if (typeof name !== 'string' || !name || (appId !== undefined && typeof appId !== 'string')) {
                throw error(400, 'Provide a saved header name and, for an override, its application ID.');
            }
            const headers = appId === undefined ? state.upload.headers
                : state.upload.apps.find(app => app.id === appId)?.headers;
            const header = headers?.find(header => header.name.toLowerCase() === name.toLowerCase());
            if (!header) throw error(404, 'Saved header not found.');
            return response(res, 200, { value: header.value });
        }
        if (route === '/api/settings' && req.method === 'PUT') {
            const body = await readBody(req);
            const state = read('settings');
            requireCurrent(state, body.revision);
            updateDraft(state, body);
            state.revision++;
            state.job = null;
            write('settings', state);
            return response(res, 200, view(state));
        }
        if (route === '/api/settings/apply' && req.method === 'POST') {
            const body = await readBody(req);
            const state = read('settings');
            requireCurrent(state, body.revision);
            const hasEdits = Object.hasOwn(body, 'upload') || Object.hasOwn(body, 'connection');
            if (hasEdits) updateDraft(state, body);
            const job = apply(state.draft, state.connection);
            if (!job && !hasEdits) throw error(409, 'There are no pending connection changes.');
            state.job = job;
            state.revision++;
            write('settings', state);
            return response(res, job ? 202 : 200, view(state));
        }
        return response(res, 404, { error: 'Not found.' });
    } catch (cause) {
        if (!cause.status) console.error('Settings request failed:', cause.code || cause.name);
        if (!res.writableEnded && !res.destroyed) {
            response(res, cause.status || 500, { error: cause.status ? cause.message : 'Settings are unavailable.' });
        }
    }
});

setInterval(() => {
    try {
        advance();
    } catch (cause) {
        console.error('Connection apply update failed:', cause.code || cause.name);
    }
}, 500).unref();

server.listen(8081, () => console.log('Settings server listening on port 8081'));
