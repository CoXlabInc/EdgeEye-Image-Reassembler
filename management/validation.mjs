function object(value, field) {
    if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error(field + ' is required.');
    return value;
}

function string(value, field, max = 2048) {
    if (typeof value !== 'string' || value.length > max || /[\x00\r\n]/.test(value)) {
        throw new Error(field + ' is invalid.');
    }
    return value;
}

function list(value, field, max) {
    if (!Array.isArray(value) || value.length > max) throw new Error(field + ' is invalid.');
    return value;
}

function bool(value, field) {
    if (typeof value !== 'boolean') throw new Error(field + ' is invalid.');
    return value;
}

function url(value, label, schemes, optional = false) {
    const input = string(value, label).trim();
    if (!input && optional) return '';
    const parsed = URL.canParse(input) && new URL(input);
    if (!parsed || !schemes.includes(parsed.protocol) || !parsed.hostname || parsed.hash ||
        (label !== 'Redis URL' && (parsed.username || parsed.password)) ||
        (label === 'MQTT URL' && ((parsed.pathname && parsed.pathname !== '/') || parsed.search))) {
        throw new Error(label + ' is invalid.');
    }
    return input;
}

function folder(input, previous) {
    const value = string(input, 'Save folder', 512).trim();
    if (value === previous || !value || value === '.') return value;
    if (value.split('/').some(part => !/^[A-Za-z0-9_. -]+$/.test(part) || ['.', '..'].includes(part))) {
        throw new Error('Choose a relative folder under saved_images.');
    }
    return value;
}

function headers(rows, previous = []) {
    const names = new Set();
    return list(rows, 'Headers', 64).map(row => {
        object(row, 'Header');
        const name = string(row.name, 'Header name', 128).trim();
        const lower = name.toLowerCase();
        if (!/^[!#$%&'*+.^_`|~0-9A-Za-z-]+$/.test(name) || names.has(lower)) {
            throw new Error('Header names must be valid and unique.');
        }
        const old = previous?.find(item => item.name.toLowerCase() === lower);
        names.add(lower);
        const value = row.value === undefined && old ? old.value : string(row.value, 'Header value', 8192);
        try {
            new Headers([[name, value]]);
        } catch {
            throw new Error('Header value contains unsupported characters.');
        }
        return { name, value };
    });
}

function secretUrl(value, previous, label, schemes, optional) {
    return url(value === undefined ? previous : value, label, schemes, optional);
}

export function validateUpload(value, previous) {
    object(value, 'Upload settings');
    if (![1, 2, 3].includes(value.mode)) throw new Error('Select a detection upload mode.');
    const ids = new Set();
    return {
        url: secretUrl(value.url, previous.url, 'Upload URL', ['http:', 'https:'], true),
        headers: headers(value.headers, previous.headers),
        tlsVerify: bool(value.tlsVerify, 'TLS verification'),
        mode: value.mode,
        timestamp: bool(value.timestamp, 'Timestamp overlay'),
        bbox: bool(value.bbox, 'Bounding box overlay'),
        saveDir: folder(value.saveDir, previous.saveDir),
        apps: list(value.apps, 'Applications', 128).map(row => {
            object(row, 'Application');
            const id = string(row.id, 'Application ID', 128).trim();
            if (!/^[A-Za-z0-9_-]+$/.test(id) || ids.has(id)) throw new Error('Application IDs must be valid and unique.');
            ids.add(id);
            const old = previous.apps.find(item => item.id === id);
            return {
                id, url: secretUrl(row.url, old?.url || '', 'Application upload URL', ['http:', 'https:'], true),
                headers: row.headers === null ? null : headers(row.headers, old?.headers),
                saveDir: folder(row.saveDir, old?.saveDir),
            };
        }),
    };
}

export function validateConnection(value, previous) {
    object(value, 'Connection settings');
    const ids = new Set();
    const timeZone = string(value.timeZone, 'Time zone', 128).trim();
    try {
        if (!timeZone || /^(?:\+|-)/.test(timeZone)) throw new Error();
        new Intl.DateTimeFormat('en', { timeZone });
    } catch {
        throw new Error('Enter an IANA time zone, for example Asia/Seoul.');
    }
    const locale = string(value.locale, 'Locale', 80).trim();
    if (!/^(?:C|POSIX|[a-z]{2,3}(?:_[A-Za-z]{2,8})?)(?:\.[\w-]+)?(?:@[\w-]+)?$/.test(locale)) {
        throw new Error('Enter a locale such as en_US.UTF-8.');
    }
    const mqttUser = string(value.mqttUser, 'MQTT username', 512).trim();
    const mqttPassword = value.mqttPassword === undefined ? previous.mqttPassword
        : string(value.mqttPassword, 'MQTT password', 8192);
    if (!!mqttUser !== !!mqttPassword) throw new Error('Enter both MQTT username and password, or clear both.');
    const gatewayPrefixes = string(value.gatewayPrefixes, 'Gateway prefixes')
        .split(',').map(s => s.trim().replace(/^\/+|\/+$/g, '')).join(',');
    if (gatewayPrefixes.split(',').some(prefix => !/^[A-Za-z0-9_.-]+(?:\/[A-Za-z0-9_.-]+)*$/.test(prefix))) {
        throw new Error('Enter one or more valid Gateway Bridge topic prefixes.');
    }
    const devaddrPrefix = string(value.devaddrPrefix, 'DevAddr prefix', 20).trim();
    const prefix = /^([0-9a-f]{1,8})\/(\d{1,2})$/i.exec(devaddrPrefix);
    if (!prefix || Number(prefix[2]) < 1 || Number(prefix[2]) > 24) throw new Error('Enter a DevAddr prefix such as fe000000/7.');
    return {
        redisUrl: secretUrl(value.redisUrl, previous.redisUrl, 'Redis URL', ['redis:', 'rediss:']),
        mqttUrl: url(value.mqttUrl, 'MQTT URL', ['mqtt:', 'tcp:']),
        mqttUser, mqttPassword,
        profiles: list(value.profiles, 'Device profiles', 128).map(row => {
            object(row, 'Device profile');
            const id = string(row.id, 'Device Profile ID', 128).trim();
            if (!/^[A-Za-z0-9_-]+$/.test(id) || ids.has(id) || ![0, 1, 2].includes(row.sessions)) {
                throw new Error('Use unique Device Profile IDs and select 0, 1, or 2 extra sessions.');
            }
            ids.add(id);
            return { id, sessions: row.sessions };
        }),
        gatewayPrefixes, devaddrPrefix, timeZone, locale,
    };
}

function publicUrl(value) {
    if (!value || !URL.canParse(value)) return { value: '', hidden: !!value };
    const url = new URL(value);
    const hidden = !!(url.username || url.password || url.search || url.hash);
    if (!hidden) return { value, hidden };
    url.username = url.password = url.search = url.hash = '';
    return { value: url.href, hidden };
}

function publicUploadRow({ url, headers, ...row }) {
    return { ...row, url: publicUrl(url), headers: headers?.map(({ name }) => ({ name })) ?? null };
}

export function publicSettings(state, workers) {
    const { mqttPassword, redisUrl, ...draft } = state.draft;
    const { mqttPassword: activePassword, redisUrl: activeRedis, ...active } = state.job?.phase === 'starting'
        ? state.job.previous : state.connection;
    const { apps, ...upload } = state.upload;
    return {
        revision: state.revision,
        upload: { ...publicUploadRow(upload), apps: apps.map(publicUploadRow) },
        draft: { ...draft, redisUrl: publicUrl(redisUrl), mqttPasswordSet: !!mqttPassword },
        active: { ...active, redisUrl: publicUrl(activeRedis), mqttPasswordSet: !!activePassword },
        changingRedis: activeRedis !== redisUrl,
        pending: JSON.stringify(state.connection) !== JSON.stringify(state.draft),
        workers,
        job: state.job && { phase: state.job.phase, message: state.job.message },
    };
}
