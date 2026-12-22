"""Allocate one persistent HaLow upload lease from Class A queue reports in Redis."""

import json
import struct
from dataclasses import dataclass
from datetime import datetime

PORT = 7
QUEUE_STATUS = 1
BATCH_RESULT = 2
BATCH_GRANT = 3
LEASE_SECONDS = 320
WAKE_SECONDS = 300
CLOCK_MARGIN = 5
REPORT_TTL = 1200
EVENT_TTL = 20
FRAME_REUSE_WINDOW_SECONDS = 100
SUMMARY = struct.Struct("<BBHQI")
RESULT = struct.Struct("<QB")
GRANT = struct.Struct("<BQII")
QUEUE_KEY = "EdgeEye:batch:queue"
LEASE_KEY = "EdgeEye:batch:lease"
SEEN_PREFIX = "EdgeEye:batch:seen:"
STATUS_WAITING = "waiting"
STATUS_UPLOADING = "uploading"
STATUS_COMPLETED = "completed"
STATUS_EXPIRED = "expired"
ZERO_PENDING = "0" * 20

REPORT_SCRIPT = """
local app = ARGV[1]
local eui = ARGV[2]
local profile = ARGV[3]
local fcnt = tonumber(ARGV[4])
local priority = tonumber(ARGV[5])
local count = tonumber(ARGV[6])
local pending = ARGV[7]
local event_at = tonumber(ARGV[8])
local oldest = tonumber(ARGV[9])
local now = tonumber(ARGV[10])
local ttl = tonumber(ARGV[11])
local reuse = tonumber(ARGV[12])
local margin = tonumber(ARGV[13])
local lease_seconds = tonumber(ARGV[14])
local zero = string.rep("0", 20)
local profiles = {}
for item in string.gmatch(ARGV[15], "([^,]+)") do
    profiles[item] = true
end

local entries = redis.call("HGETALL", KEYS[1])
local queue = {}
for i = 1, #entries, 2 do
    local field = entries[i]
    local raw = entries[i + 1]
    local ok, item = pcall(cjson.decode, raw)
    if not ok or type(item) ~= "table" or tonumber(item.received) == nil
            or tonumber(item.received) < now - ttl then
        redis.call("HDEL", KEYS[1], field)
    else
        item.received = tonumber(item.received)
        item.fcnt = tonumber(item.fcnt)
        item.priority = tonumber(item.priority) or 0
        item.oldest = tonumber(item.oldest) or 0
        item.count = tonumber(item.count)
        item.weight = tonumber(item.weight) or 0
        item.pending = item.pending or zero
        item.reported = item.reported or item.pending
        queue[field] = item
    end
end

if not redis.call("SET", KEYS[3], "1", "NX", "EX", ttl) then
    return nil
end

local field = app .. ":" .. eui
local previous = queue[field]
if previous and (previous.received >= event_at
        or (previous.fcnt == fcnt and event_at - previous.received < reuse)) then
    return nil
end

local item = {
    app = app,
    eui = eui,
    profile = profile,
    received = event_at,
    fcnt = fcnt,
    pending = pending,
    reported = pending,
    priority = priority,
    oldest = oldest,
    count = count,
    weight = previous and previous.weight or 0,
}
queue[field] = item
redis.call("HSET", KEYS[1], field, cjson.encode(item))

local lease = nil
local raw_lease = redis.call("GET", KEYS[2])
if raw_lease then
    local ok, decoded = pcall(cjson.decode, raw_lease)
    if ok and type(decoded) == "table" then
        lease = decoded
    end
end
if lease and lease.app == app and lease.eui == eui
        and lease.result == nil and lease.completed == nil
        and lease.expires and now < tonumber(lease.expires) + margin then
    lease.completed = now
    redis.call("SET", KEYS[2], cjson.encode(lease))
    item.weight = (tonumber(item.weight) or 0) + 1
    redis.call("HSET", KEYS[1], field, cjson.encode(item))
end
if pending == zero then
    return nil
end
if lease and lease.result == nil and lease.completed == nil
        and lease.expires and now < tonumber(lease.expires) + margin then
    return nil
end

local best_field, best = nil, nil
for key, candidate in pairs(queue) do
    local candidate_pending = candidate.pending or zero
    if candidate_pending > zero and candidate.received >= now - ttl and candidate.profile and profiles[candidate.profile] then
        if best == nil then
            best_field, best = key, candidate
        else
            local candidate_weight = tonumber(candidate.weight) or 0
            local best_weight = tonumber(best.weight) or 0
            local best_pending = best.pending or zero
            if candidate_weight < best_weight
                    or (candidate_weight == best_weight and (candidate.priority > best.priority
                    or (candidate.priority == best.priority and (candidate_pending > best_pending
                    or (candidate_pending == best_pending and (candidate.oldest < best.oldest
                    or (candidate.oldest == best.oldest and key < best_field))))))) then
                best_field, best = key, candidate
            end
        end
    end
end
if best_field ~= field then
    return nil
end

local last_id = 0
if lease and lease.grant_id then
    last_id = tonumber(lease.grant_id)
end
local grant_id = math.max(math.floor(now * 1000), last_id + 1)
local issued = math.floor(now)
local expires = issued + lease_seconds
redis.call("SET", KEYS[2], cjson.encode({
    app = app, eui = eui, grant_id = grant_id, issued = issued, expires = expires,
}))
item.pending = zero
redis.call("HSET", KEYS[1], field, cjson.encode(item))
return string.format("%.0f,%.0f,%.0f", grant_id, issued, expires)
"""

RESULT_SCRIPT = """
local app = ARGV[1]
local eui = ARGV[2]
local grant_id = tonumber(ARGV[3])
local result = tonumber(ARGV[4])
local event_at = tonumber(ARGV[5])
local now = tonumber(ARGV[6])
local ttl = tonumber(ARGV[7])
local margin = tonumber(ARGV[8])

local entries = redis.call("HGETALL", KEYS[1])
for i = 1, #entries, 2 do
    local field = entries[i]
    local raw = entries[i + 1]
    local ok, item = pcall(cjson.decode, raw)
    if not ok or type(item) ~= "table" or tonumber(item.received) == nil
            or tonumber(item.received) < now - ttl then
        redis.call("HDEL", KEYS[1], field)
    end
end

if not redis.call("SET", KEYS[3], "1", "NX", "EX", ttl) then
    return nil
end

local raw_lease = redis.call("GET", KEYS[2])
if not raw_lease then
    return nil
end
local ok, lease = pcall(cjson.decode, raw_lease)
if not ok or type(lease) ~= "table" then
    return nil
end
if lease.app ~= app or lease.eui ~= eui or tonumber(lease.grant_id) ~= grant_id then
    return nil
end
if lease.result ~= nil then
    return nil
end
if not lease.issued or event_at < tonumber(lease.issued) - margin then
    return nil
end
local field = app .. ":" .. eui
local raw_item = redis.call("HGET", KEYS[1], field)
if raw_item then
    local item_ok, item = pcall(cjson.decode, raw_item)
    if item_ok and type(item) == "table" then
        item.weight = 0
        redis.call("HSET", KEYS[1], field, cjson.encode(item))
    end
end
lease.result = result
lease.completed = event_at
redis.call("SET", KEYS[2], cjson.encode(lease))
return nil
"""


@dataclass(frozen=True)
class Grant:
    grant_id: int
    issued_at: int
    power_off_by: int

    @property
    def delivery_deadline(self):
        return self.power_off_by - WAKE_SECONDS - CLOCK_MARGIN

    @property
    def payload(self):
        return GRANT.pack(BATCH_GRANT, self.grant_id, self.issued_at, self.power_off_by)


def parse_uplink(payload):
    if not payload:
        return None
    kind = payload[0]
    if kind == QUEUE_STATUS:
        length = SUMMARY.size
    elif kind == BATCH_RESULT:
        length = SUMMARY.size + RESULT.size
    else:
        return None
    if len(payload) != length:
        return None
    _, known, count, pending_bytes, age = SUMMARY.unpack_from(payload)
    if known not in (0, 1) or (not known and count) or bool(count) != bool(pending_bytes):
        return None
    if (not count and age) or (count and pending_bytes < count):
        return None
    if kind == QUEUE_STATUS:
        return kind, count, pending_bytes, age
    grant_id, result = RESULT.unpack_from(payload, SUMMARY.size)
    if not 0 < grant_id < 2**63 or result > 5:
        return None
    return kind, grant_id, result


def _decode(value):
    return value.decode() if isinstance(value, bytes) else value


class BatchApproval:
    def __init__(self, profiles):
        self.profiles = tuple(profiles)
        self._profiles_csv = ",".join(self.profiles)

    @staticmethod
    def _seen_key(app_id, dev_eui, event_id):
        return f"{SEEN_PREFIX}{app_id}:{dev_eui}:{event_id}"

    async def process(self, r, app_id, dev_eui, profile, event_id, event_time, frame_count,
                      priority, payload, now):
        message = parse_uplink(payload)
        if not message or profile not in self.profiles or not isinstance(event_id, str) or not 0 < len(event_id) <= 80:
            return None
        try:
            observed = datetime.fromisoformat(event_time)
            if observed.tzinfo is None:
                return None
            event_at = observed.timestamp()
        except (OSError, OverflowError, TypeError, ValueError):
            return None
        if not now - EVENT_TTL <= event_at <= now + CLOCK_MARGIN:
            return None
        if type(frame_count) is not int or not 0 <= frame_count <= 0xFFFFFFFF:
            return None

        keys = (QUEUE_KEY, LEASE_KEY, self._seen_key(app_id, dev_eui, event_id))
        if message[0] == BATCH_RESULT:
            _, grant_id, result = message
            await r.eval(RESULT_SCRIPT, 3, *keys,
                         app_id, dev_eui, str(grant_id), str(result), str(event_at),
                         str(now), str(REPORT_TTL), str(CLOCK_MARGIN))
            return None
        _, count, pending_bytes, age = message
        oldest = event_at - age if age != 0xFFFFFFFF else event_at
        reply = await r.eval(
            REPORT_SCRIPT, 3, *keys,
            app_id, dev_eui, profile, str(frame_count), str(priority), str(count),
            f"{pending_bytes:020d}", str(event_at), str(oldest), str(now),
            str(REPORT_TTL), str(FRAME_REUSE_WINDOW_SECONDS), str(CLOCK_MARGIN),
            str(LEASE_SECONDS), self._profiles_csv,
        )
        if not reply:
            return None
        grant_id, issued, expires = (int(part) for part in _decode(reply).split(","))
        return Grant(grant_id, issued, expires)

    async def snapshot(self, r, now):
        raw_lease = await r.get(LEASE_KEY)
        raw_queue = await r.hgetall(QUEUE_KEY)

        lease = None
        if raw_lease:
            try:
                lease = json.loads(_decode(raw_lease))
            except (TypeError, ValueError):
                lease = None
        if not isinstance(lease, dict):
            lease = None

        queue = {}
        if isinstance(raw_queue, dict):
            for _field, raw in raw_queue.items():
                try:
                    item = json.loads(_decode(raw))
                except (TypeError, ValueError):
                    continue
                if not isinstance(item, dict):
                    continue
                received = item.get('received')
                if not isinstance(received, (int, float)) or received < now - REPORT_TTL:
                    continue
                pending = int(item.get('pending') or 0)
                reported = int(item.get('reported') or item.get('pending') or 0)
                app_id = item.get('app')
                dev_eui = item.get('eui')
                queue[(app_id, dev_eui)] = {
                    'dev_eui': dev_eui,
                    'pending_count': item.get('count'),
                    'pending_bytes': reported,
                    'oldest': item.get('oldest'),
                    'priority': item.get('priority') or 0,
                    'weight': item.get('weight') or 0,
                    'received': received,
                    'grant_id': None,
                    'grant_issued': None,
                    'grant_expires': None,
                    'result': None,
                    'status': None,
                    '_pending': pending,
                }

        lease_key = None
        lease_status = None
        if lease:
            lease_app = lease.get('app')
            lease_eui = lease.get('eui')
            grant_id = lease.get('grant_id')
            issued = lease.get('issued') or 0
            expires = lease.get('expires') or 0
            result = lease.get('result')
            completed = lease.get('completed')
            lease_key = (lease_app, lease_eui)
            if result is not None or completed is not None or (not issued and not expires):
                lease_status = STATUS_COMPLETED
            elif expires and now < expires + CLOCK_MARGIN:
                lease_status = STATUS_UPLOADING
            else:
                lease_status = STATUS_EXPIRED
            if lease_key not in queue and lease_status == STATUS_UPLOADING:
                queue[lease_key] = {
                    'dev_eui': lease_eui,
                    'pending_count': None,
                    'pending_bytes': 0,
                    'oldest': None,
                    'priority': 0,
                    'weight': 0,
                    'received': issued,
                    'grant_id': None,
                    'grant_issued': None,
                    'grant_expires': None,
                    'result': None,
                    'status': None,
                    '_pending': 0,
                }

        rows = []
        for key, row in queue.items():
            if lease and key == lease_key:
                status = lease_status
                row.update({
                    'grant_id': grant_id,
                    'grant_issued': issued or None,
                    'grant_expires': expires or None,
                    'result': result,
                })
            elif row['_pending'] > 0:
                status = STATUS_WAITING
            else:
                continue
            row['status'] = status
            row.pop('_pending')
            rows.append(row)

        rank = {STATUS_UPLOADING: 0, STATUS_WAITING: 1, STATUS_COMPLETED: 2, STATUS_EXPIRED: 3}
        rows.sort(key=lambda row: (
            rank.get(row['status'], 9),
            row['weight'] or 0,
            -(row['priority'] or 0),
            -(row['pending_bytes'] or 0),
            row['oldest'] if row['oldest'] is not None else 0,
            row['dev_eui'] or '',
        ))
        return rows
