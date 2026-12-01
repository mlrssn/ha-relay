#!/usr/bin/env python3
"""ha-relay — ONE server-side Home Assistant websocket, fanned out to any number of browsers as a live SSE stream.

Why: a dashboard that polls Home Assistant's REST API from many screens costs HA (and whatever sits in between) a
request per screen per poll, and putting an HA token in a browser hands that browser everything the token can do.
HA's own frontend gets every change pushed over `subscribe_entities`; this does the same ONCE, server-side, filters
it, and streams it as Server-Sent Events. The browser never holds an HA token, and ten open screens cost HA one
websocket.

READ-ONLY by design: there is no write path. Nothing here can call a service.

What leaves Home Assistant (put the stream behind your own authentication, e.g. nginx `auth_request`):
  - only DOMAINS (+ the single ids in EXTRA_IDS); never camera / device_tracker / zone / button / event / notify /
    text / update …
  - never an entity whose id matches DENY_ENTITY (geocoded addresses, public/LAN IPs, BSSIDs, SSIDs, IMEIs …)
  - only attributes in ATTRS, and never one whose key smells of a secret or a location (SECRET_KEY), nor a string
    value carrying `token=` (camera / media_player picture URLs do)
  All four are configurable (see CONFIG below); the defaults are the conservative set this was built with.

Freshness, built in (absent or old must read as STALE, never as last-good):
  - a healthy socket is not a live subscription: every AUDIT_EVERY s the relay asks HA for get_states (the
    authority) on the same socket and compares last_updated per streamed entity; an entity that HA updated
    > AUDIT_GRACE s ago but the relay never saw = the subscription is dead → reconnect + resync.
  - pings every PING_EVERY s; no pong in PING_TIMEOUT s → reconnect.
  - every client gets `health` every HEALTH_EVERY s with HA's connection state and the age of the last HA event;
    a client must treat a missing/old health or ha_connected=false as STALE.
  - a `: keepalive` comment every KEEPALIVE s, so a gone client is noticed even when nothing changes.
  - a stream lives at most STREAM_MAX s, then closes; EventSource reconnects, and a reverse proxy that checks
    the session with auth_request (which only runs at connect time) checks it again.

Endpoints (bind to 127.0.0.1 and put a reverse proxy in front; see examples/nginx.conf):
  GET /stream   text/event-stream: `snapshot` (full filtered state + areas) then `delta` batches + `health`
  GET /healthz  JSON counters (no entity data), for an uptime monitor
  GET /stats    READ-ONLY recorder queries on the same socket:
                kind=stat    → recorder/statistics_during_period (sensors only; period 5minute|hour|day; mean/min/max/change)
                kind=history → history/history_during_period, minimal + no attributes (state + time only)
                Same entity filter as the stream, ≤ STATS_MAX_IDS ids, bounded windows (STATS_MAX_H), cached
                STATS_TTL s, ≤ 2 HA queries at once. Never a service call.

CONFIG — environment:
  HA_WS_URL        ws://homeassistant.local:8123/api/websocket (default)
  HA_TOKEN         a long-lived access token (required). The relay only reads; it has been run with an admin
                   user's token, and a dedicated user is a good idea (a non-admin user is untested: the area and
                   device registries may need admin).
  HA_RELAY_LISTEN  127.0.0.1:5002 (default)
  HA_RELAY_CONFIG  optional JSON file, every key optional:
    {"domains": [...],          replaces DOMAINS
     "extra_ids": [...],        single entities from domains that are not streamed as a whole
     "deny_entity": "regex",    ADDED to DENY_ENTITY (an id matching either is never streamed)
     "extra_attrs": [...],      ADDED to ATTRS (SECRET_KEY still applies)
     "max_clients": 20, "stream_max": 600}
"""
import asyncio
import json
import os
import re
import sys
import time

from aiohttp import ClientSession, WSMsgType, web

HA_WS = os.environ.get("HA_WS_URL", "ws://homeassistant.local:8123/api/websocket")
HA_TOKEN = os.environ.get("HA_TOKEN", "")
LISTEN = os.environ.get("HA_RELAY_LISTEN", "127.0.0.1:5002")

DOMAINS = frozenset("""light switch sensor binary_sensor climate media_player person scene script
    input_boolean input_select input_number cover fan weather sun lock vacuum remote select number
    humidifier water_heater automation""".split())
# Single entities from domains that are NOT streamed as a whole (by exact id; set them in HA_RELAY_CONFIG "extra_ids")
EXTRA_IDS = frozenset()
DENY_ENTITY = re.compile(r"geocoded|bssid|ip_address|public_ip|local_ip|_ssid\b|_ssid$|wan_public_ip|"
                         r"latitude|longitude|imei|password|token|secret", re.I)
ATTRS = frozenset("""friendly_name unit_of_measurement device_class state_class icon supported_features
    brightness color_mode supported_color_modes color_temp_kelvin min_color_temp_kelvin max_color_temp_kelvin
    hs_color rgb_color xy_color effect effect_list entity_id
    current_temperature temperature target_temp_high target_temp_low hvac_action hvac_modes preset_mode
    preset_modes fan_mode fan_modes current_humidity humidity min_temp max_temp target_temp_step
    media_title media_artist media_album_name media_series_title media_season media_episode
    media_content_type media_duration media_position media_position_updated_at app_name source
    volume_level is_volume_muted current_position battery_level options min max step mode
    temperature_unit last_triggered next_rising next_setting elevation azimuth rising
    group_members next_state open_sensors""".split())   # group_members: speaker groups (entity ids only)
SECRET_KEY = re.compile(r"tok|pass|secret|key|lat|lon|gps|picture|url|addr|mac|ip$", re.I)

# /stats: what a client may ask the recorder for
STATS_DOMAINS = {"stat": frozenset({"sensor"}),
                 "history": frozenset("""sensor binary_sensor person weather climate light media_player switch
                     vacuum input_boolean cover fan lock""".split())}
STATS_MAX_IDS = 40
STATS_MAX_H = {"5minute": 48, "hour": 24 * 14, "day": 24 * 62, "history": 48}
STATS_TYPES = ("mean", "min", "max", "change")
STATS_TTL = 60
STATS_MAX_POINTS = 2000      # per history series: thinned by stride above this (state changes kept in order)

PING_EVERY, PING_TIMEOUT = 30, 10
AUDIT_EVERY, AUDIT_GRACE = 300, 60
HEALTH_EVERY = 15
KEEPALIVE = 20
BATCH = 0.5
STREAM_MAX = 600
MAX_CLIENTS = 20
QUEUE_MAX = 2000
BACKOFF = (1, 2, 5, 10, 30)


def load_config(path):
    """Apply an optional JSON config (HA_RELAY_CONFIG). Unknown keys are an error: a typo must not silently widen
    or narrow what is streamed."""
    global DOMAINS, EXTRA_IDS, DENY_ENTITY, ATTRS, MAX_CLIENTS, STREAM_MAX
    if not path:
        return
    with open(path) as f:
        c = json.load(f)
    unknown = set(c) - {"domains", "extra_ids", "deny_entity", "extra_attrs", "max_clients", "stream_max"}
    if unknown:
        raise SystemExit(f"ha-relay: unknown config key(s) in {path}: {', '.join(sorted(unknown))}")
    if "domains" in c:
        DOMAINS = frozenset(c["domains"])
    if "extra_ids" in c:
        EXTRA_IDS = frozenset(c["extra_ids"])
    if c.get("deny_entity"):
        DENY_ENTITY = re.compile(f"(?:{DENY_ENTITY.pattern})|(?:{c['deny_entity']})", re.I)
    if "extra_attrs" in c:
        ATTRS = ATTRS | frozenset(c["extra_attrs"])
    MAX_CLIENTS = int(c.get("max_clients", MAX_CLIENTS))
    STREAM_MAX = int(c.get("stream_max", STREAM_MAX))


load_config(os.environ.get("HA_RELAY_CONFIG"))


def log(*a):
    print(*a, flush=True)


# ---------- pure helpers (unit-tested) ----------
def allowed_entity(eid):
    return (eid.split(".", 1)[0] in DOMAINS or eid in EXTRA_IDS) and not DENY_ENTITY.search(eid)


def clean_value(v):
    if isinstance(v, str) and "token=" in v:
        return None
    return v


def clean_attrs(attrs):
    out = {}
    for k, v in (attrs or {}).items():
        if k in ATTRS and not SECRET_KEY.search(k):
            v = clean_value(v)
            if v is not None:
                out[k] = v
    return out


def expand(c):
    """HA compressed state → {s, a, lc, lu} (lu defaults to lc)."""
    lc = c.get("lc")
    return {"s": c.get("s"), "a": dict(c.get("a") or {}), "lc": lc, "lu": c.get("lu", lc)}


def apply_event(states, ev):
    """Apply one subscribe_entities event to the raw state dict. Returns the set of touched entity ids."""
    touched = set()
    for eid, c in (ev.get("a") or {}).items():
        states[eid] = expand(c)
        touched.add(eid)
    for eid, diff in (ev.get("c") or {}).items():
        cur = states.get(eid)
        if cur is None:
            continue
        plus = diff.get("+") or {}
        if "s" in plus:
            cur["s"] = plus["s"]
        if "lc" in plus:
            cur["lc"] = cur["lu"] = plus["lc"]
        elif "lu" in plus:
            cur["lu"] = plus["lu"]
        if "a" in plus:
            cur["a"].update(plus["a"])
        for k in ((diff.get("-") or {}).get("a") or []):
            cur["a"].pop(k, None)
        touched.add(eid)
    for eid in ev.get("r") or []:
        states.pop(eid, None)
        touched.add(eid)
    return touched


def public(eid, st, areas_of):
    return {"s": st["s"], "a": clean_attrs(st["a"]), "lc": st["lc"], "lu": st["lu"],
            "area": areas_of.get(eid)}


def parse_stats_query(q, now):
    """Validate a /stats query (a mapping of str → str). Returns a normalised dict or raises ValueError(reason).
    Fail closed: every id must pass the stream's own filter AND the kind's domain list, or nothing is asked."""
    kind = q.get("kind", "stat")
    if kind not in STATS_DOMAINS:
        raise ValueError("kind must be stat or history")
    ids = [i.strip() for i in (q.get("ids") or "").split(",") if i.strip()]
    if not ids:
        raise ValueError("ids missing")
    if len(ids) > STATS_MAX_IDS:
        raise ValueError(f"at most {STATS_MAX_IDS} ids")
    bad = [i for i in ids if not re.fullmatch(r"[a-z_]+\.[a-z0-9_]+", i) or not allowed_entity(i)
           or i.split(".", 1)[0] not in STATS_DOMAINS[kind]]
    if bad:
        raise ValueError(f"not allowed: {','.join(bad[:5])}")
    period = q.get("period", "hour") if kind == "stat" else "history"
    if period not in STATS_MAX_H:
        raise ValueError("period must be 5minute, hour or day")
    try:
        hours = float(q.get("hours", "24"))
    except ValueError:
        raise ValueError("hours must be a number")
    if not 0 < hours <= STATS_MAX_H[period]:
        raise ValueError(f"hours must be in (0, {STATS_MAX_H[period]}] for {period}")
    types = [t for t in (q.get("types") or "mean,change").split(",") if t]
    if kind == "stat" and (not types or any(t not in STATS_TYPES for t in types)):
        raise ValueError(f"types must be from {','.join(STATS_TYPES)}")
    return {"kind": kind, "ids": sorted(set(ids)), "period": period, "hours": hours,
            "types": types if kind == "stat" else [], "start": now - hours * 3600, "end": now}


def _iso(t):
    from datetime import datetime, timezone
    return datetime.fromtimestamp(t, timezone.utc).isoformat()


def _r3(v):
    return round(v, 3) if isinstance(v, float) else v


def stats_shape(qn, result):
    """HA recorder answer → compact {series: {id: [[t, v…]]}, cols, missing}. Numbers and states only."""
    series = {}
    if qn["kind"] == "stat":
        cols = ["t", *qn["types"]]
        for sid, rows in (result or {}).items():
            if sid not in qn["ids"]:
                continue
            series[sid] = [[round(r["start"] / 1000 if r["start"] > 1e11 else r["start"], 1),
                            *[_r3(r.get(t)) for t in qn["types"]]] for r in rows]
    else:
        cols = ["t", "s"]
        for eid, rows in (result or {}).items():
            if eid not in qn["ids"]:
                continue
            pts = [[round(r.get("lu") or r.get("lc") or 0, 1), r.get("s")] for r in rows]
            if len(pts) > STATS_MAX_POINTS:   # thin by stride, keep the last point (the current state)
                step = len(pts) / STATS_MAX_POINTS
                pts = [pts[int(i * step)] for i in range(STATS_MAX_POINTS - 1)] + [pts[-1]]
            series[eid] = pts
    return {"kind": qn["kind"], "period": qn["period"], "start": round(qn["start"], 1), "end": round(qn["end"], 1),
            "cols": cols, "series": series, "missing": [i for i in qn["ids"] if i not in series]}


def sse(event, data):
    return f"event: {event}\ndata: {json.dumps(data, separators=(',', ':'), ensure_ascii=False)}\n\n".encode()


# ---------- the relay ----------
class Relay:
    def __init__(self):
        self.states = {}          # raw (unfiltered) HA state, never sent as-is
        self.areas = {}           # area_id → name
        self.areas_of = {}        # entity_id → area_id (entity's own, else its device's)
        self.connected = False
        self.synced = False       # a full snapshot has arrived since the last connect
        self.last_event = 0.0
        self.last_pong = 0.0
        self.last_audit = 0.0
        self.audit_drift = 0
        self.reconnects = 0
        self.events = 0
        self.dropped_clients = 0
        self.clients = set()      # asyncio.Queue per client
        self.pending = set()
        self.removed = set()
        self.started = time.time()
        self._id = 0
        self._waiters = {}
        self._ws = None
        self._stats_cache = {}    # key → (epoch, body)
        self._stats_sem = None    # asyncio.Semaphore(2), made inside the loop
        self.stats_queries = 0

    # ----- HA side -----
    def _next(self):
        self._id += 1
        return self._id

    async def call(self, msg, timeout=30):
        mid = self._next()
        fut = asyncio.get_running_loop().create_future()
        self._waiters[mid] = fut
        await self._ws.send_str(json.dumps({**msg, "id": mid}))
        try:
            return await asyncio.wait_for(fut, timeout)
        finally:
            self._waiters.pop(mid, None)

    async def run_ha(self):
        attempt = 0
        async with ClientSession() as http:
            while True:
                try:
                    await self._session(http)
                    attempt = 0
                except asyncio.CancelledError:
                    raise
                except Exception as e:  # noqa: BLE001 — any failure = disconnected, resync on return
                    log(f"HA link down: {type(e).__name__}: {e}")
                self._mark_down()
                delay = BACKOFF[min(attempt, len(BACKOFF) - 1)]
                attempt += 1
                await asyncio.sleep(delay)

    def _mark_down(self):
        if self.connected:
            self.reconnects += 1
        self.connected = self.synced = False
        self._ws = None
        for f in self._waiters.values():
            if not f.done():
                f.set_exception(ConnectionError("HA link down"))
        self._waiters.clear()
        self.broadcast_health()

    async def _session(self, http):
        async with http.ws_connect(HA_WS, max_msg_size=64 * 1024 * 1024, heartbeat=None) as ws:
            m = await ws.receive_json(timeout=10)
            if m.get("type") != "auth_required":
                raise RuntimeError(f"unexpected hello {m.get('type')}")
            await ws.send_str(json.dumps({"type": "auth", "access_token": HA_TOKEN}))
            m = await ws.receive_json(timeout=10)
            if m.get("type") != "auth_ok":
                raise RuntimeError(f"auth failed: {m.get('type')}")
            self._ws = ws
            self.connected = True
            self.last_pong = time.time()
            log(f"HA connected (ha {m.get('ha_version')})")
            reader = asyncio.create_task(self._reader(ws))
            pinger = auditor = None
            try:
                await self._load_areas()
                self._sub_id = self._next()
                await ws.send_str(json.dumps({"id": self._sub_id, "type": "subscribe_entities"}))
                pinger = asyncio.create_task(self._pinger())
                auditor = asyncio.create_task(self._auditor())
                done, _ = await asyncio.wait({reader, pinger, auditor}, return_when=asyncio.FIRST_COMPLETED)
                for t in done:
                    t.result()   # re-raise why we stopped
                raise ConnectionError("HA link task ended")
            finally:
                for t in (reader, pinger, auditor):
                    if t:
                        t.cancel()

    async def _load_areas(self):
        """Areas are display sugar: on any failure stream without them (area = null), never block."""
        try:
            areas = (await self.call({"type": "config/area_registry/list"}))["result"]
            ents = (await self.call({"type": "config/entity_registry/list_for_display"}))["result"]
            devs = (await self.call({"type": "config/device_registry/list"}))["result"]
            dev_area = {d["id"]: d.get("area_id") for d in devs}
            self.areas = {a["area_id"]: a["name"] for a in areas}
            of = {}
            for e in ents.get("entities", []):
                a = e.get("ai") or dev_area.get(e.get("di"))
                if a:
                    of[e["ei"]] = a
            self.areas_of = of
        except Exception as e:  # noqa: BLE001
            log(f"areas unavailable: {type(e).__name__}: {e}")

    async def _reader(self, ws):
        async for msg in ws:
            if msg.type != WSMsgType.TEXT:
                if msg.type in (WSMsgType.CLOSED, WSMsgType.ERROR):
                    break
                continue
            data = json.loads(msg.data)
            for m in data if isinstance(data, list) else [data]:
                self._on_message(m)
        raise ConnectionError("HA closed the websocket")

    def _on_message(self, m):
        t = m.get("type")
        if t == "event" and m.get("id") == getattr(self, "_sub_id", None):
            ev = m.get("event") or {}
            first = not self.synced and "a" in ev and not ev.get("c")
            if first:
                self.states = {}
            touched = apply_event(self.states, ev)
            self.last_event = time.time()
            self.events += 1
            if first:
                self.synced = True
                self.pending.clear()
                self.removed.clear()
                log(f"snapshot: {len(self.states)} entities, {sum(allowed_entity(e) for e in self.states)} streamed")
                self.broadcast_snapshot()
            else:
                for eid in touched:
                    if allowed_entity(eid):
                        (self.pending if eid in self.states else self.removed).add(eid)
        elif t == "pong":
            self.last_pong = time.time()
            f = self._waiters.get(m.get("id"))
            if f and not f.done():
                f.set_result(m)
        elif t == "result":
            f = self._waiters.get(m.get("id"))
            if f and not f.done():
                f.set_result(m)

    async def _pinger(self):
        while True:
            await asyncio.sleep(PING_EVERY)
            try:
                await self.call({"type": "ping"}, timeout=PING_TIMEOUT)
            except asyncio.TimeoutError:
                raise ConnectionError(f"no pong in {PING_TIMEOUT}s")

    async def _auditor(self):
        while True:
            await asyncio.sleep(AUDIT_EVERY)
            if not self.synced:
                continue
            res = (await self.call({"type": "get_states"}, timeout=60))["result"]
            drift = self.audit(res, time.time())
            self.last_audit = time.time()
            self.audit_drift = len(drift)
            if drift:
                log(f"AUDIT: subscription missed {len(drift)} updates (e.g. {sorted(drift)[:3]}) → resync")
                raise ConnectionError("subscription drift")

    def audit(self, ha_states, now):
        """Entities HA updated more than AUDIT_GRACE s ago that the relay's copy has not seen."""
        drift = set()
        for s in ha_states:
            eid = s["entity_id"]
            if not allowed_entity(eid):
                continue
            lu = _ts(s.get("last_updated"))
            mine = self.states.get(eid)
            if lu is None or now - lu < AUDIT_GRACE:
                continue
            if mine is None or (mine.get("lu") or 0) < lu - 1:
                drift.add(eid)
        return drift

    # ----- client side -----
    def snapshot_msg(self):
        ents = {eid: public(eid, st, self.areas_of) for eid, st in self.states.items() if allowed_entity(eid)}
        return sse("snapshot", {"generated_epoch": time.time(), "ha_connected": self.connected,
                                "synced": self.synced, "last_event_epoch": self.last_event or None,
                                "areas": self.areas, "entities": ents})

    def health(self):
        now = time.time()
        return {"epoch": now, "ha_connected": self.connected, "synced": self.synced,
                "last_event_epoch": self.last_event or None,
                "last_event_age_s": round(now - self.last_event, 1) if self.last_event else None,
                "last_pong_age_s": round(now - self.last_pong, 1) if self.last_pong else None}

    def _push(self, data):
        for q in list(self.clients):
            try:
                q.put_nowait(data)
            except asyncio.QueueFull:   # a stuck reader: drop it; its EventSource reconnects to a snapshot
                self.clients.discard(q)
                self.dropped_clients += 1

    def broadcast_snapshot(self):
        if self.clients:
            self._push(self.snapshot_msg())

    def broadcast_health(self):
        if self.clients:
            self._push(sse("health", self.health()))

    async def run_batcher(self):
        while True:
            await asyncio.sleep(BATCH)
            if not (self.pending or self.removed) or not self.synced:
                continue
            changed = {eid: public(eid, self.states[eid], self.areas_of) for eid in self.pending if eid in self.states}
            removed = sorted(self.removed)
            self.pending.clear()
            self.removed.clear()
            if self.clients:
                self._push(sse("delta", {"epoch": time.time(), "changed": changed, "removed": removed}))

    async def run_health(self):
        while True:
            await asyncio.sleep(HEALTH_EVERY)
            self.broadcast_health()

    async def stream(self, request):
        if len(self.clients) >= MAX_CLIENTS:
            return web.Response(status=503, text="too many streams")
        resp = web.StreamResponse(headers={"Content-Type": "text/event-stream", "Cache-Control": "no-cache",
                                           "X-Accel-Buffering": "no"})
        await resp.prepare(request)
        q = asyncio.Queue(QUEUE_MAX)
        self.clients.add(q)
        end = time.time() + STREAM_MAX
        try:
            await resp.write(b"retry: 2000\n\n")
            await resp.write(self.snapshot_msg() if self.synced else sse("health", self.health()))
            while True:
                left = end - time.time()
                if left <= 0:
                    break
                try:
                    data = await asyncio.wait_for(q.get(), timeout=min(left, KEEPALIVE))
                except asyncio.TimeoutError:
                    await resp.write(b": keepalive\n\n")   # finds a gone client (and keeps proxies open)
                    continue
                if q not in self.clients:   # dropped for falling behind
                    break
                await resp.write(data)
        except (ConnectionResetError, asyncio.CancelledError):
            pass
        finally:
            self.clients.discard(q)
        return resp

    async def stats(self, request):
        now = time.time()
        try:
            qn = parse_stats_query(request.query, now)
        except ValueError as e:
            return web.json_response({"error": str(e)}, status=400)
        if not (self.connected and self._ws):
            return web.json_response({"error": "Home Assistant link down at the relay"}, status=503)
        key = (qn["kind"], tuple(qn["ids"]), qn["period"], round(qn["hours"], 3), tuple(qn["types"]))
        hit = self._stats_cache.get(key)
        if hit and now - hit[0] < STATS_TTL:
            return web.Response(body=hit[1], content_type="application/json")
        if self._stats_sem is None:
            self._stats_sem = asyncio.Semaphore(2)
        if qn["kind"] == "stat":
            msg = {"type": "recorder/statistics_during_period", "start_time": _iso(qn["start"]),
                   "end_time": _iso(qn["end"]), "statistic_ids": qn["ids"], "period": qn["period"],
                   "types": qn["types"]}
        else:
            msg = {"type": "history/history_during_period", "start_time": _iso(qn["start"]),
                   "end_time": _iso(qn["end"]), "entity_ids": qn["ids"], "minimal_response": True,
                   "no_attributes": True, "significant_changes_only": False}
        try:
            async with self._stats_sem:
                res = await self.call(msg, timeout=20)
        except (asyncio.TimeoutError, ConnectionError) as e:
            return web.json_response({"error": f"recorder did not answer ({type(e).__name__})"}, status=504)
        if not res.get("success", False):
            return web.json_response({"error": "recorder refused the query"}, status=502)
        out = stats_shape(qn, res.get("result"))
        out["generated_epoch"] = round(now, 1)
        body = json.dumps(out, separators=(",", ":"), ensure_ascii=False).encode()
        self.stats_queries += 1
        if len(self._stats_cache) > 64:
            self._stats_cache = {k: v for k, v in self._stats_cache.items() if now - v[0] < STATS_TTL}
        self._stats_cache[key] = (now, body)
        return web.Response(body=body, content_type="application/json")

    async def healthz(self, request):
        h = self.health()
        h.update(started_epoch=self.started, reconnects=self.reconnects, events=self.events,
                 entities_total=len(self.states), entities_streamed=sum(allowed_entity(e) for e in self.states),
                 areas=len(self.areas), clients=len(self.clients), dropped_clients=self.dropped_clients,
                 last_audit_age_s=round(time.time() - self.last_audit, 1) if self.last_audit else None,
                 audit_drift=self.audit_drift, stats_queries=self.stats_queries)
        ok = self.connected and self.synced and h["last_pong_age_s"] is not None and h["last_pong_age_s"] < PING_EVERY + PING_TIMEOUT + 5
        return web.json_response(h, status=200 if ok else 503)


def _ts(iso):
    if not iso:
        return None
    try:
        from datetime import datetime
        return datetime.fromisoformat(iso).timestamp()
    except ValueError:
        return None


async def main():
    if not HA_TOKEN:
        sys.exit("HA_TOKEN missing")
    relay = Relay()
    app = web.Application()
    app.router.add_get("/stream", relay.stream)
    app.router.add_get("/healthz", relay.healthz)
    app.router.add_get("/stats", relay.stats)
    runner = web.AppRunner(app, access_log=None, shutdown_timeout=2)
    await runner.setup()
    host, port = LISTEN.rsplit(":", 1)
    await web.TCPSite(runner, host, int(port)).start()
    log(f"ha-relay listening on {LISTEN}")
    await asyncio.gather(relay.run_ha(), relay.run_batcher(), relay.run_health())


if __name__ == "__main__":
    asyncio.run(main())
