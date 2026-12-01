"""Offline tests for ha_relay: a fake HA websocket server, the real relay, a real SSE client.

    python3 -m unittest test_ha_relay.py
"""
import asyncio
import importlib.util
import json
import os
import time
import unittest

from aiohttp import ClientSession, web

_spec = importlib.util.spec_from_file_location("ha_relay", os.path.join(os.path.dirname(__file__), "ha_relay.py"))
R = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(R)

NOW = time.time()


def initial():
    return {"a": {
        "light.kitchen": {"s": "on", "a": {"friendly_name": "Kitchen", "brightness": 200,
                                       "entity_picture": "/api/x?token=abc"}, "c": "x", "lc": NOW - 100},
        "sensor.temp_kitchen": {"s": "21.5", "a": {"unit_of_measurement": "°C", "latitude": 55.4}, "c": "x",
                            "lc": NOW - 50, "lu": NOW - 5},
        "camera.garden": {"s": "idle", "a": {"access_token": "SECRET"}, "c": "x", "lc": NOW},
        "sensor.pixel_geocoded_location": {"s": "1 Main Street, Springfield", "a": {}, "c": "x", "lc": NOW},
        "media_player.tv": {"s": "playing", "a": {"media_title": "Film", "source": "/api/p?token=zzz"},
                            "c": "x", "lc": NOW},
    }}


class Pure(unittest.TestCase):
    def test_apply_event_add_change_remove(self):
        st = {}
        R.apply_event(st, initial())
        self.assertEqual(st["sensor.temp_kitchen"]["lu"], NOW - 5)
        self.assertEqual(st["light.kitchen"]["lu"], NOW - 100)          # lu defaults to lc
        R.apply_event(st, {"c": {"light.kitchen": {"+": {"s": "off", "lc": NOW}, "-": {"a": ["brightness"]}}}})
        self.assertEqual(st["light.kitchen"]["s"], "off")
        self.assertEqual(st["light.kitchen"]["lu"], NOW)                 # lc change moves lu too
        self.assertNotIn("brightness", st["light.kitchen"]["a"])
        R.apply_event(st, {"c": {"sensor.temp_kitchen": {"+": {"a": {"unit_of_measurement": "C"}, "lu": NOW + 1}}}})
        self.assertEqual(st["sensor.temp_kitchen"]["lc"], NOW - 50)      # attr-only update keeps lc
        self.assertEqual(st["sensor.temp_kitchen"]["lu"], NOW + 1)
        t = R.apply_event(st, {"r": ["light.kitchen"]})
        self.assertNotIn("light.kitchen", st)
        self.assertEqual(t, {"light.kitchen"})

    def test_filters(self):
        self.assertFalse(R.allowed_entity("camera.garden"))
        self.assertFalse(R.allowed_entity("device_tracker.pixel"))
        self.assertFalse(R.allowed_entity("sensor.alex_phone_geocoded_location"))
        self.assertFalse(R.allowed_entity("sensor.sam_phone_public_ip_address"))
        self.assertFalse(R.allowed_entity("sensor.sam_phone_wi_fi_bssid"))
        self.assertFalse(R.allowed_entity("sensor.garden_camera_network_ssid"))
        self.assertTrue(R.allowed_entity("light.kitchen"))
        self.assertTrue(R.allowed_entity("sensor.wan_download"))
        a = R.clean_attrs({"friendly_name": "x", "entity_picture": "/p", "latitude": 1, "access_token": "t",
                           "source": "/api/p?token=1", "media_title": "ok", "random_new_attr": 3})
        self.assertEqual(a, {"friendly_name": "x", "media_title": "ok"})
        for e in ("input_datetime.cleaned_kitchen", "alarm_control_panel.home"):    # not streamed unless configured
            self.assertFalse(R.allowed_entity(e), e)
        al = R.clean_attrs({"next_state": "disarmed", "open_sensors": {"binary_sensor.front_door": "on"}, "code_format": None, "changed_by": "x"})
        self.assertEqual(al, {"next_state": "disarmed", "open_sensors": {"binary_sensor.front_door": "on"}})
        g = R.clean_attrs({"group_members": ["media_player.soundbar", "media_player.speaker_2"], "entity_picture_local": "/x"})
        self.assertEqual(g, {"group_members": ["media_player.soundbar", "media_player.speaker_2"]})

    def test_config_file(self):
        import tempfile
        saved = (R.DOMAINS, R.EXTRA_IDS, R.DENY_ENTITY, R.ATTRS, R.MAX_CLIENTS, R.STREAM_MAX)
        try:
            with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as f:
                json.dump({"extra_ids": ["input_datetime.cleaned_kitchen", "alarm_control_panel.home"],
                           "deny_entity": "guest_room", "extra_attrs": ["code_arm_required"], "max_clients": 5}, f)
            R.load_config(f.name)
            self.assertTrue(R.allowed_entity("input_datetime.cleaned_kitchen"))
            self.assertTrue(R.allowed_entity("alarm_control_panel.home"))
            self.assertFalse(R.allowed_entity("alarm_control_panel.other"))       # only the exact ids
            self.assertFalse(R.allowed_entity("light.guest_room"))                # the added deny pattern
            self.assertFalse(R.allowed_entity("sensor.alex_phone_geocoded_location"))   # the built-in one still applies
            self.assertEqual(R.clean_attrs({"code_arm_required": True, "latitude": 1}), {"code_arm_required": True})
            self.assertEqual(R.MAX_CLIENTS, 5)
            with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as f:
                json.dump({"extra_id": ["typo"]}, f)
            with self.assertRaises(SystemExit):                                   # a typo must not pass silently
                R.load_config(f.name)
        finally:
            R.DOMAINS, R.EXTRA_IDS, R.DENY_ENTITY, R.ATTRS, R.MAX_CLIENTS, R.STREAM_MAX = saved

    def test_stats_query_fails_closed(self):
        ok = R.parse_stats_query({"ids": "sensor.temp_kitchen,sensor.temp_kitchen", "period": "hour", "hours": "48"}, NOW)
        self.assertEqual(ok["ids"], ["sensor.temp_kitchen"])
        self.assertEqual(ok["types"], ["mean", "change"])
        self.assertAlmostEqual(ok["start"], NOW - 48 * 3600)
        bad = [{"ids": "camera.garden"}, {"ids": "device_tracker.pixel", "kind": "history"},
               {"ids": "sensor.pixel_geocoded_location"}, {"ids": "light.kitchen"},            # stat = sensors only
               {"ids": "sensor.x", "period": "5minute", "hours": "49"}, {"ids": "sensor.x", "hours": "0"},
               {"ids": "sensor.x", "hours": "nan"}, {"ids": "sensor.x", "types": "sum"},
               {"ids": "sensor.x", "kind": "write"}, {"ids": ""}, {"ids": "Sensor.X"},
               {"ids": ",".join(f"sensor.s{i}" for i in range(41))},
               {"ids": "light.kitchen", "kind": "history", "hours": "49"}, {"ids": "zone.home", "kind": "history"}]
        for q in bad:
            with self.assertRaises(ValueError, msg=q):
                R.parse_stats_query(q, NOW)
        h = R.parse_stats_query({"ids": "light.kitchen,person.a", "kind": "history", "hours": "6"}, NOW)
        self.assertEqual((h["period"], h["types"]), ("history", []))

    def test_stats_shape_only_asked_ids(self):
        qn = R.parse_stats_query({"ids": "sensor.a,sensor.b", "types": "mean"}, NOW)
        out = R.stats_shape(qn, {"sensor.a": [{"start": 1795000000000, "mean": 2.5, "max": 9}],
                                 "sensor.evil": [{"start": 1, "mean": 1}]})
        self.assertEqual(out["series"], {"sensor.a": [[1795000000.0, 2.5]]})
        self.assertEqual(out["missing"], ["sensor.b"])
        self.assertEqual(out["cols"], ["t", "mean"])
        R.STATS_MAX_POINTS, keep = 10, R.STATS_MAX_POINTS
        try:
            qh = R.parse_stats_query({"ids": "light.kitchen", "kind": "history"}, NOW)
            pts = R.stats_shape(qh, {"light.kitchen": [{"s": str(i), "lu": i} for i in range(100)]})["series"]["light.kitchen"]
            self.assertEqual(len(pts), 10)
            self.assertEqual(pts[-1], [99, "99"])
        finally:
            R.STATS_MAX_POINTS = keep

    def test_audit(self):
        r = R.Relay()
        R.apply_event(r.states, initial())
        iso = lambda t: __import__("datetime").datetime.fromtimestamp(t).astimezone().isoformat()
        ok = [{"entity_id": "sensor.temp_kitchen", "last_updated": iso(NOW - 5)}]
        self.assertEqual(r.audit(ok, NOW + 120), set())
        missed = [{"entity_id": "sensor.temp_kitchen", "last_updated": iso(NOW + 30)}]     # HA saw it, we did not
        self.assertEqual(r.audit(missed, NOW + 120), {"sensor.temp_kitchen"})
        self.assertEqual(r.audit(missed, NOW + 60), set())                              # inside the grace
        cam = [{"entity_id": "camera.garden", "last_updated": iso(NOW + 30)}]             # not streamed: ignored
        self.assertEqual(r.audit(cam, NOW + 120), set())


class FakeHA:
    def __init__(self):
        self.conns = 0
        self.auth_ok = True
        self.ws = None
        self.get_states = []
        self.sub = None
        self.recorder = 0
        self.last_query = None

    async def handler(self, request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        self.conns += 1
        self.ws = ws
        await ws.send_json({"type": "auth_required"})
        m = await ws.receive_json()
        if not self.auth_ok or m.get("access_token") != "T":
            await ws.send_json({"type": "auth_invalid"})
            await ws.close()
            return ws
        await ws.send_json({"type": "auth_ok", "ha_version": "fake"})
        async for msg in ws:
            m = json.loads(msg.data)
            t, mid = m["type"], m["id"]
            if t == "ping":
                await ws.send_json({"id": mid, "type": "pong"})
            elif t == "config/area_registry/list":
                await ws.send_json({"id": mid, "type": "result", "success": True,
                                    "result": [{"area_id": "kitchen", "name": "Kitchen"}]})
            elif t == "config/entity_registry/list_for_display":
                await ws.send_json({"id": mid, "type": "result", "success": True,
                                    "result": {"entities": [{"ei": "light.kitchen", "ai": "kitchen"},
                                                            {"ei": "sensor.temp_kitchen", "di": "d1"}]}})
            elif t == "config/device_registry/list":
                await ws.send_json({"id": mid, "type": "result", "success": True,
                                    "result": [{"id": "d1", "area_id": "kitchen"}]})
            elif t == "subscribe_entities":
                self.sub = mid
                await ws.send_json({"id": mid, "type": "result", "success": True, "result": None})
                await ws.send_json({"id": mid, "type": "event", "event": initial()})
            elif t == "recorder/statistics_during_period":
                self.recorder += 1
                self.last_query = m
                await ws.send_json({"id": mid, "type": "result", "success": True, "result": {
                    "sensor.temp_kitchen": [{"start": int((NOW - 7200) * 1000), "end": int((NOW - 3600) * 1000),
                                         "mean": 21.0, "change": None},
                                        {"start": int((NOW - 3600) * 1000), "end": int(NOW * 1000), "mean": 21.4}],
                    "sensor.sneaky_extra": [{"start": 0, "mean": 1}]}})
            elif t == "history/history_during_period":
                self.recorder += 1
                self.last_query = m
                await ws.send_json({"id": mid, "type": "result", "success": True, "result": {
                    "light.kitchen": [{"s": "off", "lu": NOW - 900}, {"s": "on", "lu": NOW - 100}]}})
            elif t == "get_states":
                await ws.send_json({"id": mid, "type": "result", "success": True, "result": self.get_states})
        return ws

    async def change(self, ev):
        await self.ws.send_json({"id": self.sub, "type": "event", "event": ev})


async def read_events(resp, n, timeout=5):
    out, buf = [], b""
    end = time.time() + timeout
    while len(out) < n and time.time() < end:
        chunk = await asyncio.wait_for(resp.content.readany(), timeout=end - time.time())
        buf += chunk
        while b"\n\n" in buf:
            block, buf = buf.split(b"\n\n", 1)
            ev = data = None
            for line in block.decode().splitlines():
                if line.startswith("event: "):
                    ev = line[7:]
                elif line.startswith("data: "):
                    data = json.loads(line[6:])
            if ev:
                out.append((ev, data))
    return out


class Live(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.ha = FakeHA()
        app = web.Application()
        app.router.add_get("/api/websocket", self.ha.handler)
        self.ha_runner = web.AppRunner(app)
        await self.ha_runner.setup()
        site = web.TCPSite(self.ha_runner, "127.0.0.1", 0)
        await site.start()
        port = site._server.sockets[0].getsockname()[1]
        R.HA_WS, R.HA_TOKEN = f"ws://127.0.0.1:{port}/api/websocket", "T"
        R.BACKOFF, R.BATCH, R.HEALTH_EVERY, R.KEEPALIVE = (0.1,), 0.05, 0.3, 0.3
        R.PING_EVERY, R.PING_TIMEOUT, R.AUDIT_EVERY, R.AUDIT_GRACE = 60, 5, 0.3, 60
        self.relay = R.Relay()
        rapp = web.Application()
        rapp.router.add_get("/stream", self.relay.stream)
        rapp.router.add_get("/healthz", self.relay.healthz)
        rapp.router.add_get("/stats", self.relay.stats)
        self.r_runner = web.AppRunner(rapp)
        await self.r_runner.setup()
        rsite = web.TCPSite(self.r_runner, "127.0.0.1", 0)
        await rsite.start()
        self.rurl = f"http://127.0.0.1:{rsite._server.sockets[0].getsockname()[1]}"
        self.tasks = [asyncio.create_task(t) for t in (self.relay.run_ha(), self.relay.run_batcher(),
                                                         self.relay.run_health())]
        self.http = ClientSession()
        for _ in range(50):
            if self.relay.synced:
                break
            await asyncio.sleep(0.05)

    async def asyncTearDown(self):
        for t in self.tasks:
            t.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        await self.http.close()
        await self.r_runner.cleanup()
        await self.ha_runner.cleanup()

    async def test_snapshot_filtered_then_delta(self):
        async with self.http.get(self.rurl + "/stream") as resp:
            self.assertEqual(resp.headers["Content-Type"], "text/event-stream")
            [(ev, snap)] = await read_events(resp, 1)
            self.assertEqual(ev, "snapshot")
            ents = snap["entities"]
            self.assertEqual(set(ents), {"light.kitchen", "sensor.temp_kitchen", "media_player.tv"})
            self.assertEqual(ents["light.kitchen"]["area"], "kitchen")
            self.assertEqual(ents["sensor.temp_kitchen"]["area"], "kitchen")              # via its device
            self.assertEqual(snap["areas"], {"kitchen": "Kitchen"})
            raw = json.dumps(snap)
            for bad in ("token", "SECRET", "latitude", "Main Street", "entity_picture", "camera."):
                self.assertNotIn(bad, raw)
            await self.ha.change({"c": {"light.kitchen": {"+": {"s": "off", "lc": NOW + 1}}}})
            await self.ha.change({"c": {"camera.garden": {"+": {"s": "streaming", "lc": NOW + 1}}}})
            evs = await read_events(resp, 1)
            deltas = [d for e, d in evs if e == "delta"]
            while not deltas:
                deltas = [d for e, d in await read_events(resp, 1) if e == "delta"]
            self.assertEqual(deltas[0]["changed"]["light.kitchen"]["s"], "off")
            self.assertNotIn("camera.garden", deltas[0]["changed"])

    async def test_reconnect_resyncs_and_reports_down(self):
        async with self.http.get(self.rurl + "/stream") as resp:
            await read_events(resp, 1)
            self.ha.auth_ok = False            # the next connect will fail: a window where HA is "down"
            await self.ha.ws.close()
            evs = await read_events(resp, 3)
            self.assertIn(("health", False), [(e, d["ha_connected"]) for e, d in evs if e == "health"])
            self.ha.auth_ok = True
            got_snap = False
            for _ in range(10):
                if any(e == "snapshot" for e, _ in await read_events(resp, 1)):
                    got_snap = True
                    break
            self.assertTrue(got_snap, "no resync snapshot after HA came back")
            self.assertGreaterEqual(self.relay.reconnects, 1)

    async def test_audit_drift_forces_resync(self):
        iso = __import__("datetime").datetime.fromtimestamp(time.time() + 3600).astimezone().isoformat()
        conns = self.ha.conns
        R.AUDIT_GRACE = -10_000                # every HA-newer entity counts at once
        self.ha.get_states = [{"entity_id": "sensor.temp_kitchen", "last_updated": iso}]
        for _ in range(40):
            if self.ha.conns > conns:
                break
            await asyncio.sleep(0.05)
        self.assertGreater(self.ha.conns, conns, "drift did not force a reconnect")
        R.AUDIT_GRACE = 60

    async def test_healthz(self):
        async with self.http.get(self.rurl + "/healthz") as r:
            self.assertEqual(r.status, 200)
            h = await r.json()
            self.assertTrue(h["ha_connected"] and h["synced"])
            self.assertEqual(h["entities_streamed"], 3)
            self.assertNotIn("entities", h)

    async def test_stats_live_cached_and_denied(self):
        u = self.rurl + "/stats?ids=sensor.temp_kitchen,sensor.sneaky_extra&period=hour&hours=3"
        async with self.http.get(u) as r:
            self.assertEqual(r.status, 200)
            d = await r.json()
        self.assertEqual(self.ha.last_query["statistic_ids"], ["sensor.sneaky_extra", "sensor.temp_kitchen"])
        self.assertEqual(d["series"]["sensor.temp_kitchen"][1][1], 21.4)
        async with self.http.get(u) as r:                       # cached: HA is not asked again
            self.assertEqual(r.status, 200)
        self.assertEqual(self.ha.recorder, 1)
        async with self.http.get(self.rurl + "/stats?ids=light.kitchen&kind=history&hours=1") as r:
            h = await r.json()
        self.assertEqual(self.ha.last_query["type"], "history/history_during_period")
        self.assertTrue(self.ha.last_query["no_attributes"] and self.ha.last_query["minimal_response"])
        self.assertEqual(h["series"]["light.kitchen"][-1][1], "on")
        n = self.ha.recorder
        for q in ("ids=camera.garden", "ids=device_tracker.pixel&kind=history", "ids=sensor.x&hours=999"):
            async with self.http.get(self.rurl + "/stats?" + q) as r:
                self.assertEqual(r.status, 400, q)
                self.assertIn("error", await r.json())
        self.assertEqual(self.ha.recorder, n, "a refused query reached HA")

    async def test_stats_503_when_ha_down(self):
        self.relay.connected = False
        async with self.http.get(self.rurl + "/stats?ids=sensor.temp_kitchen") as r:
            self.assertEqual(r.status, 503)

    async def test_stream_max_lifetime(self):
        R.STREAM_MAX = 0.5
        try:
            async with self.http.get(self.rurl + "/stream") as resp:
                t = time.time()
                await asyncio.wait_for(resp.read(), timeout=5)       # returns when the server ends it
                self.assertLess(time.time() - t, 3)
        finally:
            R.STREAM_MAX = 600


if __name__ == "__main__":
    unittest.main()
