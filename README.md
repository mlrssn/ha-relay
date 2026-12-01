# ha-relay

**One Home Assistant websocket, fanned out to any number of browsers as a live, read-only,
filtered stream.**

A dashboard that polls Home Assistant from many screens costs a request per screen per poll,
and a dashboard that talks to HA directly needs an HA token in the browser, which can do
everything that token can do. Home Assistant's own frontend avoids polling: it gets every
change pushed over the `subscribe_entities` websocket command. `ha-relay` does the same,
once, on a server, then **filters** the result and streams it to browsers as
[Server-Sent Events](https://developer.mozilla.org/docs/Web/API/Server-sent_events).

- the browser never holds an HA token; ten open screens cost HA one connection
- **read-only by design**: there is no code path that can call a service
- you choose what leaves Home Assistant: domains, single entities, attributes; secrets,
  locations, IPs and picture URLs (which carry tokens) are dropped by default
- built to say when it is **stale** rather than keep showing old values

It was built to replace polling that had grown a small API server into running out of memory,
and has fed a live home dashboard since November 2026.

## What a client gets

`GET /stream` (`text/event-stream`):

| event | data |
|---|---|
| `snapshot` | on connect: `{entities: {id: {s, a, lc, lu, area}}, areas: {id: name}, ha_connected, synced, …}` |
| `delta` | batched every 0.5 s: `{epoch, changed: {id: {s, a, lc, lu, area}}, removed: [ids]}` |
| `health` | every 15 s: `{epoch, ha_connected, synced, last_event_age_s, last_pong_age_s}` |

`s` is the state, `a` the filtered attributes, `lc`/`lu` HA's last-changed / last-updated
(epoch seconds). `GET /healthz` returns counters only (no entity data), for an uptime monitor.

`GET /stats` answers read-only recorder questions over the same socket:
`?ids=sensor.a,sensor.b&period=hour&hours=48` (statistics: mean/min/max/change) or
`?ids=light.x&kind=history&hours=6` (state + time only). The same entity filter applies, ids
and time windows are bounded, answers are cached for 60 s, and at most two queries run at once.

**A client must treat silence as stale:** no `health` for ~45 s, `ha_connected: false` or
`synced: false` means *do not trust what is on screen*. `examples/client.html` shows how.

## Not fooled by a healthy socket

A websocket can stay open while the subscription inside it has silently stopped delivering.
Every 5 minutes the relay asks HA for `get_states` on the same socket and compares
`last_updated` for every streamed entity; anything HA changed more than a minute ago that the
relay never heard about means the subscription is dead, so it reconnects and resyncs. On top
of that: a ping every 30 s (no pong in 10 s → reconnect), `health` to every client every 15 s,
a keepalive comment every 20 s so a client that went away is noticed even when nothing
changes, and every stream closes after 10 minutes so the client reconnects through your
login check again.

## Run it

```bash
pip install -r requirements.txt          # aiohttp
export HA_TOKEN=...                      # a long-lived access token
export HA_WS_URL=ws://homeassistant.local:8123/api/websocket
python3 ha_relay.py                      # listens on 127.0.0.1:5002
```

The relay only reads. It has been run with an admin user's token; a dedicated user is a good
idea, but a non-admin user is untested (reading the area and device registries may need admin).

For a service: `examples/ha-relay.service` (systemd, with a memory cap and filesystem
protection). **Do not expose port 5002.** Bind to `127.0.0.1` and put your reverse proxy and
login in front: `examples/nginx.conf` (SSE needs `proxy_buffering off`, and `auth_request`
only runs at connect time, which is why streams are capped).

## Choose what leaves Home Assistant

Defaults: lights, switches, sensors, climate, media players, people, scenes, scripts, covers,
fans, weather, sun, locks, vacuums and similar domains. Never streamed: cameras, device
trackers, zones, buttons, events, notify, text and update entities. Attributes are an
allow-list (friendly name, units, brightness and colour, climate, media titles, …); any
attribute whose name looks like a token, password, key, location, URL, address, MAC or IP is
dropped, and so is any string value containing `token=`.

To change it, point `HA_RELAY_CONFIG` at a JSON file (every key optional,
`examples/config.example.json`):

| key | effect |
|---|---|
| `domains` | replaces the streamed domains |
| `extra_ids` | single entities from domains that are not streamed as a whole (e.g. one `alarm_control_panel`) |
| `deny_entity` | a regex ADDED to the built-in deny list (an entity id matching either is never streamed) |
| `extra_attrs` | attributes ADDED to the allow-list (the secret/location rule still applies) |
| `max_clients`, `stream_max` | limits (defaults 20 and 600 s) |

An unknown key stops the relay at start: a typo must not quietly widen or narrow the stream.

## Tests

```bash
python3 -m unittest test_ha_relay.py
```

Offline: a fake Home Assistant websocket server, the real relay, a real SSE client. They cover
the filters (cameras, geocoded locations, IPs, BSSIDs, tokens in URLs), the config file, the
snapshot then delta, a dropped HA connection being reported and resynced, the audit forcing a
resync when the subscription misses an update, `/healthz`, `/stats` (live, cached, denied, 503
while HA is down) and the stream lifetime cap.

## License

[MIT](LICENSE)
