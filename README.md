# Sense Dashboard Web Console

This folder now contains a browser-based dashboard built from `detailed design.md`.

## What it includes

- Five-tab dashboard matching the spec: `MQTT`, `Sense HAT`, `Publish`, `RTSP`, `Cam`
- Night-mode glass UI with reusable panel, status, and metric patterns
- Local persistence for broker, stream, and camera defaults via `localStorage`
- Minimal MQTT 3.1.1 client over WebSockets for connect, subscribe, publish, and keepalive
- Sense HAT polling loop with 5 second cadence while the Sense tab is active
- SmartCam control flow that keeps stream start/stop separate from viewer open/close
- HTTP camera MJPEG/image, page, and video viewer modes plus MQTT pan/tilt controls
- Offline placeholder/demo flow so the dashboard can be exercised before live services are wired

## Files

- `index.html`: app structure
- `styles.css`: design tokens and visual system
- `app.js`: dashboard state and UI behavior
- `mqtt-websocket-client.js`: lightweight browser MQTT-over-WebSocket client
- `IMPLEMENTATION_GAPS.md`: first concrete blockers and decisions still needed for full implementation

## Run locally

Because the app uses ES modules, serve the folder over HTTP instead of opening `index.html` directly from `file://`.

```bash
python3 -m http.server 4173
```

Then visit:

- `http://localhost:4173`

## Important web assumptions

- MQTT TCP can remain available on a private LAN port for non-browser clients.
- MQTT over WebSockets should be exposed for browser clients; the dashboard defaults to `ws://broker.local:9001/mqtt`.
- Keep production hosts, LAN IPs, credentials, and camera URLs in browser `localStorage` or local deployment notes, not in git.
- Plain `rtsp://` playback will not work directly in most browsers.
- For the stream viewer, use HLS, WebRTC, MP4, or an embeddable relay page URL.
- SmartCam status may advertise a stream URL in either `rtsp` or `rtsp_url`; the dashboard reads both.
- HTTP camera endpoints that serve MJPEG should use the Cam tab's MJPEG/Image mode instead of iframe/page mode.

## MVP note

The dashboard now includes a placeholder/demo flow so the first usable version can
be exercised without a live Raspberry Pi stack. For the next stage, use
`IMPLEMENTATION_GAPS.md` as the punch list for replacing placeholders with real
transport and media integrations.
