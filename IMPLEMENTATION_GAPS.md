# Implementation Gaps

This file captures the first concrete decisions and missing pieces that still
block the Sense dashboard from moving from MVP shell to production integration.

## 1. MQTT browser endpoint contract

Known:

- MQTT TCP can remain available for non-browser LAN clients
- MQTT over WebSockets is required for browser clients
- The dashboard defaults to `ws://broker.local:9001/mqtt`
- A private LAN WebSocket connection test succeeded locally before sanitizing public defaults
- SmartCam status advertises the stream URL in an `rtsp` field, which is now parsed by the dashboard

Still blocked by:

- Whether auth, TLS, or session policy must be added for the web version

Why it matters:

- The current MVP includes a lightweight browser MQTT client, and the browser
  must use the WebSocket listener rather than raw TCP.

## 2. Browser-playable stream transport

Blocked by:

- Decision between HLS, WebRTC, MP4 relay, or an embeddable relay page
- Exact URL contract the SmartCam status payload should publish for the web app
- Expected latency and quality tradeoffs for the chosen transport
- Before `start_stream`, the private RTSP endpoint returned connection refused.
- After `start_stream`, the RTSP port opened and SmartCam reported `already_running`.

Why it matters:

- The iOS app uses direct RTSP playback, which browsers do not support natively.
- The web app can preserve the control flow, but not the RTSP transport itself.

## 3. Final payload contract examples

Blocked by:

- Real sample payloads for `sensehat/pi3/status`
- Real sample payloads for `pi3/monitor/status`
- Real sample payloads for `smartcam/pi3/status`
- Confirmation of any additional states beyond those described in the design doc

Why it matters:

- The MVP decodes the documented wrapper structure, but production parsing should
  be validated against actual payload examples before hardening the UI states.

## 4. Camera viewer embedding constraints

Known:

- The private HTTP camera endpoint was observed serving `multipart/x-mixed-replace`
- The Cam tab now defaults to MJPEG/Image mode, which uses an `<img>` element

Still blocked by:

- Whether any alternate camera pages need iframe/page mode
- Whether any auth or mixed-content restrictions apply in other deployment contexts

Why it matters:

- MJPEG streams should be rendered with an image element, not a page iframe.

## 5. Deployment shape for the web app

Blocked by:

- Whether this stays a static LAN dashboard or gets a small backend proxy
- Whether persistence remains local-only or becomes user/profile based
- Whether the dashboard needs multi-user behavior or shared server-side state

Why it matters:

- A pure static frontend is enough only if the Pi-side stack exposes everything
  the browser needs directly.

## Recommended next implementation move

The cleanest next step is:

1. Confirm the MQTT WebSocket endpoint details.
2. Choose the browser stream transport for SmartCam.
3. Collect real payload samples from the Pi services.
4. Replace the placeholder/demo flow one tab at a time with live integrations.
