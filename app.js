import { MQTTWebSocketClient } from "./mqtt-websocket-client.js";

const DEFAULTS = {
  brokerIPAddress: "broker.local",
  brokerPort: "9001",
  brokerWSPath: "/mqtt",
  brokerProtocol: "ws",
  brokerWSSubprotocol: "mqtt",
  rtspStreamURL: "rtsp://camera.local:8554/stream",
  cameraHTTPURL: "http://camera.local",
  didClearLegacyLocalDefaults: true,
  configVersion: "2",
};

const LEGACY_DEFAULTS = {
  brokerPort: "1884",
  configVersion: "1",
};

const TOPICS = {
  senseControl: "sensehat/pi3/control",
  senseStatus: "sensehat/pi3/status",
  monitorStatus: "pi3/monitor/status",
  smartcamControl: "smartcam/pi3/control",
  smartcamStatus: "smartcam/pi3/status",
  smartcamPerson: "smartcam/pi3/person",
  cameraPan: "camera/pan",
  cameraTilt: "camera/tilt",
};

const TOPIC_CARDS = [
  { label: "Sense control", value: TOPICS.senseControl },
  { label: "Sense status", value: TOPICS.senseStatus },
  { label: "Monitor status", value: TOPICS.monitorStatus },
  { label: "SmartCam control", value: TOPICS.smartcamControl },
  { label: "SmartCam status", value: TOPICS.smartcamStatus },
  { label: "SmartCam person", value: TOPICS.smartcamPerson },
  { label: "Camera pan", value: TOPICS.cameraPan },
  { label: "Camera tilt", value: TOPICS.cameraTilt },
];

const PRESETS = [
  {
    title: "Sense Read Once",
    subtitle: "Single telemetry sample",
    topic: TOPICS.senseControl,
    payload: JSON.stringify({ action: "read_once" }),
  },
  {
    title: "Sense Blink",
    subtitle: "Visual alert command",
    topic: TOPICS.senseControl,
    payload: JSON.stringify({ action: "blink" }),
  },
  {
    title: "Show Text",
    subtitle: "Default marquee payload",
    topic: TOPICS.senseControl,
    payload: JSON.stringify({ action: "show_text", text: "HELLO PI" }),
  },
  {
    title: "Start Stream",
    subtitle: "SmartCam stream start",
    topic: TOPICS.smartcamControl,
    payload: JSON.stringify({ action: "start_stream" }),
  },
  {
    title: "Stop Stream",
    subtitle: "SmartCam stream stop",
    topic: TOPICS.smartcamControl,
    payload: JSON.stringify({ action: "stop_stream" }),
  },
  {
    title: "Pan Left",
    subtitle: "Camera motion test",
    topic: TOPICS.cameraPan,
    payload: "left",
  },
  {
    title: "Pan Right",
    subtitle: "Camera motion test",
    topic: TOPICS.cameraPan,
    payload: "right",
  },
  {
    title: "Tilt Up",
    subtitle: "Camera motion test",
    topic: TOPICS.cameraTilt,
    payload: "up",
  },
];

const SENSE_POLL_INTERVAL_MS = 5000;
const MAX_LOG_ENTRIES = 120;
const VIEWER_LOAD_TIMEOUT_MS = 8000;
const SNAKE_STATES = new Set([
  "snake",
  "snake_running",
  "snake_stopped",
  "snake_started",
  "snake_starting",
  "snake_game_over",
  "start_snake",
  "stop_snake",
]);

const timeFormatter = new Intl.DateTimeFormat(undefined, {
  hour: "2-digit",
  minute: "2-digit",
  second: "2-digit",
});

const elements = {};
const state = {
  selectedTab: "mqtt",
  config: loadConfig(),
  connection: {
    status: "disconnected",
    detail: "Browser session idle.",
  },
  subscriptions: [],
  mqttStats: {
    received: 0,
    sent: 0,
  },
  pendingPublishes: [],
  logs: [],
  senseHat: createSenseHatState(),
  publish: {
    topic: TOPICS.senseControl,
    payload: JSON.stringify({ action: "read_once" }, null, 2),
  },
  smartCam: createSmartCamState(),
  cam: createCamState(),
  demoFlow: createDemoFlowState(),
};

let mqttManager = null;
let sensePollTimer = null;
let demoTimer = null;

function init() {
  cacheElements();
  mqttManager = new DashboardMQTTManager();
  hydrateInputs();
  wireEvents();
  renderTopicMap();
  renderPresets();
  appendLog(
    "system",
    "Web dashboard initialized from the iOS design spec. Configure an MQTT-over-WebSocket endpoint to connect.",
  );
  renderAll();
}

function cacheElements() {
  elements.tabButtons = [...document.querySelectorAll(".tab-button")];
  elements.tabPanels = [...document.querySelectorAll(".tab-panel")];
  elements.commandButtons = [...document.querySelectorAll("[data-command]")];

  elements.globalConnectionText = byId("global-connection-text");
  elements.globalConnectionDetail = byId("global-connection-detail");
  elements.globalConnectionPill = byId("global-connection-pill");
  elements.messagesInCount = byId("messages-in-count");
  elements.messagesOutCount = byId("messages-out-count");
  elements.queuedCount = byId("queued-count");

  elements.mqttHeroTitle = byId("mqtt-hero-title");
  elements.mqttHeroDetail = byId("mqtt-hero-detail");
  elements.mqttStatusPill = byId("mqtt-status-pill");
  elements.mqttEndpointPreview = byId("mqtt-endpoint-preview");
  elements.mqttSubscriptionCount = byId("mqtt-subscription-count");

  elements.connectButton = byId("connect-btn");
  elements.disconnectButton = byId("disconnect-btn");
  elements.resetDefaultsButton = byId("reset-defaults-btn");
  elements.clearLogButton = byId("clear-log-btn");
  elements.sessionLog = byId("session-log");
  elements.topicMapGrid = byId("topic-map-grid");
  elements.presetGrid = byId("preset-grid");
  elements.demoFlowState = byId("demo-flow-state");
  elements.demoFlowDetail = byId("demo-flow-detail");
  elements.demoFlowPill = byId("demo-flow-pill");
  elements.loadDemoButton = byId("load-demo-btn");
  elements.startDemoButton = byId("start-demo-btn");
  elements.stopDemoButton = byId("stop-demo-btn");
  elements.clearDemoButton = byId("clear-demo-btn");

  elements.brokerIpInput = byId("broker-ip-input");
  elements.brokerPortInput = byId("broker-port-input");
  elements.brokerPathInput = byId("broker-path-input");
  elements.brokerProtocolInput = byId("broker-protocol-input");
  elements.brokerSubprotocolInput = byId("broker-subprotocol-input");
  elements.streamUrlInput = byId("stream-url-input");
  elements.rtspUrlInput = byId("rtsp-url-input");
  elements.cameraUrlInput = byId("camera-url-input");
  elements.camUrlInput = byId("cam-url-input");
  elements.streamInputs = [elements.streamUrlInput, elements.rtspUrlInput];
  elements.cameraInputs = [elements.cameraUrlInput, elements.camUrlInput];

  elements.senseFeedState = byId("sense-feed-state");
  elements.senseFeedDetail = byId("sense-feed-detail");
  elements.senseMqttPill = byId("sense-mqtt-pill");
  elements.senseLastUpdated = byId("sense-last-updated");
  elements.senseDeviceState = byId("sense-device-state");
  elements.metricTemperature = byId("metric-temperature");
  elements.metricHumidity = byId("metric-humidity");
  elements.metricPressure = byId("metric-pressure");
  elements.metricOrientation = byId("metric-orientation");
  elements.metricAccelerometer = byId("metric-accelerometer");
  elements.metricGyroscope = byId("metric-gyroscope");
  elements.senseShowTextInput = byId("sense-show-text-input");
  elements.senseShowTextButton = byId("sense-show-text-btn");
  elements.snakeState = byId("snake-state");
  elements.snakeDetail = byId("snake-detail");
  elements.snakeStartButton = byId("snake-start-btn");
  elements.snakeStopButton = byId("snake-stop-btn");
  elements.senseLastPayload = byId("sense-last-payload");
  elements.monitorLastPayload = byId("monitor-last-payload");

  elements.publishHeroState = byId("publish-hero-state");
  elements.publishHeroDetail = byId("publish-hero-detail");
  elements.publishConnectionPill = byId("publish-connection-pill");
  elements.publishTopicInput = byId("publish-topic-input");
  elements.publishPayloadInput = byId("publish-payload-input");
  elements.publishPayloadHint = byId("publish-payload-hint");
  elements.publishSendButton = byId("publish-send-btn");

  elements.smartcamServiceState = byId("smartcam-service-state");
  elements.smartcamServiceDetail = byId("smartcam-service-detail");
  elements.smartcamServicePill = byId("smartcam-service-pill");
  elements.smartcamViewerState = byId("smartcam-viewer-state");
  elements.smartcamViewerURL = byId("smartcam-viewer-url");
  elements.smartcamStreamNote = byId("smartcam-stream-note");
  elements.smartcamViewerShell = byId("smartcam-viewer-shell");
  elements.streamViewerModeInput = byId("stream-viewer-mode-input");
  elements.startStreamButton = byId("start-stream-btn");
  elements.stopStreamButton = byId("stop-stream-btn");
  elements.openStreamButton = byId("open-stream-btn");
  elements.closeStreamButton = byId("close-stream-btn");
  elements.openStreamExternalButton = byId("open-stream-external-btn");

  elements.camPageState = byId("cam-page-state");
  elements.camPageDetail = byId("cam-page-detail");
  elements.camPagePill = byId("cam-page-pill");
  elements.camActiveURL = byId("cam-active-url");
  elements.camViewerShell = byId("cam-viewer-shell");
  elements.camViewerModeInput = byId("cam-viewer-mode-input");
  elements.camOpenButton = byId("cam-open-btn");
  elements.camReloadButton = byId("cam-reload-btn");
  elements.camStopButton = byId("cam-stop-btn");
  elements.camExternalButton = byId("cam-external-btn");
  elements.camUpButton = byId("cam-up-btn");
  elements.camLeftButton = byId("cam-left-btn");
  elements.camCenterButton = byId("cam-center-btn");
  elements.camRightButton = byId("cam-right-btn");
  elements.camDownButton = byId("cam-down-btn");
}

function wireEvents() {
  for (const button of elements.tabButtons) {
    button.addEventListener("click", () => {
      setActiveTab(button.dataset.tab);
    });
  }

  elements.connectButton.addEventListener("click", () => mqttManager.connect());
  elements.disconnectButton.addEventListener("click", () => mqttManager.disconnect());
  elements.resetDefaultsButton.addEventListener("click", resetDefaults);
  elements.clearLogButton.addEventListener("click", clearLog);
  elements.loadDemoButton.addEventListener("click", loadDemoState);
  elements.startDemoButton.addEventListener("click", startDemoLoop);
  elements.stopDemoButton.addEventListener("click", stopDemoLoop);
  elements.clearDemoButton.addEventListener("click", clearDemoState);

  bindConfigInput(elements.brokerIpInput, "brokerIPAddress");
  bindConfigInput(elements.brokerPortInput, "brokerPort");
  bindConfigInput(elements.brokerPathInput, "brokerWSPath", {
    afterUpdate: renderConnectionSummary,
  });
  bindConfigInput(elements.brokerProtocolInput, "brokerProtocol", {
    afterUpdate: renderConnectionSummary,
  });
  bindConfigInput(elements.brokerSubprotocolInput, "brokerWSSubprotocol");

  bindConfigInput(elements.streamUrlInput, "rtspStreamURL", {
    mirrorGroup: elements.streamInputs,
  });
  bindConfigInput(elements.rtspUrlInput, "rtspStreamURL", {
    mirrorGroup: elements.streamInputs,
  });
  bindConfigInput(elements.cameraUrlInput, "cameraHTTPURL", {
    mirrorGroup: elements.cameraInputs,
  });
  bindConfigInput(elements.camUrlInput, "cameraHTTPURL", {
    mirrorGroup: elements.cameraInputs,
  });
  elements.streamViewerModeInput.addEventListener("change", (event) => {
    state.smartCam.preferredViewerMode = event.target.value;
  });
  elements.camViewerModeInput.addEventListener("change", (event) => {
    state.cam.preferredViewerMode = event.target.value;
  });

  for (const button of elements.commandButtons) {
    button.addEventListener("click", () => {
      triggerFeedback();
      sendSenseCommand({ action: button.dataset.command });
    });
  }

  elements.senseShowTextInput.addEventListener("input", (event) => {
    state.senseHat.showText = event.target.value;
  });
  elements.senseShowTextButton.addEventListener("click", () => {
    triggerFeedback();
    sendSenseCommand({
      action: "show_text",
      text: state.senseHat.showText.trim() || "HELLO PI",
    });
  });
  elements.snakeStartButton.addEventListener("click", () => {
    triggerFeedback();
    sendSenseCommand({ action: "start_snake" });
  });
  elements.snakeStopButton.addEventListener("click", () => {
    triggerFeedback();
    sendSenseCommand({ action: "stop_snake" });
  });

  elements.publishTopicInput.addEventListener("input", (event) => {
    state.publish.topic = event.target.value;
  });
  elements.publishPayloadInput.addEventListener("input", (event) => {
    state.publish.payload = event.target.value;
    renderPublishSection();
  });
  elements.publishSendButton.addEventListener("click", publishRawMessage);

  elements.startStreamButton.addEventListener("click", () => {
    triggerFeedback();
    sendSmartCamControl("start_stream");
  });
  elements.stopStreamButton.addEventListener("click", () => {
    triggerFeedback();
    sendSmartCamControl("stop_stream");
  });
  elements.openStreamButton.addEventListener("click", openStreamViewer);
  elements.closeStreamButton.addEventListener("click", closeStreamViewer);
  elements.openStreamExternalButton.addEventListener("click", openStreamSourceExternally);

  elements.camOpenButton.addEventListener("click", openCameraViewer);
  elements.camReloadButton.addEventListener("click", reloadCameraViewer);
  elements.camStopButton.addEventListener("click", closeCameraViewer);
  elements.camExternalButton.addEventListener("click", openCameraSourceExternally);
  elements.camUpButton.addEventListener("click", () => sendCameraMotion("up"));
  elements.camLeftButton.addEventListener("click", () => sendCameraMotion("left"));
  elements.camCenterButton.addEventListener("click", triggerFeedback);
  elements.camRightButton.addEventListener("click", () => sendCameraMotion("right"));
  elements.camDownButton.addEventListener("click", () => sendCameraMotion("down"));
}

function bindConfigInput(element, key, options = {}) {
  element.addEventListener("input", (event) => {
    updateConfigValue(key, event.target.value, {
      source: event.target,
      mirrorGroup: options.mirrorGroup,
      afterUpdate: options.afterUpdate,
    });
  });

  element.addEventListener("change", () => {
    renderConnectionSummary();
  });
}

function hydrateInputs() {
  elements.brokerIpInput.value = state.config.brokerIPAddress;
  elements.brokerPortInput.value = state.config.brokerPort;
  elements.brokerPathInput.value = state.config.brokerWSPath;
  elements.brokerProtocolInput.value = state.config.brokerProtocol;
  elements.brokerSubprotocolInput.value = state.config.brokerWSSubprotocol;
  syncMirrors(elements.streamInputs, state.config.rtspStreamURL);
  syncMirrors(elements.cameraInputs, state.config.cameraHTTPURL);
  elements.streamViewerModeInput.value = state.smartCam.preferredViewerMode;
  elements.camViewerModeInput.value = state.cam.preferredViewerMode;
  elements.senseShowTextInput.value = state.senseHat.showText;
  elements.publishTopicInput.value = state.publish.topic;
  elements.publishPayloadInput.value = state.publish.payload;
}

function renderAll() {
  renderConnectionSummary();
  renderDemoSection();
  renderSenseSection();
  renderPublishSection();
  renderSmartCamSection();
  renderCamSection();
  renderActionAvailability();
}

function renderDemoSection() {
  const active = state.demoFlow.active;
  const looping = state.demoFlow.looping;

  elements.demoFlowState.textContent = looping
    ? "Demo loop running"
    : active
      ? "Demo snapshot loaded"
      : "Placeholder flow idle";
  elements.demoFlowDetail.textContent = state.demoFlow.detail;
  applyStatusPill(
    elements.demoFlowPill,
    looping ? "connected" : active ? "warning" : "disconnected",
    looping ? "Looping" : active ? "Loaded" : "Idle",
  );

  elements.loadDemoButton.disabled = active && !looping;
  elements.startDemoButton.disabled = looping;
  elements.stopDemoButton.disabled = !looping;
  elements.clearDemoButton.disabled = !active;
}

function renderConnectionSummary() {
  const { status, detail } = state.connection;
  const endpoint = buildBrokerURL(state.config);

  elements.globalConnectionText.textContent = humanize(status);
  elements.globalConnectionDetail.textContent = detail;
  applyStatusPill(elements.globalConnectionPill, status, humanize(status));

  elements.mqttHeroTitle.textContent =
    status === "connected"
      ? "Broker session live"
      : status === "connecting"
        ? "Opening session"
        : status === "failed"
          ? "Connection needs attention"
          : "Ready to connect";
  elements.mqttHeroDetail.textContent = detail;
  elements.mqttEndpointPreview.textContent = endpoint;
  elements.mqttSubscriptionCount.textContent = String(state.subscriptions.length);
  applyStatusPill(elements.mqttStatusPill, status, humanize(status));

  elements.messagesInCount.textContent = String(state.mqttStats.received);
  elements.messagesOutCount.textContent = String(state.mqttStats.sent);
  elements.queuedCount.textContent = String(state.pendingPublishes.length);
}

function renderSenseSection() {
  const connectionState =
    state.connection.status === "connected"
      ? "connected"
      : state.connection.status === "connecting"
        ? "connecting"
        : state.connection.status === "failed"
          ? "failed"
          : "disconnected";

  elements.senseFeedState.textContent =
    state.senseHat.reading || state.senseHat.lastUpdated
      ? "Telemetry active"
      : "Awaiting telemetry";
  elements.senseFeedDetail.textContent = state.senseHat.detail;
  applyStatusPill(
    elements.senseMqttPill,
    state.demoFlow.active && connectionState === "disconnected" ? "warning" : connectionState,
    connectionState === "connected"
      ? "Polling ready"
      : state.demoFlow.active
        ? "Demo ready"
        : `MQTT ${humanize(connectionState)}`,
  );
  elements.senseLastUpdated.textContent = state.senseHat.lastUpdated
    ? formatTimestamp(state.senseHat.lastUpdated)
    : "No data yet";
  elements.senseDeviceState.textContent = state.senseHat.deviceState;

  elements.metricTemperature.textContent = formatNumberMetric(
    state.senseHat.reading?.temperature_c,
    "C",
  );
  elements.metricHumidity.textContent = formatNumberMetric(
    state.senseHat.reading?.humidity_pct,
    "%",
  );
  elements.metricPressure.textContent = formatNumberMetric(
    state.senseHat.reading?.pressure_hpa,
    "hPa",
  );
  elements.metricOrientation.textContent = formatOrientation(
    state.senseHat.reading?.orientation_deg,
  );
  elements.metricAccelerometer.textContent = formatVector(
    state.senseHat.reading?.accelerometer,
  );
  elements.metricGyroscope.textContent = formatVector(state.senseHat.reading?.gyroscope);
  elements.snakeState.textContent = humanize(state.senseHat.snakeState);
  elements.snakeDetail.textContent = state.senseHat.snakeDetail;
  elements.senseLastPayload.textContent = state.senseHat.rawPayload;
  elements.monitorLastPayload.textContent = state.senseHat.monitorPayload;
}

function renderPublishSection() {
  const connected = state.connection.status === "connected";
  const demoOffline = state.demoFlow.active && !connected;
  elements.publishHeroState.textContent = connected
    ? "Broker live"
    : demoOffline
      ? "Demo publish mode"
      : humanize(state.connection.status);
  elements.publishHeroDetail.textContent = connected
    ? "Publish direct topic and payload pairs against the live broker session."
    : demoOffline
      ? "Known topics are routed through placeholder handlers so the MVP can be exercised offline."
      : "The raw publish surface stays disabled until MQTT is connected.";
  applyStatusPill(
    elements.publishConnectionPill,
    demoOffline ? "warning" : state.connection.status,
    connected ? "Online" : demoOffline ? "Demo" : "Offline",
  );

  const payload = state.publish.payload.trim();
  if (!payload) {
    elements.publishPayloadHint.textContent = "Enter text or JSON payload data.";
    return;
  }

  if (looksLikeJSON(payload)) {
    const parsed = safeJsonParse(payload);
    elements.publishPayloadHint.textContent = parsed
      ? "Payload looks like valid JSON."
      : "Payload looks like JSON but does not parse cleanly.";
  } else {
    elements.publishPayloadHint.textContent = "Payload will be published as plain UTF-8 text.";
  }
}

function renderSmartCamSection(options = {}) {
  elements.smartcamServiceState.textContent = humanize(state.smartCam.serviceState);
  elements.smartcamServiceDetail.textContent = state.smartCam.detail;
  elements.smartcamViewerState.textContent = humanize(state.smartCam.viewerState);
  elements.smartcamViewerURL.textContent = state.smartCam.viewerURL || "Not open";

  const pillState =
    state.smartCam.serviceState === "failed"
      ? "failed"
      : state.connection.status === "connected"
        ? "connected"
        : state.connection.status === "connecting"
          ? "connecting"
          : state.connection.status === "failed"
            ? "failed"
            : "disconnected";
  applyStatusPill(
    elements.smartcamServicePill,
    state.demoFlow.active && pillState === "disconnected" ? "warning" : pillState,
    pillState === "connected" ? "MQTT ready" : state.demoFlow.active ? "Demo ready" : humanize(pillState),
  );

  elements.smartcamStreamNote.textContent =
    state.smartCam.viewerDetail ||
    "Embedded playback supports MJPEG/image, video, or page relay URLs. Raw `rtsp://` opens as an external handoff.";

  if (!options.skipViewer) {
    renderSmartCamViewer();
  }
}

function renderCamSection(options = {}) {
  elements.camPageState.textContent = humanize(state.cam.pageState);
  elements.camPageDetail.textContent = state.cam.detail;
  elements.camActiveURL.textContent = state.cam.activeURL || "Not open";
  applyStatusPill(
    elements.camPagePill,
    state.cam.pageState === "failed"
      ? "failed"
      : state.cam.pageState === "loading"
        ? "connecting"
        : state.cam.activeURL
          ? "connected"
          : "disconnected",
    state.cam.viewerMode === "demo"
      ? "Demo"
      : state.cam.activeURL
        ? "Viewer live"
        : "Viewer idle",
  );

  if (!options.skipViewer) {
    renderCamViewer();
  }
}

function renderActionAvailability() {
  const connected = state.connection.status === "connected";
  const connecting = state.connection.status === "connecting";
  const demoOffline = state.demoFlow.active && !connected;

  elements.connectButton.disabled = connected || connecting;
  elements.disconnectButton.disabled = !connected && !connecting;
  elements.publishSendButton.disabled = !connected && !demoOffline;
  elements.camReloadButton.disabled = !state.cam.activeURL || state.cam.viewerMode === "demo";
  elements.camStopButton.disabled = !state.cam.activeURL;
  elements.closeStreamButton.disabled = !state.smartCam.viewerURL;
  elements.openStreamExternalButton.disabled = !state.config.rtspStreamURL.trim();
  elements.camExternalButton.disabled = !state.config.cameraHTTPURL.trim();
}

function renderTopicMap() {
  elements.topicMapGrid.replaceChildren();

  for (const item of TOPIC_CARDS) {
    const card = document.createElement("div");
    card.className = "topic-card";

    const title = document.createElement("div");
    title.className = "topic-title";
    title.textContent = item.label;

    const value = document.createElement("div");
    value.className = "topic-value";
    value.textContent = item.value;

    card.append(title, value);
    elements.topicMapGrid.append(card);
  }
}

function renderPresets() {
  elements.presetGrid.replaceChildren();

  PRESETS.forEach((preset) => {
    const button = document.createElement("button");
    button.className = "command-card";
    button.type = "button";
    button.innerHTML = `
      <span class="command-title">${escapeHTML(preset.title)}</span>
      <span class="command-subtitle">${escapeHTML(preset.subtitle)}</span>
    `;
    button.addEventListener("click", () => {
      state.publish.topic = preset.topic;
      state.publish.payload = prettifyPayload(preset.payload);
      elements.publishTopicInput.value = state.publish.topic;
      elements.publishPayloadInput.value = state.publish.payload;
      setActiveTab("publish");
      renderPublishSection();
      triggerFeedback();
    });
    elements.presetGrid.append(button);
  });
}

function renderSessionLog() {
  elements.sessionLog.replaceChildren();

  for (const entry of state.logs) {
    const card = document.createElement("div");
    card.className = "log-entry";

    const meta = document.createElement("div");
    meta.className = "log-meta";

    const level = document.createElement("span");
    level.className = `log-level ${entry.level}`;
    level.textContent = entry.level;

    const timestamp = document.createElement("span");
    timestamp.className = "eyebrow";
    timestamp.textContent = formatTimestamp(entry.timestamp);

    const message = document.createElement("p");
    message.className = "log-message";
    message.textContent = entry.message;

    meta.append(level, timestamp);
    card.append(meta, message);
    elements.sessionLog.append(card);
  }
}

function renderSmartCamViewer() {
  elements.smartcamViewerShell.replaceChildren();

  if (!state.smartCam.viewerURL || state.smartCam.viewerMode === "placeholder") {
    elements.smartcamViewerShell.append(makeViewerPlaceholder("Open the viewer to embed a browser-compatible stream surface."));
    return;
  }

  if (state.smartCam.viewerMode === "demo") {
    elements.smartcamViewerShell.append(
      makeViewerPlaceholder(
        "Demo viewer placeholder is open. Replace the stream URL with HLS, WebRTC, MP4, or a relay page to switch from placeholder flow to live media.",
      ),
    );
    return;
  }

  if (state.smartCam.viewerMode === "handoff") {
    elements.smartcamViewerShell.append(
      makeViewerPlaceholder(
        "Raw RTSP cannot be embedded by Safari. Use Open Source for external playback, or replace the Stream URL with an MJPEG, HLS, video, or page relay URL.",
      ),
    );
    return;
  }

  if (state.smartCam.viewerMode === "image") {
    const image = document.createElement("img");
    image.alt = "SmartCam stream";
    image.src = state.smartCam.viewerURL;
    const completeLoad = createViewerTimeout(() => {
      state.smartCam.viewerState = "failed";
      state.smartCam.viewerDetail =
        "No image/MJPEG frames arrived before timeout. Start the stream service or use a reachable browser-compatible URL.";
      appendLog("error", state.smartCam.viewerDetail);
      renderSmartCamSection({ skipViewer: true });
      renderActionAvailability();
    });
    image.addEventListener("load", () => {
      completeLoad();
      state.smartCam.viewerState = "open";
      state.smartCam.viewerDetail = "Image/MJPEG stream is receiving frames.";
      renderSmartCamSection({ skipViewer: true });
      renderActionAvailability();
    });
    image.addEventListener("error", () => {
      completeLoad();
      state.smartCam.viewerState = "failed";
      state.smartCam.viewerDetail =
        "The image/MJPEG viewer could not load this source. Try Page, Video, or External mode.";
      appendLog("error", state.smartCam.viewerDetail);
      renderSmartCamSection({ skipViewer: true });
      renderActionAvailability();
    });
    elements.smartcamViewerShell.append(image);
    return;
  }

  if (state.smartCam.viewerMode === "video") {
    const video = document.createElement("video");
    video.controls = true;
    video.autoplay = true;
    video.muted = true;
    video.playsInline = true;
    video.src = state.smartCam.viewerURL;
    const completeLoad = createViewerTimeout(() => {
      state.smartCam.viewerState = "failed";
      state.smartCam.viewerDetail =
        "No browser video frames arrived before timeout. Use HLS, MP4, WebRTC, or an embeddable relay page.";
      appendLog("error", state.smartCam.viewerDetail);
      renderSmartCamSection({ skipViewer: true });
      renderActionAvailability();
    });
    video.addEventListener("loadeddata", () => {
      completeLoad();
      state.smartCam.viewerState = "open";
      state.smartCam.viewerDetail = "Browser video element is receiving media.";
      renderSmartCamSection({ skipViewer: true });
      renderActionAvailability();
    });
    video.addEventListener("error", () => {
      completeLoad();
      state.smartCam.viewerState = "failed";
      state.smartCam.viewerDetail =
        "The browser could not load this media source. Use HLS, MP4, WebRTC, or an embeddable relay page.";
      appendLog("error", state.smartCam.viewerDetail);
      renderSmartCamSection({ skipViewer: true });
      renderActionAvailability();
    });
    elements.smartcamViewerShell.append(video);
    return;
  }

  const iframe = document.createElement("iframe");
  iframe.src = state.smartCam.viewerURL;
  iframe.loading = "eager";
  iframe.referrerPolicy = "no-referrer";
  const completeLoad = createViewerTimeout(() => {
    state.smartCam.viewerState = "failed";
    state.smartCam.viewerDetail =
      "The embedded page did not finish loading before timeout. Open the source directly or check whether the relay allows embedding.";
    appendLog("error", state.smartCam.viewerDetail);
    renderSmartCamSection({ skipViewer: true });
    renderActionAvailability();
  });
  iframe.addEventListener("load", () => {
    completeLoad();
    state.smartCam.viewerState = "open";
    state.smartCam.viewerDetail = "Embedded relay page loaded.";
    renderSmartCamSection({ skipViewer: true });
    renderActionAvailability();
  });
  elements.smartcamViewerShell.append(iframe);
}

function renderCamViewer() {
  elements.camViewerShell.replaceChildren();

  if (!state.cam.activeURL) {
    elements.camViewerShell.append(makeViewerPlaceholder("Load the HTTP camera page to view it here."));
    return;
  }

  if (state.cam.viewerMode === "demo") {
    elements.camViewerShell.append(
      makeViewerPlaceholder(
        "Demo camera placeholder is active. Clear demo mode or point the tab at a reachable HTTP endpoint to load the real camera page.",
      ),
    );
    return;
  }

  if (state.cam.viewerMode === "image") {
    const image = document.createElement("img");
    image.alt = "HTTP camera stream";
    image.src = state.cam.activeURL;
    const completeLoad = createViewerTimeout(() => {
      state.cam.pageState = "failed";
      state.cam.detail =
        "No MJPEG/image frames arrived before timeout. The camera endpoint is reachable but not currently sending frames.";
      appendLog("error", state.cam.detail);
      renderCamSection({ skipViewer: true });
      renderActionAvailability();
    });
    image.addEventListener("load", () => {
      completeLoad();
      state.cam.pageState = "loaded";
      state.cam.detail = "Image/MJPEG camera stream is receiving frames.";
      renderCamSection({ skipViewer: true });
      renderActionAvailability();
    });
    image.addEventListener("error", () => {
      completeLoad();
      state.cam.pageState = "failed";
      state.cam.detail =
        "The image/MJPEG viewer could not load this source. Try Page mode or open the source directly.";
      appendLog("error", state.cam.detail);
      renderCamSection({ skipViewer: true });
      renderActionAvailability();
    });
    elements.camViewerShell.append(image);
    return;
  }

  if (state.cam.viewerMode === "video") {
    const video = document.createElement("video");
    video.controls = true;
    video.autoplay = true;
    video.muted = true;
    video.playsInline = true;
    video.src = state.cam.activeURL;
    const completeLoad = createViewerTimeout(() => {
      state.cam.pageState = "failed";
      state.cam.detail =
        "No browser video frames arrived before timeout. Try MJPEG/Image mode or open the source directly.";
      appendLog("error", state.cam.detail);
      renderCamSection({ skipViewer: true });
      renderActionAvailability();
    });
    video.addEventListener("loadeddata", () => {
      completeLoad();
      state.cam.pageState = "loaded";
      state.cam.detail = "Browser video element is receiving media.";
      renderCamSection({ skipViewer: true });
      renderActionAvailability();
    });
    video.addEventListener("error", () => {
      completeLoad();
      state.cam.pageState = "failed";
      state.cam.detail =
        "The browser could not load this camera URL as video. Try MJPEG/Image or Page mode.";
      appendLog("error", state.cam.detail);
      renderCamSection({ skipViewer: true });
      renderActionAvailability();
    });
    elements.camViewerShell.append(video);
    return;
  }

  const iframe = document.createElement("iframe");
  iframe.src = state.cam.activeURL;
  iframe.loading = "eager";
  iframe.referrerPolicy = "no-referrer";
  const completeLoad = createViewerTimeout(() => {
    state.cam.pageState = "failed";
    state.cam.detail =
      "The camera page did not finish loading before timeout. Try MJPEG/Image mode or open the source directly.";
    appendLog("error", state.cam.detail);
    renderCamSection({ skipViewer: true });
    renderActionAvailability();
  });
  iframe.addEventListener("load", () => {
    completeLoad();
    state.cam.pageState = "loaded";
    state.cam.detail = "Embedded camera page loaded.";
    renderCamSection({ skipViewer: true });
    renderActionAvailability();
  });
  elements.camViewerShell.append(iframe);
}

function makeViewerPlaceholder(text) {
  const placeholder = document.createElement("div");
  placeholder.className = "viewer-placeholder";
  placeholder.textContent = text;
  return placeholder;
}

function createViewerTimeout(onTimeout) {
  let active = true;
  const timer = window.setTimeout(() => {
    if (!active) {
      return;
    }
    active = false;
    onTimeout();
  }, VIEWER_LOAD_TIMEOUT_MS);

  return () => {
    if (!active) {
      return;
    }
    active = false;
    window.clearTimeout(timer);
  };
}

function appendLog(level, message) {
  state.logs.unshift({
    level,
    message,
    timestamp: Date.now(),
  });
  state.logs = state.logs.slice(0, MAX_LOG_ENTRIES);
  renderSessionLog();
}

function clearLog() {
  state.logs = [];
  renderSessionLog();
  appendLog("system", "Session log cleared.");
}

function resetDefaults() {
  state.config = { ...DEFAULTS };
  persistConfig(state.config);
  hydrateInputs();
  renderAll();
  appendLog("system", "Configuration reset to the design document defaults.");
}

function loadDemoState() {
  stopDemoLoop();
  state.demoFlow.active = true;
  state.demoFlow.detail =
    "Placeholder telemetry and device status are being driven locally from the design document contract.";
  seedDemoSnapshot("Demo snapshot loaded.");
  appendLog("system", "Demo flow loaded so the dashboard can be exercised without live services.");
  renderAll();
}

function startDemoLoop() {
  loadDemoState();
  state.demoFlow.looping = true;
  state.demoFlow.detail =
    "Demo loop is mutating Sense HAT and SmartCam state every 5 seconds.";
  demoTimer = window.setInterval(() => {
    seedDemoSnapshot("Demo loop tick.");
  }, SENSE_POLL_INTERVAL_MS);
  renderAll();
}

function stopDemoLoop() {
  if (demoTimer) {
    window.clearInterval(demoTimer);
    demoTimer = null;
  }

  if (state.demoFlow.active) {
    state.demoFlow.looping = false;
    state.demoFlow.detail =
      "Demo snapshot is loaded and paused. You can still use offline placeholder actions.";
    renderAll();
  }
}

function clearDemoState() {
  stopDemoLoop();
  state.demoFlow = createDemoFlowState();
  state.senseHat = createSenseHatState();
  state.smartCam = createSmartCamState();
  state.cam = createCamState();
  elements.senseShowTextInput.value = state.senseHat.showText;
  renderAll();
  appendLog("system", "Demo flow cleared. The dashboard is back to live-service placeholders only.");
}

function setActiveTab(nextTab) {
  if (state.selectedTab === nextTab) {
    return;
  }

  state.selectedTab = nextTab;
  for (const button of elements.tabButtons) {
    const active = button.dataset.tab === nextTab;
    button.classList.toggle("active", active);
    button.setAttribute("aria-selected", String(active));
  }

  for (const panel of elements.tabPanels) {
    panel.classList.toggle("active", panel.dataset.tabPanel === nextTab);
  }

  if (nextTab === "sense") {
    startSensePollingLoop();
  } else {
    stopSensePollingLoop();
  }

  if (!state.demoFlow.active && ["sense", "publish", "rtsp"].includes(nextTab)) {
    mqttManager.ensureConnected();
  }
}

function startSensePollingLoop() {
  stopSensePollingLoop();
  appendLog("system", "Sense HAT polling loop active at 5 second intervals.");
  if (!state.demoFlow.active) {
    mqttManager.ensureConnected();
  }
  sendSenseCommand({ action: "read_once" });
  sensePollTimer = window.setInterval(() => {
    if (state.selectedTab !== "sense") {
      return;
    }

    if (state.demoFlow.active) {
      sendSenseCommand({ action: "read_once" }, { queueIfDisconnected: false });
      return;
    }

    if (mqttManager.isConnected()) {
      sendSenseCommand({ action: "read_once" }, { queueIfDisconnected: false });
    }
  }, SENSE_POLL_INTERVAL_MS);
}

function stopSensePollingLoop() {
  if (sensePollTimer) {
    window.clearInterval(sensePollTimer);
    sensePollTimer = null;
  }
}

function sendSenseCommand(payload, options = {}) {
  if (state.demoFlow.active && !mqttManager.isConnected()) {
    simulateSenseCommand(payload);
    return;
  }

  mqttManager.publish(TOPICS.senseControl, JSON.stringify(payload), {
    queueIfDisconnected: options.queueIfDisconnected ?? true,
  });
}

function publishRawMessage() {
  const topic = state.publish.topic.trim();
  const payload = state.publish.payload.trim();

  if (!topic || !payload) {
    appendLog("warn", "Topic and payload are both required before publishing.");
    return;
  }

  if (state.demoFlow.active && !mqttManager.isConnected()) {
    simulateRawPublish(topic, payload);
    return;
  }

  mqttManager.publish(topic, payload, { queueIfDisconnected: false });
}

function sendSmartCamControl(action) {
  if (state.demoFlow.active && !mqttManager.isConnected()) {
    simulateSmartCamControl(action);
    return;
  }

  mqttManager.publish(
    TOPICS.smartcamControl,
    JSON.stringify({ action }),
    { queueIfDisconnected: true },
  );
}

function openStreamViewer() {
  const source = normalizeStreamURL(state.config.rtspStreamURL.trim());
  if (!source) {
    state.smartCam.viewerState = "failed";
    state.smartCam.viewerDetail = "Enter a stream URL before opening the viewer.";
    state.smartCam.viewerMode = "placeholder";
    renderSmartCamSection();
    renderActionAvailability();
    return;
  }

  if (state.demoFlow.active && !mqttManager.isConnected() && source.startsWith("rtsp://")) {
    state.smartCam.viewerURL = "Demo placeholder viewer";
    state.smartCam.viewerMode = "demo";
    state.smartCam.viewerState = "open";
    state.smartCam.viewerDetail =
      "Demo viewer opened from the design placeholder flow. Replace the stream URL with a browser-playable source for live playback.";
    renderSmartCamSection();
    renderActionAvailability();
    return;
  }

  const mode = resolveStreamViewerMode(source);

  if (mode === "handoff") {
    state.smartCam.viewerURL = source;
    state.smartCam.viewerMode = "handoff";
    state.smartCam.viewerState = "external";
    state.smartCam.viewerDetail =
      "Raw RTSP cannot be embedded in Safari. Use Open Source for external playback, or provide a browser-playable relay URL.";
    appendLog("warn", state.smartCam.viewerDetail);
    renderSmartCamSection();
    renderActionAvailability();
    return;
  }

  state.smartCam.viewerURL = source;
  state.smartCam.viewerMode = mode;
  state.smartCam.viewerState = "loading";
  state.smartCam.viewerDetail = "Opening browser viewer.";
  renderSmartCamSection();
  renderActionAvailability();
}

function openStreamSourceExternally() {
  const source = normalizeStreamURL(state.config.rtspStreamURL.trim());
  if (!source) {
    appendLog("warn", "No stream source is configured to open externally.");
    return;
  }

  openExternalURL(source);
}

function closeStreamViewer() {
  state.smartCam.viewerURL = "";
  state.smartCam.viewerMode = "placeholder";
  state.smartCam.viewerState = "closed";
  state.smartCam.viewerDetail = "Viewer closed.";
  renderSmartCamSection();
  renderActionAvailability();
}

function openCameraViewer() {
  const normalized = normalizeHTTPURL(state.config.cameraHTTPURL.trim());
  if (!normalized) {
    state.cam.pageState = "failed";
    state.cam.detail = "Enter an HTTP camera URL before opening the viewer.";
    renderCamSection();
    renderActionAvailability();
    return;
  }

  if (state.demoFlow.active && !mqttManager.isConnected()) {
    state.cam.activeURL = "Demo camera placeholder";
    state.cam.viewerMode = "demo";
    state.cam.pageState = "loaded";
    state.cam.detail =
      "Demo camera placeholder opened. Clear demo mode to load the real HTTP camera endpoint.";
    renderCamSection();
    renderActionAvailability();
    return;
  }

  state.cam.activeURL = normalized;
  state.cam.viewerMode = resolveCameraViewerMode(normalized);
  state.cam.pageState = "loading";
  state.cam.detail = "Opening embedded camera page.";
  renderCamSection();
  renderActionAvailability();
}

function reloadCameraViewer() {
  if (!state.cam.activeURL) {
    return;
  }

  state.cam.pageState = "loading";
  state.cam.detail = "Reloading camera page.";
  state.cam.activeURL =
    state.cam.viewerMode === "image" || state.cam.viewerMode === "frame"
      ? addCacheBust(state.cam.activeURL)
      : state.cam.activeURL;
  renderCamSection();
  renderActionAvailability();
}

function closeCameraViewer() {
  state.cam.activeURL = "";
  state.cam.viewerMode = "placeholder";
  state.cam.pageState = "stopped";
  state.cam.detail = "Viewer stopped.";
  renderCamSection();
  renderActionAvailability();
}

function openCameraSourceExternally() {
  const source = normalizeHTTPURL(state.config.cameraHTTPURL.trim());
  if (!source) {
    appendLog("warn", "No camera source is configured to open externally.");
    return;
  }

  openExternalURL(source);
}

function sendCameraMotion(direction) {
  triggerFeedback();

  if (state.demoFlow.active && !mqttManager.isConnected()) {
    simulateCameraMotion(direction);
    return;
  }

  if (direction === "left" || direction === "right") {
    mqttManager.publish(TOPICS.cameraPan, direction, { queueIfDisconnected: true });
    return;
  }

  mqttManager.publish(TOPICS.cameraTilt, direction, { queueIfDisconnected: true });
}

function updateConfigValue(key, value, options = {}) {
  state.config[key] = value;
  persistConfig(state.config);

  if (options.mirrorGroup) {
    syncMirrors(options.mirrorGroup, value, options.source);
  }

  if (key === "rtspStreamURL") {
    elements.smartcamViewerURL.textContent = state.smartCam.viewerURL || "Not open";
  }

  options.afterUpdate?.();
  renderConnectionSummary();
}

function syncMirrors(group, value, source) {
  for (const element of group) {
    if (element !== source && element.value !== value) {
      element.value = value;
    }
  }
}

function loadConfig() {
  const next = {};
  let migrated = false;

  for (const [key, fallback] of Object.entries(DEFAULTS)) {
    const rawValue = window.localStorage.getItem(key);
    if (rawValue === null || rawValue === "") {
      next[key] = fallback;
      migrated = migrated || rawValue === "";
      continue;
    }

    next[key] =
      typeof fallback === "boolean"
        ? rawValue === "true"
        : rawValue;
  }

  if (!next.didClearLegacyLocalDefaults || migrated) {
    next.didClearLegacyLocalDefaults = true;
    persistConfig(next);
  }

  if (shouldMigrateWebSocketPort(next)) {
    next.brokerPort = DEFAULTS.brokerPort;
    next.configVersion = DEFAULTS.configVersion;
    migrated = true;
  }

  if (next.configVersion !== DEFAULTS.configVersion) {
    next.configVersion = DEFAULTS.configVersion;
    migrated = true;
  }

  if (migrated) {
    persistConfig(next);
  }

  window.localStorage.setItem("configVersion", DEFAULTS.configVersion);

  return next;
}

function shouldMigrateWebSocketPort(config) {
  const storedVersion = window.localStorage.getItem("configVersion");

  return (
    storedVersion !== DEFAULTS.configVersion &&
    config.brokerIPAddress === DEFAULTS.brokerIPAddress &&
    config.brokerPort === LEGACY_DEFAULTS.brokerPort &&
    normalizeWSPath(config.brokerWSPath) === DEFAULTS.brokerWSPath
  );
}

function persistConfig(config) {
  for (const [key, value] of Object.entries(config)) {
    window.localStorage.setItem(key, String(value));
  }
}

function buildBrokerURL(config) {
  const path = normalizeWSPath(config.brokerWSPath);
  return `${config.brokerProtocol}://${config.brokerIPAddress}:${config.brokerPort}${path}`;
}

function normalizeWSPath(path) {
  const trimmed = path.trim() || DEFAULTS.brokerWSPath;
  return trimmed.startsWith("/") ? trimmed : `/${trimmed}`;
}

function normalizeHTTPURL(value) {
  if (!value) {
    return "";
  }

  if (/^https?:\/\//i.test(value)) {
    return value;
  }

  return `http://${value}`;
}

function normalizeStreamURL(value) {
  if (!value) {
    return "";
  }

  if (/^(rtsp|https?):\/\//i.test(value)) {
    return value;
  }

  return `http://${value}`;
}

function looksLikeVideoSource(url) {
  return /\.(m3u8|mp4|webm|ogg)(\?|#|$)/i.test(url);
}

function looksLikeImageSource(url) {
  return /\.(mjpeg|mjpg|jpg|jpeg|png|gif|webp)(\?|#|$)/i.test(url);
}

function resolveStreamViewerMode(source) {
  const preferred = state.smartCam.preferredViewerMode;

  if (preferred !== "auto") {
    return preferred;
  }

  if (source.startsWith("rtsp://")) {
    return "handoff";
  }

  if (looksLikeImageSource(source)) {
    return "image";
  }

  if (looksLikeVideoSource(source)) {
    return "video";
  }

  return "frame";
}

function resolveCameraViewerMode(source) {
  const preferred = state.cam.preferredViewerMode;

  if (preferred !== "auto") {
    return preferred;
  }

  if (looksLikeVideoSource(source)) {
    return "video";
  }

  if (looksLikeImageSource(source)) {
    return "image";
  }

  return "image";
}

function openExternalURL(url) {
  const externalWindow = window.open(url, "_blank", "noopener,noreferrer");
  if (externalWindow) {
    appendLog("system", `Opened source externally: ${url}`);
  } else {
    appendLog("warn", `Browser blocked external open for: ${url}`);
  }
}

function addCacheBust(url) {
  const separator = url.includes("?") ? "&" : "?";
  return `${url}${separator}_ts=${Date.now()}`;
}

function handleSenseStatus(payload) {
  state.senseHat.rawPayload = prettifyPayload(payload);

  const parsed = safeJsonParse(payload);
  if (!parsed) {
    state.senseHat.deviceState = "raw_update";
    state.senseHat.detail = "Received a non-JSON Sense HAT payload.";
    state.senseHat.lastUpdated = Date.now();
    renderSenseSection();
    return;
  }

  const nextState = extractWrappedValue(parsed, "state") || "update";
  const reading = parsed?.result?.reading ?? parsed?.reading ?? null;
  const mode = extractMode(parsed);

  state.senseHat.deviceState = String(nextState);
  state.senseHat.lastUpdated = Date.now();
  if (reading && typeof reading === "object") {
    state.senseHat.reading = reading;
    state.senseHat.detail =
      "Telemetry decoded from the shared Sense HAT status topic.";
  } else {
    state.senseHat.detail = `Received Sense HAT state "${nextState}".`;
  }

  if (isSnakeStatus(mode, nextState)) {
    state.senseHat.snakeState = String(nextState);
    state.senseHat.snakeDetail = reading
      ? "Snake update arrived with telemetry wrapper data."
      : `Snake status updated to "${nextState}".`;
  }

  renderSenseSection();
}

function handleMonitorStatus(payload) {
  state.senseHat.monitorPayload = prettifyPayload(payload);
  renderSenseSection();
}

function handleSmartCamStatus(payload) {
  state.smartCam.lastPayload = prettifyPayload(payload);
  const parsed = safeJsonParse(payload);

  if (!parsed) {
    state.smartCam.serviceState = "update";
    state.smartCam.detail = "Received a non-JSON SmartCam status payload.";
    renderSmartCamSection();
    return;
  }

  const nextState = String(extractWrappedValue(parsed, "state") || "update");
  state.smartCam.serviceState = nextState;

  const advertisedURL =
    extractWrappedValue(parsed, "hls_url") ||
    extractWrappedValue(parsed, "stream_url") ||
    extractWrappedValue(parsed, "rtsp_url") ||
    extractWrappedValue(parsed, "rtsp") ||
    extractWrappedValue(parsed, "url");

  if (typeof advertisedURL === "string" && advertisedURL.trim()) {
    updateConfigValue("rtspStreamURL", advertisedURL.trim(), {
      mirrorGroup: elements.streamInputs,
    });
    state.smartCam.detail =
      "SmartCam advertised a stream URL and the viewer field was updated.";
  } else {
    state.smartCam.detail = `SmartCam reported state "${nextState}".`;
  }

  renderSmartCamSection();
}

function handleSmartCamPerson(payload) {
  state.smartCam.personPayload = prettifyPayload(payload);
}

function extractWrappedValue(payload, key) {
  return payload?.result?.[key] ?? payload?.[key] ?? null;
}

function extractMode(payload) {
  return payload?.result?.mode ?? payload?.mode ?? null;
}

function isSnakeStatus(mode, stateValue) {
  return mode === "snake" || SNAKE_STATES.has(String(stateValue));
}

function formatNumberMetric(value, unit) {
  if (!Number.isFinite(Number(value))) {
    return "--";
  }

  return `${Number(value).toFixed(1)} ${unit}`;
}

function formatOrientation(value) {
  if (!value || typeof value !== "object") {
    return "--";
  }

  const parts = [];
  if (Number.isFinite(Number(value.pitch))) {
    parts.push(`pitch ${Number(value.pitch).toFixed(0)}`);
  }
  if (Number.isFinite(Number(value.roll))) {
    parts.push(`roll ${Number(value.roll).toFixed(0)}`);
  }
  if (Number.isFinite(Number(value.yaw))) {
    parts.push(`yaw ${Number(value.yaw).toFixed(0)}`);
  }
  return parts.length ? parts.join(" | ") : "--";
}

function formatVector(value) {
  if (!value || typeof value !== "object") {
    return "--";
  }

  const keys = ["x", "y", "z"];
  const parts = keys
    .filter((key) => Number.isFinite(Number(value[key])))
    .map((key) => `${key} ${Number(value[key]).toFixed(2)}`);

  return parts.length ? parts.join(" | ") : "--";
}

function formatTimestamp(timestamp) {
  return timeFormatter.format(new Date(timestamp));
}

function humanize(value) {
  return String(value)
    .replace(/[_-]+/g, " ")
    .replace(/\b\w/g, (character) => character.toUpperCase());
}

function safeJsonParse(value) {
  try {
    return JSON.parse(value);
  } catch {
    return null;
  }
}

function looksLikeJSON(value) {
  return /^[{\[]/.test(value);
}

function prettifyPayload(payload) {
  const parsed = safeJsonParse(payload);
  return parsed ? JSON.stringify(parsed, null, 2) : payload;
}

function seedDemoSnapshot(reason) {
  state.demoFlow.tick += 1;
  const snapshot = buildDemoSnapshot(state.demoFlow.tick);
  handleSenseStatus(JSON.stringify(snapshot.sense));
  handleMonitorStatus(JSON.stringify(snapshot.monitor));
  handleSmartCamStatus(JSON.stringify(snapshot.smartcam));
  state.cam.detail =
    "Camera motion feedback is available in demo mode even before the live HTTP page is wired.";
  appendLog("rx", `demo/placeholder -> ${reason}`);
}

function buildDemoSnapshot(step) {
  const temperature = 22.4 + Math.sin(step / 1.8) * 1.4;
  const humidity = 45.5 + Math.cos(step / 2.1) * 6.2;
  const pressure = 1012.8 + Math.sin(step / 3.2) * 3.8;
  const pitch = 6 + Math.sin(step / 2) * 12;
  const roll = -4 + Math.cos(step / 2.4) * 10;
  const yaw = (step * 18) % 360;

  return {
    sense: {
      result: {
        state: "running",
        reading: {
          temperature_c: Number(temperature.toFixed(1)),
          humidity_pct: Number(humidity.toFixed(1)),
          pressure_hpa: Number(pressure.toFixed(1)),
          accelerometer: {
            x: Number((0.04 + Math.sin(step / 3) * 0.1).toFixed(2)),
            y: Number((0.02 + Math.cos(step / 3.3) * 0.1).toFixed(2)),
            z: Number((0.98 + Math.sin(step / 2.7) * 0.03).toFixed(2)),
          },
          gyroscope: {
            x: Number((0.11 + Math.sin(step / 2.2) * 0.3).toFixed(2)),
            y: Number((0.07 + Math.cos(step / 2.5) * 0.3).toFixed(2)),
            z: Number((0.09 + Math.sin(step / 3.1) * 0.3).toFixed(2)),
          },
          orientation_deg: {
            pitch: Number(pitch.toFixed(0)),
            roll: Number(roll.toFixed(0)),
            yaw: Number(yaw.toFixed(0)),
          },
        },
      },
    },
    monitor: {
      service: "pi3-monitor",
      state: "healthy",
      uptime_s: 86400 + step * 5,
      queued_commands: state.pendingPublishes.length,
      source: "demo",
    },
    smartcam: {
      result: {
        state: step % 2 === 0 ? "running" : "already_running",
      },
      source: "demo",
    },
  };
}

function simulateSenseCommand(payload) {
  state.mqttStats.sent += 1;
  appendLog("tx", `[demo] ${TOPICS.senseControl} <- ${JSON.stringify(payload)}`);

  if (payload.action === "read_once") {
    seedDemoSnapshot("Demo read_once command.");
    renderAll();
    return;
  }

  if (payload.action === "show_text") {
    handleSenseStatus(
      JSON.stringify({
        result: { state: "show_text" },
        source: "demo",
      }),
    );
    state.senseHat.detail = `Demo text published: "${payload.text}".`;
    renderAll();
    return;
  }

  if (payload.action === "start_snake" || payload.action === "stop_snake") {
    const snakeState = payload.action === "start_snake" ? "snake_running" : "snake_stopped";
    handleSenseStatus(
      JSON.stringify({
        mode: "snake",
        result: { state: snakeState },
        source: "demo",
      }),
    );
    state.senseHat.snakeDetail =
      payload.action === "start_snake"
        ? "Demo snake session started."
        : "Demo snake session stopped.";
    renderAll();
    return;
  }

  handleSenseStatus(
    JSON.stringify({
      result: { state: payload.action },
      source: "demo",
    }),
  );
  state.senseHat.detail = `Demo command "${payload.action}" applied locally.`;
  renderAll();
}

function simulateSmartCamControl(action) {
  state.mqttStats.sent += 1;
  appendLog(
    "tx",
    `[demo] ${TOPICS.smartcamControl} <- ${JSON.stringify({ action })}`,
  );
  handleSmartCamStatus(
    JSON.stringify({
      result: {
        state: action === "start_stream" ? "running" : "stopped",
      },
      source: "demo",
    }),
  );
  state.smartCam.detail =
    action === "start_stream"
      ? "Demo stream service marked as running."
      : "Demo stream service marked as stopped.";
  renderAll();
}

function simulateCameraMotion(direction) {
  state.mqttStats.sent += 1;
  const topic =
    direction === "left" || direction === "right"
      ? TOPICS.cameraPan
      : TOPICS.cameraTilt;
  appendLog("tx", `[demo] ${topic} <- ${direction}`);
  state.cam.pageState = "loaded";
  state.cam.detail = `Demo camera command sent: ${direction}.`;
  if (!state.cam.activeURL) {
    state.cam.activeURL = "Demo camera placeholder";
    state.cam.viewerMode = "demo";
  }
  renderAll();
}

function simulateRawPublish(topic, payload) {
  if (topic === TOPICS.senseControl) {
    const parsed = safeJsonParse(payload);
    if (parsed?.action) {
      simulateSenseCommand(parsed);
      return;
    }
  }

  if (topic === TOPICS.smartcamControl) {
    const parsed = safeJsonParse(payload);
    if (parsed?.action) {
      simulateSmartCamControl(parsed.action);
      return;
    }
  }

  if (topic === TOPICS.cameraPan || topic === TOPICS.cameraTilt) {
    simulateCameraMotion(payload);
    return;
  }

  state.mqttStats.sent += 1;
  appendLog("tx", `[demo] ${topic} <- ${truncate(payload, 220)}`);
  appendLog("system", "Demo mode accepted the publish, but no placeholder handler exists for that topic yet.");
  renderAll();
}

function applyStatusPill(element, stateName, label) {
  element.dataset.state = stateName;
  element.textContent = label;
}

function byId(id) {
  return document.getElementById(id);
}

function triggerFeedback() {
  if (navigator.vibrate) {
    navigator.vibrate(12);
  }
}

function escapeHTML(value) {
  return value
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#39;");
}

function createSenseHatState() {
  return {
    deviceState: "idle",
    detail:
      "Entering the Sense HAT tab will request a reading immediately and continue polling every 5 seconds.",
    lastUpdated: null,
    reading: null,
    rawPayload: "No data received yet.",
    monitorPayload: "No diagnostics received yet.",
    showText: "HELLO PI",
    snakeState: "stopped",
    snakeDetail:
      "Snake status shares the Sense HAT topic and stays separate from other command responses.",
  };
}

function createSmartCamState() {
  return {
    serviceState: "idle",
    detail: "Waiting for SmartCam status.",
    viewerState: "closed",
    viewerDetail: "Viewer closed.",
    viewerURL: "",
    viewerMode: "placeholder",
    preferredViewerMode: "auto",
    lastPayload: "No SmartCam status received yet.",
    personPayload: "",
  };
}

function createCamState() {
  return {
    pageState: "idle",
    detail: "Viewer closed.",
    activeURL: "",
    viewerMode: "placeholder",
    preferredViewerMode: "image",
  };
}

function createDemoFlowState() {
  return {
    active: false,
    looping: false,
    tick: 0,
    detail:
      "Load a placeholder telemetry snapshot or run a looping demo so the dashboard can be exercised before the live broker and media endpoints are wired.",
  };
}

class DashboardMQTTManager {
  constructor() {
    this.client = null;
  }

  isConnected() {
    return Boolean(this.client?.connected);
  }

  isConnecting() {
    return state.connection.status === "connecting";
  }

  async connect() {
    if (this.isConnected() || this.isConnecting()) {
      return;
    }

    const host = state.config.brokerIPAddress.trim();
    const port = Number.parseInt(state.config.brokerPort, 10);
    if (!host || Number.isNaN(port)) {
      appendLog("error", "Broker host and port must be set before connecting.");
      return;
    }

    this.client = new MQTTWebSocketClient({
      host,
      port,
      path: normalizeWSPath(state.config.brokerWSPath),
      protocol: state.config.brokerProtocol,
      subprotocol: state.config.brokerWSSubprotocol.trim() || undefined,
      clientId: buildClientId(),
      onLog: appendLog,
      onStateChange: ({ status, detail }) => {
        state.connection.status = status;
        state.connection.detail = detail;
        renderAll();
      },
      onConnect: () => {
        this.subscribeCoreTopics();
        this.flushQueue();
      },
      onMessage: ({ topic, payload, retained, duplicate }) => {
        state.mqttStats.received += 1;
        appendLog(
          "rx",
          `${topic}${retained ? " [retained]" : ""}${duplicate ? " [dup]" : ""} -> ${truncate(payload, 220)}`,
        );

        if (topic === TOPICS.senseStatus) {
          handleSenseStatus(payload);
        } else if (topic === TOPICS.monitorStatus) {
          handleMonitorStatus(payload);
        } else if (topic === TOPICS.smartcamStatus) {
          handleSmartCamStatus(payload);
        } else if (topic === TOPICS.smartcamPerson) {
          handleSmartCamPerson(payload);
        }

        renderConnectionSummary();
      },
    });

    state.subscriptions = [];
    renderAll();

    try {
      await this.client.connect();
    } catch (error) {
      appendLog("error", error.message);
    }
  }

  disconnect() {
    stopSensePollingLoop();
    if (state.pendingPublishes.length > 0) {
      appendLog("warn", `Discarded ${state.pendingPublishes.length} queued publish entries.`);
    }
    state.pendingPublishes = [];
    state.subscriptions = [];
    this.client?.disconnect();
    this.client = null;
    state.connection.status = "disconnected";
    state.connection.detail = "Browser session idle.";
    renderAll();
  }

  ensureConnected() {
    if (!this.isConnected() && !this.isConnecting()) {
      this.connect();
    }
  }

  subscribeCoreTopics() {
    const topics = [
      TOPICS.senseStatus,
      TOPICS.monitorStatus,
      TOPICS.smartcamStatus,
      TOPICS.smartcamPerson,
    ];

    try {
      for (const topic of topics) {
        this.client.subscribe(topic);
      }
      state.subscriptions = topics;
      appendLog("system", `Subscribed to ${topics.length} dashboard topics.`);
      renderAll();
    } catch (error) {
      appendLog("error", error.message);
    }
  }

  publish(topic, payload, options = {}) {
    if (this.isConnected()) {
      try {
        this.client.publish(topic, payload);
        state.mqttStats.sent += 1;
        appendLog("tx", `${topic} <- ${truncate(payload, 220)}`);
        renderConnectionSummary();
        return true;
      } catch (error) {
        appendLog("error", error.message);
        return false;
      }
    }

    if (options.queueIfDisconnected) {
      state.pendingPublishes.push({ topic, payload });
      appendLog("warn", `Queued publish until session is ready: ${topic}`);
      renderConnectionSummary();
      this.ensureConnected();
      return false;
    }

    appendLog("warn", `Cannot publish while disconnected: ${topic}`);
    return false;
  }

  flushQueue() {
    if (!this.isConnected() || state.pendingPublishes.length === 0) {
      renderConnectionSummary();
      return;
    }

    const queued = [...state.pendingPublishes];
    state.pendingPublishes = [];
    renderConnectionSummary();

    for (const entry of queued) {
      this.publish(entry.topic, entry.payload, { queueIfDisconnected: false });
    }
  }
}

function buildClientId() {
  if (window.crypto?.randomUUID) {
    return `sense-dashboard-${window.crypto.randomUUID().slice(0, 8)}`;
  }

  return `sense-dashboard-${Math.random().toString(16).slice(2, 10)}`;
}

function truncate(value, maxLength) {
  return value.length > maxLength ? `${value.slice(0, maxLength - 1)}...` : value;
}

init();
