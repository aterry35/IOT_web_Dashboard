const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

function concatBytes(...chunks) {
  const totalLength = chunks.reduce((sum, chunk) => sum + chunk.length, 0);
  const output = new Uint8Array(totalLength);
  let offset = 0;

  for (const chunk of chunks) {
    output.set(chunk, offset);
    offset += chunk.length;
  }

  return output;
}

function encodeString(value) {
  const content = textEncoder.encode(value);
  const output = new Uint8Array(content.length + 2);
  output[0] = (content.length >> 8) & 0xff;
  output[1] = content.length & 0xff;
  output.set(content, 2);
  return output;
}

function encodeRemainingLength(length) {
  const bytes = [];
  let remaining = length;

  do {
    let encodedByte = remaining % 128;
    remaining = Math.floor(remaining / 128);
    if (remaining > 0) {
      encodedByte |= 0x80;
    }
    bytes.push(encodedByte);
  } while (remaining > 0);

  return Uint8Array.from(bytes);
}

function decodeString(buffer, offset) {
  const length = (buffer[offset] << 8) | buffer[offset + 1];
  const start = offset + 2;
  const end = start + length;
  return {
    value: textDecoder.decode(buffer.slice(start, end)),
    nextOffset: end,
  };
}

export class MQTTWebSocketClient {
  constructor(options) {
    this.host = options.host;
    this.port = options.port;
    this.path = options.path;
    this.protocol = options.protocol;
    this.subprotocol = options.subprotocol;
    this.clientId = options.clientId;
    this.keepAliveSeconds = options.keepAliveSeconds ?? 60;
    this.keepAliveIntervalMs = options.keepAliveIntervalMs ?? 25000;
    this.connectTimeoutMs = options.connectTimeoutMs ?? 6000;
    this.onLog = options.onLog;
    this.onStateChange = options.onStateChange;
    this.onMessage = options.onMessage;
    this.onConnect = options.onConnect;
    this.socket = null;
    this.connectPromise = null;
    this.pendingConnect = null;
    this.heartbeatTimer = null;
    this.handshakeTimer = null;
    this.packetId = 1;
    this.connected = false;
    this.expectedClose = false;
  }

  get url() {
    const safePath = this.path.startsWith("/") ? this.path : `/${this.path}`;
    return `${this.protocol}://${this.host}:${this.port}${safePath}`;
  }

  async connect() {
    if (this.connected) {
      return;
    }

    if (this.connectPromise) {
      return this.connectPromise;
    }

    this.expectedClose = false;
    this.onStateChange?.({
      status: "connecting",
      detail: `Opening ${this.url}`,
    });

    this.connectPromise = new Promise((resolve, reject) => {
      this.pendingConnect = { resolve, reject };
    });

    try {
      this.socket = this.subprotocol
        ? new WebSocket(this.url, [this.subprotocol])
        : new WebSocket(this.url);
    } catch (error) {
      this.failConnect(error);
      throw error;
    }

    this.socket.binaryType = "arraybuffer";

    this.handshakeTimer = window.setTimeout(() => {
      this.onLog?.("error", "Broker did not return CONNACK before timeout.");
      this.failConnect(new Error("MQTT handshake timed out."));
      this.socket?.close();
    }, this.connectTimeoutMs);

    this.socket.addEventListener("open", () => {
      this.onLog?.("system", `WebSocket connected: ${this.url}`);
      this.sendPacket(this.buildConnectPacket());
    });

    this.socket.addEventListener("message", (event) => {
      this.handleIncomingData(event.data);
    });

    this.socket.addEventListener("error", () => {
      this.onLog?.("error", "WebSocket transport error.");
    });

    this.socket.addEventListener("close", (event) => {
      const closedBeforeConnect = Boolean(this.pendingConnect);
      const wasConnected = this.connected;

      this.clearTimers();
      this.connected = false;
      this.socket = null;

      if (closedBeforeConnect) {
        this.failConnect(
          new Error(`Connection closed before session start (${event.code}).`),
        );
      }

      if (this.expectedClose) {
        this.onStateChange?.({
          status: "disconnected",
          detail: "Session closed by client.",
        });
      } else if (wasConnected) {
        this.onStateChange?.({
          status: "failed",
          detail: `Socket closed unexpectedly (${event.code}).`,
        });
      } else {
        this.onStateChange?.({
          status: "failed",
          detail: `Unable to establish MQTT session (${event.code}).`,
        });
      }

      this.connectPromise = null;
    });

    return this.connectPromise;
  }

  disconnect() {
    this.expectedClose = true;
    this.clearTimers();

    if (this.socket?.readyState === WebSocket.OPEN) {
      this.sendPacket(Uint8Array.from([0xe0, 0x00]));
      this.socket.close(1000, "disconnect");
    } else {
      this.socket?.close();
      this.onStateChange?.({
        status: "disconnected",
        detail: "Client idle.",
      });
    }

    this.connected = false;
    this.connectPromise = null;
    this.pendingConnect = null;
  }

  subscribe(topic) {
    if (!this.connected) {
      throw new Error("Cannot subscribe before MQTT session is connected.");
    }

    const packetId = this.nextPacketId();
    const body = concatBytes(
      Uint8Array.from([(packetId >> 8) & 0xff, packetId & 0xff]),
      encodeString(topic),
      Uint8Array.from([0x00]),
    );

    const packet = concatBytes(
      Uint8Array.from([0x82]),
      encodeRemainingLength(body.length),
      body,
    );

    this.sendPacket(packet);
  }

  publish(topic, payload) {
    if (!this.connected) {
      throw new Error("Cannot publish before MQTT session is connected.");
    }

    const payloadBytes =
      payload instanceof Uint8Array ? payload : textEncoder.encode(payload);
    const body = concatBytes(encodeString(topic), payloadBytes);
    const packet = concatBytes(
      Uint8Array.from([0x30]),
      encodeRemainingLength(body.length),
      body,
    );

    this.sendPacket(packet);
  }

  sendPing() {
    if (!this.connected) {
      return;
    }

    this.sendPacket(Uint8Array.from([0xc0, 0x00]));
  }

  sendPacket(packet) {
    if (!this.socket || this.socket.readyState !== WebSocket.OPEN) {
      throw new Error("WebSocket is not open.");
    }

    this.socket.send(packet);
  }

  buildConnectPacket() {
    const variableHeader = concatBytes(
      encodeString("MQTT"),
      Uint8Array.from([0x04, 0x02]),
      Uint8Array.from([
        (this.keepAliveSeconds >> 8) & 0xff,
        this.keepAliveSeconds & 0xff,
      ]),
    );

    const payload = encodeString(this.clientId);
    const body = concatBytes(variableHeader, payload);

    return concatBytes(
      Uint8Array.from([0x10]),
      encodeRemainingLength(body.length),
      body,
    );
  }

  nextPacketId() {
    this.packetId += 1;
    if (this.packetId > 0xffff) {
      this.packetId = 1;
    }
    return this.packetId;
  }

  startHeartbeat() {
    this.clearHeartbeat();
    this.heartbeatTimer = window.setInterval(() => {
      this.sendPing();
    }, this.keepAliveIntervalMs);
  }

  clearHeartbeat() {
    if (this.heartbeatTimer) {
      window.clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
  }

  clearTimers() {
    this.clearHeartbeat();
    if (this.handshakeTimer) {
      window.clearTimeout(this.handshakeTimer);
      this.handshakeTimer = null;
    }
  }

  failConnect(error) {
    this.clearTimers();
    this.connected = false;

    if (this.pendingConnect) {
      this.pendingConnect.reject(error);
      this.pendingConnect = null;
    }

    this.connectPromise = null;
    this.onStateChange?.({
      status: "failed",
      detail: error.message,
    });
  }

  handleIncomingData(data) {
    if (typeof data === "string") {
      this.onLog?.("warn", `Received text WebSocket frame: ${data}`);
      return;
    }

    const bytes = new Uint8Array(data);
    let offset = 0;

    while (offset < bytes.length) {
      const header = bytes[offset++];
      let multiplier = 1;
      let remainingLength = 0;
      let encodedByte = 0;

      do {
        encodedByte = bytes[offset++];
        remainingLength += (encodedByte & 0x7f) * multiplier;
        multiplier *= 128;
      } while ((encodedByte & 0x80) !== 0);

      const packetEnd = offset + remainingLength;
      const body = bytes.slice(offset, packetEnd);
      this.handlePacket(header, body);
      offset = packetEnd;
    }
  }

  handlePacket(header, body) {
    const packetType = header >> 4;

    switch (packetType) {
      case 2:
        this.handleConnack(body);
        break;
      case 3:
        this.handlePublish(header, body);
        break;
      case 9:
        this.onLog?.("system", "Subscription acknowledged.");
        break;
      case 13:
        this.onLog?.("system", "PINGRESP received.");
        break;
      default:
        this.onLog?.("warn", `Unhandled MQTT packet type ${packetType}.`);
        break;
    }
  }

  handleConnack(body) {
    const returnCode = body[1];

    if (returnCode !== 0) {
      const error = new Error(`Broker rejected connection with code ${returnCode}.`);
      this.onLog?.("error", error.message);
      this.socket?.close();
      this.failConnect(error);
      return;
    }

    this.clearTimers();
    this.connected = true;
    this.pendingConnect?.resolve();
    this.pendingConnect = null;
    this.connectPromise = null;
    this.onStateChange?.({
      status: "connected",
      detail: `Session live at ${this.url}`,
    });
    this.onLog?.("system", `MQTT session established as ${this.clientId}.`);
    this.startHeartbeat();
    this.onConnect?.();
  }

  handlePublish(header, body) {
    const qos = (header >> 1) & 0x03;
    const retained = Boolean(header & 0x01);
    const duplicate = Boolean(header & 0x08);
    const topicResult = decodeString(body, 0);
    let offset = topicResult.nextOffset;

    if (qos > 0) {
      offset += 2;
    }

    const payloadBytes = body.slice(offset);
    const payload = textDecoder.decode(payloadBytes);

    this.onMessage?.({
      topic: topicResult.value,
      payload,
      payloadBytes,
      retained,
      duplicate,
    });
  }
}
