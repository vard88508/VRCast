import { createStreamer } from "./streamer.js";
import { createUi } from "./ui.js";
import { reportError } from "./dom.js";

const textEncoder = new TextEncoder();
const streamCodeCharset =
  "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789!#$%&()*+,-./:;<=>?@[]^_{|}~";
const storagePrefix = "vrcast-";
const storageVersion = "3";
const systemCaptureSupported =
  /\b(?:Chrome|Chromium|Edg|OPR)\//i.test(navigator.userAgent) &&
  !/\b(?:CriOS|EdgiOS|OPiOS)\//i.test(navigator.userAgent) &&
  typeof navigator.mediaDevices?.getDisplayMedia === "function";

const storageKeys = {
  version: `${storagePrefix}storage-version`,
  code: `${storagePrefix}code`,
  server: `${storagePrefix}server`,
  customApi: `${storagePrefix}custom-api`,
  customPassword: `${storagePrefix}custom-password`,
  bookmarkedServers: `${storagePrefix}bookmarked-servers`,
  serverMeta: `${storagePrefix}server-meta`,
  audioEncoder: `${storagePrefix}audio-encoder`,
  videoEncoder: `${storagePrefix}video-encoder`,
  videoQuality: `${storagePrefix}video-quality`,
  muteTabLocally: `${storagePrefix}mute-tab-locally`,
  micDevice: `${storagePrefix}mic-device`,
  cameraDevice: `${storagePrefix}camera-device`,
  language: `${storagePrefix}language`,
  sourceSettings: `${storagePrefix}source-settings`,
};

const config = {
  streamCodeLength: 32,
  sampleRate: 48000,
  channels: 2,
  framesPerChunk: 1024,
  expectedAacConfigHex: "1190",
  statsRefreshMs: 15000,
  motdRefreshMs: 60000,
  monitorOutputGain: 0.0001,
  systemCaptureSupported,
};

config.expectedEncodedFpsLabel = (config.sampleRate / config.framesPerChunk).toFixed(1);

const encoderModes = {
  native192: {
    bitrate: 192000,
    native: true,
  },
  wasm192: {
    bitrate: 192000,
    native: false,
  },
  wasm320: {
    bitrate: 320000,
    native: false,
  },
};

const fallbackServers = [{ apiBase: "https://eu.vrcast.net" }];

let active = null;
let streamMode = null;
let streamCode = "";
let baseServers = fallbackServers;
let minServerVersion = "";
let bookmarkedServers = new Map();
let servers = fallbackServers;
let serverMetaCache = Object.create(null);
let serverInfo = null;
let videoQualities = [];
let sourceRequestInFlight = false;
let restartInFlight = null;
let selectedIndex = 0;
let serverOnline = false;
const notifiedServerUpdates = new Map();
let infoPoll = null;
let infoTimer;
let nextInfoPoll = 0;
let streamHash = null;

const app = {
  config,
  storageKeys,
  get active() {
    return active;
  },
  set active(value) {
    active = value;
  },
  get streamCode() {
    return streamCode;
  },
  get sourceRequestInFlight() {
    return sourceRequestInFlight;
  },
  set sourceRequestInFlight(value) {
    sourceRequestInFlight = Boolean(value);
  },
  get restartInFlight() {
    return restartInFlight !== null;
  },
  cancelRestart() {
    restartInFlight?.abort();
  },
  selectMode,
  get streamMode() {
    return streamMode;
  },
  readStorage,
  writeStorage,
  readJsonStorage,
  writeJsonStorage,
  selectedEncoderMode,
  selectedVideoQuality,
  get muteTabLocally() {
    return ui.els.muteTabLocallyEl.checked;
  },
  selectedServer,
  serverDescription,
  serverVideoEnabled,
  serverConnectionReady,
  wsUrlForCode,
};

const ui = createUi(app);
app.ui = ui;
const streamer = createStreamer(app);
app.streamer = streamer;

function readStorage(key, fallback = "") {
  try {
    return localStorage.getItem(key) ?? fallback;
  } catch (_) {
    return fallback;
  }
}

function writeStorage(key, value) {
  try {
    localStorage.setItem(key, value);
  } catch (_) {}
}

function readJsonStorage(key, fallback) {
  try {
    const value = JSON.parse(readStorage(key, ""));
    return value == null ? fallback : value;
  } catch (_) {
    return fallback;
  }
}

function writeJsonStorage(key, value) {
  writeStorage(key, JSON.stringify(value));
}

function isRecord(value) {
  return Boolean(value) && typeof value === "object" && !Array.isArray(value);
}

function initializeStorage() {
  try {
    // Migrate existing settings on this origin without overwriting new ones.
    for (const key of Object.values(storageKeys)) {
      const oldKey = "vrc-audio-streamer-" + key.slice(storagePrefix.length);
      const value = localStorage.getItem(oldKey);
      if (value === null) continue;
      if (localStorage.getItem(key) === null) localStorage.setItem(key, value);
      localStorage.removeItem(oldKey);
    }
    if (localStorage.getItem(storageKeys.version) === storageVersion) return;
    const keep = new Set([storageKeys.bookmarkedServers]);
    const keys = [];
    for (let i = 0; i < localStorage.length; i++) {
      const key = localStorage.key(i);
      if (key && key.startsWith(storagePrefix) && !keep.has(key)) keys.push(key);
    }
    keys.forEach((key) => localStorage.removeItem(key));
    localStorage.setItem(storageKeys.version, storageVersion);
  } catch (_) {}
}

function randomCode() {
  const bytes = new Uint8Array(config.streamCodeLength);
  crypto.getRandomValues(bytes);
  let out = "";
  for (const byte of bytes) out += streamCodeCharset[byte % streamCodeCharset.length];
  return out;
}

function validStoredCode(code) {
  return typeof code === "string" && code.length === config.streamCodeLength && /^[\x21-\x7e]+$/.test(code);
}

function rotateCode() {
  streamHash = null;
  streamCode = randomCode();
  writeStorage(storageKeys.code, streamCode);
  return streamCode;
}

function loadCode() {
  const saved = readStorage(storageKeys.code);
  return validStoredCode(saved) ? saved : rotateCode();
}

async function streamHashHex(text) {
  const input = textEncoder.encode(text);
  if (!crypto.subtle) {
    // LAN HTTP has no SubtleCrypto. Keep the private stream code on this device.
    const { default: sha256 } = await import("./vendor/sha256.js");
    return sha256().update(input).digest("hex").slice(0, 32);
  }
  const digest = await crypto.subtle.digest("SHA-256", input);
  const bytes = new Uint8Array(digest);
  let out = "";
  for (let i = 0; i < 16; i++) out += bytes[i].toString(16).padStart(2, "0");
  return out;
}

function normalizeBase(value, defaultProtocol) {
  let text = String(value || "").trim();
  if (!text) return "";
  if (!/^[a-z][a-z0-9+.-]*:\/\//i.test(text)) text = defaultProtocol + text;
  return text.replace(/\/+$/, "");
}

function normalizeServerEntry(entry) {
  if (typeof entry === "string") entry = { apiBase: entry };
  if (!isRecord(entry)) return null;
  const apiBase = entry.apiBase || "";
  const rtspBase = entry.rtspBase || "";
  if (typeof apiBase !== "string" || typeof rtspBase !== "string") return null;
  if (!apiBase.trim()) return null;
  return {
    name: String(entry.name || "").trim(),
    description: String(entry.description || "").trim(),
    apiBase: apiBase.trim(),
    rtspBase: rtspBase.trim(),
    password: String(entry.password || "").trim(),
  };
}

function hostLabel(value) {
  try {
    return new URL(normalizeBase(value, "https://")).host;
  } catch (_) {
    return String(value || "").trim() || "Server";
  }
}

function hostName(value, defaultProtocol) {
  try {
    return new URL(normalizeBase(value, defaultProtocol)).hostname.toLowerCase();
  } catch (_) {
    return "";
  }
}

function isLoopbackHost(host) {
  return /^localhost\.?$/i.test(host) || host === "[::1]" || /^127(?:\.\d{1,3}){3}$/.test(host);
}

function safeRtspBaseForServer(server, value) {
  const base = normalizeBase(value, "rtspt://").replace(/^rtsp:\/\//i, "rtspt://");
  if (!base) return "";
  try {
    const url = new URL(base);
    if (url.protocol !== "rtspt:" || !url.hostname) return "";
    if (!isLoopbackHost(url.hostname)) return base;
    const apiHost = hostName(server.apiBase, "https://");
    if (!apiHost) return "";
    if (isLoopbackHost(apiHost)) return base;
    // Older servers behind a proxy may advertise loopback with the correct RTSP port.
    url.hostname = apiHost;
    return url.href;
  } catch { return ""; }
}

function serverAddress(value) {
  try {
    const url = new URL(normalizeBase(value, "https://"));
    if (/^https?:$/.test(url.protocol) && !url.username && !url.password && !/[?#]/.test(url.href))
      return url.href.replace(/\/+$/, "");
  } catch { /* Invalid addresses are never contacted. */ }
  return "";
}

function findServer(list, address) {
  return address ? list.findIndex(server => serverAddress(server.apiBase) === address) : -1;
}

function serverKey(server) {
  return serverAddress(server.apiBase);
}

function normalizeServerMeta(meta) {
  if (!isRecord(meta)) return null;
  return {
    name: String(meta.name || "").trim(),
    description: String(meta.description || "").trim(),
    rtspBase: String(meta.rtspBase || "").trim(),
    video: Boolean(meta.video),
  };
}

function loadServerMetaCache() {
  serverMetaCache = Object.create(null);
  const saved = readJsonStorage(storageKeys.serverMeta, {});
  if (!isRecord(saved)) return;
  for (const [key, value] of Object.entries(saved)) {
    const meta = normalizeServerMeta(value);
    if (meta && (meta.name || meta.description || meta.rtspBase || meta.video)) {
      serverMetaCache[key] = meta;
    }
  }
}

function saveServerMetaCache() {
  writeJsonStorage(storageKeys.serverMeta, serverMetaCache);
}

function savedServerMeta(server) {
  return serverMetaCache[serverKey(server)] || null;
}

function serverDisplayName(server) {
  const meta = savedServerMeta(server);
  return (meta && meta.name) || server.name || hostLabel(server.apiBase);
}

function serverDescription(server) {
  const meta = savedServerMeta(server);
  return (meta && meta.description) || server.description || "";
}

function serverRtspBase(server) {
  const meta = savedServerMeta(server);
  return safeRtspBaseForServer(server, (meta && meta.rtspBase) || server.rtspBase || "");
}

function currentServerKey() {
  return serverKey(selectedServer());
}

function currentServerInfo() {
  return serverInfo && serverInfo.key === currentServerKey() ? serverInfo : null;
}

function serverVideoEnabled() {
  const info = currentServerInfo();
  if (info) return Boolean(info.video);
  const meta = savedServerMeta(selectedServer());
  return Boolean(meta && meta.video);
}

function serversByAddress(entries) {
  const result = new Map();
  if (!Array.isArray(entries)) return result;
  for (const raw of entries) {
    const server = normalizeServerEntry(raw);
    const address = server && serverAddress(server.apiBase);
    if (address) result.set(address, server);
  }
  return result;
}

function saveBookmarkedServers() {
  writeJsonStorage(storageKeys.bookmarkedServers, [...bookmarkedServers.values()]);
}

function rebuildServers() {
  const saved = new Map(bookmarkedServers);
  servers = baseServers.map(server => {
    const key = serverAddress(server.apiBase);
    const bookmark = saved.get(key);
    saved.delete(key);
    return bookmark ? { ...server, password: bookmark.password } : server;
  }).concat([...saved.values()]);
}

function requiredServerUpdate(version) {
  const minimum = minServerVersion;
  if (!minimum) return "";
  const release = typeof version === "string" && /^(\d+\.\d+\.\d+)(-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$/.exec(version);
  if (!release) return minimum;
  const order = release[1].localeCompare(minimum, "en", { numeric: true });
  return order < 0 || (order === 0 && release[2]) ? minimum : "";
}

function loadServers(entries, linkedAddress) {
  const configured = serversByAddress(entries);
  baseServers = configured.size ? [...configured.values()] : fallbackServers;
  loadServerMetaCache();
  bookmarkedServers = serversByAddress(readJsonStorage(storageKeys.bookmarkedServers, []));
  // Older clients kept only the most recently authenticated predefined server.
  const lastCustom = readStorage(storageKeys.customApi);
  const known = lastCustom && baseServers[findServer(baseServers, serverAddress(lastCustom))];
  if (known) known.password = readStorage(storageKeys.customPassword);
  rebuildServers();
  const linked = findServer(servers, linkedAddress);
  if (linked >= 0) {
    selectedIndex = linked;
    writeStorage(storageKeys.server, linkedAddress);
    return;
  }
  const saved = readStorage(storageKeys.server);
  selectedIndex =
    /^\d+$/.test(saved) && servers[Number(saved)]
      ? Number(saved)
      : Math.max(0, findServer(servers, serverAddress(saved)));
}

function renderServers() {
  ui.setServers(
    servers.map(serverDisplayName),
    selectedIndex,
    baseServers.length,
    selectServer,
    removeBookmark,
  );
}

function selectedServer() {
  return servers[selectedIndex];
}

function selectServer(index, info) {
  const server = servers[index];
  if (!server || sourceRequestInFlight || restartInFlight || (index === selectedIndex && !info)) return;
  const session = active;
  const changed = index !== selectedIndex;
  function select(info) {
    infoPoll?.abort();
    infoPoll = null;
    selectedIndex = index;
    writeStorage(storageKeys.server, currentServerKey());
    streamMode = session?.mode || null;
    renderServers();
    if (info) {
      applyServerInfo(server, info, changed);
      deferInfoPoll();
    }
    else {
      serverInfo = null;
      setServerStatus("loading");
      updateUrl();
      void refreshServerInfo();
    }
  }
  if (!session) return select(info);
  return withRestart(async signal => {
    info ??= await fetchServerInfo(server, AbortSignal.any([signal, AbortSignal.timeout(10000)]));
    if (active !== session) return;
    select(info);
    if (!changed) return;
    if (session.mode === "video" && selectedVideoQuality()?.id !== session.videoQuality.id) {
      streamer.stop();
      reportError(ui.tr(serverVideoEnabled() ? "serverMissingPreset" : "serverAudioOnly"));
      return;
    }
    await streamer.restartActiveWithCurrentSources(signal);
    if (!active) selectMode(null);
  });
}

function removeBookmark(index) {
  if (active || sourceRequestInFlight || restartInFlight || index < baseServers.length || !servers[index]) return;
  const key = serverKey(servers[index]);
  notifiedServerUpdates.delete(key);
  delete serverMetaCache[key];
  saveServerMetaCache();
  bookmarkedServers.delete(serverAddress(servers[index].apiBase));
  saveBookmarkedServers();
  rebuildServers();
  if (selectedIndex === index) selectServer(0);
  else {
    if (selectedIndex > index) selectedIndex--;
    renderServers();
  }
}

function serverConnectionReady() {
  return serverOnline;
}

function setServerStatus(state, stats = null) {
  serverOnline = state === "online";
  ui.setServerStatus(state, stats);
  const apiHost = hostName(selectedServer().apiBase, "https://").replace(/\.$/, "");
  ui.setServerLinks(serverOnline && apiHost.endsWith(".vrcast.net"));
  ui.updateSourceControls();
}

function applyServerInfo(server, stats, switching = false) {
  const key = serverKey(server);
  const meta = {
    name: String(stats.name || hostLabel(server.apiBase)),
    description: String(stats.description || ""),
    rtspBase: safeRtspBaseForServer(server, stats.rtsp_base.trim() || server.rtspBase || hostName(server.apiBase, "https://")),
    video: stats.video === true,
  };
  if (Object.keys(meta).some((k) => meta[k] !== serverMetaCache[key]?.[k])) {
    serverMetaCache[key] = meta;
    saveServerMetaCache();
    renderServers();
  }
  serverInfo = { key, ...meta, videoQp: parseVideoQp(stats.video_qp) };
  if (!active && !sourceRequestInFlight && streamMode === "video" && !meta.video) streamMode = null;
  if (switching || (!active && !sourceRequestInFlight))
    setVideoQualities(meta.video ? stats.video_qualities : [], active?.videoQuality?.id);
  setServerStatus("online", stats);
  updateUrl();
  const minimum = requiredServerUpdate(stats.version);
  if (!minimum) notifiedServerUpdates.delete(key);
  else if (notifiedServerUpdates.get(key) !== minimum) {
    notifiedServerUpdates.set(key, minimum);
    reportError(ui.tr("serverUpdateNotice").replace("{version}", minimum));
  }
}

class ServerPasswordError extends Error {}

async function fetchServerInfo(server, signal = AbortSignal.timeout(10000)) {
  const credentials = server.password && btoa(Array.from(
    textEncoder.encode(":" + server.password), byte => String.fromCharCode(byte)
  ).join(""));
  const url = apiUrlFor(server, "info");
  const start = performance.now();
  const response = await fetch(url, {
    cache: "no-store",
    credentials: "omit",
    redirect: "error",
    headers: credentials ? { Authorization: "Basic " + credentials } : undefined,
    signal,
  });
  const latencyMs = Math.round(performance.now() - start);
  if (response.status === 401) throw new ServerPasswordError(ui.tr("invalidServerPassword"));
  if (!response.ok) throw new Error("HTTP " + response.status);
  const stats = await response.json();
  if (!isRecord(stats) || typeof stats.rtsp_base !== "string" || !("audio_streams" in stats))
    throw new Error(ui.tr("invalidServer"));
  stats.latencyMs = latencyMs;
  return stats;
}

async function connectCustomServer(address, password, stillOpen) {
  const apiBase = serverAddress(address);
  if (!apiBase) throw new Error(ui.tr("invalidServer"));
  const entry = normalizeServerEntry({ apiBase, password });
  const stats = await fetchServerInfo(entry);
  if (!stillOpen() || sourceRequestInFlight || restartInFlight) return;
  bookmarkedServers.set(apiBase, entry);
  saveBookmarkedServers();
  rebuildServers();
  await selectServer(findServer(servers, apiBase), stats);
}

function takeLinkParams() {
  const params = new URLSearchParams(location.hash.slice(1));
  if (!params.has("server") && !params.has("lang")) return null;
  history.replaceState(history.state, "", location.href.split("#")[0]);
  return params;
}

function handleServerLink(params) {
  if (!params?.has("server") || active || sourceRequestInFlight || restartInFlight) return;
  const address = serverAddress(params.get("server"));
  if (!address) {
    reportError(ui.tr("invalidServer"));
    return;
  }
  const index = findServer(servers, address);
  if (index < 0) {
    ui.openServerDialog(address, params.get("password") || "");
    return;
  }
  ui.closeServerDialog();
  selectServer(index);
}

function apiUrlFor(server, path) {
  const base = serverKey(server);
  if (!base) throw new Error("API server is not configured.");
  return new URL(String(path).replace(/^\/+/, ""), base + "/");
}

function wsUrlForCode(code, server = selectedServer()) {
  const url = apiUrlFor(server, `stream?code=${encodeURIComponent(code)}`);
  if (server.password) url.searchParams.set("password", server.password);
  if (url.protocol === "https:") url.protocol = "wss:";
  else if (url.protocol === "http:") url.protocol = "ws:";
  else throw new Error("API server must use http:// or https://.");
  return url.toString();
}

function mediaUrl(hash) {
  const base = normalizeBase(serverRtspBase(selectedServer()), "rtspt://");
  return base ? `${base}/${hash}${(active?.mode || streamMode) === "audio" ? "/audio" : ""}` : "";
}

async function updateUrl() {
  if (!streamCode) return ui.setRtspUrl("");
  const pending = streamHash ??= streamHashHex(streamCode);
  try {
    const hash = await pending;
    if (pending === streamHash) ui.setRtspUrl(mediaUrl(hash));
  } catch (error) {
    if (pending === streamHash) {
      streamHash = null;
      reportError(error);
    }
  }
}

function selectMode(mode) {
  if (
    active ||
    (mode && (sourceRequestInFlight || restartInFlight || !serverOnline || (mode === "video" && !serverVideoEnabled())))
  )
    return false;
  streamMode = mode;
  if (mode) loadEncoderMode(mode);
  ui.updateSourceControls();
  updateUrl();
  return true;
}

function loadEncoderMode(mode) {
  const saved = readStorage(storageKeys[mode + "Encoder"]);
  const select = ui.els.encoderModeEl;
  const available = Array.from(select.options).filter(option => !option.disabled);
  select.value = (available.find(option => option.value === saved) || available[0]).value;
}

function selectedEncoderMode() {
  return encoderModes[ui.els.encoderModeEl.value] || encoderModes.native192;
}

function normalizeVideoQuality(value) {
  const match = typeof value === "string" ? value.trim().match(/^(\d+)x(\d+)\*(\d+)\/(\d+)$/i) : null;
  if (!match) return null;
  const [, w, h, rate, kbps] = match;
  const width = Number(w), height = Number(h), fps = Number(rate), bitrateKbps = Number(kbps);
  if (!width || width > 65535 || !height || height > 65535 || !fps || fps > 65535 ||
      !bitrateKbps || bitrateKbps > 4294967295) return null;
  return {
    id: `${width}x${height}*${fps}/${bitrateKbps}`,
    label: `${width}×${height} · ${fps} FPS · ${bitrateKbps} kbps`,
    width,
    height,
    fps,
    bitrate: bitrateKbps * 1000,
  };
}

function savedVideoQuality() {
  const saved = readJsonStorage(storageKeys.videoQuality, {});
  return isRecord(saved) ? String(saved[currentServerKey()] || "") : "";
}

function saveVideoQuality(id) {
  const saved = readJsonStorage(storageKeys.videoQuality, {});
  const byServer = isRecord(saved) ? saved : {};
  const key = currentServerKey();
  if (id) byServer[key] = id;
  else delete byServer[key];
  writeJsonStorage(storageKeys.videoQuality, byServer);
}

function setVideoQualities(values, preferredId) {
  const seen = new Set();
  const next = [];
  const count = Array.isArray(values) ? Math.min(values.length, 32) : 0;
  for (let index = 0; index < count; index++) {
    const previous = videoQualities[index];
    const quality = previous && previous.id === values[index] ? previous : normalizeVideoQuality(values[index]);
    if (!quality || seen.has(quality.id)) continue;
    seen.add(quality.id);
    next.push(quality);
  }
  const saved = savedVideoQuality();
  const selected = (preferredId && next.find((quality) => quality.id === preferredId))
    || next.find((quality) => quality.id === saved) || next[0] || null;
  const unchanged =
    next.length === videoQualities.length &&
    next.every((quality, index) => quality.id === videoQualities[index].id);
  const selectedId = selected?.id || "";
  videoQualities = next;
  if (saved !== selectedId) saveVideoQuality(selectedId);
  if (!unchanged || ui.els.videoQualityEl.value !== selectedId) {
    ui.setVideoQualities(next, selectedId);
  }
}

function parseVideoQp(value) {
  if (!isRecord(value)) return null;
  const { start, range } = value;
  const valid = n => Number.isInteger(n) && n >= 0 && n <= 51;
  if (start !== undefined && !valid(start)) return null;
  if (range !== undefined) {
    if (!Array.isArray(range) || range.length !== 2) return null;
    const [min, max] = range;
    if (!valid(min) || !valid(max) || min > max) return null;
    if (start !== undefined && (start < min || start > max)) return null;
  }
  return start !== undefined || range !== undefined ? { start, range } : null;
}

function selectedVideoQuality() {
  const selected = videoQualities.find((quality) => quality.id === ui.els.videoQualityEl.value) || videoQualities[0];
  const qp = currentServerInfo()?.videoQp;
  return selected && qp ? { ...selected, qp } : selected || null;
}

function scheduleInfoPoll() {
  clearTimeout(infoTimer);
  if (!document.hidden && !infoPoll)
    infoTimer = setTimeout(refreshServerInfo, Math.max(0, nextInfoPoll - performance.now()));
}

function deferInfoPoll() {
  nextInfoPoll = performance.now() + config.statsRefreshMs;
  scheduleInfoPoll();
}

async function refreshServerInfo(languageReady) {
  if (infoPoll) return;
  if (restartInFlight) return deferInfoPoll();
  const poll = new AbortController();
  infoPoll = poll;
  const timeout = setTimeout(() => poll.abort(), 10000);
  const server = selectedServer();
  try {
    // On startup only the presentation of the result needs to wait for translations.
    const stats = await fetchServerInfo(server, poll.signal).finally(() => languageReady);
    if (infoPoll === poll) applyServerInfo(server, stats);
  } catch (error) {
    if (infoPoll !== poll) return;
    if (error instanceof ServerPasswordError) {
      serverInfo = null;
      const key = serverKey(server);
      if (serverMetaCache[key]) {
        delete serverMetaCache[key];
        saveServerMetaCache();
        renderServers();
      }
      if (!active && !sourceRequestInFlight && videoQualities.length) {
        videoQualities = [];
        ui.setVideoQualities([], "");
      }
      void updateUrl();
    }
    setServerStatus("offline");
  } finally {
    clearTimeout(timeout);
    if (infoPoll === poll) {
      infoPoll = null;
      deferInfoPoll();
    }
  }
}

async function withRestart(action) {
  if (sourceRequestInFlight || restartInFlight) return;
  restartInFlight = new AbortController();
  const { signal } = restartInFlight;
  ui.updateSourceControls();
  try {
    await action(signal);
  } catch (error) {
    if (!signal.aborted) reportError(error);
  } finally {
    restartInFlight = null;
    ui.updateSourceControls();
  }
}

function newLink() {
  if (!serverOnline) return;
  return withRestart(async signal => {
    rotateCode();
    await updateUrl();
    await streamer.restartActiveWithCurrentSources(signal);
  });
}

function bindEvents() {
  const { encoderModeEl, videoQualityEl, muteTabLocallyEl } = ui.els;
  ui.bind({ connectCustomServer, newLink });
  encoderModeEl.onchange = () => {
    if (streamMode && !active && !sourceRequestInFlight)
      writeStorage(storageKeys[streamMode + "Encoder"], encoderModeEl.value);
  };
  videoQualityEl.onchange = () => {
    if (active || sourceRequestInFlight) return;
    const quality = selectedVideoQuality();
    if (quality) saveVideoQuality(quality.id);
  };
  muteTabLocallyEl.labels[0].hidden = !config.systemCaptureSupported;
  muteTabLocallyEl.checked = readStorage(storageKeys.muteTabLocally) !== "0";
  muteTabLocallyEl.onchange = () =>
    writeStorage(storageKeys.muteTabLocally, muteTabLocallyEl.checked ? "1" : "0");
  document.addEventListener("visibilitychange", streamer.refreshScreenWakeLock);
  navigator.mediaDevices?.addEventListener("devicechange", ui.refreshDevices);
}

// Site-wide content is independent of the selected streaming server.
async function fetchSiteJson(address) {
  const url = new URL(address, location.href);
  url.searchParams.set("t", String(Date.now()));
  const response = await fetch(url, { cache: "no-store", signal: AbortSignal.timeout(10000) });
  if (!response.ok) throw new Error(`${url.pathname} ${response.status}`);
  return response.json();
}

function loadSiteFeeds(feeds) {
  async function load(url, apply) {
    let payload;
    try { payload = await fetchSiteJson(url); }
    catch { return; } // Keep the last good response.
    apply(payload);
  }

  const address = key => typeof feeds?.[key] === "string" ? feeds[key].trim() : "";
  const patrons = address("patrons");
  if (patrons) void load(patrons, ui.setPatronsPayload);
  const motd = address("motd");
  if (motd) {
    const refresh = () => load(motd, ui.setMotdPayload);
    void refresh();
    setInterval(refresh, config.motdRefreshMs);
  }
}

async function checkNativeAac() {
  if (!await streamer.supportsNativeAac(encoderModes.native192)) return;
  ui.enableNativeAac();
  if (streamMode && !active && !sourceRequestInFlight && !restartInFlight) loadEncoderMode(streamMode);
}

async function init() {
  const initialLink = takeLinkParams();
  initializeStorage();
  streamCode = loadCode();
  void checkNativeAac();
  const site = await fetchSiteJson("config.json").catch(() => null);
  if (typeof site?.minServerVersion === "string" && /^\d+\.\d+\.\d+$/.test(site.minServerVersion)) {
    minServerVersion = site.minServerVersion;
  }
  const link = takeLinkParams() || initialLink;
  const languageReady = ui.loadLanguage(site?.langs, link?.get("lang"));
  const linkedAddress = serverAddress(link?.get("server"));
  loadServers(site?.servers, linkedAddress);
  void refreshServerInfo(languageReady);
  loadSiteFeeds(site?.remoteData);
  await languageReady;
  renderServers();
  bindEvents();
  updateUrl();
  function followHash() {
    const params = takeLinkParams();
    if (params?.has("lang")) void ui.setLanguage(params.get("lang"));
    handleServerLink(params);
  }
  window.addEventListener("hashchange", followHash);
  if (location.hash) followHash();
  else if (linkedAddress !== currentServerKey()) handleServerLink(link);
  void ui.refreshDevices();

  document.addEventListener("visibilitychange", scheduleInfoPoll);
}

init().catch(reportError);
