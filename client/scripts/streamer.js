import { reportError } from "./dom.js";
import {
  audioLimitReached, displacedCapture, fileSource, isDevice, isFile, isVideo,
  openFileSource, sourceIssue, sourceSlot, videoCaptureConstraints,
} from "./sources.js";

export function createStreamer(app) {
  const config = app.config;
  const ui = app.ui;
  const audioWorkletUrl = new URL("audio-worklet.js", import.meta.url);
  const aacWorkerUrl = new URL("aac-worker.js", import.meta.url);
  const maxAudioBufferedBlocks = 6;
  const maxAudioPacketAgeSamples = config.sampleRate / 2;
  let pendingChange = null;

  async function requestScreenWakeLock() {
    if (!("wakeLock" in navigator)) return null;
    try {
      const wakeLock = await navigator.wakeLock.request("screen");
      wakeLock.addEventListener("release", () => {
        if (app.active && app.active.wakeLock === wakeLock) app.active.wakeLock = null;
      });
      return wakeLock;
    } catch (_) {
      return null;
    }
  }

  async function refreshScreenWakeLock() {
    const session = app.active;
    if (!session || document.visibilityState !== "visible") return;
    if (session.wakeLock && !session.wakeLock.released) return;
    const wakeLock = await requestScreenWakeLock();
    if (!wakeLock) return;
    if (app.active === session && !session.wakeLock) session.wakeLock = wakeLock;
    else void wakeLock.release().catch(() => {});
  }

  function setMediaSessionPlaying(playing) {
    if (!("mediaSession" in navigator)) return;
    try {
      navigator.mediaSession.playbackState = playing ? "playing" : "none";
    } catch (_) {}
  }

  function withTimeout(promise, ms, message) {
    let timer = null;
    const timeoutPromise = new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error(message)), ms);
    });
    return Promise.race([promise, timeoutPromise]).finally(() => clearTimeout(timer));
  }

  function isDisplayMediaConstraintError(error) {
    const name = error && error.name ? error.name : "";
    const message = error && error.message ? error.message : String(error || "");
    return (
      name === "TypeError" ||
      name === "NotSupportedError" ||
      name === "OverconstrainedError" ||
      /not supported|constraint|parameter|operation/i.test(message)
    );
  }

  function isMediaSelectionCancelled(error) {
    return error?.name === "AbortError" || error?.name === "NotAllowedError";
  }

  function keepDisplayCaptureFocus(options) {
    if (typeof globalThis.CaptureController?.prototype?.setFocusBehavior === "function") {
      try {
        const controller = new CaptureController();
        controller.setFocusBehavior("focus-capturing-application");
        return { ...options, controller };
      } catch {}
    }
    return options;
  }

  async function getDisplayMediaCompat(primary, fallbacks = []) {
    let lastError;
    for (const constraints of [primary, ...fallbacks]) {
      try {
        return await navigator.mediaDevices.getDisplayMedia(keepDisplayCaptureFocus(constraints));
      } catch (error) {
        if (!isDisplayMediaConstraintError(error)) throw error;
        lastError = error;
      }
    }
    throw lastError;
  }

  function isMissingDeviceError(error) {
    const name = error && error.name;
    return (
      name === "OverconstrainedError" ||
      name === "NotFoundError" ||
      name === "DevicesNotFoundError" ||
      name === "ConstraintNotSatisfiedError"
    );
  }

  function displayMediaOptions(video, audio) {
    return {
      video: { ...video, displaySurface: "browser", cursor: "motion" },
      audio: { ...audio, suppressLocalAudioPlayback: app.muteTabLocally },
      audioSelection: "preferred",
      monitorTypeSurfaces: "include",
      systemAudio: "include",
      windowAudio: "window",
      surfaceSwitching: "include",
      selfBrowserSurface: "exclude",
    };
  }

  function audioCaptureConstraints() {
    return {
      echoCancellation: false,
      noiseSuppression: false,
      autoGainControl: false,
      channelCount: 2,
      sampleRate: config.sampleRate,
    };
  }

  async function captureDevice(kind, quality, deviceId = ui.preferredDevice(kind)) {
    const type = kind === "mic" ? "audio" : "video";
    const constraints =
      type === "audio"
        ? audioCaptureConstraints()
        : videoCaptureConstraints(quality);
    const capture = (id) =>
      navigator.mediaDevices.getUserMedia({
        [type]: id ? { ...constraints, deviceId: { exact: id } } : constraints,
      });
    try {
      return await capture(deviceId);
    } catch (error) {
      if (!isMissingDeviceError(error)) throw error;
      if (deviceId && ui.preferredDevice(kind) === deviceId) ui.saveDevice(kind, "");
      if (kind === "mic") {
        // Never substitute a different microphone without the user's choice.
        void ui.refreshDevices();
        throw new Error(ui.tr("micUnavailable"));
      }
      if (!deviceId) throw error;
      return capture("");
    }
  }

  function captureDisplay(kind, quality) {
    // Audio-only display capture also requires a video track, discarded immediately after selection.
    const video = videoCaptureConstraints(quality ?? { width: 1280, height: 720, fps: 30 });
    const fallbacks = [
      { video, audio: true },
      { video: true, audio: true },
    ];
    if (kind === "video") fallbacks.push({ video: true, audio: false });
    return getDisplayMediaCompat(displayMediaOptions(video, audioCaptureConstraints()), fallbacks);
  }

  function removeVideoTracks(mediaStream) {
    for (const track of mediaStream.getVideoTracks()) {
      mediaStream.removeTrack(track);
      track.stop();
    }
  }

  function stopMediaStream(mediaStream) {
    if (!mediaStream) return;
    const file = fileSource(mediaStream);
    if (file?.close) file.close();
    else mediaStream.getTracks().forEach((track) => track.stop());
  }

  function closeAudioContext(audioContext) {
    if (!audioContext || audioContext.state === "closed") return;
    try {
      void audioContext.close().catch(() => {});
    } catch (_) {}
  }

  async function createCaptureNode(audioContext, onBlock) {
    await withTimeout(
      audioContext.audioWorklet.addModule(audioWorkletUrl),
      10000,
      "Audio worklet loading timeout",
    );

    const node = new AudioWorkletNode(audioContext, "capture-processor", {
      numberOfInputs: 1,
      numberOfOutputs: 1,
      outputChannelCount: [1],
      processorOptions: {
        frames: config.framesPerChunk,
        channels: config.channels,
      },
    });
    node.port.onmessage = (event) => {
      const block = event.data;
      onBlock(block.pcm, block.timestamp);
    };
    return node;
  }

  async function supportsNativeAac(mode) {
    if (!window.isSecureContext || !window.Worker || !window.AudioEncoder || !window.AudioData) return false;
    let encoder;
    try {
      encoder = createAacEncoder(mode);
      await withTimeout(encoder.ready, 4500, "AAC probe timed out");
      return true;
    } catch {
      return false;
    } finally {
      encoder?.close();
    }
  }

  function createAacEncoder(encoderMode, onPacket, onError) {
    const worker = new Worker(aacWorkerUrl, { type: "module" });
    let closed = false;
    let readySettled = false;
    let rejectReady = null;
    let pendingBlocks = 0;
    let codecQueue = 0;
    let droppedBlocks = 0;
    let encodedFrames = 0;
    let encodedBytes = 0;
    let statsAt = performance.now();
    let statsFrames = 0;
    let statsBytes = 0;
    let currentEncodedFps = 0;
    let currentEncodedKbps = 0;
    let name = "Loading AAC";
    let detail = "";

    function fail(error) {
      if (closed) return;
      if (!readySettled) {
        readySettled = true;
        rejectReady(error);
      } else onError?.(error);
    }

    const ready = new Promise((resolve, reject) => {
      rejectReady = reject;
      worker.onmessage = (event) => {
        const message = event.data;
        if (message.type === "ready") {
          name = message.name || name;
          detail = message.detail || "";
          readySettled = true;
          resolve({ name, detail });
        } else if (message.type === "packet") {
          encodedFrames++;
          encodedBytes += message.bytes;
          codecQueue = Number(message.queue) || 0;
          onPacket(message.packet, message.timestamp);
        } else if (message.type === "consumed") {
          pendingBlocks = Math.max(0, pendingBlocks - 1);
          codecQueue = Number(message.queue) || 0;
        } else if (message.type === "error") {
          fail(new Error(message.message || "AAC worker failed."));
        }
      };
      worker.onerror = event => fail(new Error(event.message || "AAC worker failed."));
      worker.postMessage({
        type: "init",
        sampleRate: config.sampleRate,
        channels: config.channels,
        bitrate: encoderMode.bitrate,
        expectedAacConfigHex: config.expectedAacConfigHex,
        native: encoderMode.native,
      });
    });

    return {
      ready,
      encode(buffer, timestampSamples) {
        if (closed || pendingBlocks + codecQueue >= maxAudioBufferedBlocks) {
          droppedBlocks++;
          return;
        }
        pendingBlocks++;
        worker.postMessage({ type: "encode", pcm: buffer, timestampSamples }, [buffer]);
      },
      recordDrop() {
        droppedBlocks++;
      },
      close() {
        if (closed) return;
        closed = true;
        const error = new Error("AAC encoder closed.");
        if (!readySettled) {
          readySettled = true;
          rejectReady(error);
        }
        worker.terminate();
      },
      stats() {
        const now = performance.now();
        const elapsed = Math.max((now - statsAt) / 1000, 0.001);
        if (elapsed >= 0.25) {
          currentEncodedFps = (encodedFrames - statsFrames) / elapsed;
          currentEncodedKbps = ((encodedBytes - statsBytes) * 8) / 1000 / elapsed;
          statsAt = now;
          statsFrames = encodedFrames;
          statsBytes = encodedBytes;
        }
        return {
          name,
          detail,
          encodedFrames,
          encodedFps: currentEncodedFps,
          encodedKbps: currentEncodedKbps,
          queue: pendingBlocks + codecQueue,
          dropped: droppedBlocks,
        };
      },
    };
  }

  function audioTimestampIsStale(session, sourceTimestamp) {
    if (!Number.isInteger(sourceTimestamp)) return false;
    const currentTimestamp = Math.round(session.audioContext.currentTime * config.sampleRate) >>> 0;
    const age = (currentTimestamp - (sourceTimestamp >>> 0)) >>> 0;
    return age < 0x80000000 && age > maxAudioPacketAgeSamples;
  }

  function sendAudioPacket(session, packet, sourceTimestamp) {
    if (!session || app.active !== session) return;
    if (audioTimestampIsStale(session, sourceTimestamp) || !session.transport.sendAudio(packet))
      session.encoder.recordDrop();
    else session.audioPacketsSent++;
  }

  function encodeAudioBlock(session, buffer, timestampSamples) {
    if (!session || app.active !== session) return;
    if (!Number.isSafeInteger(timestampSamples) || timestampSamples < 0) return;
    const audioClockSamples = timestampSamples + config.framesPerChunk;
    if (audioClockSamples > session.audioClockSamples) {
      session.audioClockSamples = audioClockSamples;
      session.video?.syncAudioClock(audioClockSamples);
    }
    if (audioTimestampIsStale(session, timestampSamples)) {
      session.encoder.recordDrop();
      return;
    }

    session.encoder.encode(buffer, timestampSamples);
  }

  function disposeSource(source, stopTracks = true) {
    if (!source) return;
    source.events.abort();
    source.node?.disconnect();
    source.processor?.disconnect();
    source.processor?.port.close();
    source.card?.dispose();
    if (stopTracks || source.file) stopMediaStream(source.mediaStream);
  }

  function removeSource(source) {
    const session = app.active;
    const slot = sourceSlot(source.kind);
    if (session?.sources[slot] !== source) return;
    if (slot === "video") session.video?.placeholder();
    delete session.sources[slot];
    disposeSource(source);
    if (pendingChange?.previous === source) finishChange();
    else ui.updateSourceControls();
  }

  function applyAudioSourceSettings(source) {
    const { gain, forceMono } = source.settings;
    source.file?.audio?.setMuted(source.muted || gain === 0);
    source.processor?.port.postMessage({
      type: "settings",
      gain,
      mute: source.muted,
      forceMono,
    });
    source.card?.sync();
  }

  async function requestSource(kind, options, quality) {
    if (isFile(kind)) return openFileSource(kind, options, quality, ui.tr);
    const stream = isDevice(kind)
      ? await captureDevice(kind, quality, options.deviceId)
      : await captureDisplay(kind, quality);
    if (kind === "screen") removeVideoTracks(stream);
    if (!(isVideo(kind) ? stream.getVideoTracks() : stream.getAudioTracks()).length) {
      stopMediaStream(stream);
      throw new Error(isVideo(kind) ? "No video track selected." : ui.tr("firstSourceTabAudioHint"));
    }
    return stream;
  }

  async function setSessionVideo(session, source = null) {
    if (session.video) {
      if (source && !await session.video.setSource(source)) throw new Error("Video source change cancelled.");
      return;
    }
    const { openVideoPublisher } = await import("./video-publisher.js");
    if (app.active !== session) throw new Error("Video start cancelled.");
    const video = await openVideoPublisher(session, source, ui.createVideoCanvas, error => {
      if (app.active === session) failActive(error);
    });
    if (app.active !== session) {
      await video.close();
      throw new Error("Video start cancelled.");
    }
    session.video = video;
  }

  async function installSource(session, kind, stream, options) {
    const slot = sourceSlot(kind);
    const previous = session.sources[slot];
    const file = fileSource(stream);
    const track = isVideo(kind) ? stream.getVideoTracks()[0] : stream.getAudioTracks()[0];
    if (kind === "mic" && track?.readyState !== "live") throw new Error(ui.tr("micUnavailable"));
    const resumePlayback = file?.playing || (kind === "audioFile" && previous?.file.media.paused === false);
    const next = {
      kind,
      mediaStream: stream,
      file,
      events: new AbortController(),
      deviceId: stream.getTracks()[0]?.getSettings().deviceId || "",
      hasAudio: file ? file.hasAudio : stream.getAudioTracks().length > 0,
      videoHidden: Boolean(options.hidden ?? previous?.videoHidden),
      settings: { ...(previous?.kind === kind ? previous.settings : ui.loadMix(kind)), ...options.settings },
      get muted() {
        return this.videoHidden || this.settings.mute;
      },
    };
    try {
      if (next.hasAudio) {
        if (isVideo(kind) && audioLimitReached(kind, session.sources)) throw new Error(ui.tr("audioLimit"));
        next.node = file
          ? file.audio?.connect(session.audioContext) ?? session.audioContext.createMediaElementSource(file.media)
          : session.audioContext.createMediaStreamSource(stream);
        next.processor = new AudioWorkletNode(session.audioContext, "source-processor", {
          numberOfInputs: 1,
          numberOfOutputs: 1,
          outputChannelCount: [2],
        });
        next.processor.port.onmessage = ({ data }) => next.card?.levels(data.left, data.right);
      }
      next.card = ui.createChannel(next);
      applyAudioSourceSettings(next);
      if (isVideo(kind)) await setSessionVideo(session, next);
      if (app.active !== session) throw new Error("Source change cancelled.");
      if (next.node) {
        next.node.connect(next.processor).connect(session.mixer);
        if (file && !file.audio) file.media.muted = false;
      }
      session.sources[slot] = next;
      next.card.mount();
      disposeSource(previous);
      const displaced = displacedCapture(kind, session.sources);
      if (displaced) removeSource(displaced);
      track?.addEventListener("ended", () => {
        removeSource(next);
        if (kind === "mic") reportError(ui.tr("micUnavailable"));
      }, { once: true, signal: next.events.signal });
      if (isDevice(kind)) {
        ui.saveDevice(kind, next.deviceId);
        void ui.refreshDevices();
      }
      if (resumePlayback) void file.media.play().catch((error) => {
        if (session.sources[slot] === next && !next.events.signal.aborted) reportError(error);
      });
      ui.updateSourceControls();
    } catch (error) {
      disposeSource(next, false);
      throw error;
    }
  }

  function sourceAllowed(kind, mode, session) {
    return (
      (!isVideo(kind) || mode === "video") &&
      !sourceIssue(kind, session?.sources, config.systemCaptureSupported, true)
    );
  }

  function finishChange() {
    pendingChange = null;
    ui.setSourceRequestBusy(false);
  }

  async function addOrReplaceSource(kind, options = {}, restoring = false) {
    const session = app.active;
    if (!session || app.sourceRequestInFlight || (app.restartInFlight && !restoring) || !sourceAllowed(kind, session.mode, session)) return false;
    // getUserMedia cannot be aborted. Removing the old source invalidates the pending replacement.
    const change = { previous: session.sources[sourceSlot(kind)] };
    pendingChange = change;
    let stream = options.stream;
    ui.setSourceRequestBusy(true);
    try {
      stream ??= await requestSource(kind, options, session.videoQuality);
      if (pendingChange !== change) return false;
      await installSource(session, kind, stream, options);
      stream = null;
      return true;
    } catch (error) {
      if (pendingChange === change && !isMediaSelectionCancelled(error))
        reportError(error);
      return false;
    } finally {
      stopMediaStream(stream);
      if (pendingChange === change) finishChange();
    }
  }

  async function start(kind, options = {}, restartSignal) {
    if (app.active) return addOrReplaceSource(kind, options);
    if (app.sourceRequestInFlight || !app.serverConnectionReady() || !app.streamMode) return false;
    const mode = app.streamMode;
    if (!sourceAllowed(kind, mode, null) || (!restartSignal && mode === "video" && !isVideo(kind))) return false;
    const quality = mode === "video" ? app.selectedVideoQuality() : null;
    const encoderMode = app.selectedEncoderMode();
    if (mode === "video" && !quality) return;
    const code = app.streamCode;
    if (code.length !== config.streamCodeLength) return;

    let mediaStream = options.stream;
    let audioContext = null;
    let transport = null;
    let encoder = null;
    let session = null;
    let startupError = null;
    let listeners = 0;
    function onFailure(error) {
      if (!session) startupError ??= error;
      else if (app.active === session) failActive(error);
    }
    function cancelSetup() {
      if (session) return;
      encoder?.close();
      transport?.close(3000, "start cancelled");
      closeAudioContext(audioContext);
    }
    restartSignal?.addEventListener("abort", cancelSetup);
    ui.setSourceRequestBusy(true);
    try {
      if (!window.isSecureContext) throw new Error(ui.tr("streamRequiresHttps"));
      if (!mediaStream && kind) mediaStream = await requestSource(kind, options, quality);
      restartSignal?.throwIfAborted();
      encoder = createAacEncoder(
        encoderMode,
        (packet, timestamp) => sendAudioPacket(session, packet, timestamp),
        onFailure,
      );
      const [encoderInfo, { openPublisher }] = await Promise.all([
        withTimeout(encoder.ready, 10000, "Audio encoder initialization timeout"),
        import("./publisher.js"),
      ]);
      restartSignal?.throwIfAborted();
      transport = openPublisher(app.wsUrlForCode(code), quality ? { mode, video_quality: quality.id } : { mode }, {
        tr: ui.tr,
        onFailure,
        onListeners(count) {
          listeners = count;
          if (app.active === session && session) {
            session.streamListeners = count;
            ui.updateStreamStatus();
          }
        },
      });
      const maxFrameBytes = await transport.ready;
      restartSignal?.throwIfAborted();

      const AudioContextClass = window.AudioContext || window.webkitAudioContext;
      audioContext = new AudioContextClass({ latencyHint: "interactive", sampleRate: config.sampleRate });
      if (audioContext.sampleRate !== config.sampleRate) {
        throw new Error(
          `AudioContext returned ${audioContext.sampleRate} Hz, expected ${config.sampleRate} Hz.`,
        );
      }
      const captureNode = await createCaptureNode(audioContext, (buffer, timestamp) => {
        encodeAudioBlock(session, buffer, timestamp);
      });
      restartSignal?.throwIfAborted();
      const mixer = audioContext.createGain();
      mixer.channelCount = config.channels;
      mixer.channelCountMode = "explicit";
      mixer.channelInterpretation = "speakers";
      const monitor = audioContext.createGain();
      monitor.gain.value = config.monitorOutputGain;
      if (startupError || !transport.open) {
        throw startupError || new Error("Stream connection closed during setup.");
      }

      session = {
        mode,
        videoQuality: quality,
        maxFrameBytes,
        audioContext,
        transport,
        encoderMode,
        encoder,
        audioClockSamples: Math.round(audioContext.currentTime * config.sampleRate),
        audioPacketsSent: 0,
        video: null,
        mixer,
        captureNode,
        monitor,
        wakeLock: null,
        statsTimer: null,
        sources: {},
        streamListeners: listeners,
      };
      app.active = session;
      setMediaSessionPlaying(true);
      mixer.connect(captureNode);
      captureNode.connect(monitor);
      monitor.connect(audioContext.destination);
      await withTimeout(audioContext.resume(), 10000, "Audio context start timeout");
      if (app.active !== session) throw new Error("Stream start cancelled.");
      session.audioClockSamples = Math.round(audioContext.currentTime * config.sampleRate);
      if (kind) {
        await installSource(session, kind, mediaStream, options);
        mediaStream = null; // The session now owns the source.
      }
      if (mode === "video" && !session.video) await setSessionVideo(session);
      if (app.active !== session) throw new Error("Stream start cancelled.");
      ui.setStreamingControls(true);
      ui.updateStreamStatus(encoderInfo);
      void refreshScreenWakeLock();
      session.statsTimer = setInterval(() => {
        if (app.active === session) ui.updateStreamStatus(session.encoder.stats());
      }, 1000);
      return true;
    } catch (error) {
      const handled = Boolean(session && app.active !== session);
      if (session && app.active === session) cleanup();
      else if (!session) {
        cancelSetup();
        ui.setStreamingControls(false);
      }
      stopMediaStream(mediaStream);
      if (!handled && !restartSignal?.aborted && !isMediaSelectionCancelled(error)) {
        console.error("Stream start failed:", error);
        reportError(error);
      }
    } finally {
      restartSignal?.removeEventListener("abort", cancelSetup);
      ui.setSourceRequestBusy(false);
    }
  }

  function failActive(error = new Error("Stream stopped unexpectedly.")) {
    if (!app.active) return;
    console.error("Stream stopped:", error);
    cleanup();
    reportError(error);
  }

  function stop() {
    app.cancelRestart();
    cleanup();
    app.selectMode(null);
  }

  async function restartActiveWithCurrentSources(signal) {
    if (!app.active || signal.aborted) return;
    const sources = Object.values(app.active.sources).map((source) => ({
      kind: source.kind,
      deviceId: source.deviceId,
      settings: { ...source.settings },
      hidden: source.videoHidden,
      ...(source.file
        ? {
            file: source.file.file,
            position: source.file.media?.currentTime,
            audioTrack: source.file.audio?.selected,
            playing: source.file.media?.paused === false,
            loop: source.file.media?.loop,
          }
        : { stream: source.mediaStream }),
    }));

    // Retained tracks belong to neither session during the new server's handshake.
    const release = () => {
      for (const source of sources) stopMediaStream(source.stream);
    };
    signal.addEventListener("abort", release);
    cleanup({ stopStreams: false, updateControls: false });
    try {
      const [first, ...rest] = sources;
      if (!await start(first?.kind, first, signal)) return;
      for (const source of rest) {
        if (!app.active) break;
        await addOrReplaceSource(source.kind, source, true);
      }
    } finally {
      signal.removeEventListener("abort", release);
      if (!app.active && !signal.aborted) release();
    }
  }

  function cleanup({ stopStreams = true, updateControls = true } = {}) {
    const current = app.active;
    app.active = null;
    if (pendingChange) finishChange();
    if (updateControls) ui.setStreamingControls(false);
    if (!current) return;

    if (current.statsTimer) clearInterval(current.statsTimer);
    current.transport.close();
    current.captureNode.port.onmessage = null;
    current.captureNode.port.close();
    try {
      current.captureNode.disconnect();
    } catch (_) {}
    try {
      current.mixer.disconnect();
    } catch (_) {}
    try {
      current.monitor.disconnect();
    } catch (_) {}
    for (const source of Object.values(current.sources)) disposeSource(source, stopStreams);
    try {
      current.video && current.video.close();
    } catch (_) {}
    try {
      current.encoder.close();
    } catch (_) {}
    if (current.wakeLock) {
      void current.wakeLock.release().catch(() => {});
    }
    setMediaSessionPlaying(false);
    closeAudioContext(current.audioContext);
  }

  function toggleVideoSourceHidden(source) {
    const session = app.active;
    if (!session?.video || session.sources.video !== source) return;
    source.videoHidden = !source.videoHidden;
    applyAudioSourceSettings(source);
    void session.video.setSource(source).catch(error => {
      if (app.active !== session || session.sources.video !== source) return;
      source.videoHidden = true;
      session.video.placeholder();
      applyAudioSourceSettings(source);
      reportError(error);
      ui.updateStreamStatus();
    });
    ui.updateStreamStatus();
  }

  return {
    start,
    stop,
    supportsNativeAac,
    refreshScreenWakeLock,
    addOrReplaceSource,
    removeSource,
    applyAudioSourceSettings,
    toggleVideoSourceHidden,
    restartActiveWithCurrentSources,
  };
}
