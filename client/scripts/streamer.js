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
  let pendingChange = null;

  function resumeAudio() {
    const session = app.active;
    if (!session || session.resuming) return;
    const context = session.audioContext;
    if (context.state !== "suspended" && context.state !== "interrupted") return;
    session.resuming = context.resume().catch(() => {
      // Some browsers only allow resuming once the page becomes visible again.
    }).finally(() => { session.resuming = null; });
  }

  document.addEventListener("visibilitychange", () => {
    if (document.hidden || !app.active) return;
    resumeAudio();
    void refreshScreenWakeLock();
    ui.updateStreamStatus();
  });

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

  async function createCaptureNode(audioContext, publisher) {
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
        maxPending: maxAudioBufferedBlocks,
      },
    });
    publisher.attach("capture", node.port);
    return node;
  }

  async function supportsNativeAac(mode) {
    if (!window.isSecureContext || !window.Worker || !window.AudioEncoder || !window.AudioData) return false;
    let probe;
    try {
      probe = createPublisher(mode);
      await withTimeout(probe.ready, 4500, "AAC probe timed out");
      return true;
    } catch {
      return false;
    } finally {
      probe?.close();
    }
  }

  function createPublisher(encoderMode, stream, onFailure, onListeners) {
    const worker = new Worker(aacWorkerUrl, { type: "module" });
    let closed = false, started = false;
    let stats = {}, shutdownTimer, resolveReady, rejectReady;
    const ready = new Promise((resolve, reject) => {
      resolveReady = resolve;
      rejectReady = reject;
    });
    function fail(error) {
      if (closed) return;
      if (started) onFailure?.(error);
      else rejectReady(error);
    }
    function terminate() {
      clearTimeout(shutdownTimer);
      worker.terminate();
    }
    worker.onerror = event => fail(new Error(event.message || "Publisher worker failed."));
    worker.onmessage = ({ data }) => {
      if (data.type === "closed") return terminate();
      if (closed) return;
      switch (data.type) {
        case "ready":
          started = true;
          stats = { name: data.name, detail: data.detail };
          resolveReady();
          break;
        case "listeners": onListeners(data.listeners); break;
        case "stats":
          stats = data.stats;
          if (app.active?.publisher === publisher && !document.hidden) ui.updateStreamStatus();
          break;
        case "error": {
          const message = data.code === 4409 ? ui.tr("streamIdInUse") : data.message;
          const hint = data.code === 1006 ? " " + ui.tr("abnormalCloseHint") : "";
          fail(new Error(message + hint));
          break;
        }
      }
    };
    const publisher = {
      ready,
      get open() { return started && !closed; },
      stats: () => stats,
      attach(type, port) {
        if (closed) throw new Error("Publisher is closed.");
        worker.postMessage({ type, port }, [port]);
      },
      close() {
        if (closed) return;
        closed = true;
        if (!started) rejectReady(new Error("Stream connection cancelled."));
        if (!stream || !started) return terminate();
        worker.postMessage({ type: "close" });
        shutdownTimer = setTimeout(terminate, 1000);
      },
    };
    worker.postMessage({
      type: "init",
      sampleRate: config.sampleRate,
      channels: config.channels,
      framesPerChunk: config.framesPerChunk,
      maxPending: maxAudioBufferedBlocks,
      bitrate: encoderMode.bitrate,
      expectedAacConfigHex: config.expectedAacConfigHex,
      native: encoderMode.native,
      ...stream,
    });
    return publisher;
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
    let publisher = null;
    let session = null;
    let startupError = null;
    let listeners = 0;
    function onFailure(error) {
      if (!session) startupError ??= error;
      else if (app.active === session) failActive(error);
    }
    function cancelSetup() {
      if (session) return;
      publisher?.close();
      closeAudioContext(audioContext);
    }
    restartSignal?.addEventListener("abort", cancelSetup);
    ui.setSourceRequestBusy(true);
    try {
      if (!window.isSecureContext) throw new Error(ui.tr("streamRequiresHttps"));
      if (!mediaStream && kind) mediaStream = await requestSource(kind, options, quality);
      restartSignal?.throwIfAborted();
      publisher = createPublisher(encoderMode, {
        url: app.wsUrlForCode(code),
        settings: quality ? { mode, video_quality: quality.id } : { mode },
        videoBitrate: quality?.bitrate,
      }, onFailure, count => {
        listeners = count;
        if (app.active === session && session) {
          session.streamListeners = count;
          if (!document.hidden) ui.updateStreamStatus();
        }
      });
      await withTimeout(publisher.ready, 20000, "Stream initialization timeout");
      restartSignal?.throwIfAborted();

      const AudioContextClass = window.AudioContext || window.webkitAudioContext;
      audioContext = new AudioContextClass({ latencyHint: "interactive", sampleRate: config.sampleRate });
      if (audioContext.sampleRate !== config.sampleRate) {
        throw new Error(
          `AudioContext returned ${audioContext.sampleRate} Hz, expected ${config.sampleRate} Hz.`,
        );
      }
      const captureNode = await createCaptureNode(audioContext, publisher);
      restartSignal?.throwIfAborted();
      const mixer = audioContext.createGain();
      mixer.channelCount = config.channels;
      mixer.channelCountMode = "explicit";
      mixer.channelInterpretation = "speakers";
      const monitor = audioContext.createGain();
      monitor.gain.value = config.monitorOutputGain;
      if (startupError || !publisher.open) {
        throw startupError || new Error("Stream connection closed during setup.");
      }

      session = {
        mode,
        videoQuality: quality,
        audioContext,
        publisher,
        encoderMode,
        video: null,
        mixer,
        captureNode,
        monitor,
        wakeLock: null,
        sources: {},
        streamListeners: listeners,
      };
      app.active = session;
      captureNode.onprocessorerror = () => onFailure(new Error("Audio capture processor failed."));
      setMediaSessionPlaying(true);
      mixer.connect(captureNode);
      captureNode.connect(monitor);
      monitor.connect(audioContext.destination);
      await withTimeout(audioContext.resume(), 10000, "Audio context start timeout");
      if (app.active !== session) throw new Error("Stream start cancelled.");
      audioContext.onstatechange = resumeAudio;
      if (kind) {
        await installSource(session, kind, mediaStream, options);
        mediaStream = null; // The session now owns the source.
      }
      if (mode === "video" && !session.video) await setSessionVideo(session);
      if (app.active !== session) throw new Error("Stream start cancelled.");
      ui.setStreamingControls(true);
      ui.updateStreamStatus();
      void refreshScreenWakeLock();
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

    current.publisher.close();
    current.audioContext.onstatechange = null;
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
    addOrReplaceSource,
    removeSource,
    applyAudioSourceSettings,
    toggleVideoSourceHidden,
    restartActiveWithCurrentSources,
  };
}
