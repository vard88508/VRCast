import { videoCaptureConstraints } from "./sources.js";

const workerUrl = new URL("video-worker.js", import.meta.url);
const placeholderUrl = new URL("../assets/video-placeholder.webp", import.meta.url).href;

async function constrainTrack(track, quality) {
  const { width, height, fps } = quality;
  try {
    await track.applyConstraints({
      width: { ideal: width, max: width }, height: { ideal: height, max: height },
      frameRate: { min: fps, ideal: fps, max: fps },
    });
  } catch {
    try { await track.applyConstraints(videoCaptureConstraints(quality)); } catch {}
  }
}

// The mixer owns the original tracks, including while the preview is hidden.
export async function openVideoPublisher(session, source, createCanvas, onFailure) {
  const { videoQuality: quality, publisher } = session;
  const output = createCanvas(quality.width, quality.height);
  let worker;
  try { worker = new Worker(workerUrl); }
  catch (error) { output.remove(); throw error; }

  let input = null, revision = 0, pendingSource = null;
  let finishInit, rejectInit, initTimer;
  let closing, finishClose, closeTimer;
  const link = new MessageChannel();
  const events = new AbortController();
  let stats = { kbps: 0, fps: 0, queue: 0, path: "placeholder" };

  function updatePreview() {
    const state = document.hidden ? "hidden" : document.hasFocus() ? "focused" : "unfocused";
    worker.postMessage({ type: "preview", state });
  }

  function finishSource(error) {
    if (!pendingSource) return;
    const pending = pendingSource;
    pendingSource = null;
    clearTimeout(pending.timer);
    if (error) pending.reject(error);
    else pending.resolve();
  }

  function terminate() {
    clearTimeout(closeTimer);
    worker.terminate();
    finishClose?.();
  }

  function close() {
    if (closing) return closing;
    closing = new Promise(resolve => { finishClose = resolve; });
    events.abort();
    revision++;
    input?.close();
    input = null;
    output.remove();
    link.port1.close();
    clearTimeout(initTimer);
    finishSource(new Error("Video worker is closed."));
    try {
      worker.postMessage({ type: "close" });
      closeTimer = setTimeout(terminate, 1000);
    } catch { terminate(); }
    return closing;
  }

  function fail(error) {
    if (closing) return;
    finishSource(error);
    void close();
    if (rejectInit) rejectInit(error);
    else onFailure(error);
  }

  worker.onerror = event => fail(new Error(event.message || "Video worker failed."));
  worker.onmessage = ({ data }) => {
    if (data.type === "closed") return terminate();
    if (closing) return;
    switch (data.type) {
      case "ready":
        if (!finishInit) break;
        clearTimeout(initTimer);
        finishInit();
        finishInit = rejectInit = null;
        break;
      case "source-ready": finishSource(); break;
      case "sample": input?.sampleHidden?.(); break;
      case "stats": stats = data.stats; break;
      case "error": fail(new Error(data.message || "Video worker failed.")); break;
    }
  };

  function placeholder() {
    revision++;
    input?.close();
    input = null;
    if (!closing) worker.postMessage({ type: "placeholder" });
  }

  async function setSource(next) {
    if (closing) return false;
    if (next.videoHidden) { placeholder(); return true; }
    const change = ++revision;
    let candidate;
    try {
      // Only one source acknowledgement can be outstanding on this worker.
      if (pendingSource) await pendingSource.promise;
      if (change !== revision) return false;
      if (next.file?.media) {
        candidate = fileVideoInput(next.file.media);
      } else {
        const original = next.mediaStream.getVideoTracks()[0];
        if (!original) throw new Error("Selected source has no video track.");
        // Keep a single frame-rate adapter on the shared display.
        const track = next.kind === "video" ? original : original.clone();
        candidate = { track, close() { if (track !== original) track.stop(); } };
        try { track.contentHint = "motion"; } catch {}
        await constrainTrack(track, quality);
        if (change !== revision) return false;
        candidate.processor = new MediaStreamTrackProcessor({ track, maxBufferSize: 1 });
        candidate.frames = candidate.processor.readable;
      }
      const { frames } = candidate;
      const ack = new Promise((resolve, reject) => {
        const timer = setTimeout(() => fail(new Error("Video worker did not accept the capture stream.")), 5000);
        pendingSource = { resolve, reject, timer };
      });
      pendingSource.promise = ack;
      try { worker.postMessage({ type: "source", frames, sampleHidden: !!candidate.sampleHidden }, [frames]); }
      catch (error) { finishSource(error); }
      await ack;
      if (change !== revision) return false;
      next.file?.redraw?.();
      input?.close();
      input = candidate;
      return true;
    } finally {
      if (input !== candidate) candidate?.close();
    }
  }

  try {
    await new Promise((resolve, reject) => {
      finishInit = resolve;
      rejectInit = reject;
      initTimer = setTimeout(() => fail(new Error("Video encoder initialization timeout")), 10000);
      const canvas = output.transferControlToOffscreen();
      worker.postMessage({
        type: "init", canvas,
        fps: quality.fps, bitrate: quality.bitrate, qp: quality.qp, audioSampleRate: session.audioContext.sampleRate,
        port: link.port2, placeholderUrl,
      }, [canvas, link.port2]);
    });
    const { signal } = events;
    window.addEventListener("focus", updatePreview, { signal });
    window.addEventListener("blur", updatePreview, { signal });
    document.addEventListener("visibilitychange", updatePreview, { signal });
    updatePreview();
    if (!publisher.open || (source && !await setSource(source))) throw new Error("Video start cancelled.");
    publisher.attach("video", link.port1);
    return {
      setSource, placeholder, close,
      stats(detailed) {
        if (!detailed) return stats;
        const settings = input?.track?.getSettings() || {};
        const processor = input?.processor;
        return {
          ...stats,
          displaySurface: settings.displaySurface, trackStats: input?.track?.stats?.toJSON?.(),
          trackWidth: settings.width, trackHeight: settings.height, trackFps: settings.frameRate,
          trackResizeMode: settings.resizeMode,
          processorTotalFrames: processor?.totalFrames, processorDiscardedFrames: processor?.discardedFrames,
        };
      },
    };
  } catch (error) {
    await close();
    throw error;
  }
}

// The worker pulls the latest frame; transfer ownership rather than cloning decoded frames.
function fileVideoInput(media) {
  const capture = (media.captureStream || media.mozCaptureStream)?.call(media);
  const { port1: sender, port2: port } = new MessageChannel();
  const events = new AbortController();
  const { signal } = events;
  const input = { frames: port, close };
  let pending, requested = false, callback, lastTime;

  function flush() {
    if (!requested || !pending) return;
    sender.postMessage(pending, [pending]);
    pending = null;
    requested = false;
  }
  function offer(frame) {
    if (signal.aborted) { frame.close(); return; }
    pending?.close();
    pending = frame;
    flush();
  }
  function snapshot() {
    if (!media.seeking && media.readyState >= media.HAVE_CURRENT_DATA) {
      offer(new VideoFrame(media));
      lastTime = media.currentTime;
    }
  }
  function follow(track) {
    if (track.kind !== "video") { track.stop(); return; }
    if (track === input.track) return;
    input.track = track;
    input.processor = new MediaStreamTrackProcessor({ track, maxBufferSize: 1 });
    input.processor.readable.pipeTo(new WritableStream({ write: offer }), { signal }).catch(error => {
      if (!signal.aborted) { sender.postMessage(String(error)); close(); }
    });
  }
  function close() {
    if (signal.aborted) return;
    events.abort();
    capture?.getTracks().forEach(track => track.stop());
    if (callback != null) media.cancelVideoFrameCallback(callback);
    pending?.close();
    pending = null;
    sender.close();
    port.close();
  }
  sender.onmessage = () => { requested = true; flush(); };
  try {
    snapshot();
    media.addEventListener("seeked", snapshot, { signal });
    if (capture) {
      // Native capture follows the decoder, not painting of the browser tab.
      capture.addEventListener("addtrack", ({ track }) => follow(track), { signal });
      capture.getTracks().forEach(follow);
      return input;
    }
    const paint = () => {
      if (!document.hidden) snapshot();
      callback = media.requestVideoFrameCallback(paint);
    };
    callback = media.requestVideoFrameCallback(paint);
    // Without element capture, hidden tabs can still sample on the mixer's audio clock.
    input.sampleHidden = () => {
      if (document.hidden && !media.paused && media.currentTime !== lastTime) snapshot();
    };
    return input;
  } catch (error) {
    close();
    throw error;
  }
}
