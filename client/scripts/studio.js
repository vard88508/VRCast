import { copyContent, flash, reportError } from "./dom.js";
import { sources, choices, displacedCapture, fileType, isDevice, isFile, isVideo, sourceIssue } from "./sources.js";

const $ = (selector) => document.querySelector(selector);
const main = $(".stream-main"),
  options = $(".source-options"),
  prompt = $(".source-prompt");
const title = $("#stream-title"),
  fileInput = $("#media-file-input"),
  overlay = $(".drop-overlay");

// Keep the last hovered choice while the pointer crosses the gap to its description.
function bindChoiceHints(panel) {
  let hovered;
  const clear = () => {
    hovered?.removeAttribute("data-hint");
    hovered = null;
  };
  panel.addEventListener("pointerover", (event) => {
    const choice = event.target.closest(".choice");
    if (event.pointerType === "touch" || !choice || choice === hovered) return;
    clear();
    choice.setAttribute("data-hint", "");
    hovered = choice;
  });
  panel.addEventListener("pointerleave", clear);
  panel.addEventListener("keydown", clear);
}

export function createStudio(app, tr) {
  let streaming = false,
    picking = null,
    lastView = "",
    lastChoices = "";
  const mixer = createMixer(app, tr, () => choose("video"), pickFile, refreshDeviceLabels);
  const setAudioAmbient = createAudioAmbient(app);
  const stats = createStreamStats(app, tr);
  const busy = () => app.sourceRequestInFlight || app.restartInFlight;
  function videoModeIssue() {
    if (app.serverConnectionReady() && !app.serverVideoEnabled()) return "audioOnlyServerHint";
    if (!window.isSecureContext) return "videoHttpsHint";
    if (typeof window.MediaStreamTrackProcessor !== "function" || typeof window.VideoEncoder !== "function")
      return "noVideoSupport";
    return "";
  }
  const audioAdd = $('.add-source[data-mode="audio"]');
  const inputs = () => Object.values(app.active?.sources || {});
  const unavailable = (kind, replacing = false) =>
    sourceIssue(kind, app.active?.sources, app.config.systemCaptureSupported, replacing);

  function choose(mode) {
    if (busy()) return;
    if (!app.active) return app.selectMode(mode);
    picking = mode;
    updateSourceControls();
  }
  function back() {
    if (busy()) return;
    if (!app.active) return app.selectMode(null);
    picking = null;
    updateSourceControls();
  }
  async function begin(kind, args) {
    if (busy()) return;
    if (await app.streamer.start(kind, args)) {
      picking = null;
      updateSourceControls();
    }
  }
  function pickFile(mode) {
    if (busy()) return;
    fileInput.dataset.mode = mode;
    fileInput.accept = mode === "video" ? "video/*,image/*,.mkv,.webm,.mov" : "audio/*,video/*,.mkv,.flac,.opus";
    fileInput.click();
  }
  function openFile(file, requestedMode = picking) {
    if (busy() || (!app.active && !app.serverConnectionReady()) || $("dialog[open]")) return;
    const detected = fileType(file);
    if (!detected) return reportError(tr("fileError"));
    let mode = requestedMode || app.streamMode;
    if (!mode) {
      mode = detected === "image" ? "video" : detected;
      const issue = mode === "video" && videoModeIssue();
      if (issue) return reportError(tr(issue));
      choose(mode);
    } else if (streaming && !requestedMode && detected === "audio") mode = "audio";
    if (mode === "video" && detected === "audio") return reportError(tr("needVideo"));
    if (mode === "audio" && detected === "image") return reportError(tr("imageNeedsVideo"));
    const kind = mode + "File";
    const issue = unavailable(kind, true);
    if (issue) return reportError(tr(issue));
    void begin(kind, { file });
  }
  function renderChoices(mode) {
    const current = app.active?.sources || {};
    const nodes = choices[mode].map((kind) => {
      const { icon, label, hint } = sources[kind];
      const item = $("#source-card").content.cloneNode(true);
      const button = item.querySelector(".source-trigger");
      const caption = item.querySelector(".choice-label");
      const detail = item.querySelector(".source-detail p");
      const issue = unavailable(kind);
      const devices = isDevice(kind) && !issue ? mixer.deviceOptions(kind) : [];
      button.dataset.source = isFile(kind) ? "file" : kind;
      button.disabled = busy() || Boolean(issue) || (!app.active && !app.serverConnectionReady());
      button.setAttribute("aria-describedby", (detail.id = "hint-" + kind));
      button.ariaLabel = tr(label);
      item.querySelector(".choice-icon").dataset.icon = icon;
      if (devices.length) {
        const saved = mixer.preferredDevice(kind);
        const device = devices.find((d) => d.value === saved) || devices.find((d) => d.value === "default") || devices[0];
        button.onclick = () => begin(kind, { deviceId: device.value });
        button.ariaLabel += ": " + device.label;
        const select = document.createElement("select");
        select.name = kind + "-device";
        select.className = "source-trigger";
        select.disabled = button.disabled;
        select.ariaLabel = button.ariaLabel;
        select.setAttribute("aria-describedby", detail.id);
        const name = document.createElement("span");
        name.className = "scroll-label";
        const text = document.createElement("span");
        text.textContent = device.label;
        name.append(text);
        name.setAttribute("aria-hidden", "true");
        // Keep the prompt selected so choosing even the displayed device fires change.
        const promptOption = new Option(device.label, "", true, true);
        promptOption.hidden = promptOption.disabled = true;
        select.append(promptOption, ...devices);
        select.onchange = () => {
          const deviceId = select.value;
          select.selectedIndex = 0;
          if (deviceId) void begin(kind, { deviceId });
        };
        caption.classList.add("select-shell");
        caption.append(name, select);
      } else {
        button.onclick = () => (isFile(kind) ? pickFile(mode) : begin(kind));
        caption.textContent = tr(label);
      }
      detail.textContent = tr(issue || hint);
      const note = issue || (displacedCapture(kind, current) && "replacesCapture");
      if (note) {
        const el = item.querySelector(".source-note");
        el.textContent = el.title = tr(note);
        el.hidden = false;
      }
      return item;
    });
    options.replaceChildren(...nodes, prompt);
  }

  function updateSourceControls() {
    const active = app.active;
    if (!active && !app.streamMode) picking = null;
    const mode = picking || active?.mode || app.streamMode;
    const view = streaming && !picking ? "stream" : mode ? "source" : "mode";
    const changed = lastView !== view + mode;
    lastView = view + mode;
    main.dataset.view = view;
    main.dataset.mode = mode || "";
    document.documentElement.toggleAttribute("data-stream-active", streaming);
    $(".server-toggle").disabled = busy();
    const ready = app.serverConnectionReady();
    const modeAudio = $('.choice[data-mode="audio"]'),
      modeVideo = $('.choice[data-mode="video"]');
    modeAudio.disabled = busy() || !ready;
    const videoIssue = videoModeIssue();
    modeVideo.disabled = modeAudio.disabled || Boolean(videoIssue);
    const description = $("#video-description");
    const hint = tr(videoIssue || "videoHint");
    if (description.textContent !== hint) description.textContent = hint;
    $(".stream-back").disabled = busy();
    $(".new-link").disabled = busy() || !ready;
    for (const select of document.querySelectorAll(".source-settings select"))
      select.disabled = !!active || busy();
    app.ui.els.muteTabLocallyEl.disabled = busy();
    if (changed) {
      if (view !== "stream") stats.close();
      if (view === "stream") {
        const type = document.createElement("span");
        type.className = "stream-type " + (mode === "video" ? "quality-icon" : "encoder-icon");
        type.textContent = tr(mode === "audio" ? "shortAudio" : "shortVideo");
        const [before, after] = tr("streamingTitle").split("{mode}");
        title.replaceChildren(
          before || "",
          type,
          after || "",
          $("#stream-title-arrow").content.cloneNode(true),
        );
      } else
        title.textContent = tr(
          view === "mode"
            ? "streamModeTitle"
            : mode === "audio"
              ? "firstSourceAudioOnlyTitle"
              : "firstSourceTitle",
        );
      if (view !== "mode") title.focus({ preventScroll: true });
    }
    if (view === "source") {
      const signature = [mode, ready, busy(), ...inputs().map((s) => s.kind)].join(":");
      if (signature !== lastChoices) {
        lastChoices = signature;
        renderChoices(mode);
      }
      prompt.querySelector("p").textContent = tr(busy() ? "connecting" : "sourceHint");
      options.toggleAttribute("data-busy", busy());
    } else lastChoices = "";
    if (view === "stream") {
      const videoAudioFull = active?.mode === "video" && choices.audio.filter((kind) => active.sources[kind]).length >= 2;
      audioAdd.hidden = videoAudioFull || choices.audio.every((kind) => unavailable(kind));
    }
  }
  function refreshDeviceLabels() {
    lastChoices = "";
    for (const input of inputs()) input.card?.localize();
    updateSourceControls();
  }
  function bind() {
    bindChoiceHints($(".mode-panel"));
    bindChoiceHints(options);
    for (const button of document.querySelectorAll(".choice[data-mode], .add-source[data-mode]"))
      button.onclick = () => choose(button.dataset.mode);
    $(".stream-back").onclick = back;
    $(".stop-stream").onclick = () => app.streamer.stop();
    main.onkeydown = (e) => {
      if (e.key === "Escape" && main.dataset.view === "source" && !e.target.closest("select")) back();
    };
    fileInput.onchange = () => {
      const file = fileInput.files[0];
      fileInput.value = "";
      if (file) openFile(file, fileInput.dataset.mode);
    };
    let depth = 0;
    const clear = () => {
      depth = 0;
      overlay.hidePopover?.();
    };
    const draggingFile = (e) => e.dataTransfer?.types.includes("Files");
    window.addEventListener("dragenter", (e) => {
      if (!draggingFile(e)) return;
      e.preventDefault();
      depth++;
      if (!$("dialog[open]") && !busy()) overlay.showPopover?.();
    });
    window.addEventListener("dragover", (e) => {
      if (draggingFile(e)) e.preventDefault();
    });
    window.addEventListener("dragleave", (e) => {
      if (draggingFile(e) && --depth <= 0) clear();
    });
    window.addEventListener("drop", (e) => {
      if (!draggingFile(e)) return;
      e.preventDefault();
      clear();
      if ($("dialog[open]")) return;
      if (e.dataTransfer.files.length === 1) openFile(e.dataTransfer.files[0]);
      else reportError(tr("oneFile"));
    });
    window.addEventListener("dragend", clear);
    window.addEventListener("blur", clear);
  }
  return {
    ...mixer,
    bind,
    updateSourceControls,
    updateStreamStatus: stats.update,
    setSourceRequestBusy(value) {
      app.sourceRequestInFlight = value;
      updateSourceControls();
    },
    setStreamingControls(value) {
      stats.close();
      streaming = value;
      picking = null;
      setAudioAmbient?.(value ? app.active : null);
      updateSourceControls();
      if (value) flash($(".stream-link input"));
    },
    updateLanguage() {
      lastView = "";
      refreshDeviceLabels();
    },
  };
}

function createAudioAmbient(app) {
  const ambient = $(".audio-ambient:not([hidden])");
  if (!ambient) return;
  const motion = matchMedia("(prefers-reduced-motion: no-preference) and (forced-colors: none)");
  let active, stop;

  function sync() {
    stop?.();
    stop = null;
    const session = active;
    if (!session || app.active !== session || document.hidden || !motion.matches) return;
    const { audioContext, mixer } = session;
    let analyser;
    try {
      analyser = Object.assign(audioContext.createAnalyser(), {
        fftSize: 2048, minDecibels: -76, maxDecibels: -12, smoothingTimeConstant: 0.12,
      });
      mixer.connect(analyser);
    } catch { return; }

    const binHz = audioContext.sampleRate / analyser.fftSize;
    const firstBass = Math.ceil(35 / binHz);
    const previousBass = new Uint8Array(Math.floor(180 / binHz) - firstBass + 1);
    const spectrum = new Uint8Array(Math.ceil(4100 / binHz));
    const bassScale = 255 * previousBass.length;
    let floor = 0, beat = 0, lastPulse = 0;
    const timer = setInterval(() => {
      if (app.active !== session) return sync();
      analyser.getByteFrequencyData(spectrum);
      let level = 0, bass = 0, flux = 0;
      for (let i = 1; i < spectrum.length; i++) level = Math.max(level, spectrum[i]);
      for (let i = 0; i < previousBass.length; i++) {
        const value = spectrum[firstBass + i];
        bass += value;
        flux += Math.max(0, value - previousBass[i]);
        previousBass[i] = value;
      }
      bass /= bassScale;
      // Relative bass energy and rising bins pick out attacks even in a loud mix.
      const accent = Math.min(1, Math.max(0, bass - floor - 0.035) * 2.8 + flux / bassScale * 3);
      floor += (bass - floor) * 0.08;
      beat = Math.max(accent, beat * 0.66);
      const pulse = Math.round(Math.min(1, level / 255 * 0.32 + beat * 0.75) * 100);
      if (pulse === lastPulse) return;
      ambient.toggleAttribute("data-audible", pulse > 5);
      ambient.toggleAttribute("data-attack", pulse > lastPulse);
      ambient.style.setProperty("--audio-pulse", pulse / 100);
      lastPulse = pulse;
    }, 33);
    stop = () => {
      clearInterval(timer);
      try { mixer.disconnect(analyser); } catch { /* Session already disconnected. */ }
      ambient.removeAttribute("data-audible");
      ambient.removeAttribute("data-attack");
      ambient.style.removeProperty("--audio-pulse");
    };
  }

  document.addEventListener("visibilitychange", sync);
  motion.addEventListener("change", sync);
  return (session) => {
    active = session?.mode === "audio" ? session : null;
    sync();
  };
}

// Import into the live document before attaching an already loaded media element.
const clone = (id) => document.importNode(document.getElementById(id).content.firstElementChild, true);
const meterLevel = (peak) => (peak > 0 ? Math.max(0, 1 + Math.log10(peak) / 3).toFixed(3) : "0");

function createMixer(app, tr, changeVideo, pickFile, refreshDevices) {
  const audioRoot = document.querySelector(".audio-channels"),
    videoRoot = document.querySelector(".mixer-video");
  const preview = videoRoot.querySelector(".video-preview");
  const emptyVideo = preview.parentElement;
  // The source header can wrap; file sources also have a playback toolbar.
  let toolbars;
  const toolbarObserver = new ResizeObserver(() => {
    const height = toolbars.reduce((sum, bar) => sum + bar.offsetHeight, 0);
    videoRoot.style.setProperty("--toolbar-height", height + "px");
  });
  function watchToolbars(card) {
    toolbarObserver.disconnect();
    toolbars = [...card.querySelectorAll(":scope > :is(.channel-header, .file-controls)")];
    if (!toolbars.length) videoRoot.style.removeProperty("--toolbar-height");
    for (const bar of toolbars) toolbarObserver.observe(bar, { box: "border-box" });
  }
  watchToolbars(emptyVideo);
  let devices = [],
    deviceRevision = 0;
  const deviceKey = (kind) => (kind === "mic" ? app.storageKeys.micDevice : app.storageKeys.cameraDevice);
  const preferredDevice = (kind) => app.readStorage(deviceKey(kind));
  const saveDevice = (kind, id) => app.writeStorage(deviceKey(kind), id);
  const deviceOptions = (kind) =>
    devices.filter((d) => d.deviceId && d.label && d.kind === (kind === "mic" ? "audioinput" : "videoinput"))
      .map((d) => new Option(d.label, d.deviceId));

  function fillDevices(select, kind, current) {
    const options = deviceOptions(kind);
    select.replaceChildren(new Option(tr(sources[kind].label), ""), ...options);
    select.value = options.some((o) => o.value === current) ? current : "";
    select.ariaLabel = tr(sources[kind].label);
  }

  async function scanDevices() {
    const seq = ++deviceRevision;
    try {
      const next = (await navigator.mediaDevices?.enumerateDevices()) || [];
      if (seq !== deviceRevision) return;
      devices = next;
      refreshDevices();
    } catch {
      /* Permission can be denied before a source is chosen. */
    }
  }

  function loadMix(kind) {
    const saved = app.readJsonStorage(app.storageKeys.sourceSettings, {})?.[kind];
    return {
      gain: Number.isFinite(saved?.gain) ? Math.min(1.5, Math.max(0, saved.gain)) : 1,
      forceMono: saved?.forceMono ?? false,
      mute: false,
    };
  }

  function createChannel(source) {
    const { kind, settings, file, hasAudio } = source;
    const video = isVideo(kind);
    const root = clone(video ? "video-channel" : "audio-channel");
    root.dataset.kind = kind;
    const stage = root.querySelector(".video-stage");
    const remove = root.querySelector(".channel-remove");
    const rail = hasAudio && app.active?.mode === "video" ? document.createElement("div") : null;
    if (hasAudio) {
      const controls = document.importNode(document.getElementById("mix-controls").content, true);
      if (rail) {
        rail.className = "vertical-mix";
        rail.setAttribute("role", "group");
        rail.append(controls);
        if (video) stage.append(rail);
        else {
          root.classList.add("audio-strip");
          root.append(rail, remove);
        }
      } else {
        root.append(controls.querySelector(".gain-control"));
        remove.before(controls);
      }
    }
    let device;
    const mute = root.querySelector(".channel-mute"),
      mono = root.querySelector(".channel-mono");
    const slider = root.querySelector(".gain-control input"),
      value = root.querySelector(".gain-value");
    const lanes = root.querySelectorAll(".meter-lane");
    const sourceLabel = root.querySelector(".scroll-label");
    const hide = root.querySelector(".channel-hide");

    function sync() {
      if (hasAudio) {
        slider.value = Math.round(settings.gain * 100);
        slider.ariaValueText = slider.value + "%";
        value.textContent = rail ? slider.value : slider.ariaValueText;
        mute.ariaPressed = String(source.muted);
        mute.disabled = source.videoHidden;
        mute.title = mute.ariaLabel = tr(source.muted ? "unmute" : "sourceMuteHint");
        mono.ariaPressed = String(settings.forceMono);
      }
      if (video) {
        hide.ariaPressed = String(source.videoHidden);
        hide.title = hide.ariaLabel = tr(source.videoHidden ? "showVideo" : "sourceVideoHideMuteHint");
      }
    }
    function save() {
      const saved = app.readJsonStorage(app.storageKeys.sourceSettings, {});
      app.writeJsonStorage(app.storageKeys.sourceSettings, {
        ...saved,
        [kind]: { gain: settings.gain, forceMono: settings.forceMono },
      });
    }
    if (kind === "mic") {
      const wrap = clone("channel-device");
      device = wrap.querySelector("select");
      sourceLabel.setAttribute("aria-hidden", "true");
      wrap.append(sourceLabel);
      root.querySelector(".channel-name").replaceWith(wrap);
      device.onchange = () => {
        const id = device.value;
        device.value = source.deviceId;
        if (id !== source.deviceId) void app.streamer.addOrReplaceSource(kind, { deviceId: id });
      };
    } else {
      const change = document.createElement("button");
      change.type = "button";
      change.className = "channel-name select-shell";
      change.append(sourceLabel);
      if (video) change.onclick = changeVideo;
      else if (file) change.onclick = () => pickFile("audio");
      else change.onclick = () => app.streamer.addOrReplaceSource(kind);
      root.querySelector(".channel-name").replaceWith(change);
    }
    remove.onclick = () => app.streamer.removeSource(source);
    if (hasAudio) {
      slider.oninput = () => {
        settings.gain = slider.valueAsNumber / 100;
        app.streamer.applyAudioSourceSettings(source);
      };
      slider.onchange = save;
      mute.onclick = () => {
        settings.mute = !settings.mute;
        app.streamer.applyAudioSourceSettings(source);
      };
      mono.onclick = () => {
        settings.forceMono = !settings.forceMono;
        app.streamer.applyAudioSourceSettings(source);
        save();
      };
    }
    if (video) {
      hide.onclick = () => app.streamer.toggleVideoSourceHidden(source);
      if (file?.media) root.onclick = (event) => {
        if (preview.contains(event.target)) root.querySelector(".file-play").click();
      };
    }
    const localizeFile = file?.media && attachFileControls(root, file, tr);
    const localizeTracks = file?.audio?.choices.length > 1 ? attachAudioTracks(root, file.audio, tr) : null;

    function localize() {
      if (device) fillDevices(device, kind, source.deviceId);
      const camera = kind === "webcam" && source.mediaStream.getVideoTracks()[0]?.label;
      const label = device?.selectedOptions[0]?.label || file?.file.name || camera || tr(sources[kind].label);
      sourceLabel.firstElementChild.textContent = label;
      if (rail) rail.ariaLabel = video ? tr("videoAudio") : label;
      const name = device || root.querySelector(".channel-name");
      name.title = label;
      if (video) name.ariaLabel = tr("changeVideoSource") + ": " + label;
      if (hasAudio) slider.ariaLabel = tr("gain");
      remove.title = remove.ariaLabel = tr("remove");
      localizeFile?.();
      localizeTracks?.();
      sync();
    }
    localize();
    return {
      sync,
      localize,
      levels(left, right) {
        if (!hasAudio || document.hidden) return;
        lanes[0].style.setProperty("--level", meterLevel(left));
        lanes[1].style.setProperty("--level", meterLevel(right));
      },
      mount() {
        if (video) stage.prepend(preview);
        (video ? videoRoot : audioRoot).append(root);
        if (video) watchToolbars(root);
      },
      dispose() {
        if (stage?.contains(preview)) {
          emptyVideo.append(preview);
          watchToolbars(emptyVideo);
        }
        root.remove();
      },
    };
  }
  return {
    createVideoCanvas(width, height) {
      const canvas = document.createElement("canvas");
      canvas.width = width;
      canvas.height = height;
      videoRoot.style.setProperty("--stream-ratio", width / height);
      preview.replaceChildren(canvas);
      return canvas;
    },
    createChannel,
    loadMix,
    preferredDevice,
    saveDevice,
    deviceOptions,
    refreshDevices: scanDevices,
  };
}

function attachAudioTracks(card, audio, tr) {
  const wrap = clone("channel-device");
  wrap.classList.add("audio-tracks");
  const icon = card.querySelector(".channel-mute svg").cloneNode(true);
  icon.querySelector(".mute-slash").remove();
  const select = wrap.querySelector("select");
  select.name = "audio-track";
  const counts = new Map();
  const key = t => t.language + ":" + t.codec;
  for (const track of audio.choices) counts.set(key(track), (counts.get(key(track)) || 0) + 1);
  const label = card.querySelector(".channel-name .scroll-label").cloneNode(true);
  label.setAttribute("aria-hidden", "true");
  wrap.append(icon, label);
  card.querySelector(".channel-identity").append(wrap);

  function sync() {
    select.selectedIndex = audio.selected;
    const option = select.selectedOptions[0];
    label.firstElementChild.textContent = option.dataset.short;
    select.title = option.label;
  }
  select.onchange = async () => {
    select.disabled = true;
    try {
      await audio.select(select.selectedIndex);
    } catch (error) {
      if (card.isConnected) reportError(error);
    } finally {
      select.disabled = false;
      sync();
    }
  };
  return () => {
    const languages = new Intl.DisplayNames(document.documentElement.lang || "en", { type: "language" });
    select.ariaLabel = tr("audioTrack");
    select.replaceChildren(...audio.choices.map(({ name, language, codec, channels }, i) => {
      const text = language !== "und" && /^[a-z]{2,3}$/i.test(language) ? languages.of(language) : "";
      const lang = text && text[0].toLocaleUpperCase() + text.slice(1);
      const title = lang || name || tr("audioTrack") + " " + (i + 1);
      const format = codec === "truehd" ? "TrueHD" : codec === "opus" ? "Opus" : codec?.toUpperCase();
      const layout = ({ 6: "5.1", 8: "7.1" })[channels];
      const prefix = counts.get(key(audio.choices[i])) > 1 ? (i + 1) + ". " : "";
      const full = prefix + [title, name !== title && name, format, layout].filter(Boolean).join(" · ");
      const option = new Option(full, i);
      option.dataset.short = prefix + [title, format].filter(Boolean).join(" · ");
      return option;
    }));
    sync();
  };
}

function attachFileControls(card, input, tr) {
  const fragment = document.querySelector("#file-controls").content.cloneNode(true);
  const play = fragment.querySelector(".file-play"),
    seek = fragment.querySelector(".file-seek"),
    hint = fragment.querySelector(".seek-hint"),
    repeat = fragment.querySelector(".file-repeat");
  const [elapsed, duration] = fragment.querySelectorAll(".file-time span");
  const media = input.media;
  const clock = (seconds) =>
    Math.floor(seconds / 60) + ":" + String(Math.floor(seconds % 60)).padStart(2, "0");
  const sync = () => {
    const length = Number.isFinite(media.duration) ? media.duration : 0;
    seek.max = length;
    seek.value = media.currentTime;
    seek.disabled = !length;
    if (!length) hint.hidden = true;
    seek.style.setProperty("--progress", (length ? media.currentTime / length * 100 : 0) + "%");
    elapsed.textContent = clock(media.currentTime);
    duration.textContent = clock(length);
    play.toggleAttribute("data-playing", !media.paused);
    play.ariaLabel = tr(media.paused ? "play" : "pause");
  };
  play.disabled = false;
  play.onclick = () =>
    media.paused
      ? media.play().catch((error) => {
          if (card.isConnected) reportError(error);
        })
      : media.pause();
  seek.oninput = () => {
    media.currentTime = seek.valueAsNumber;
    sync();
  };
  seek.onpointerenter = seek.onpointermove = seek.onpointerdown = ({ clientX }) => {
    if (seek.disabled) return;
    const { left, width } = seek.getBoundingClientRect();
    if (!width) return;
    const x = Math.max(0, Math.min(clientX - left, width));
    hint.textContent = clock(x / width * seek.max);
    hint.style.setProperty("--seek-x", x + "px");
    hint.hidden = false;
  };
  seek.onpointerleave = seek.onpointercancel = () => { hint.hidden = true; };
  seek.onpointerup = ({ pointerType }) => { if (pointerType === "touch") hint.hidden = true; };
  repeat.ariaPressed = String(media.loop);
  repeat.onclick = () => {
    media.loop = !media.loop;
    repeat.ariaPressed = String(media.loop);
  };
  media.ontimeupdate = media.ondurationchange = media.onplay = media.onpause = sync;
  media.onerror = () => {
    if (card.isConnected) reportError(media.error?.message || tr("fileError"));
  };
  card.append(fragment);
  return () => {
    seek.ariaLabel = tr("seek");
    repeat.title = repeat.ariaLabel = tr("repeat");
    sync();
  };
}

function createStreamStats(app, tr) {
  const button = document.getElementById("stats-toggle");
  const panel = document.getElementById("stream-details");
  const text = panel.querySelector("pre");
  const copy = panel.querySelector(".stats-copy");
  const bitrate = document.querySelector(".session-bitrate");
  const listeners = document.querySelector(".session-listeners");

  function videoFpsLabel(value) {
    return Number.isFinite(value) ? value.toFixed(1) : "-";
  }

  function statsSection(title, lines) {
    return `[${title}]\n${lines.join("\n")}`;
  }

  function audioStatsSection(info) {
    const lines = [`Encoder: ${info.name}`];
    if (info.detail) lines.push(`Configuration: ${info.detail}`);
    if (Number.isFinite(info.encodedKbps)) {
      lines.push(`Bitrate: ${info.encodedKbps.toFixed(0)} kbps`);
    }
    if ("encodedFrames" in info) {
      lines.push(
        `Frame rate: ${info.encodedFps.toFixed(1)} / ${app.config.expectedEncodedFpsLabel} FPS`,
        `Encoder queue: ${info.queue} frames`,
        `Dropped to stay live: ${info.dropped || 0} frames`,
        `Encoded frames: ${info.encodedFrames}`,
        `Packets sent to WebSocket: ${info.audioPacketsSent}`,
      );
    }
    return statsSection("AUDIO", lines);
  }

  function videoStatsSection(video, quality, publisher) {
    const path = video.path === "normalized" ? "normalized canvas" : "placeholder canvas";
    const captureSize =
      video.trackWidth > 0 && video.trackHeight > 0 ? `${video.trackWidth}×${video.trackHeight}` : "unknown";
    const { processorTotalFrames, processorDiscardedFrames, trackStats } = video;
    const surface = video.displaySurface ? ` (${video.displaySurface})` : "";
    const captureStats = [];
    if (trackStats?.totalFrames > 0) {
      const { totalFrames, deliveredFrames, discardedFrames } = trackStats;
      const dropped = totalFrames - deliveredFrames - discardedFrames;
      captureStats.push(`Browser capture: ${deliveredFrames} delivered, ${discardedFrames} filtered for FPS, ${dropped} dropped`);
    }
    if (Number.isFinite(processorTotalFrames) && Number.isFinite(processorDiscardedFrames)) {
      captureStats.push(`Capture processor: ${processorTotalFrames} frames received, ${processorDiscardedFrames} discarded`);
    }
    return statsSection("VIDEO", [
      "Codec: H.264",
      `Rate control: adaptive quantizer (QP ${video.quantizer ?? "-"}, limit ${video.limitKbps?.toFixed(0) || "-"} kbps)`,
      `Blocked QP: ${video.minQuantizer > 0 ? video.minQuantizer - 1 : "-"}`,
      `Oversized frames dropped: ${video.oversizedFrames || 0} (limit: ${video.maxFrameBytes ?? "-"} bytes)`,
      `Quantizer adjustments: ${video.quantizerAdjustments || 0}`,
      `Output: ${quality.width}×${quality.height} @ ${quality.fps} FPS`,
      `Capture track${surface}: ${captureSize} @ ${videoFpsLabel(video.trackFps)} FPS (${video.trackResizeMode || "unknown"})`,
      ...captureStats,
      `Pipeline: dedicated worker, ${path}`,
      `Bitrate: ${video.kbps.toFixed(0)} kbps`,
      `Captured: ${videoFpsLabel(video.sourceFps)} FPS`,
      `Submitted: ${videoFpsLabel(video.submittedFps)} FPS`,
      `Encoded: ${videoFpsLabel(video.fps)} / ${quality.fps.toFixed(1)} FPS`,
      `Encoder queue: ${video.queue} frames`,
      `Encoder queue drops: ${video.queueDrops || 0}`,
      `Skipped for bitrate limit: ${video.budgetDrops || 0}`,
      `Capture buffer drops: ${video.sourceBufferDrops || 0}`,
      `Network backpressure: ${publisher.networkPaused ? "paused" : "ready"} (${publisher.videoDrops || 0} frames dropped)`,
      `Repeated when no new frame arrived: ${video.repeatedFrames || 0}`,
    ]);
  }

  function detailText(session, info, video) {
    const { encoderMode, videoQuality } = session;
    const audioFormat = `${encoderMode.native ? "Native" : "WASM"} · ${encoderMode.bitrate / 1000} kbps`;
    const browserState = document.hidden ? "Hidden" : document.hasFocus() ? "Visible (focused)" : "Visible (unfocused)";
    const general = statsSection("GENERAL", [
      `Stream format: ${videoQuality ? audioFormat + " · " + videoQuality.label : audioFormat}`,
      `Browser tab: ${browserState}`,
      `WebSocket queue: ${((info.bufferedAmount || 0) / 1024).toFixed(0)} KB`,
    ]);
    const sections = [general, audioStatsSection(info)];
    if (video) sections.push(videoStatsSection(video, videoQuality, info));
    return sections.join("\n\n");
  }

  function update() {
    const session = app.active;
    if (!session) return;
    const audio = session.publisher.stats();
    const video = session.video?.stats(!panel.hidden);
    const audioKbps = audio.encodedKbps ?? session.encoderMode.bitrate / 1000;
    bitrate.textContent = Math.round(audioKbps) + Math.round(video?.kbps || 0) + " kbps";
    listeners.textContent = session.streamListeners;
    if (!panel.hidden) text.textContent = detailText(session, audio, video);
  }

  function close() {
    if (panel.hidden) return;
    panel.hidden = true;
    button.ariaExpanded = "false";
    text.textContent = "";
  }

  button.onclick = () => {
    if (!panel.hidden) return close();
    panel.hidden = false;
    button.ariaExpanded = "true";
    update();
  };
  copy.onclick = async () => {
    if (await copyContent(text)) flash(copy);
    else reportError(tr("copyManually"));
  };
  document.addEventListener("click", (event) => {
    if (!panel.hidden && !panel.contains(event.target) && !button.contains(event.target)) close();
  });
  document.addEventListener("keydown", (event) => {
    if (event.key === "Escape" && !panel.hidden) {
      close();
      button.focus();
    }
  });

  return { update, close };
}
