import { createStudio } from "./studio.js";
import { copyContent, flash, reportError } from "./dom.js";

const $ = (selector) => document.querySelector(selector);
const serverPicker = $(".server-picker");
const toggle = $(".server-toggle");
const dialog = $(".server-dialog");
const form = $(".server-form");
const languageSelectEl = $(".language-control select");
const encoderModeEl = $("[name=audio-encoder]");
const videoQualityEl = $("[name=video-quality]");
const rtspUrlEl = $(".stream-link input");
const motdEl = $(".motd");
const patronsEl = $(".patrons");
const motdLinkPattern = /\[([^\]]+)\]\((https?:\/\/[^)\s]+)\)/gi;
const patronTierKeys = ["Tier4", "Tier3", "Tier2", "Tier1"];
const flags = { en: "🇬🇧", de: "🇩🇪", ru: "🇷🇺", ja: "🇯🇵" };

let currentLanguage = "en";
let languageOptions = { en: "English" };
const translations = Object.create(null);
const pendingTranslations = new Map();
let languageInitialized = false;
let motdPayload = null;
let renderedMotdText = null;
let serverStatus = { state: "loading" };

export function createUi(app) {
  const studio = createStudio(app, tr);
  let copyTimer;
  let dialogRevision = 0;
  let availableServers = [];
  let serverIndex = 0;

  function languageCodes() {
    return Object.keys(languageOptions);
  }

  function fallbackLanguage() {
    return languageOptions.en ? "en" : languageCodes()[0] || "en";
  }

  function isSupportedLanguage(language) {
    return Object.prototype.hasOwnProperty.call(languageOptions, language);
  }

  function normalizeLanguageOptions(langs) {
    if (!langs || typeof langs !== "object" || Array.isArray(langs)) return { en: "English" };
    const normalized = {};
    for (const [code, label] of Object.entries(langs)) {
      const key = String(code || "").trim();
      const value = String(label || "").trim();
      if (/^[a-z0-9-]{2,16}$/i.test(key) && value) normalized[key] = value;
    }
    return Object.keys(normalized).length ? normalized : { en: "English" };
  }

  function renderLanguageOptions() {
    const fragment = document.createDocumentFragment();
    for (const [code, label] of Object.entries(languageOptions)) {
      const option = document.createElement("option");
      option.value = code;
      option.lang = code;
      option.textContent = [flags[code], label].filter(Boolean).join(" ");
      fragment.appendChild(option);
    }
    languageSelectEl.replaceChildren(fragment);
    languageSelectEl.value = currentLanguage;
    syncLanguageLabel();
  }

  function setAvailableLanguages(langs) {
    const next = normalizeLanguageOptions(langs);
    if (!languageSelectEl.length || JSON.stringify(next) !== JSON.stringify(languageOptions)) {
      languageOptions = next;
      renderLanguageOptions();
    }
    if (!languageInitialized) return;
    if (!isSupportedLanguage(currentLanguage)) return setLanguage(fallbackLanguage());
    if (!translations[currentLanguage] || !translations.en) return setLanguage(currentLanguage);
  }

  function loadDictionary(code) {
    if (translations[code]) return;
    if (!pendingTranslations.has(code)) {
      const request = fetch("lang/" + code + ".json", { signal: AbortSignal.timeout(10000) })
        .then(response => response.ok ? response.json() : null)
        .then(data => {
          if (data && typeof data === "object" && !Array.isArray(data)) translations[code] = data;
        })
        .catch(() => {}) // A later selection or config refresh can retry.
        .finally(() => pendingTranslations.delete(code));
      pendingTranslations.set(code, request);
    }
    return pendingTranslations.get(code);
  }

  function tr(key) {
    return (
      (translations[currentLanguage] && translations[currentLanguage][key]) ||
      (translations.en && translations.en[key]) ||
      key
    );
  }

  function preferredBrowserLanguage() {
    const languages =
      navigator.languages && navigator.languages.length ? navigator.languages : [navigator.language || ""];
    for (const language of languages) {
      const code = String(language).toLowerCase();
      for (const available of languageCodes()) {
        const normalized = available.toLowerCase();
        if (code === normalized || code.startsWith(normalized + "-") || normalized.startsWith(code + "-")) {
          return available;
        }
      }
    }
    return fallbackLanguage();
  }

  async function setLanguage(language, remember = false) {
    if (!isSupportedLanguage(language)) return;
    languageInitialized = true;
    currentLanguage = languageSelectEl.value = language;
    if (remember) app.writeStorage(app.storageKeys.language, language);
    await Promise.all([loadDictionary("en"), loadDictionary(language)]);
    if (currentLanguage === language) applyLanguage();
  }

  function loadLanguage(override) {
    const preferred = isSupportedLanguage(override) ? override : app.readStorage(app.storageKeys.language);
    return setLanguage(isSupportedLanguage(preferred) ? preferred : preferredBrowserLanguage());
  }

  function setVideoQualities(qualities, selectedId) {
    const fragment = document.createDocumentFragment();
    for (const quality of qualities) {
      const option = document.createElement("option");
      option.value = quality.id;
      option.textContent = quality.label;
      fragment.appendChild(option);
    }
    videoQualityEl.replaceChildren(fragment);
    if (selectedId) videoQualityEl.value = selectedId;
    studio.updateSourceControls();
  }

  function setNativeAacAvailable(available) {
    const nativeOption = encoderModeEl.querySelector('option[value="native192"]');
    nativeOption.hidden = nativeOption.disabled = !available;
    if (!available && encoderModeEl.value === "native192") encoderModeEl.value = "wasm192";
  }

  function normalizeMotdText(value) {
    return typeof value === "string" ? value.trim() : "";
  }

  function localizedMotdText(motd) {
    if (!motd || typeof motd !== "object" || Array.isArray(motd)) return "";
    const direct = normalizeMotdText(motd[currentLanguage]);
    if (direct) return direct;
    const english = normalizeMotdText(motd.en);
    if (english) return english;
    for (const value of Object.values(motd)) {
      const text = normalizeMotdText(value);
      if (text) return text;
    }
    return "";
  }

  function renderMotd() {
    const text = localizedMotdText(motdPayload);
    if (text === renderedMotdText) return;
    renderedMotdText = text;
    motdEl.hidden = !text;
    if (!text) {
      $(".motd-text").replaceChildren();
      $(".motd-copy").textContent = "";
      return;
    }

    const fragment = document.createDocumentFragment();
    let offset = 0;
    motdLinkPattern.lastIndex = 0;
    for (let match; (match = motdLinkPattern.exec(text)); ) {
      fragment.append(text.slice(offset, match.index));
      const link = document.createElement("a");
      link.href = match[2];
      link.target = "_blank";
      link.rel = "noopener noreferrer";
      link.textContent = match[1];
      fragment.append(link);
      offset = motdLinkPattern.lastIndex;
    }
    fragment.append(text.slice(offset));
    $(".motd-text").replaceChildren(fragment);
    $(".motd-copy").textContent = $(".motd-text").textContent;
  }

  function setMotdPayload(payload) {
    motdPayload = payload && typeof payload === "object" && !Array.isArray(payload) ? payload : null;
    renderMotd();
  }

  function tierPayloadValue(payload, key) {
    return payload[key] || payload[key.toLowerCase()] || payload[key.toUpperCase()];
  }

  function patronName(value) {
    if (typeof value === "string") return value.trim();
    if (value && typeof value === "object" && typeof value.name === "string") return value.name.trim();
    return "";
  }

  function normalizePatronTiers(payload) {
    if (!payload || typeof payload !== "object" || Array.isArray(payload)) return [];
    return patronTierKeys
      .map((key) => {
        const value = tierPayloadValue(payload, key);
        return {
          className: key.toLowerCase(),
          names: Array.isArray(value) ? value.map(patronName).filter(Boolean) : [],
        };
      })
      .filter((tier) => tier.names.length > 0);
  }

  function setPatronsPayload(payload) {
    const tiers = normalizePatronTiers(payload);
    patronsEl.hidden = !tiers.length;
    const list = document.createDocumentFragment();
    for (const tier of tiers)
      for (const name of tier.names) {
        const item = document.createElement("li");
        item.className = tier.className;
        item.textContent = name;
        list.append(item);
      }
    patronsEl.querySelector("ul").replaceChildren(list);
  }

  function syncLanguageLabel() {
    const code = languageSelectEl.value;
    const label = $(".language-value");
    label.firstElementChild.textContent = flags[code] || "";
    label.lastElementChild.textContent = languageOptions[code] || "";
    label.hidden = false;
  }

  function applyLanguage() {
    document.documentElement.lang = currentLanguage;
    for (const el of document.querySelectorAll("[data-i18n]")) el.textContent = tr(el.dataset.i18n);
    for (const [el, key] of [
      [form.elements.address, "customServerApiPlaceholder"],
      [form.elements.password, "customServerPasswordPlaceholder"],
    ]) {
      el.placeholder = el.ariaLabel = tr(key);
    }
    for (const [selector, key] of [
      [".dialog-close", "close"],
      [".stream-back", "backButton"],
      ['.add-source[data-mode="audio"]', "addAudio"],
      ['.add-source[data-mode="video"]', "addVideo"],
      ["[name=audio-encoder]", "encoder"],
      ["[name=video-quality]", "quality"],
      [".stream-link input", "streamLink"],
      [".stream-statistics", "statistics"],
      [".language-control select", "language"],
    ])
      $(selector).ariaLabel = tr(key);
    renderMotd();
    $("#patrons-title").textContent = tr("patronsThankYouTitle") + " <3";
    const statsToggle = $("#stats-toggle");
    statsToggle.title = statsToggle.ariaLabel = tr("statistics");
    for (const button of document.querySelectorAll(".copy-action.icon-only"))
      button.title = button.ariaLabel = tr("copy");
    syncLanguageLabel();
    resetCopy();
    renderServerStatus();
    studio.updateLanguage();
  }

  function resetCopy() {
    clearTimeout(copyTimer);
    $(".copy-link span").textContent = tr("copyLink");
  }

  function renderServerStatus() {
    const { state, stats, ping } = serverStatus;
    const label = tr(
      { online: "serverStatusOnline", offline: "serverStatusOffline", loading: "serverStatusLoading" }[state],
    );
    const v = Number(stats?.video_streams) || 0,
      a = Number(stats?.audio_streams) || 0;
    const vl = Number(stats?.video_listeners) || 0,
      al = Number(stats?.audio_listeners) || 0;
    serverPicker.dataset.state = state;
    $(".server-count").textContent = stats ? String(v + a + vl + al) : "";
    const name = availableServers[serverIndex] || "VRCast";
    $(".server-name").textContent = name;
    toggle.ariaLabel = name + ": " + label;
    const tip = $(".server-tooltip");
    const selection = window.getSelection();
    if (tip.matches(":hover") && !selection?.isCollapsed && tip.contains(selection?.anchorNode)) return;
    const description = [
      label,
      app.serverDescription(app.selectedServer()),
      stats && "📹 " + v + "   👀 " + vl + "   🎙️ " + a + "   👂 " + al + "   📶 " + ping + " ms",
    ]
      .filter(Boolean)
      .join("\n");
    const details = tip.querySelector(".server-details");
    if (details.textContent !== description) details.textContent = description;
  }

  function setServers(names, selected, predefined, select, remove) {
    availableServers = names;
    serverIndex = selected;
    const rows = names.map((name, i) => {
      const row = document.createElement("div");
      row.className = "server-row";
      const choice = document.createElement("button");
      choice.className = "server-option";
      choice.textContent = name;
      choice.onclick = () => {
        toggle.ariaExpanded = "false";
        select(i);
        toggle.focus();
      };
      row.append(choice);
      if (i >= predefined) {
        const del = document.createElement("button");
        del.className = "server-delete";
        del.textContent = "×";
        del.ariaLabel = tr("remove") + ": " + name;
        del.onclick = () => remove(i);
        row.append(del);
      }
      return row;
    });
    $(".server-list").replaceChildren(...rows);
    renderServerStatus();
  }

  function resetServerForm() {
    dialogRevision++;
    form.reset();
    form.elements.address.readOnly = form.elements.password.readOnly = false;
    form.querySelector("[type=submit]").disabled = false;
    $(".server-progress").textContent = "";
  }

  function openServerDialog(address = "", password = "") {
    resetServerForm();
    toggle.ariaExpanded = "false";
    form.elements.address.value = address;
    form.elements.password.value = password;
    if (!dialog.open) dialog.showModal();
  }

  function bind({ connectCustomServer, newLink }) {
    languageSelectEl.onchange = () => setLanguage(languageSelectEl.value, true);
    const root = document.documentElement;
    document.addEventListener("pointerdown", () => root.removeAttribute("data-keyboard-focus"), true);
    document.addEventListener("keydown", (event) => {
      if (event.key === "Tab") root.setAttribute("data-keyboard-focus", "");
    }, true);
    toggle.onclick = () => {
      toggle.ariaExpanded = String(toggle.ariaExpanded !== "true");
    };
    document.addEventListener("click", (e) => {
      if (!serverPicker.contains(e.target)) toggle.ariaExpanded = "false";
    });
    serverPicker.onkeydown = (e) => {
      if (e.key === "Escape") {
        toggle.ariaExpanded = "false";
        toggle.focus();
      }
    };
    serverPicker.onfocusout = (e) => {
      if (e.relatedTarget && !serverPicker.contains(e.relatedTarget)) toggle.ariaExpanded = "false";
    };
    $(".server-add").onclick = () => openServerDialog();
    $(".dialog-close").onclick = () => dialog.close();
    dialog.onclose = () => {
      if (dialog.open) return;
      resetServerForm();
      toggle.focus();
    };
    form.elements.address.oninvalid = (event) => {
      event.preventDefault();
      reportError(tr("invalidServer"));
    };
    form.onsubmit = async (event) => {
      event.preventDefault();
      const seq = ++dialogRevision;
      const submit = form.querySelector("[type=submit]");
      submit.disabled = true;
      form.elements.address.readOnly = form.elements.password.readOnly = true;
      $(".server-progress").textContent = tr("serverStatusLoading");
      const current = () => seq === dialogRevision && dialog.open;
      try {
        await connectCustomServer(form.elements.address.value, form.elements.password.value, current);
        if (current()) dialog.close();
      } catch (error) {
        if (current()) reportError(error);
      } finally {
        if (current()) {
          $(".server-progress").textContent = "";
          submit.disabled = false;
          form.elements.address.readOnly = form.elements.password.readOnly = false;
        }
      }
    };
    rtspUrlEl.onclick = $(".copy-link").onclick = async ({ currentTarget }) => {
      if (!rtspUrlEl.value) return;
      if (currentTarget === rtspUrlEl && rtspUrlEl.selectionStart !== rtspUrlEl.selectionEnd) return;
      if (!(await copyContent(rtspUrlEl))) return reportError(tr("copyManually"));
      flash(currentTarget);
      clearTimeout(copyTimer);
      $(".copy-link span").textContent = tr("streamUrlCopiedHint");
      copyTimer = setTimeout(resetCopy, 1200);
    };
    $(".new-link").onclick = ({ currentTarget }) => {
      if (matchMedia("(prefers-reduced-motion: no-preference)").matches)
        currentTarget.querySelector("svg").animate([{ transform: "rotate(0)" }, { transform: "rotate(360deg)" }], {
          duration: 420, easing: "ease-out",
        });
      return newLink();
    };
    studio.bind();
  }

  return {
    ...studio,
    els: { encoderModeEl, videoQualityEl },
    tr,
    bind,
    openServerDialog,
    closeServerDialog: () => dialog.close(),
    setServers,
    setAvailableLanguages,
    loadLanguage,
    setLanguage,
    setNativeAacAvailable,
    setServerLinks(official) {
      for (const el of document.querySelectorAll(
        '[data-i18n="footerPoliciesLink"],[data-i18n="footerReportAbuseLink"]',
      ))
        el.hidden = !official;
    },
    setVideoQualities,
    setMotdPayload,
    setPatronsPayload,
    setServerStatus(state, stats, ping) {
      serverStatus = { state, stats, ping };
      renderServerStatus();
    },
    setRtspUrl(url) {
      if (rtspUrlEl.value !== url) rtspUrlEl.value = url;
    },
  };
}
