const dialog = document.querySelector(".error-dialog");
const details = dialog.querySelector("textarea");
const copy = dialog.querySelector(".error-copy");
const messages = new Map();

export function flash(element) {
  const reduced = matchMedia("(prefers-reduced-motion: reduce)").matches;
  element.animate(
    [{ offset: 0, backgroundColor: "color-mix(in srgb, var(--mode-accent, var(--accent)) 48%, var(--surface))" }],
    { duration: reduced ? 180 : 650, easing: reduced ? "steps(1, end)" : "ease-out" },
  );
}

export async function copyContent(element) {
  const text = element.value ?? element.textContent;
  if (navigator.clipboard) {
    try {
      await navigator.clipboard.writeText(text);
      return true;
    } catch { /* The browser may still allow copying a selection. */ }
  }
  const previous = document.activeElement;
  // Use the snapshot even if live stats changed while clipboard permission was pending.
  const field = document.createElement("textarea");
  field.name = "clipboard-fallback";
  field.className = "clipboard-fallback";
  field.readOnly = true;
  field.value = text;
  (element.closest("dialog[open]") || document.body).append(field);
  field.select();
  try {
    return document.execCommand("copy");
  } catch {
    return false;
  } finally {
    field.remove();
    previous?.focus({ preventScroll: true });
  }
}

export function reportError(error) {
  const text = String(error?.message || error || "").trim()
    .replace(/([?&](?:code|password)=)[^&\s"'<>]+/gi, "$1[redacted]").slice(0, 2048);
  if (!text) return;
  if (!dialog.open) messages.clear();
  if (messages.has(text)) return;
  if (messages.size === 8) messages.delete(messages.keys().next().value);
  messages.set(text, new Date().toISOString());
  details.value = Array.from(messages, ([message, time]) => time + "\n" + message).join("\n\n");
  delete dialog.dataset.copy;
  if (!dialog.open) dialog.showModal();
}

copy.onclick = async () => {
  const value = details.value;
  const copied = await copyContent(details);
  if (!dialog.open || details.value !== value) return;
  dialog.dataset.copy = copied ? "done" : "manual";
  if (copied) flash(copy);
  else details.select();
};

window.addEventListener("unhandledrejection", (event) => reportError(event.reason));
window.addEventListener("error", (event) => {
  if (event.error && (!event.filename || event.filename.startsWith(location.origin + "/"))) reportError(event.error);
});
