// Small DOM helpers shared by every view.
import { relativeTime, utc } from "./core.js";

export const $ = (selector, root = document) => root.querySelector(selector);
export const $$ = (selector, root = document) => [
  ...root.querySelectorAll(selector),
];

// Everything interpolated into markup goes through this. Metric names, label
// values, batch IDs and payload previews all come from outside.
export const escape = (value) =>
  String(value ?? "").replace(
    /[&<>"']/g,
    (c) =>
      ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[
        c
      ],
  );

// An icon from the sprite in index.html. Decorative: the text beside it, or
// the control's label, carries the meaning.
export const icon = (name) =>
  `<svg class="icon" aria-hidden="true" focusable="false"><use href="#i-${name}"></use></svg>`;

export function toast(message) {
  const element = $("#toast");
  element.textContent = message;
  element.classList.add("visible");
  clearTimeout(toast.timer);
  toast.timer = setTimeout(() => element.classList.remove("visible"), 3200);
}

export function notice(target, text, error = false) {
  target.textContent = text;
  target.hidden = !text;
  target.classList.toggle("error", error);
}

export function openDialog(target) {
  const dialog = typeof target === "string" ? $(target) : target;
  if (!dialog.open) dialog.showModal();
}

export function download(name, content, type = "text/csv;charset=utf-8") {
  const url = URL.createObjectURL(new Blob([content], { type }));
  const link = document.createElement("a");
  link.href = url;
  link.download = name;
  link.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

// How long ago, with the exact instant in the tooltip and the machine-readable
// attribute. The text is refreshed by tickRelativeTimes as time passes.
export function timeAgo(ms) {
  if (!Number.isFinite(ms)) return "—";
  return `<time datetime="${new Date(ms).toISOString()}" data-relative="${ms}" title="${utc(ms)} UTC">${escape(relativeTime(ms))}</time>`;
}

// The exact instant, in UTC, written the same way everywhere.
export function timeExact(ms, options) {
  if (!Number.isFinite(ms)) return "—";
  return `<time datetime="${new Date(ms).toISOString()}">${utc(ms, options)} UTC</time>`;
}

export function tickRelativeTimes(root = document) {
  const now = Date.now();
  for (const element of $$("time[data-relative]", root))
    element.textContent = relativeTime(Number(element.dataset.relative), now);
}

// A small button that copies an identifier. One delegated listener serves
// every such button, including those rendered later.
export const copyButton = (value, what) =>
  `<button type="button" class="copy" data-copy="${escape(value)}" data-copy-what="${escape(what)}" aria-label="Copy ${escape(what)}">${icon("copy")}</button>`;

document.addEventListener("click", async (event) => {
  const button = event.target.closest?.("[data-copy]");
  if (!button) return;
  event.stopPropagation();
  try {
    await navigator.clipboard.writeText(button.dataset.copy);
    toast(`Copied ${button.dataset.copyWhat}.`);
  } catch {
    toast("Clipboard unavailable. Select the text and copy it instead.");
  }
});

setInterval(() => {
  if (!document.hidden) tickRelativeTimes();
}, 15000);
document.addEventListener("visibilitychange", () => {
  if (!document.hidden) tickRelativeTimes();
});
