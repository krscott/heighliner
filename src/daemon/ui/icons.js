// Set the icon layout before first paint, without waiting for bar.js.
document.documentElement.toggleAttribute("data-fullscreen", document.fullscreenEnabled === true);
if (document.currentScript.hasAttribute("data-audio")) {
  try {
    const icon = sessionStorage.getItem("audio-icon:" + document.documentElement.dataset.node);
    if (["silent", "low", "high"].includes(icon)) document.documentElement.dataset.audio = icon;
  } catch {
    // Storage may be disabled.
  }
}
