// The current Node's audio session can appear or disappear after login.
// Restore only the icon before first paint. Device names, controls and the
// desktop session always come from this page's own request.
try {
  const icon = sessionStorage.getItem("audio-icon");
  if (["silent", "low", "high"].includes(icon)) document.documentElement.dataset.audio = icon;
} catch {
  // Storage may be disabled.
}

document.addEventListener("readystatechange", () => {
  const button = document.getElementById("audio-button");
  const menu = document.getElementById("audio");
  const error = menu.querySelector(".failed");
  const open = () => menu.matches(":popover-open");
  let timer;
  const edits = [];
  let reading;
  let session;

  function controls(field) {
    const { kind } = field.dataset;
    const list = field.querySelector("ul");
    const empty = field.querySelector(".note");
    const range = field.querySelector("input");
    const level = field.querySelector("output");
    const mute = field.querySelector(".controls button");
    let current;
    function labelMute(action) {
      mute.title = action + " " + kind;
      mute.setAttribute("aria-label", mute.title);
    }
    range.addEventListener("wheel", (event) => event.preventDefault(), { passive: false });
    list.addEventListener("click", (event) => {
      const choice = event.target.closest("button");
      if (!choice || choice.ariaDisabled === "true") return;
      // The level and mute still belong to the previous default until refresh.
      range.disabled = true;
      mute.disabled = true;
      choice.ariaDisabled = "true";
      choice.textContent = "Selecting…";
      save({ action: "select", kind, name: choice.value });
    });
    range.addEventListener("input", () => { level.value = range.value + "%"; });
    range.addEventListener("change", () => save({
      action: "volume", kind, device: current.name, percent: range.valueAsNumber,
    }));
    mute.addEventListener("click", () => {
      // Keep focus, but don't claim the microphone is muted before confirmation.
      if (mute.ariaDisabled === "true") return;
      mute.ariaDisabled = "true";
      labelMute(current.muted ? "Unmuting" : "Muting");
      save({ action: "mute", kind, device: current.name, muted: !current.muted });
    });

    return (devices) => {
      const choices = devices.filter((d) => d.kind === kind);
      current = choices.find((d) => d.selected);
      empty.hidden = choices.length > 0;
      // Keep focus across polls, but never retarget a focused button.
      if (list.children.length !== choices.length ||
          choices.some((d, i) => list.children[i].lastElementChild.value !== d.name)) {
        list.replaceChildren(...choices.map((device) => {
          const row = document.createElement("li");
          const choice = document.createElement("button");
          choice.type = "button";
          choice.value = device.name;
          row.append(document.createElement("span"), choice);
          return row;
        }));
      }
      choices.forEach((device, i) => {
        const [name, choice] = list.children[i].children;
        name.textContent = device.description;
        name.title = device.name;
        choice.ariaDisabled = String(device.selected);
        choice.className = device.selected ? "badge good" : "";
        choice.textContent = device.selected ? "selected" : "Select";
        choice.setAttribute("aria-label", choice.textContent + " " + device.description);
      });
      range.disabled = current?.volume == null;
      range.value = current?.volume ?? 0;
      level.value = range.disabled ? "—" : current.volume + "%";
      mute.removeAttribute("aria-disabled");
      mute.disabled = current?.muted == null;
      mute.toggleAttribute("data-muted", current?.muted === true);
      labelMute(current?.muted ? "Unmute" : "Mute");
      return current;
    };
  }

  const output = controls(menu.querySelector('[data-kind="output"]'));
  const input = controls(menu.querySelector('[data-kind="input"]'));

  function show(devices) {
    button.disabled = false;
    const speaker = output(devices);
    const mic = input(devices);
    const silent = !speaker || speaker.muted || speaker.volume === 0;
    const icon = silent ? "silent" : speaker.volume > 50 ? "high" : "low";
    const root = document.documentElement;
    if (devices.length || open()) root.dataset.audio = icon;
    else delete root.dataset.audio;
    try {
      if (devices.length) sessionStorage.setItem("audio-icon", icon);
      else sessionStorage.removeItem("audio-icon");
    } catch {
      // Live updates work without storage.
    }
    const level = speaker?.volume == null ? "" : speaker.volume + "%";
    button.title = ["Audio", speaker?.description, level, speaker?.muted && "Output muted",
      mic?.muted && "Microphone muted"].filter(Boolean).join(" · ");
    button.setAttribute("aria-label", button.title);
  }

  async function refresh() {
    clearTimeout(timer);
    if (edits.length || document.hidden) return;
    reading?.abort();
    const controller = reading = new AbortController();
    try {
      const response = await fetch(menu.dataset.src, { signal: controller.signal, cache: "no-store" });
      const data = await response.json();
      if (controller.signal.aborted || menu.querySelector("input:active")) return;
      if (!response.ok) throw Error(data.error);
      session = response.headers.get("X-Heighliner-Session");
      if (!session) throw Error("Missing desktop session. Reload this page.");
      show(data);
    } catch (e) {
      if (controller.signal.aborted) return;
      show([]);
      if (open()) error.textContent = e.message;
    } finally {
      if (!controller.signal.aborted) timer = setTimeout(refresh, open() ? 1500 : 10000);
    }
  }

  async function save(action) {
    // Keep keyboard focus and apply repeated arrow presses in order.
    const last = edits.at(-1);
    if (edits.length > 1 && action.action === "volume" &&
        last.action === "volume" && last.kind === action.kind) {
      last.percent = action.percent;
      return;
    }
    edits.push(action);
    if (edits.length > 1) return;
    reading?.abort();
    error.textContent = "";
    while (edits.length) {
      try {
        const response = await fetch(menu.dataset.src, {
          method: "POST",
          headers: { "Content-Type": "application/json", "X-Heighliner-Session": session },
          body: JSON.stringify(edits[0]),
        });
        if (!response.ok) {
          const reason = await response.json().catch(() => null);
          throw Error(reason?.error ?? `Audio change failed (HTTP ${response.status}).`);
        }
      } catch (e) {
        error.textContent = e.message;
      }
      edits.shift();
    }
    refresh();
  }

  menu.addEventListener("toggle", () => {
    if (open()) error.textContent = "";
    refresh();
  });
  document.addEventListener("visibilitychange", refresh);
  refresh();
}, { once: true });
