// The current Node's audio session can appear or disappear after login.
(() => {
  const button = document.getElementById("audio-button");
  const menu = document.getElementById("audio");
  const error = menu.querySelector(".failed");
  const open = () => menu.matches(":popover-open");
  let timer;
  const edits = [];
  let reading;

  function controls(field) {
    const { kind } = field.dataset;
    const select = field.querySelector("select");
    const range = field.querySelector("input");
    const level = field.querySelector("output");
    const mute = field.querySelector("button");
    let current;
    for (const control of [select, range]) {
      control.addEventListener("wheel", (event) => event.preventDefault(), { passive: false });
    }
    select.addEventListener("change", () => {
      // The level and mute still belong to the previous default until refresh.
      range.disabled = true;
      mute.disabled = true;
      save({ action: "select", kind, name: select.value });
    });
    range.addEventListener("input", () => { level.value = range.value + "%"; });
    range.addEventListener("change", () => save({
      action: "volume", kind, device: current.name, percent: range.valueAsNumber,
    }));
    mute.addEventListener("click", () => {
      // Keep focus, but don't claim the microphone is muted before confirmation.
      if (mute.ariaDisabled === "true") return;
      mute.ariaDisabled = "true";
      mute.textContent = current.muted ? "Unmuting…" : "Muting…";
      mute.setAttribute("aria-label", mute.textContent + " " + kind);
      save({ action: "mute", kind, device: current.name, muted: !current.muted });
    });

    return (devices) => {
      const choices = devices.filter((d) => d.kind === kind);
      current = choices.find((d) => d.selected);
      // Leave the native picker alone while the same devices are available.
      const options = choices.map((d) => [d.description, d.name]);
      if (!current) options.unshift([choices.length ? "Choose a device" : "None available", ""]);
      if (options.length !== select.length || options.some(([label, name], i) =>
        select[i].text !== label || select[i].value !== name)) {
        select.replaceChildren(...options.map(([label, name]) => new Option(label, name)));
      }
      select.value = current?.name ?? "";
      select.disabled = !choices.length;
      select.title = select.value;
      if (!current) select[0].disabled = true;
      range.disabled = current?.volume == null;
      range.value = current?.volume ?? 0;
      level.value = range.disabled ? "—" : current.volume + "%";
      mute.removeAttribute("aria-disabled");
      mute.disabled = current?.muted == null;
      mute.textContent = current?.muted ? "Unmute" : "Mute";
      mute.setAttribute("aria-label", mute.textContent + " " + kind);
      return current;
    };
  }

  const output = controls(menu.querySelector('[data-kind="output"]'));
  const input = controls(menu.querySelector('[data-kind="input"]'));

  function show(devices) {
    const speaker = output(devices);
    const mic = input(devices);
    const silent = !speaker || speaker.muted || speaker.volume === 0;
    button.querySelector(".silent").hidden = !silent;
    button.querySelector(".low").hidden = silent || speaker.volume > 50;
    button.querySelector(".high").hidden = silent || speaker.volume <= 50;
    button.querySelector(".mic").hidden = !mic?.muted;
    const name = speaker?.description ?? "Audio";
    const level = speaker?.volume == null ? "" : speaker.volume + "%";
    button.querySelector(".name").textContent = name;
    button.querySelector(".level").textContent = level;
    button.title = ["Audio", speaker?.description, level, speaker?.muted && "Output muted",
      mic?.muted && "Microphone muted"].filter(Boolean).join(" · ");
    button.setAttribute("aria-label", button.title);
    button.hidden = !devices.length && !open();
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
          method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(edits[0]),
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
})();
