// A TV's remote: sends its buttons, power, input switches and typing to
// this Node's daemon over a WebSocket, as actions like the API's, and shows
// how the daemon's connection to the TV stands, which the daemon says
// whenever it changes.
"use strict";
(() => {
  // Only follow links supplied by this Node, even if storage is stale.
  const remote = document.querySelector(".tv-remote");
  let saved;
  try {
    saved = localStorage.getItem("tv");
  } catch {
    // Storage may be disabled.
  }
  function remember(link) {
    try {
      localStorage.setItem("tv", link.href);
    } catch {
      // The remote works without a preference.
    }
  }
  if (!remote) {
    const links = [...document.querySelectorAll("#available-tvs a")];
    const chosen = links.length === 1 ? links[0] : links.find(link => link.href === saved);
    if (chosen && location.hash !== "#available-tvs") {
      const host = document.querySelector(".host span").textContent;
      location.replace(chosen.href + "#switched-from=" + encodeURIComponent(host));
    }
    for (const link of links) {
      link.addEventListener("click", () => remember(link));
    }
    return;
  }

  const NOTICE_MS = 5000;

  const menu = document.getElementById("tvs");
  const local = [...menu.querySelectorAll("a[data-socket]")];
  const selected = menu.querySelector("[aria-current]") ||
    local.find(link => link.href === saved) || local[0];
  selected.setAttribute("aria-current", "page");
  remote.querySelector(".tv-picker span").textContent = selected.textContent;
  document.title = selected.textContent + " · " + document.title;
  // Consume the automatic switch once, keeping bookmarks and reloads quiet.
  const from = new URLSearchParams(location.hash.slice(1)).get("switched-from");
  if (location.pathname !== selected.pathname || from) {
    history.replaceState(null, "", selected.pathname);
  }
  const switched = document.getElementById("node-switch");
  if (from) {
    switched.querySelector("strong").textContent = from;
    switched.hidden = false;
    const dismiss = () => switched.remove();
    switched.addEventListener("click", dismiss);
    window.addEventListener("pagehide", dismiss, { once: true });
    setTimeout(dismiss, NOTICE_MS);
  }
  remember(selected);

  const others = document.getElementById("other-tvs");
  let loading = false;
  menu.addEventListener("beforetoggle", async (event) => {
    if (event.newState !== "open" || loading) {
      return;
    }
    loading = true;
    others.textContent = "Asking the other Nodes…";
    try {
      const response = await fetch(others.dataset.src);
      if (!response.ok) {
        throw new Error();
      }
      others.innerHTML = await response.text();
    } catch {
      others.textContent = "Couldn’t list other TVs. Reopen to retry.";
    } finally {
      loading = false;
    }
  });

  const said = remote.querySelector(".tv-state");
  const off = remote.querySelector(".tv-off");
  const inputPicker = remote.querySelector('[popovertarget="inputs"]');
  const inputs = document.getElementById("inputs");
  const inputList = inputs.querySelector(".input-list");
  const typing = remote.querySelector(".typing");
  const power = remote.querySelectorAll("[data-power]");
  const note = document.querySelector(".bar-note");

  // How long a connection waits before trying again.
  const RETRY_MS = 1000;
  // The most text one message may type, as the daemon allows.
  const MAX_TEXT = Number(remote.dataset.maxText);

  let socket = null;
  let retry = null;

  // Has the bar show the page's connection's `state`, which `text` says.
  function show(state, text) {
    document.dispatchEvent(new CustomEvent("connection", { detail: { state, text } }));
  }

  let noticed = null;

  function notice(text) {
    switched.remove();
    note.textContent = text;
    clearTimeout(noticed);
    noticed = setTimeout(() => {
      note.textContent = "";
    }, NOTICE_MS);
  }

  function enableControls(state) {
    inputPicker.disabled = state !== "on" || !inputList.childElementCount;
    for (const control of remote.querySelectorAll("[data-power], [data-press], .typing")) {
      control.disabled = control.dataset.power === "on"
        ? state !== "off" && state !== "tls-failed"
        : state !== "on";
    }
  }

  // Shows how the daemon's connection to the TV stands.
  function showTv(tv) {
    // The input list and typed text belong to the live connection.
    if (tv.state !== "on") {
      inputs.hidePopover();
      inputList.replaceChildren();
      forget();
    }
    remote.dataset.tv = tv.state;
    off.hidden = tv.state !== "off";
    if (off.hidden) {
      off.open = false;
    }
    for (const button of power) {
      button.setAttribute("aria-pressed", String(button.dataset.power === tv.state));
    }
    switch (tv.state) {
      case "waking":
        said.textContent = "Turning on…";
        break;
      case "connecting":
        said.textContent = "Connecting to the TV…";
        break;
      case "pairing":
        said.textContent = "Accept the prompt on the TV to let heighliner control it.";
        break;
      case "on":
        said.textContent = "TV connected";
        fillInputs(tv.inputs);
        break;
      case "tls-failed":
        said.textContent = tv.why;
        break;
      case "off":
        said.textContent = "";
        off.querySelector("div").textContent = tv.why;
        break;
    }
    enableControls(tv.state);
    said.title = said.textContent;
    fit();
  }

  // A status cut short opens in full when tapped, and closes when tapped
  // again or anything else is; it closes too when it changes.
  function fit() {
    said.classList.remove("open");
    said.classList.toggle("cut", said.scrollHeight > said.clientHeight);
  }

  said.addEventListener("click", () => {
    if (said.classList.contains("cut")) {
      said.classList.toggle("open");
    }
  });
  document.addEventListener("click", (event) => {
    if (!off.contains(event.target)) {
      off.open = false;
    }
    if (!said.contains(event.target)) {
      said.classList.remove("open");
    }
  });
  window.addEventListener("resize", fit);

  function fillInputs(list) {
    inputList.replaceChildren(
      ...list.map((input) => {
        const button = document.createElement("button");
        button.type = "button";
        button.textContent = input.label;
        button.title = input.connected ? input.id : `${input.id}, with nothing plugged in`;
        button.classList.toggle("unplugged", !input.connected);
        button.addEventListener("click", () => {
          inputs.hidePopover();
          send({ action: "input", id: input.id });
        });
        return button;
      }),
    );
  }

  function connect() {
    clearTimeout(retry);
    if (socket || document.hidden) {
      return;
    }
    const url = new URL(selected.dataset.socket, location.href);
    url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
    const opened = new WebSocket(url);
    socket = opened;
    let connected = false;
    opened.addEventListener("open", () => {
      connected = true;
      // What was typed while disconnected never arrived.
      forget();
      show("connected", "Connected");
    });
    opened.addEventListener("message", (event) => {
      if (socket !== opened) {
        return;
      }
      try {
        const answer = JSON.parse(event.data);
        if (answer.refused) {
          // The refused action may have been typing, which the TV's field
          // then lacks, so this one starts afresh.
          forget();
          enableControls(remote.dataset.tv);
          notice(`Refused: ${answer.refused}`);
        } else if (answer.state) {
          showTv(answer);
        }
      } catch {
        // Not an answer this page knows.
      }
    });
    opened.addEventListener("close", () => {
      if (socket !== opened) {
        return;
      }
      socket = null;
      showTv({ state: "connecting" });
      show("lost", "Disconnected; trying again");
      retry = setTimeout(connect, RETRY_MS);
      // Refused outright, as when the TV is no longer declared, the page
      // may say why instead.
      if (!connected) {
        reloadIfChanged();
      }
    });
  }

  // Whether the page is being checked, one check at a time.
  let checking = false;

  // Loads the page afresh if it is now another kind, such as one saying
  // this Node no longer declares the TV.
  async function reloadIfChanged() {
    if (checking) {
      return;
    }
    checking = true;
    try {
      const response = await fetch(location.href);
      const page = new DOMParser().parseFromString(await response.text(), "text/html");
      if (page.body.dataset.kind !== document.body.dataset.kind) {
        location.reload();
      }
    } catch {
      // The daemon can't be reached; it is checked at the next refusal.
    } finally {
      checking = false;
    }
  }

  // A hidden page closes its connection, so the daemon can let go of the
  // TV while the phone sleeps, and connects again when it is shown.
  document.addEventListener("visibilitychange", () => {
    if (document.hidden) {
      const closing = socket;
      socket = null;
      showTv({ state: "connecting" });
      closing?.close();
    } else {
      show("connecting", "Connecting");
      connect();
    }
  });

  function send(action) {
    if (socket?.readyState === WebSocket.OPEN) {
      socket.send(JSON.stringify(action));
    } else {
      forget();
      notice("Not connected to this Node's daemon.");
    }
  }

  for (const button of remote.querySelectorAll("[data-press]")) {
    // Pressing a button keeps the phone's keyboard as it is.
    button.addEventListener("pointerdown", (event) => event.preventDefault());
    button.addEventListener("click", () => send({ action: "press", buttons: [button.dataset.press] }));
  }

  // The keyboard's arrows and Enter press the remote's, unless something
  // focused takes them, such as the text field, or a button Enter presses.
  const KEYS = { ArrowUp: "up", ArrowDown: "down", ArrowLeft: "left", ArrowRight: "right", Enter: "ok" };
  document.addEventListener("keydown", (event) => {
    const pressed = KEYS[event.key];
    if (
      remote.dataset.tv !== "on" ||
      !pressed ||
      document.querySelector(".menu:popover-open") ||
      event.altKey ||
      event.ctrlKey ||
      event.metaKey ||
      event.shiftKey ||
      event.isComposing ||
      event.target.closest("input, textarea, select, button, a, [contenteditable]")
    ) {
      return;
    }
    // Rather than scroll the page.
    event.preventDefault();
    send({ action: "press", buttons: [pressed] });
  });
  for (const button of power) {
    button.addEventListener("click", () => {
      // Block a second tap before the Node reports the wake attempt.
      if (button.dataset.power === "on") {
        button.disabled = true;
      }
      send({ action: button.dataset.power });
    });
  }

  // The field mirrors the TV's: each change is sent as characters to
  // delete back to where the two differ, then the text to type from there.
  let typed = [];

  function forget() {
    typing.value = "";
    typed = [];
  }

  typing.addEventListener("input", () => {
    const chars = Array.from(typing.value);
    let same = 0;
    while (same < chars.length && same < typed.length && chars[same] === typed[same]) {
      same += 1;
    }
    if (chars.length - same > MAX_TEXT) {
      // Nothing was sent, so the field goes back to what the TV has.
      typing.value = typed.join("");
      notice(`Can't type more than ${MAX_TEXT} characters at once.`);
      return;
    }
    const erase = typed.length - same;
    const text = chars.slice(same).join("");
    typed = chars;
    if (erase > 0 || text.length > 0) {
      send({ action: "text", delete: erase, text });
    }
  });

  typing.addEventListener("keydown", (event) => {
    // Keys that pick from an input method's candidates are its own.
    if (event.isComposing) {
      return;
    }
    if (event.key === "Enter") {
      // The TV's field is done with, so this one starts afresh.
      event.preventDefault();
      send({ action: "text", enter: true });
      forget();
    } else if (event.key === "Backspace" && typing.value === "") {
      // An empty field has nothing to delete, so Backspace makes no input.
      event.preventDefault();
      send({ action: "text", delete: 1 });
    }
  });

  showTv({ state: "connecting" });
  show("connecting", "Connecting");
  connect();
})();
