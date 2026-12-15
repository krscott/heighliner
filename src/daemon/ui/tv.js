// The page belongs to the selected Node. Only the socket follows the TV.
export function tv(signal, check, replacePath) {
  const remote = document.querySelector(".tv-remote");
  if (!remote) return; // Direct HTTP with no local TVs offers ordinary links.

  const root = new URL("../", import.meta.url).pathname;
  const entry = remote.dataset.entry;
  const here = encodeURIComponent(document.documentElement.dataset.node);
  const menu = document.getElementById("tvs");
  const others = document.getElementById("other-tvs");
  const nodes = [...document.querySelectorAll("#nodes a[data-owner]")];
  const preference = entry ? "fleet-tv" : "tv";
  let saved;
  try {
    saved = localStorage.getItem(preference);
  } catch {
    // Storage may be disabled.
  }

  function markCurrent() {
    const choices = [...menu.querySelectorAll("a")];
    choices.find(link => link.pathname === location.pathname)?.setAttribute("aria-current", "page");
    return choices;
  }

  let loading = false;
  let first = false;
  let socketPath;
  let refused = false;
  const page = root + "tv/";
  menu.addEventListener("beforetoggle", async (event) => {
    if (event.newState !== "open" || loading) return;
    loading = true;
    others.textContent = "Asking the other Nodes…";
    try {
      const response = await fetch(others.dataset.src, { signal });
      if (!response.ok) throw new Error();
      others.innerHTML = await response.text();
      if (signal.aborted) return;
      // Discovery runs on the entry Node. Keep the page on the selected Node.
      if (entry) {
        for (const link of others.querySelectorAll("a")) {
          link.pathname = root + link.pathname.slice(1);
        }
      }
      const choices = markCurrent();
      if (first && choices.length === 1 && menu.matches(":popover-open")) {
        menu.hidePopover();
        selectFleet(choices[0].pathname.slice(page.length));
      } else if (!choices.length) {
        others.append("No TVs available. Check the Nodes or declare a TV in the configuration.");
      }
    } catch {
      others.textContent = "Couldn’t list other TVs. Reopen to retry.";
    } finally {
      loading = false;
      first = false;
    }
  });

  const NOTICE_MS = 5000;
  const said = remote.querySelector(".tv-state");
  const off = remote.querySelector(".tv-off");
  const pickers = [
    { id: "tv-apps", action: "app", items: "apps" },
    { id: "inputs", action: "input", items: "inputs" },
  ].map(({ id, action, items }) => {
    const popup = document.getElementById(id);
    const button = remote.querySelector(`[popovertarget="${id}"]`);
    const picker = { popup, button, action, items, choices: [] };
    // Keep the list still under a finger if another remote launches an app.
    popup.addEventListener("beforetoggle", (event) => {
      if (event.newState === "open") fillMenu(picker);
    });
    return picker;
  });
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
    note.textContent = text;
    clearTimeout(noticed);
    noticed = setTimeout(() => {
      note.textContent = "";
    }, NOTICE_MS);
  }

  function enableControls(state) {
    for (const { button, choices } of pickers) {
      button.disabled = !choices.length || (state !== "on" && state !== "off");
    }
    for (const control of remote.querySelectorAll("[data-power], [data-press], .typing")) {
      control.disabled = control.dataset.power === "on"
        ? state !== "off" && state !== "tls-failed"
        : state !== "on";
    }
  }

  // Shows how the daemon's connection to the TV stands.
  function showTv(tv) {
    if (tv.state !== "on") forget();
    for (const picker of pickers) {
      if (tv.state !== remote.dataset.tv) picker.popup.hidePopover();
      picker.choices = tv[picker.items] || [];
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
  }, { signal });
  window.addEventListener("resize", fit, { signal });

  function fillMenu({ popup, action, choices }) {
    popup.querySelector(".tv-choices").replaceChildren(
      ...choices.map((item) => {
        const button = document.createElement("button");
        button.type = "button";
        button.textContent = item.title ?? item.label;
        const unplugged = item.connected === false;
        button.title = unplugged ? `${item.id}, with nothing plugged in` : item.id;
        button.classList.toggle("unplugged", unplugged);
        button.addEventListener("click", () => {
          popup.hidePopover();
          send({ action, id: item.id });
        });
        return button;
      }),
    );
  }

  function unavailable() {
    said.textContent = "TV unavailable. Check its Node or choose another TV.";
    if (!refused) menu.showPopover();
    refused = true;
  }

  function connect() {
    clearTimeout(retry);
    if (!socketPath || socket || document.hidden) {
      return;
    }
    const url = new URL(socketPath, location.href);
    url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
    const opened = new WebSocket(url);
    socket = opened;
    let connected = false;
    opened.addEventListener("open", () => {
      connected = true;
      refused = false;
      // What was typed while disconnected never arrived.
      forget();
      show("connected", "Connected");
    }, { signal });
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
    }, { signal });
    opened.addEventListener("close", () => {
      if (socket !== opened) {
        return;
      }
      socket = null;
      showTv({ state: "connecting" });
      show("lost", "Disconnected; trying again");
      retry = setTimeout(connect, RETRY_MS);
      if (!connected && !entry) check();
      if (!connected && entry) unavailable();
    }, { signal });
  }

  signal.addEventListener("abort", () => {
    clearTimeout(retry);
    clearTimeout(noticed);
    socket?.close();
  });

  // A hidden page closes its connection, so the daemon can let go of the
  // TV while the phone sleeps, and connects again when it is shown.
  document.addEventListener("visibilitychange", () => {
    if (!socketPath) return;
    if (document.hidden) {
      const closing = socket;
      socket = null;
      showTv({ state: "connecting" });
      closing?.close();
    } else {
      show("connecting", "Connecting");
      connect();
    }
  }, { signal });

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
  }, { signal });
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

  function select(path, key, label, socketUrl) {
    if (!replacePath(path)) return false;
    socketPath = socketUrl;
    try {
      localStorage.setItem(preference, key);
    } catch {
      // The remote works without a preference.
    }
    markCurrent();
    remote.querySelector(".tv-picker span").textContent = label;
    document.title = label + " · " + document.title;
    show("connecting", "Connecting");
    connect();
    return true;
  }

  function selectFleet(key) {
    // Storage and bookmarks supply an encoded Node ID and TV name.
    // Neither may change the socket's origin or escape its path segment.
    const [owner, name, extra] = key.split("/");
    if (!/^(?:[a-zA-Z0-9_.~-]|%[0-9a-fA-F]{2})+$/.test(owner) ||
        /^(?:\.|%2e){1,2}$/i.test(owner) || extra !== undefined ||
        !name || !/^[a-z0-9][a-z0-9._-]*$/.test(name)) {
      unavailable();
      return;
    }
    const base = owner === entry ? "/" : "/via/" + owner + "/";
    const node = nodes.find(link => link.dataset.owner === owner);
    const label = owner === here ? name : name + " · " + (node?.textContent.trim() || owner);
    if (!select(page + key, key, label, base + "ui/tv/" + name)) return;

    for (const link of nodes) link.pathname += "/" + key;
    const direct = document.getElementById("direct");
    if (direct?.protocol === "https:") direct.pathname = "/tv/" + key;
    else if (direct && owner === here) direct.pathname = "/tv/" + name;
  }

  showTv({ state: "connecting" });
  if (!entry) {
    const local = [...menu.querySelectorAll("a[data-socket]")];
    const link = menu.querySelector("[aria-current]") ||
      local.find(link => link.href === saved) || local[0];
    select(link.pathname, link.href, link.textContent, link.dataset.socket);
    return;
  }

  // Legacy /tv/name bookmarks refer to a TV on the selected Node.
  const requested = location.pathname.slice(page.length);
  const key = requested && !requested.includes("/") ? here + "/" + requested : requested || saved;
  if (key) {
    selectFleet(key);
  } else {
    first = true;
    said.textContent = "Choose a TV";
    menu.showPopover();
  }
}
