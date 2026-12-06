// The bar atop every page: the connection's state, which the page's own
// script tells it in a "connection" event, Fullscreen, the Apps sidebar,
// whose alerts are counted each time it opens, and the Peripherals menu,
// which connects a Peripheral paired with this Node to it. On a live page,
// the page's script fetches it again, and the bar takes its own part.
"use strict";
(() => {
  const connection = document.querySelector(".bar .connection");
  // The state's label, which the title, `text`, says more of.
  const labels = { connecting: "Connecting", connected: "Connected", lost: "Lost" };
  document.addEventListener("connection", (event) => {
    const { state, text } = event.detail;
    connection.hidden = false;
    connection.dataset.state = state;
    connection.title = text;
    connection.setAttribute("aria-label", text);
    connection.querySelector(".label").textContent = labels[state];
  });

  // Takes the bar's Back, which keeps focus, its menu of Nodes, unless
  // that is open, and its Peripherals connected from `page`, this page
  // fetched again. A page's Back never turns into Apps, nor Apps into Back.
  function swapBar(page) {
    const up = document.getElementById("up");
    const href = page.getElementById("up")?.getAttribute("href");
    if (href && href !== up.getAttribute("href")) {
      up.setAttribute("href", href);
    }
    const nodes = document.getElementById("nodes");
    const next = page.getElementById("nodes");
    if (next && next.innerHTML !== nodes.innerHTML && !nodes.matches(":popover-open")) {
      nodes.innerHTML = next.innerHTML;
    }
    const button = document.getElementById("peripherals-button");
    const connected = page.getElementById("peripherals-button");
    if (connected) {
      button.title = connected.title;
      button.querySelector(".label").innerHTML = connected.querySelector(".label").innerHTML;
    }
  }

  document.addEventListener("refetched", (event) => swapBar(event.detail));

  const fullscreen = document.querySelector(".fullscreen");
  if (document.fullscreenEnabled) {
    fullscreen.hidden = false;
    fullscreen.addEventListener("click", () => {
      if (document.fullscreenElement) {
        document.exitFullscreen();
      } else {
        document.documentElement.requestFullscreen();
      }
    });
    document.addEventListener("fullscreenchange", () => {
      fullscreen.setAttribute("aria-pressed", String(document.fullscreenElement !== null));
    });
  }

  // The Apps sidebar, which shows its apps without their alerts until the
  // fetch counts them. Each link takes its count in place, so one being
  // tapped or focused stays as it is.
  const apps = document.querySelector("#apps");
  let appFetches = 0;
  apps?.addEventListener("beforetoggle", async (event) => {
    if (event.newState !== "open") {
      return;
    }
    const fetched = ++appFetches;
    try {
      const response = await fetch(apps.dataset.src);
      const text = await response.text();
      if (response.ok && fetched === appFetches) {
        const counted = new DOMParser().parseFromString(text, "text/html");
        for (const next of counted.querySelectorAll("a[href]")) {
          const href = CSS.escape(next.getAttribute("href"));
          const link = apps.querySelector(`a[href="${href}"]`);
          if (link) {
            if (link.innerHTML !== next.innerHTML) {
              link.innerHTML = next.innerHTML;
            }
            const label = next.getAttribute("aria-label");
            if (label) {
              link.setAttribute("aria-label", label);
            } else {
              link.removeAttribute("aria-label");
            }
          }
        }
      }
    } catch {
      // It still leads to each app.
    }
  });

  // The Peripherals menu, fetched afresh each time it opens. Connecting one
  // posts its form in the background, so the page stays as it is, then
  // fetches the menu again, or on its next open if it's closed by then.
  const peripherals = document.querySelector("#peripherals");
  // Only the latest fetch fills the menu.
  let fetches = 0;
  // What went wrong connecting a Peripheral, shown atop the menu until it
  // closes having shown it.
  let failed = null;
  // Whether a Connect is under way.
  let connecting = false;

  function paragraph(className, text) {
    const said = document.createElement("p");
    said.className = className;
    said.textContent = text;
    return said;
  }

  // What the daemon's page, or plain text, in `text` says went wrong.
  function trouble(text) {
    const page = new DOMParser().parseFromString(text, "text/html");
    const heading = page.querySelector("main h1")?.textContent.trim();
    const details = [...page.querySelectorAll("main .callout, main li")]
      .map((element) => element.textContent.trim())
      .join(" ");
    return [heading, details].filter(Boolean).join(": ") || page.body.textContent.trim();
  }

  // Fills the menu with this Node's Peripherals, under what went wrong
  // connecting one, if anything did. The menu covers the bar's notices.
  async function list() {
    const fetched = ++fetches;
    let shown;
    try {
      const response = await fetch(peripherals.dataset.src);
      const text = await response.text();
      shown = response.ok ? text : null;
    } catch {
      shown = null;
    }
    if (fetched !== fetches) {
      return;
    }
    if (shown === null) {
      peripherals.replaceChildren(paragraph("note", "Couldn't list this Node's Peripherals."));
    } else {
      peripherals.innerHTML = shown;
    }
    if (failed !== null) {
      peripherals.prepend(paragraph("callout failed", failed));
    }
  }

  // Before the menu changes, so a close sees what was on show. A Connect
  // under way leaves its menu as it is, and fetches it once done if open.
  peripherals.addEventListener("beforetoggle", (event) => {
    if (event.newState === "closed") {
      if (peripherals.querySelector(".failed")) {
        failed = null;
      }
    } else if (!connecting) {
      peripherals.replaceChildren(paragraph("note", "Asking the Nodes…"));
      list();
    }
  });

  peripherals.addEventListener("submit", async (event) => {
    event.preventDefault();
    const form = event.target;
    for (const button of peripherals.querySelectorAll("button")) {
      button.disabled = true;
    }
    form.querySelector("button").textContent = "Connecting…";
    // Its field named action hides the form's own.
    const action = form.getAttribute("action");
    const body = new URLSearchParams(new FormData(form));
    // Done, the daemon sends the browser back to a page; otherwise its page
    // says what went wrong.
    failed = null;
    peripherals.querySelector(".failed")?.remove();
    connecting = true;
    try {
      const response = await fetch(action, { method: "POST", body, redirect: "manual" });
      if (response.type !== "opaqueredirect") {
        failed = trouble(await response.text()) || `The daemon answered ${response.status}.`;
      }
    } catch {
      failed = "Couldn't reach this Node's daemon.";
    }
    connecting = false;
    // A closed menu is fetched when it next opens.
    if (peripherals.matches(":popover-open")) {
      list();
    }
    // The bar names the Peripherals connected now. A live page takes them
    // when it next updates; fetching a form's outcome again would ask for
    // its action.
    if (failed === null && document.body.dataset.kind === "controls") {
      try {
        const response = await fetch(location.href);
        if (response.ok) {
          swapBar(new DOMParser().parseFromString(await response.text(), "text/html"));
        }
      } catch {
        // The bar shows them on the page's next load.
      }
    }
  });

})();
