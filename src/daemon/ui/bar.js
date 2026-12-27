// The bar atop every page: the connection's state, which the page's own
// script tells it in a "connection" event, Fullscreen, and the Peripherals
// menu, which connects a Peripheral paired with this Node to it; and the
// Apps sidebar, whose alerts are counted each time it opens, or, where a
// wide screen keeps it open, as the page loads or the screen widens. On a
// live page, the page's script fetches the page again, and the bar takes
// its own part.
export function bar(signal) {
  if (typeof audio === "function") audio(signal);
  const apps = document.querySelector("#apps");

  // Keep wheel input from changing volume or a focused number field or
  // choice.
  function preventWheel(event) {
    if (event.target.matches(':focus, [type="range"]')) event.preventDefault();
  }
  function protectFields() {
    for (const field of document.querySelectorAll('input[type="range"], input[type="number"], select')) {
      field.addEventListener("wheel", preventWheel, { passive: false });
    }
  }
  protectFields();
  document.addEventListener("refetched", protectFields, { signal });

  const connection = document.querySelector(".bar .connection");
  document.addEventListener("connection", (event) => {
    const { state, text } = event.detail;
    connection.hidden = false;
    connection.dataset.state = state;
    connection.title = text;
    connection.setAttribute("aria-label", text);
  }, { signal });

  // Has the Peripherals button name what `from`, a copy of it or the
  // menu's note of it, names: the Peripherals connected to this Node.
  const peripheralsButton = document.getElementById("peripherals-button");
  function nameConnected(from) {
    peripheralsButton.title = from.title;
    peripheralsButton.toggleAttribute("data-unavailable", from.hasAttribute("data-unavailable"));
  }

  // Takes the bar's Back, which keeps focus, its menu of Nodes, unless
  // that is open, and its Peripherals connected from `page`, this page
  // fetched again.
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
    const connected = page.getElementById("peripherals-button");
    if (connected) {
      nameConnected(connected);
    }
    swapNodeMenus(page);
  }

  // Takes each Node's Apps and links from `page`, this page or the sidebar
  // fetched again, unless one is focused, or may be about to be tapped.
  function swapNodeMenus(page) {
    const shown = apps.querySelector(".node-menus");
    const next = page.querySelector("#apps .node-menus, body > .node-menus");
    if (next && next.innerHTML !== shown.innerHTML && !shown.matches(":focus-within, :active")) {
      shown.innerHTML = next.innerHTML;
    }
  }

  document.addEventListener("refetched", (event) => swapBar(event.detail), { signal });

  const fullscreen = document.querySelector(".fullscreen");
  if (document.fullscreenEnabled) {
    fullscreen.disabled = false;
    fullscreen.setAttribute("aria-pressed", String(!!document.fullscreenElement));
    fullscreen.addEventListener("click", () => {
      if (document.fullscreenElement) {
        document.exitFullscreen();
      } else {
        document.documentElement.requestFullscreen();
      }
    });
    document.addEventListener("fullscreenchange", () => {
      fullscreen.setAttribute("aria-pressed", String(document.fullscreenElement !== null));
    }, { signal });
  }

  // The Apps sidebar, which shows its sections without their alerts until a
  // fetch counts them: each time it opens, or, kept open beside the page on
  // a wide screen, as the page loads or the screen widens. Each link takes
  // its count in place, so one being tapped or focused stays as it is.
  let appFetches = 0;
  async function countAlerts() {
    const fetched = ++appFetches;
    try {
      const response = await fetch(apps.dataset.src, { signal });
      const text = await response.text();
      if (response.ok && fetched === appFetches) {
        const counted = new DOMParser().parseFromString(text, "text/html");
        // A live page follows changes itself, perhaps to newer ones.
        if (document.body.dataset.kind !== "live") swapNodeMenus(counted);
        for (const next of counted.querySelectorAll(".sections a")) {
          const href = CSS.escape(next.getAttribute("href"));
          const link = apps.querySelector(`.sections a[href="${href}"]`);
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
      // It still leads to each section and App.
    }
  }
  apps.addEventListener("beforetoggle", (event) => {
    if (event.newState === "open") {
      countAlerts();
    }
  });
  // As wide as style.css keeps the sidebar open from. Opened by Apps before
  // the screen widened, it would stay over the page, dimming it.
  const kept = matchMedia("(min-width: 64rem)");
  function keep() {
    if (kept.matches) {
      apps.hidePopover();
      countAlerts();
    }
  }
  keep();
  kept.addEventListener("change", keep, { signal });

  // The Peripherals menu, fetched afresh each time it opens. Connecting one
  // posts its form in the background, so the page stays as it is, then
  // fetches the menu again, open or not, which on a page without live
  // updates names the Peripherals connected on the bar.
  const peripherals = document.querySelector("#peripherals");
  const listBody = peripherals.querySelector(".peripheral-list");
  // Reopening during a refresh or Connect shares the work already under way.
  let busy = false;
  // Keep a Connect error until the menu closes having shown it.
  let failed = null;

  function start() {
    busy = true;
    for (const button of listBody.querySelectorAll("button")) {
      button.disabled = true;
    }
  }

  function paragraph(className, text) {
    const said = document.createElement("p");
    said.className = className;
    said.textContent = text;
    return said;
  }

  // Fills the menu with this Node's Peripherals, under what went wrong
  // connecting one, if anything did, and has the bar name the ones
  // connected as the menu just read them, on a page without live updates.
  // The menu covers the bar's notices.
  async function list() {
    let shown;
    try {
      const response = await fetch(peripherals.dataset.src, { signal });
      const text = await response.text();
      shown = response.ok ? text : null;
    } catch {
      shown = null;
    }
    if (signal.aborted) return;
    busy = false;
    if (shown === null) {
      listBody.replaceChildren(paragraph("note", "Couldn't list this Node's Peripherals."));
    } else {
      listBody.innerHTML = shown;
      // A live page's own updates name them, which a slow menu, one that
      // read them before waiting on the other Nodes, would undo.
      if (document.body.dataset.kind !== "live") {
        nameConnected(peripherals.querySelector("#connected-here"));
      }
    }
    if (failed !== null) {
      listBody.prepend(paragraph("callout failed", failed));
    }
  }

  // Keep the last list visible while refreshing, with Connect disabled
  // until we know which Peripherals are still paired and connected.
  peripherals.addEventListener("beforetoggle", (event) => {
    if (event.newState === "closed") {
      const error = peripherals.querySelector(".failed");
      if (error) {
        failed = null;
        error.remove();
      }
    } else if (!busy) {
      start();
      if (!peripherals.querySelector("#connected-here")) {
        listBody.replaceChildren(paragraph("note", "Asking the Nodes…"));
      }
      list();
    }
  });

  peripherals.addEventListener("submit", async (event) => {
    event.preventDefault();
    if (busy) {
      return;
    }
    start();
    const form = event.target;
    form.querySelector("button").textContent = "Connecting…";
    // Its field named action hides the form's own.
    const action = form.getAttribute("action");
    const body = new URLSearchParams(new FormData(form));
    // Done, the daemon sends the browser back to a page; otherwise its page
    // says what went wrong.
    failed = null;
    peripherals.querySelector(".failed")?.remove();
    try {
      const response = await fetch(action, { method: "POST", body, redirect: "manual" });
      if (response.type !== "opaqueredirect") {
        const page = new DOMParser().parseFromString(await response.text(), "text/html");
        failed = trouble(page) || `The daemon answered ${response.status}.`;
      }
    } catch {
      failed = "Couldn't reach this Node's daemon.";
    }
    // Even if closed by now, so the bar names what is connected on pages
    // without live updates, such as KB/M's, which learn it no other way.
    if (!signal.aborted) list();
  });
}

// What the daemon's page, or plain text, in `page` says went wrong.
export function trouble(page) {
  const heading = page.querySelector("main h1")?.textContent.trim();
  const details = [...page.querySelectorAll("main > .callout, main > ul > li")]
    .map((element) => element.textContent.trim())
    .join(" ");
  return [heading, details].filter(Boolean).join(": ") || page.body.textContent.trim();
}
