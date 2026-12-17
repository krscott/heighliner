// Keep the fullscreen document and its history. Each server-rendered body
// owns its connections, timers and listeners until the next one takes over.
import { bar, trouble } from "./bar.js";
import { input } from "./input.js";
import { live } from "./live.js";
import { tv } from "./tv.js";

let active;
let pending;
const uncertain = "Couldn't confirm the result. Check the current state before trying again.";
let displayed;
let index = history.state?.index ?? 0;
const scroll = [];
if (!history.state) history.replaceState({ index }, "");

function start() {
  active = new AbortController();
  const { signal } = active;
  bar(signal);
  switch (document.body.dataset.kind) {
    case "live": live(signal, refresh); break;
    case "controls": input(signal, check); break;
    case "remote": tv(signal, check, replacePath); break;
  }

  function replacePath(path) {
    // Back may have moved to another entry while TV discovery was in flight.
    if (history.state?.index !== index) return false;
    history.replaceState(history.state, "", path);
    displayed = new URL(location.href);
    return true;
  }

  // A refused socket may mean the controls are no longer available.
  displayed = new URL(location.href);
  const url = displayed.href;
  let checking = false;
  async function check() {
    if (checking || pending) return;
    checking = true;
    try {
      const response = await fetch(url, { signal });
      const page = new DOMParser().parseFromString(await response.text(), "text/html");
      if (page.body.dataset.kind && page.body.dataset.kind !== document.body.dataset.kind) {
        refresh(page);
      }
    } catch {
      // Check again on the next refusal.
    } finally {
      checking = false;
    }
  }

  function refresh(page) {
    if (!signal.aborted && !pending) show(page, window.scrollY);
  }
}

function show(page, top) {
  active.abort();
  document.title = page.title;
  document.body.replaceWith(page.body);
  start();
  // Give keyboard and screen reader users a starting point in the new page.
  const main = document.querySelector("main");
  main.tabIndex = -1;
  main.setAttribute("aria-label", document.title);
  main.focus({ preventScroll: true });
  window.scrollTo(0, top);
}

function report(message) {
  document.querySelector(".navigation-error")?.remove();
  const notice = document.createElement("div");
  notice.className = "bar-note navigation-error";
  notice.setAttribute("role", "alert");
  const close = document.createElement("button");
  close.type = "button";
  close.textContent = "Dismiss";
  close.onclick = () => notice.remove();
  notice.append(message, " ", close);
  document.querySelector(".bar").append(notice);
}

// A fragment jump within the current page keeps its form edits. A link
// from another page needs the fragment too, which fetch omits from its URL.
function commit(url, destination, page) {
  if (destination !== undefined) {
    index = destination;
  } else if (url.href !== location.href) {
    // A reload discards the in-memory positions. A short outgoing page
    // can clamp the browser's restored scroll before the next body arrives.
    scroll[index] = window.scrollY;
    history.replaceState({ index, top: window.scrollY }, "");
    history.pushState({ index: index + 1 }, "", url);
    index++;
  }
  const top = destination === undefined ? 0 : scroll[index] ?? history.state.top ?? window.scrollY;
  if (page) {
    show(page, top);
  } else {
    displayed = url;
    window.scrollTo(0, top);
  }
  if (destination === undefined && url.hash) {
    document.getElementById(url.hash.slice(1))?.scrollIntoView();
  }
}

function busy(value) {
  document.body.toggleAttribute("data-navigating", value);
  for (const form of document.querySelectorAll("main form")) form.inert = value;
}

function cancel() {
  if (!pending) return;
  pending.controller.abort();
  pending = null;
  busy(false);
}

// Fetch before committing the URL. On Back/Forward the browser has already
// moved, so return to the displayed entry if that fetch fails.
async function visit(url, submission, destination) {
  // An aborted POST may already have taken effect on the Node.
  const interrupted = pending?.posting;
  cancel();
  if (!submission && (url.hash || displayed.hash) &&
      url.pathname === displayed.pathname && url.search === displayed.search) {
    commit(url, destination);
    if (interrupted) report(uncertain);
    return;
  }
  const controller = new AbortController();
  pending = { controller, posting: !!submission || interrupted, traversing: destination !== undefined };
  const { signal } = controller;
  busy(true);
  try {
    const response = await fetch(url, {
      method: submission ? "POST" : "GET", body: submission?.body, signal, mode: "same-origin",
    });
    const text = await response.text();
    if (signal.aborted) return;
    const page = new DOMParser().parseFromString(text, "text/html");
    if (page.body.dataset.kind === "outcome" || !page.body.dataset.kind) {
      if (response.redirected || (response.ok && page.body.dataset.kind === "outcome")) {
        submission?.form.closest("details.confirm")?.removeAttribute("open");
      }
      const reason = trouble(page) || `The daemon answered ${response.status}.`;
      if (submission && response.redirected) {
        report("Action succeeded, but the page couldn't be refreshed. " + reason);
      } else {
        report(interrupted ? uncertain + " " + reason : reason);
      }
      return;
    }
    const landed = response.redirected ? new URL(response.url) : url;
    // fetch drops a redirect's fragment. Back on the form's page, return to
    // the section that holds the form, as the redirect does without scripts.
    const section = submission?.form.closest("section[id]");
    if (section && landed.pathname === location.pathname && landed.search === location.search) {
      landed.hash = section.id;
    }
    commit(landed, destination, page);
    if (interrupted) report(uncertain);
  } catch {
    if (!signal.aborted) {
      report(submission || interrupted
        ? uncertain
        : "Couldn't load the page. Check the connection and try again.");
    }
  } finally {
    if (!signal.aborted) {
      cancel();
      if (destination !== undefined && destination !== index) history.go(index - destination);
    }
  }
}

document.addEventListener("click", (event) => {
  const link = event.target.closest("a[href]");
  if (!link || event.defaultPrevented || event.button !== 0 || event.metaKey ||
      event.ctrlKey || event.shiftKey || event.altKey || link.target ||
      link.hasAttribute("download") || link.origin !== location.origin) return;
  // A different Node may serve a different version of the scripts and styles.
  const root = link.pathname.match(/^\/via\/[^/]+\//)?.[0] ?? "/";
  if (root !== new URL("../", import.meta.url).pathname) return;
  event.preventDefault();
  if (history.state.index !== index) return;
  link.closest(":popover-open")?.hidePopover();
  visit(new URL(link.href));
});

document.addEventListener("submit", (event) => {
  const form = event.target;
  if (event.defaultPrevented || !form.closest("main") || form.method !== "post") return;
  event.preventDefault();
  if (pending || history.state.index !== index) return;
  const body = new URLSearchParams(new FormData(form, event.submitter));
  visit(new URL(form.getAttribute("action"), location.href), { form, body });
});

window.addEventListener("popstate", (event) => {
  // Fragment changes made outside the link handler create unnumbered entries.
  if (event.state === null) {
    history.replaceState({ index: index + 1 }, "");
    index++;
    displayed = new URL(location.href);
    return;
  }
  // Capture before the browser restores scroll on the outgoing body.
  // Leave native restoration enabled for reloads and cross-Node trips.
  if (event.state.index === index) {
    const interrupted = pending?.posting;
    cancel();
    if (interrupted) report(uncertain);
  } else {
    if (!pending?.traversing) scroll[index] = window.scrollY;
    visit(new URL(location.href), null, event.state.index);
  }
});

start();
