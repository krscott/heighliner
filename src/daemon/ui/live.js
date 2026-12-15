// Keeps a page current: whenever the daemon says something changed, the
// page is fetched again and its main content swapped in, the bar told to
// take its part, and the bar shows whether the daemon can be heard.
// Without this script, pages refresh on a timer instead.
export function live(signal, refresh) {
  const url = location.href;
  let fetching = false;
  let again = false;

  // The form fields' values in `main`, to tell when the user changed one.
  function values(main) {
    return JSON.stringify(
      [...main.querySelectorAll("input, textarea, select")].map((field) =>
        field.type === "checkbox" ? field.checked : field.value,
      ),
    );
  }

  let shownValues = values(document.querySelector("main"));

  // Has the bar show the connection's `state`, which `text` says.
  function show(state, text) {
    document.dispatchEvent(new CustomEvent("connection", { detail: { state, text } }));
  }

  function lost() {
    show("lost", "Lost touch with this Node's daemon; this is what it last showed");
  }

  // Whether the user is selecting in the page, typing in it, or has a form
  // open or filled in, which a swap would undo; the page is updated at the
  // next change after.
  function inUse(main) {
    const selection = document.getSelection();
    const selecting =
      selection &&
      !selection.isCollapsed &&
      (main.contains(selection.anchorNode) || main.contains(selection.focusNode));
    const editing =
      main.contains(document.activeElement) &&
      document.activeElement.matches("input, textarea, select, [contenteditable]");
    return (
      selecting ||
      editing ||
      values(main) !== shownValues ||
      main.querySelector("details[open]") !== null
    );
  }

  async function update() {
    if (fetching) {
      again = true;
      return;
    }
    fetching = true;
    let shown = false;
    try {
      // A page that is gone answers with one saying so, which is shown too.
      const response = await fetch(url, { signal });
      const page = new DOMParser().parseFromString(await response.text(), "text/html");
      if (signal.aborted || document.body.hasAttribute("data-navigating")) return;
      const next = page.querySelector("main");
      const main = document.querySelector("main");
      // The page became another kind, such as KB/M's controls once Remote
      // Input is on, which is loaded afresh.
      if (response.ok && page.body.dataset.kind !== document.body.dataset.kind) {
        refresh(page);
        return;
      }
      if (next && main) {
        shown = true;
        if (next.innerHTML !== main.innerHTML && !inUse(main)) {
          // A focused link, such as a breadcrumb, keeps focus: the
          // link in the same place among those to the same page, without
          // scrolling to it.
          const focused = main.contains(document.activeElement) ? document.activeElement : null;
          const href = focused?.getAttribute("href");
          const same = href == null ? null : `a[href="${CSS.escape(href)}"]`;
          const index = same === null ? -1 : [...main.querySelectorAll(same)].indexOf(focused);
          main.replaceWith(next);
          if (same !== null) {
            const links = next.querySelectorAll(same);
            (links[index] ?? links[0])?.focus({ preventScroll: true });
          }
          document.title = page.title;
          shownValues = values(next);
        }
        document.dispatchEvent(new CustomEvent("refetched", { detail: page }));
      }
    } catch {
      // Shown as lost below; the next change, or reconnecting, tries again.
    } finally {
      fetching = false;
    }
    // Whether the daemon is heard is the events' to say, once they are.
    if (signal.aborted) return;
    if (!shown) {
      lost();
    } else if (events.readyState === EventSource.OPEN) {
      show("connected", "Live");
    }
    if (again) {
      again = false;
      update();
    }
  }

  let events;
  let retry;
  let catchUp = false;
  function connect() {
    events = new EventSource(new URL("events", import.meta.url));
    events.addEventListener("changed", update);
    events.onopen = () => {
      if (catchUp) update();
      else show("connected", "Live");
    };
    events.onerror = () => {
      lost();
      catchUp = true;
      // A forwarding Node can answer 502 during a restart. Unlike a
      // dropped connection, this permanently closes the event source.
      if (events.readyState === EventSource.CLOSED) retry = setTimeout(connect, 3000);
    };
  }
  signal.addEventListener("abort", () => {
    clearTimeout(retry);
    events.close();
  });
  show("connecting", "Connecting");
  connect();
}
