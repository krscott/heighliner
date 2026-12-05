// Keeps a page current: whenever the daemon says something changed, the
// page is fetched again and its main content and the bar's menus swapped
// in, and the bar's icon shows whether the daemon can be heard. Without
// this script, pages refresh on a timer instead.
"use strict";
(() => {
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

  const connection = document.querySelector(".bar .connection");

  function show(state, text) {
    connection.hidden = false;
    connection.dataset.state = state;
    connection.title = text;
    connection.setAttribute("aria-label", text);
  }

  function heard(shown) {
    if (shown) {
      show("connected", "Live");
    } else {
      show("lost", "Lost touch with this Node's daemon; this is what it last showed");
    }
  }

  // The bar's menus that follow the page, each updated unless it is open.
  function swapMenus(page) {
    for (const menu of document.querySelectorAll("#apps, #nodes")) {
      const next = page.getElementById(menu.id);
      if (next && next.innerHTML !== menu.innerHTML && !menu.matches(":popover-open")) {
        menu.innerHTML = next.innerHTML;
      }
    }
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
      const response = await fetch(location.href);
      const page = new DOMParser().parseFromString(await response.text(), "text/html");
      const next = page.querySelector("main");
      const main = document.querySelector("main");
      if (next && main) {
        shown = true;
        if (next.innerHTML !== main.innerHTML && !inUse(main)) {
          main.replaceWith(next);
          document.title = page.title;
          shownValues = values(next);
        }
        swapMenus(page);
      }
    } catch {
      // Shown as lost below; the next change, or reconnecting, tries again.
    } finally {
      fetching = false;
    }
    heard(shown);
    if (again) {
      again = false;
      update();
    }
  }

  const events = new EventSource("/ui/events");
  let opened = false;
  events.addEventListener("changed", update);
  events.addEventListener("open", () => {
    // Catch up on what changed while disconnected.
    if (opened) {
      update();
    } else {
      heard(true);
    }
    opened = true;
  });
  events.addEventListener("error", () => heard(false));
  show("connecting", "Connecting");
})();
