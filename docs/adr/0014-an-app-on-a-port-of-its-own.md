# Serve each App on a port of its own

Agents and the owner start web applications on Nodes at any time, and
opening each to the owner's devices took a tailnet policy, firewall and
certificate change. The Node's daemon now serves each App itself, on a port
from 7200 to 7299 of its Tailscale addresses, and relays requests to where
the App listens on localhost. The policy and firewall open the range once.

Paths under one port, as in `/apps/gallery/`, would need one open port, but
most web applications link to `/`, so each would need to be told its prefix,
and all would share one browser origin with heighliner's own UI, whose pages
control the Fleet. `tailscale serve` has the same limits on paths, and its
ports would be state outside the config file. A subdomain per App would need
a certificate that Tailscale doesn't issue.

Apps are declared in their Node's config file (ADR-0008), and the other
Nodes learn of them from its records, so every Node's menu shows the whole
Fleet's, even those of a Node that is offline.

## Consequences

- Any of the owner's devices reaches every App, checked as for the UI, and
  nobody else does. An App needs no login, and can't tell the devices apart.
- An App may have no defense against other web sites, so the daemon refuses
  writes, WebSockets and script reads from other sites' pages, and a Host
  that doesn't name the Node. Another App is another site. Other sites can
  still link to an App or embed it.
- A response's `Strict-Transport-Security` is dropped, since browsers would
  apply it to every port of the Node's name, including the UI over HTTP.
- The App receives the Host the browser used. Servers that check it, such
  as Vite's, must be told to accept the Node's name.
- Browsers share cookies among all ports of a name, so Apps on one Node can
  read each other's. Only the owner's own Apps are meant to be served.
- A Node has at most 100 Apps.
