# Keep the installed app on one Node's HTTPS origin

Switching to another Node's own URL can bring browser controls back over
an installed app, even when both Nodes serve HTTPS. The Node serving the
HTTPS UI forwards requests and WebSockets to the selected Node, which
still renders its pages and owns its controls. This lets a Fleet install
the app with just one publicly logged certificate.

## Consequences

Unlike direct HTTP navigation (ADR-0007 and ADR-0009), forwarding adds a
network hop and depends on the original Node staying online. The Nodes
share a browser origin. Both connections require the same owner, but
tailnet policy on the second connection sees the forwarding Node as the
source. The Node menu offers a direct link for a shorter path.
