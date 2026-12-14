# Derive departure from tailnet membership

Each Node uses its current view of the owner's Tailscale devices to determine
which Nodes have departed. A stopped daemon or a failed lookup says nothing
about departure. A permanent departure record could prevent a returning Node
from resuming its work, and a separate membership list could disagree with
Tailscale.

Visibility can change temporarily, so losing sight of a Node never deletes
its Replica or Backup declarations. Cleanup requires an explicit request.
