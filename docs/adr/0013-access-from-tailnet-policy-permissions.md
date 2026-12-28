# Plan for access granted by tailnet policy permissions

The owner wants family and friends to control one TV, or one Node's desktop,
without reaching the rest of the Fleet. Today every device the owner owns has
full access and every other device has none
([ADR 0003](0003-membership-by-user-ownership.md)). A device's access will
instead come from an app permission in the tailnet policy, which WhoIs reports
with the device's identity. Full access will need both the owner's ownership and
a permission for full access. A Guest's permission will name the TVs, and
whether Remote Input, it may use on a Node. A device with neither gets nothing.

Until that is enforced, ADR 0003 describes how requests are authorized.

A Guest with Remote Input can run programs on the Node it controls, and the
other Nodes would see their requests as the owner's device. So each Node lets
only heighliner's own user call heighliner, on any Node, and Guests' input will
reach only the local accounts the Node names, while one of them is the Active
Desktop.

## Considered Options

- **Ownership alone, with Guests listed as exceptions**: a device left off the
  list would have full access.
- **Guests listed in each Node's config file**: the policy must already let
  the device reach the Node, so the two would have to be kept in step.
- **Trusting Nodes less, by authorizing what one Node may ask of another**:
  Nodes edit each other's Replicas and Database Declarations for the owner,
  so the permissions would have to be split across the whole Node protocol.

## Consequences

Every Fleet will have to add the full-access permission to its tailnet policy,
Tailscale's default allow-all policy included, before upgrading, or its Nodes
will refuse each other. A Node will always trust itself, so its own CLI and UI
keep working. Guests will open a Node directly: through another Node's HTTPS
forwarding they would look like that Node.
