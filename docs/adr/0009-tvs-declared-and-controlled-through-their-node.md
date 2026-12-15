# TVs are declared in a Node's config file and controlled through that Node

A TV sits on a LAN, not on the tailnet, so a Node on that LAN talks to it on
the UI's and CLI's behalf. Each TV is declared by name and IPv4 address, the
family Wake-on-LAN's broadcast uses, in that Node's config file, by hand.
Over HTTP, as with Remote Input (ADR-0007), each TV's page is served by its Node, so the
page's connection goes straight to the Node that talks to the TV. The TV
Remote app on any Node lists the Fleet's TVs, asking each reachable Node for
its own, and links to their pages.

LG webOS TVs are controlled with SSAP, JSON requests over a websocket, which
heighliner speaks itself, over TLS on port 3001, accepting whatever
certificate the TV presents. Using a TV with no saved client key asks the
TV to pair, and the TV shows a prompt to accept. The client key the TV
returns, and the MAC address that Wake-on-LAN needs to turn the TV on, are
kept in the Node's state directory, not in its config file.

## Considered Options

- **Finding TVs by SSDP**: pairing is tied to an address, so a TV needs a
  DHCP reservation anyway, and typing the address once is less than
  multicast discovery costs to build and secure.
- **The client key in the config file**: anything holding the key controls
  the TV, and the config file may be kept in version control; the TV may
  also return a new key on any connection, which would rewrite the file.
- **An existing webOS crate**: none found was both maintained and covered
  the pointer socket, text entry and TLS.
- **Pinning the TV's certificate at pairing**: it would stop something on
  the LAN posing as the TV to take a key that only controls that TV, at the
  cost of failing whenever a firmware update changes the certificate.
- **Plain websockets on port 3000**: newer firmware closes it.

## Consequences

No switch enables TVs: declaring one and accepting its pairing prompt are
the opt-in. On NixOS, the daemon's egress is limited to Tailscale and this
machine, so a Node with TVs also lists their networks in the module's
`tvNetworks`, which opens them and the broadcast address Wake-on-LAN uses. A
TV that a Node's file no longer declares keeps its saved key until the state
directory is cleared. Turning a TV on needs heighliner to have reached it
once, to learn its MAC, and its "TV On With Mobile" setting on. Everything
LG-specific stays in one module; there's no backend abstraction until a
second brand is added.
