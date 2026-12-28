<p align="center"><img src="src/daemon/ui/logo.svg" width="96" height="96" alt=""></p>

# heighliner

A control plane for your Tailscale fleet. It tracks directories across the fleet
and keeps them replicated with Syncthing, moves Bluetooth Peripherals, such
as a headset, from one Node to another, turns your phone into a Node's
touchpad and keyboard, or into the remote of a TV on a Node's LAN, and syncs
directories with cloud storage such as Google Drive. See
[GLOSSARY.md](GLOSSARY.md) for the vocabulary and [docs/adr](docs/adr) for the
foundational decisions.

Each Node runs a heighliner daemon and a Syncthing instance that heighliner
configures completely. Each Node declares its Replicas in a config file of its
own, and Nodes find each other over Tailscale and share what they declare.
Replication keeps going while Nodes can't reach each other. Syncthing only
talks over the tailnet; only [Cloud Folders](#cloud-folders), if you enable
them, use the internet.

## Install

Heighliner ships as a NixOS module. Add it to each Node's configuration:

```nix
{
  inputs.heighliner.url = "github:krscott/heighliner";

  outputs = { nixpkgs, heighliner, ... }: {
    nixosConfigurations.laptop = nixpkgs.lib.nixosSystem {
      modules = [
        ./configuration.nix
        heighliner.nixosModules.default
        {
          services.tailscale.enable = true;
          services.heighliner = {
            enable = true;
            user = "alice";
          };
        }
      ];
    };
  };
}
```

Heighliner and Syncthing run as `user`, and only that user's Tailscale devices
can use them. The module opens heighliner's ports (7130, 7131 for
[Backups](#backups), 7200 to 7299 for [Apps](#apps) and optionally 7132 for
HTTPS) and Syncthing's (22000) on `tailscale0` only. See
[nix/module.nix](nix/module.nix) for the other options, such as
`retentionDays`.

On a Node, only processes running as `user` can call heighliner, on that Node
or any other. Every other account, root included, and containers and VMs with
their own network get a refused connection. Run the CLI, a browser for the UI,
and restic against a Receiver as `user`. If you change heighliner's ports, change
them on every Node, since each Node refuses only the ports it is configured
with. This covers only Nodes: any program on your other devices, such as a phone,
can still call heighliner.

### Local CouchDB

Set `services.heighliner.databases.enable = true;` on a Node to provision
a standalone CouchDB at `127.0.0.1:15984`. Leave that port and 15985 free. The
`heighliner-couchdb` service keeps its data in `/var/lib/heighliner-couchdb`
and can run alongside the default NixOS CouchDB service. It opens no
firewall ports and works offline.

The module generates a local password for the `heighliner` administrator
and supplies it to both services as the systemd credential `couchdb-password`.
Treat the Heighliner service user as a database administrator. Every
password is random, so CouchDB doesn't lock accounts after failed logins.
This option is off by default.

CouchDB pulls a Database from another Node through the daemons, never
directly. A pull job's source is the daemon's forwarder at
`127.0.0.1:15985/<source node ID>/<database UUID>`, which accepts only the
local `heighliner-replicator` account. The source Node's daemon checks the
caller with Tailscale, as for any request, and serves only the requests a
pull makes, and only while both Nodes declare that UUID without pausing it.
The daemon derives that account's password from the administrator's and
sets it at start. Jobs hold the password, so CouchDB's server administrators
can read it. The account needs administrator rights on each local copy to
replicate design documents.

The daemon places each Database this Node declares, whether or not other
Nodes are reachable. It creates the local Database, grants the account those
rights, and marks it in `_security` as holding the Database's UUID. While the
declaration isn't paused, the daemon keeps a continuous job,
`heighliner-pull:<UUID>:<source node ID>`, pulling from each other Node that
declares the Database without pausing it. Pausing or removing a declaration
removes the jobs that pull the Database into or from that Node, and keeps
every document. Resuming catches up from the jobs' checkpoints. A job that
keeps failing, as while its source is offline, is started afresh every 10
minutes or so, so it doesn't wait hours to retry. Jobs with other IDs are
left alone, but delete any with the same source and target as one of these,
which CouchDB refuses to run alongside it.

A pull writes straight into the local name, so a name is used only for the
Database first placed there. If it's deleted, the daemon creates it again, and
its pulls refill it from the other Nodes. If a name already holds another
Database, or documents heighliner didn't place there, the daemon logs an error,
and that Database isn't replicated on this Node until it's declared under a free
name. To bring such documents into a Database, replicate them locally into its
name once it's placed. When editing a placed Database's `_security`, keep its
`heighliner` key. Renaming a declaration starts a new local copy from the other
Nodes. The old Database keeps its documents, including any that hadn't
replicated yet.

`heighliner status` also lists the Databases the Node declares (`--on <node>`
for another Node's), as the daemon last read them from its CouchDB after a pull
round: whether each name holds its Database, each pull's state in CouchDB's
scheduler, and the documents with unresolved revision conflicts (which
`heighliner conflicts` doesn't list) and when the daemon first saw each since
it started. A pull is caught up only when CouchDB last reported nothing left to
read from its source (it updates this only every so often) and the pull has
never failed to write a document. A running job alone doesn't mean that, and
status never says every copy has every change. CouchDB counts write failures
since the pull began and retries a document only once it changes again, so such
a pull isn't shown caught up again; the local CouchDB's log names each document
it couldn't write. Status shows no document bodies, and heighliner resolves no
conflicts: an application picks the winner and deletes the other revisions.
The web UI's Data page shows the same for the Node serving it, without
first-seen times. Both name at most 10 conflicted documents per Database.
When the Node runs its local CouchDB, the page also creates a Database there,
or joins one other Nodes declare, chosen by name and submitted by UUID. Each
Database's card pauses or resumes its replication there, or removes its
declaration there, by UUID. Removing warns of the Node's Backups that dump it,
which fail until they're edited.

#### Database Clients

A Database Client gives a local application its own CouchDB account, which
reads and writes one Database and works offline:

```nix
services.heighliner.databases.clients.notes-app = {
  database = "notes";  # the local name this Node's config file declares
  user = "notes-app";  # the Unix user the application runs as
};
```

Point the application at `http://127.0.0.1:15984/notes` with the account
`heighliner-client-notes-app` and the password in
`/run/heighliner-couchdb-clients/notes-app`, which only `user` can read. Other
modules can read these from the client's read-only `url`, `username` and
`passwordFile` options. The password stays the same across restarts.
`heighliner-couchdb-clients.service` writes the file, so order the application
after it, and let it retry while CouchDB or the account isn't ready yet, as
after boot or a change of `user`.

The account reads and writes documents in that Database only. It can't
change design documents or security rules, or reach other Databases or
CouchDB's `_users` and `_replicator`. Like any CouchDB account, it can start
replications through `_replicate`, which run with its own rights. Its role,
`heighliner-database:<name>:<UUID>`, matches only the Database placed under the
declared name and UUID, so while the name isn't declared, holds another
Database, or holds documents heighliner didn't place there, the account
reaches nothing. Documents stay either way. Giving a client another user gives
it a new password, and removing a client deletes its account, once the daemon
is running. That stops new requests; one already open, such as a continuous
`_changes` feed, runs until it closes or CouchDB restarts. Accounts named
`heighliner-client-*` are heighliner's: it deletes any that no client
configures. A Database whose `_security` lists no members is open to every
account, so keep its members.

## Tailscale setup

- Log each Node in to Tailscale as the user who owns the Fleet. A tagged device
  isn't owned by a user, so it can't be a Node.
- With the default policy, which allows all traffic, nothing else is needed.
  With your own policy, let your devices reach each other on heighliner's and
  Syncthing's ports:

  ```json
  "grants": [
    { "src": ["autogroup:member"], "dst": ["autogroup:self"], "ip": ["tcp:7130", "tcp:7131", "tcp:7200-7299", "tcp:22000"] }
  ]
  ```

- Enable network map caching, so a Node that restarts while Tailscale's control
  server is out of reach starts from its last network map, and can usually
  reach the others through a DERP relay. It needs Tailscale 1.104 or later. The
  daemon warns at startup when it's off.

  ```json
  "nodeAttrs": [
    { "target": ["autogroup:member"], "attr": ["cache-network-maps"] }
  ]
  ```

## Usage

The CLI asks the local daemon, or another Node's with `--on <node>`. Paths are
`node:path`, or this Node's when the Node is left out. A path on another Node
is absolute or starts with `~`, the home of the user heighliner runs as there.

```sh
heighliner track ~/docs                       # Track a directory as an Item
heighliner sync docs desktop:~/docs           # Add a Replica on another Node
heighliner sync docs nas:/srv/docs --mirror   # One that only receives
heighliner status                             # Each Item's Replicas and their state, and Databases
heighliner conflicts                          # This Node's Data Conflicts
heighliner conflicts keep docs <version>      # or swap, to make the other side win
heighliner pause docs [node]                  # and resume
heighliner remove-replica docs desktop        # Stop syncing there; files stay
heighliner untrack docs                       # Stop syncing everywhere; files stay
heighliner db create brain                    # Declare a new Database here
heighliner db add brain desktop               # Declare it on desktop too, by its UUID
heighliner db pause brain [node]              # and resume; local writes go on
heighliner db remove brain desktop            # Stop replicating there; documents stay
heighliner peripherals                        # Each Node's Bluetooth Peripherals
heighliner peripherals handoff headset desk   # Connect it on desk, off the others
heighliner peripherals pair headset tv        # Pair it with tv; in pairing mode
heighliner audio                              # * marks each default
heighliner audio select output NAME            # Use the name in parentheses
heighliner audio volume output 55              # Set playback to 55%
heighliner --on media audio mute input true   # Mute media's default microphone
heighliner tv                                 # The TVs the Nodes declare
heighliner --on media tv den press home ok    # Press buttons on media's TV den
heighliner tv den                             # List its inputs
heighliner tv den app                         # List its apps and their IDs
heighliner tv den app netflix                 # Launch by ID
heighliner tv den input HDMI_2                # Or on, off, type "text" --enter
heighliner ui                                 # Open the web UI
```

Every command has `--help`. Heighliner deletes nothing but expired Displaced
Versions and Data Conflicts: removing a Replica or untracking an Item leaves its
files in place, and `sync` refuses a path that already holds files unless you
pass `--adopt`.

Open the web UI from any of your devices, including a phone, at
`http://<node>.<tailnet>.ts.net:7130/` or the Node's Tailscale IP. The short
MagicDNS name isn't accepted. Open Apps to find Home, Data, Peripherals, KB/M
(Remote Input) and TV Remote. Home shows the Nodes and anything needing your
attention. Data lists Items, Backups, the Node's Databases and Data Conflicts.
The Data page lets you create, join, pause, resume or remove a Database on the
Node serving it. Use `heighliner db` for the other Database operations.

To install Heighliner on a phone, choose a Node that stays online. Enable
[MagicDNS and HTTPS certificates](https://tailscale.com/docs/how-to/set-up-https-certificates)
in Tailscale and set `services.heighliner.https.enable = true;` on that Node.
**This requests a certificate at startup and permanently publishes that
Node's full DNS name in public Certificate Transparency logs.** The UI
remains private to your devices.

Open `https://<node>.<tailnet>.ts.net:7132/` and use Install or Add to Home
Screen. The app opens Home. Use the full name on the certificate, even
when the IP address works over HTTP. `heighliner ui` prefers HTTPS when
available. NixOS renews the certificate automatically. If issuance fails,
check `journalctl -u heighliner-certificate` and retry with
`systemctl start heighliner-certificate`. HTTP and sync keep working.

Over HTTPS, switching Nodes keeps the app on the original Node. A ⇄ by
the selected Node means the original Node forwards the page and controls
to it. Open the Node menu to see the route or open the page directly.
Over HTTP, switching Nodes always opens the destination directly.

The selected Node sees the forwarding Node as the caller. Only enable
HTTPS if you trust the Fleet's Nodes to share one browser origin and
want clients to use that Node's access to the others. With custom Tailscale
grants, allow phones TCP 7132 to the HTTPS Node and allow that Node TCP
7130 to the others. Apps aren't forwarded, so allow phones TCP 7200-7299 to
every Node. Keep TCP 7130 available from phones too if you want
direct HTTP access.

On a phone, the bottom bar opens Apps, KB/M, TV Remote, Bluetooth and, when
available, Audio. Tap a menu's Close button or outside it to dismiss it.
The top bar switches Nodes and shows the connection. On a wide screen,
Apps stays open in a sidebar and Bluetooth and Audio move to the top bar.

Below heighliner's own pages, Apps lists every Node's [Apps](#apps) and web
links under the Node's name.

The bar's Audio menu controls the Node serving the page. Choose the default
output and input, mute either, or set its volume up to 100%. Higher levels set
elsewhere are shown. When switching from a muted input, heighliner mutes the
new input first. Mute applies to that device alone. WirePlumber routes streams
that follow the default and handles Bluetooth profiles. Connect a Bluetooth
headset through Peripherals first.

Enable audio on each Node with `services.heighliner.audio.enable = true;`.
The menu and CLI follow the active Wayland or X11 desktop on `seat0`, even
while locked. This lets the owner's Tailscale devices control any normal
NixOS user's audio, including unmuting their microphone. The menu hides at
the login screen, on a text console, or when there are no audio devices.
The module supplies `pw-dump` and `wpctl`. The CLI uses
`GET /api/v1/audio` to list devices and `POST /api/v1/audio` to change them.

Remote Input turns the web UI into a touchpad and keyboard for a Node, such as
a media PC across the room; you watch its screen, not the page. Turn it on for
each Node that should take it:

```nix
services.heighliner.remoteInput.enable = true;
```

Then open KB/M on that Node's UI. Its touchpad and keys fill the screen.
As on every page, you can switch to the same page on another Node and
use Bluetooth to connect a Peripheral paired with this Node. The daemon types
text through a US keyboard layout, so set the desktop's layout to US, and it
types only printable ASCII. It releases every button a page held when the
page's connection drops. The option gives only heighliner's service
`/dev/uinput`, but anything that can reach heighliner from one of your
devices, a program on the media PC included, can then type into any
session on the Node, the login screen included.

The TV Remote controls a smart TV on a Node's LAN, through that Node: its
buttons, apps, inputs, power and text fields.
Choose a TV at the top of the remote to switch TVs, including those on other
Nodes. Over HTTPS, changing TVs keeps the selected Node, and changing Nodes
keeps the TV. The browser remembers the last TV for that HTTPS address.
A bookmark opens both the selected Node and the TV.

Over HTTP, each Node remembers its last local TV. If it has none, choose
a TV to open the remote on the Node that declares it.

Choose **Apps** on the remote to launch an app installed on the TV, or
**Input** to switch inputs. The Node remembers both lists and refreshes
them when it reconnects. Apps launched through heighliner appear first,
most recent first, followed by the rest alphabetically. The remote and CLI
share this order for each TV. Listing apps or inputs leaves the TV off.
Selecting one wakes the TV if needed, even if you then lock your phone.

Only LG webOS TVs are supported. Declare each TV in the Node's
[config file](#config-file), at an IPv4 address reserved for it, and on NixOS
open its network to the daemon:

```toml
[tvs.den]
address = "192.168.1.50"
```

```nix
services.heighliner.tvNetworks = [ "192.168.1.0/24" ];
```

The first time the TV is used, it shows a prompt to let heighliner control
it; accept it within a minute. The key the TV gives is kept in the Node's
state directory, `tvs.json`, which lets anything holding it control the TV.
Turning the TV on sends Wake-on-LAN, so it works only once heighliner has
reached the TV, to learn its MAC address, and with the TV's "TV On With
Mobile" setting on (called "Mobile TV On" on some models). The remote waits
up to a minute for the TV to accept commands. If it stays off or unreachable,
open **Connection details** for help. Typing reaches the TV
only while its own on-screen keyboard is open; apps that draw their own
ignore it. On a computer, the keyboard's arrows and Enter press the remote's.

A Peripheral is named by its Bluetooth address or by any Node's name for it.
Pairing works only for a Peripheral another Node already has paired, and only
for one that needs no PIN or passkey, such as a headset. Each Node's daemon
reaches BlueZ on the system bus as its user, which BlueZ allows by default; a
Node without BlueZ just lists no Peripherals.

Disconnect keeps the pairing and checks the selected Node after three seconds.
If a link remains, it retries once and checks again after three seconds.
During the retry, heighliner temporarily clears Bluetooth trust on trusted
links to stop BlueZ from automatically reconnecting over Low Energy. It
restores and verifies trust immediately, even if disconnecting fails.
An explicit Connect can enable automatic reconnection again.

If the Node shuts down during the retry or restoring trust fails, check
`bluetoothctl info ADDRESS` on that Node. For a previously trusted Peripheral
that now shows `Trusted: no`, run `bluetoothctl trust ADDRESS`. With multiple
adapters, select the affected controller in `bluetoothctl` first.

An Item is **Fully Replicated** only once every Replica has been confirmed
current within one connected window; until then, the UI and `status` show the
oldest confirmation instead. Files that sync replaced or deleted are kept in
each Replica's `.stversions`, and the other side of each Data Conflict in its
`.heighliner`, for the Retention Window (30 days by default).

## Apps

An App is a web application on a Node that listens on localhost. Add it by
name and port, and the Node serves it to your devices and lists it in the
Apps menu of every Node:

```console
$ heighliner app add gallery 8000
https://laptop.tailnet.ts.net:7292/
$ heighliner app list
laptop
  gallery: https://laptop.tailnet.ts.net:7292/ (localhost:8000)
$ heighliner app remove gallery
```

Add `--on <node>` to add or remove another Node's. The Node picks a port from
7200 to 7299 and keeps it until the App is removed, so new Apps need no change
to the firewall or tailnet policy. It serves them over HTTPS if the Node has
`services.heighliner.https.enable`, and otherwise over HTTP, so turning that on
changes their addresses. The App itself
must speak plain HTTP; WebSockets and streaming work.

Heighliner doesn't start or stop the application. An App nothing listens for
stays in the menu as "not running". Adding one again with the same port
changes nothing, so a deploy script can repeat it.

Only your own devices reach an App, and on a Node only heighliner's user, so it
needs no login. Any account on the App's own Node can still reach it on localhost. Pages of other sites
can link to it or embed it, but their scripts can't read it, send it writes or
open WebSockets. Another App counts as another site, so have a frontend proxy
to its backend rather than adding both. The App gets the hostname the browser
used, which some servers must be told to accept, such as Vite with
`server.allowedHosts`. Browsers share cookies between the ports of a hostname,
so add only applications you trust with each other's. See [ADR
0014](docs/adr/0014-an-app-on-a-port-of-its-own.md).

For a site heighliner doesn't serve, add a web link to a Node's
[config file](#config-file):

```toml
[links]
Jellyfin = "http://media:8096"
```

Links and Apps open in the same tab. Use an HTTP or HTTPS URL reachable from
the device running the browser.

## Cloud Folders

A Cloud Folder is a folder in a cloud storage account that a Node keeps in
two-way sync with a local directory, through [rclone](https://rclone.org).
The directory holds full copies, so it opens as fast as any other and works
offline. Only Google Drive is tested, but any service rclone supports can be
declared.

On each Node that wants one, set `services.heighliner.cloud.enable = true;` and
declare it in the Node's [config file](#config-file):

```toml
[clouds.gdrive]
service = "drive"          # rclone's name for the storage service
path = "~/gdrive"          # absolute, or under the user's home
folder = "work"            # optional; all of the account otherwise
excludes = ["*.iso"]       # optional; rclone filter patterns
every_minutes = 5          # optional; how often it syncs
paused = false             # optional
client_id_file = "/run/secrets/id"         # optional, with the next: an app
client_secret_file = "/run/secrets/secret" # of your own to log in with
```

Then log in, once per Node, in the browser that opens on it:

```console
$ heighliner cloud login gdrive
$ heighliner cloud
  gdrive on laptop: synced at 2026-11-21T07:39:10Z
    Google Drive and /home/alice/gdrive
```

Google limits the app rclone logs in with by default, so [make your
own](https://rclone.org/drive/#making-your-own-client-id) for a large Drive. For
a service without a browser login, add `--all` to answer all of rclone's
questions, such as for a key. Heighliner keeps the login in
`/var/lib/heighliner/rclone`, apart from rclone's own configuration, and
deletes it when the Cloud Folder is removed from the config file.

The first sync makes the directory like the cloud's folder: files there that
the cloud doesn't have, or has another version of, are moved out. Start from
an existing copy to download only what differs. If the cloud's folder is
empty, it gets the directory's files instead. After that:

- Changes go both ways every few minutes, or at once with
  `heighliner cloud sync gdrive` or the Data page's **Sync now**.
- If both sides changed a file, the newer version keeps the name and the older
  is kept beside it, as `budget.conflict1.xlsx`. Heighliner reports it until
  you delete or rename it.
- Files that syncing replaces or deletes in the directory are kept under
  `/var/lib/heighliner/cloud` for the Retention Window. Those it deletes in the
  cloud go to the service's trash; a service without one deletes them for good.
- A sync that would delete more than 10% of either side's files does nothing
  until you approve it with `heighliner cloud sync gdrive --approve`. Nor does
  anything sync while either side is missing or suddenly empty, as when a disk
  isn't mounted; to go on, put any file in it.
- A file that can't be copied, such as one without read permission, is left out
  and reported, and the rest syncs. A directory that can't be read stops the
  sync; exclude it, as `/lost+found/**`.
- Google Docs, Sheets and Slides aren't files, so they aren't synced, or in a
  Backup of the directory. The Data page says how many there are. A directory
  deleted locally comes back empty if the cloud's has any. Drive shortcuts and
  local symlinks aren't synced either.

Declare it on as many Nodes as you like; each syncs with the cloud by itself.
Its directory can't overlap an Item's Replica. To keep history, name the
directory in a [Backup](#backups) on one Node. See [ADR
0015](docs/adr/0015-cloud-folders-through-rclone.md).

## Config file

Each Node's Replicas, Databases, [Backups](#backups), [Apps](#apps), [Cloud
Folders](#cloud-folders), TVs and web links are declared in its config file,
TOML at `services.heighliner.configFile`, by default `~/.config/heighliner/config.toml`
(`$XDG_CONFIG_HOME/heighliner/config.toml` when the daemon runs with that set
to an absolute path). It's the source of truth for them: the daemon rereads it
when it changes, and the CLI and web UI edit it, on any Node, by asking the
Node that owns the Replica, Database Declaration or App to edit its own file.
Edits keep the file's comments and order.

```toml
[replicas.0f8fad5b-d9cb-469f-a165-70867728950e]  # the Item's ID
name = "docs"
path = "~/docs"          # absolute, or under the user's home
role = "peer"            # source, peer or mirror
excludes = ["*.tmp"]     # optional
paused = true            # optional
retention_days = 90      # optional; the Retention Window otherwise
adopt = true             # optional; may start where files already are
```

TVs and Cloud Folders are declared only by hand, each by its name, as
`[tvs.den]` and `[clouds.gdrive]` above.

`heighliner app add` declares an App:

```toml
[apps.gallery]
port = 7292        # where your devices open it, 7200 to 7299
local_port = 8000  # where it listens on this Node's localhost
```

Declare a Database with `heighliner db`, the web UI's Data page or by hand.
Nodes exchange these declarations and remember them while disconnected.
Heighliner reports a Problem if the same name refers to different UUIDs. See
[Local CouchDB](#local-couchdb) for replication.

```toml
[databases.brain]
id = "dd7d9254-577f-44a8-a71c-2b25ec016a71"
paused = false  # optional, defaults to false
```

The key is the stable local CouchDB name. Heighliner allows up to 128 characters.
Start with a lowercase ASCII letter and use only lowercase ASCII letters,
digits, `_` and `-`. Choose a non-nil UUID once per Database and use it on
every participating Node, under just one name per Node. `paused` suspends
replication while allowing local writes.

`db create` gives a new Database a fresh UUID. `db add` declares one that
other Nodes declare by its UUID, so the same name elsewhere never joins
unrelated data. Commands name a Database by UUID, or by a local name: the
named Node's, or one only one Database has on any Node. They refuse a local
name another Node uses for another Database, or one that reads as a UUID.
`db remove` prints the UUID. On that Node, the local name keeps the removed
Database's documents, so it can hold only that Database again. After
removing a Database's last declaration, `db create <name> --id <UUID>`
declares it again; under the local name it had, a Node uses the documents it
kept. A Node that has left the tailnet keeps its declarations until it's
forgotten.

An Item's name, excludes and retention come from its Replicas, and its
direction from their roles: one-way with one `source` and the rest `mirror`,
two-way with `peer`s and any `mirror`s. When the Nodes' files disagree,
`status` and the web UI say so. A file the daemon can't read, or a missing one,
keeps the Node's declarations as they were and shows up in `status`; until it's
fixed, edits to it are refused.

The file may be a symlink, say into a checkout of your configuration. An edit
writes a new file beside its target and renames it over the target, so the
user heighliner runs as must be able to write both the file and its directory.
If the file doesn't exist when the daemon starts, the daemon writes it after its
first pull of the other Nodes' records, from its saved state and what the Nodes
it reached know of its Replicas, Database Declarations, Backups, Apps and
links. If it can't read its Database Declarations, Apps or links, it leaves
the file missing and reports why.
Until the file is restored, it can't be edited. A change to the file takes
effect once two reads, two seconds apart, find it the same, so a file caught
halfway through being saved isn't used, and an edit from the CLI or web UI is
refused while a change is still being
read.

## Backups

Replication copies a deletion to every Replica, so Backups keep history: restic
snapshots of a Node's paths, kept on the Nodes it names. Each is declared in the
config file of the Node it backs up, keyed by its name:

```toml
[backups.docs]
paths = ["~/docs", "/srv/db-dumps"]  # absolute, or under the user's home
destinations = ["nas:/srv/backups"]   # node:path, by machine name
excludes = ["*.tmp"]                  # optional; restic exclude patterns
hook = "/run/current-system/sw/bin/dump-db"  # optional; runs before snapshots
sqlite = ["~/.local/share/app/*.db"]  # optional; SQLite databases, copied whole
databases = ["brain"]                 # optional; this Node's Databases, dumped
schedule = "daily"                    # optional; a systemd calendar event
keep = { daily = 30, monthly = 12 }   # optional; which snapshots are kept
```

A Node named as a Destination, the Node itself included, is its Receiver: it
serves a restic repository there for each Node that backs up to it,
`/srv/backups/<node ID>`, append-only, so the Node backing up can add snapshots
but can't delete them. A Destination's path may only have letters, digits, `/`,
`-`, `_`, `.` and `~`. The directory must exist and be writable by heighliner's
user on the Receiver. It isn't made, and a repository that a Node has used isn't
made again, since either may be on a disk that isn't mounted. So name a
directory on the disk, not its mount point, and don't have it made at boot, as
`systemd.tmpfiles.rules` would. To start a repository afresh where one is gone,
take its Destination out of the Node's Backups for a few minutes, then put it
back. A repository with keys but no `config`, as when making it stopped
partway or its `config` was lost, can't be made again: restic says it "already
contains keys". Restore its `config` from a copy if there is one; otherwise
move the repository's directory aside on the Receiver, keeping it in case a copy
of its `config` turns up, and a new one will be made. The Receiver marks each
repository with a `.heighliner-repository` file, and snapshots leave out
directories holding one, so no Node backs up the repositories it keeps, even
once no Backup sends to them.

A Backup first runs as soon as it's declared, then at each Destination whenever
its schedule has come due since its last try there ended, so a Node that was off
catches up when it starts. A Destination added later is tried at once. A
Destination missed is tried again a minute later, then after twice as long each
time, up to an hour. A run first asks each Destination's Receiver whether it
answers, and fails at once at those that don't, or whose repository it found
before is gone; only the others are tried, and the hook runs, and databases are
copied, only if one does, so a retry at a Destination that is down doesn't redo
them. If the hook fails or takes over an hour, no snapshot is taken. When the
hook exits, takes over an hour, or its run is stopped, whatever it started in
its process group is stopped too. A run whose Backup is changed, other than its
`keep`, or removed is stopped. Each snapshot is tagged
`heighliner-backup=<name>` and has the Node's ID as its host. The daemon logs
each run, and `heighliner status` and the web UI show how each Backup last went
at each Destination.

`keep` takes restic's `forget --keep-*` levels: `last`, `hourly`, `daily`,
`weekly`, `monthly` and `yearly`, each a number of snapshots or `"forever"`. For
each level, the latest snapshot of each of that many hours, days and so on is
kept, and a snapshot any level keeps is kept, a snapshot missing files too. A
Backup without `keep` keeps 30 daily and 12 monthly snapshots. Only the Receiver
deletes snapshots: once a day, and soon after a Backup's `keep` changes, it runs
`restic forget` on each repository it keeps, for each Backup by its tag, then
`restic prune` if any snapshot was forgotten. First it removes the locks no
restic has written for half an hour, such as those of a snapshot that was
stopped, since restic rewrites its own every few minutes; a repository locked by
a running snapshot is tried again a little later. While a Backup's record can't
be read, as one written by a newer version may not be, it applies no retention,
even if the Node has departed. The unreadable policy may keep more snapshots
than the last one the Receiver saw. If a newer version wrote the record,
upgrade the Receiver.

Levels count periods that have snapshots, so a removed Backup's snapshots stay as
its last `keep` trimmed them, until you forget them on the Receiver (see
[Restoring](#restoring)) with
`restic forget --tag heighliner-backup=<name> --unsafe-allow-remove-all --prune`.
A Receiver needs the password file to do this too.

Status lists as Problems a snapshot that failed twice in a row, with the hook's
output if the hook failed; a snapshot missing files, as ones it couldn't read,
databases it couldn't read or look for, or database copies its excludes left
out; a schedule systemd can't read; retention that failed on a Receiver; a
Backup with no Destination on another Node; and a Backup with no recent snapshot
on another Node, that is, one whose next snapshot is over a day overdue at each
of its Destinations on other Nodes, or, where it never took one, that failed
twice in a row. While Tailscale reports the source or Receiver
offline, Status shows unanswered attempts as waiting and keeps the last
snapshot time. An unanswered try at an offline Receiver stays waiting until
the next try, even after reconnection. These tries back off as usual and
reset the failure count. Refusals and other failures still count. The overdue
alert waits while the source is offline or every remote Destination is
offline or waiting for a retry.
Another Node's Backups are judged as of when its states were
last read, so a Node that is off doesn't fall behind. A Destination on the Node
itself guards against deleted or damaged files, but not against losing its disk.
The web UI counts these, with the Items' problems, as the Data app's alerts.

A snapshot taken while an app writes its SQLite database may catch the database
and its write-ahead log out of step. So name the databases in `sqlite`, as glob
patterns of absolute paths, or under the user's home; `*` doesn't match `/`, and
`**` isn't supported. After the hook, each run copies each database matching
them with SQLite's online backup, holding one read transaction for the whole
copy, so the copy is the database as it was at one moment, and isn't started
over each time the app writes. A database not in WAL mode can't be written while
it is copied, so its app's writes wait, or fail if they can't. Its snapshots
take each copy at the database's real path under `<state
directory>/sqlite/<name>`, `/var/lib/heighliner/sqlite/<name>` by default, and
leave out the database's live file and its `-wal`, `-shm` and `-journal`, even
where `paths` names them, so these need no `excludes`. They're left out at the
database's real path and wherever a pattern found it, except where that is a
symlink, which the snapshot keeps as a link. A pattern matching nothing, or a
database gone by the time it is copied, is passed over; a database is opened
read-only, so one is never made where there is none. A database heighliner's
user can't read, or a directory a pattern has to look in that it can't, is
listed as missing from the snapshots, which are still taken, as with files
restic can't read, unless nothing else is left to snapshot, when the run fails,
saying why; give patterns that reach only directories it can look in. For a
database in WAL mode, heighliner's user needs to be able to write its directory,
where SQLite makes its `-wal` and `-shm` when the app hasn't. A database is
copied once, however many patterns or symlinks lead to it, and SQLite's side
files aren't copied. If a copy fails, as for a file that isn't a database, no
snapshot is taken. A Backup's `excludes` apply to the copies too, so don't
exclude the databases' names, such as with `*.db*`; a snapshot whose `excludes`
leave out a copy is listed as missing that database. The copies are removed when
the run ends.

`databases` names Databases this Node declares, by their local names; with
one, `paths` may be left out. After the SQLite copies, each run dumps each
named Database from the [local CouchDB](#local-couchdb) through its HTTP API,
paused or not, into `<state directory>/couchdb-dumps/<backup name>/<name>.ndjson`,
`/var/lib/heighliner/couchdb-dumps/<backup name>/<name>.ndjson` by default,
which its snapshots take, and removes the dumps when the run ends. CouchDB's
own files, other Databases, `_security`, replication jobs and credentials
aren't taken. A Database is dumped only while its name is marked as holding the
UUID declared under it, in one instance from before the dump to after, so a
name reused for other data, or deleted and made again meanwhile, isn't backed
up as the Database. If a named Database isn't declared, the Node doesn't run
the local CouchDB, or a dump fails, no snapshot is taken, not even of the
Backup's `paths`, and the run fails, saying why, and is tried again as a missed
one is. A snapshot whose `excludes` leave out a dump, as `*.ndjson` would, is
listed as missing that Database.

A dump's first line names its format, `heighliner-couchdb-dump/1`, the
Database's UUID and local name, and its `_revs_limit`. Each line after holds a
leaf revision of a document, as `_bulk_get?revs=true&attachments=true` gives
it: every conflict and deleted leaf, and design documents, each with its
revision history and its attachments inline. The last line,
`{"end":true,"revisions":<n>}`, tells a whole dump from one cut short.
[Restoring a Database](#restoring-a-database) says how to load one back. Each
document's leaves are read together, but documents are read in batches, so a
dump taken while apps write holds each document as it was at
some moment during the dump, as replication would copy it, not the whole
Database at one moment. Local documents (`_local/`), such as replication
checkpoints, and the purge history aren't dumped. A batch is halved while its
response is over 64 MiB, so a document with more than about 48 MiB of
attachments, which the response encodes in base64, can't be dumped, and its
Backup fails naming it.

Older versions can't read the record of a Backup with only `databases`, and
while any Backup's record can't be read, a Receiver applies retention to none.
So upgrade every Node that receives Backups before declaring a Backup with
only `databases`. A Backup with `paths` and `databases` reads as before on
older versions.

restic and the hook run as heighliner's user, in its service's sandbox, which
can only reach the tailnet. Files that user can't read are left out of a
snapshot, and status lists them.

Give every Node the same restic password, in
`services.heighliner.backups.passwordFile`. It encrypts the repositories, and
restoring a snapshot needs it. A Node without one takes no snapshots, and though
it still receives other Nodes', it can't apply their retention, which status
lists as a Problem.

### Restoring

Restore with restic itself, which the module installs: the one the Node's
Backups use. A Node's repository at a Destination is
`<path>/<node ID>`, where the node ID is the Node's Tailscale ID,
`tailscale status --json | jq -r .Self.ID` on it. While one of a Node's Backups
names a Destination, the Receiver lets that Node read its repository there, at
the Receiver's full MagicDNS name or Tailscale address, so on that Node, as
heighliner's user:

```sh
export RESTIC_REPOSITORY=rest:http://nas.<tailnet>.ts.net:7131/srv/backups/<node ID>/
export RESTIC_PASSWORD_FILE=/path/to/the/password
restic snapshots --tag heighliner-backup=docs
restic restore latest --tag heighliner-backup=docs --target /tmp/restore \
  --include /home/alice/docs/report.txt
```

`restore` writes the snapshot's paths under the target, here
`/tmp/restore/home/alice/docs/report.txt`, from which you copy back what you
need. `restic ls latest --tag heighliner-backup=docs` lists a snapshot's files,
and `restic dump` writes one to stdout. While the Receiver applies retention,
restic finds the repository locked; `--retry-lock 1h` waits for it.

A database named in `sqlite` is restored from its copy, at its real path under
`<state directory>/sqlite/<name>` (`restic ls` lists them). First dump the copy
to a private file:

```sh
dump=$(mktemp)
restic dump --retry-lock 1h latest --tag heighliner-backup=app \
  /var/lib/heighliner/sqlite/app/home/alice/.local/share/app/app.db >"$dump" ||
  rm -f "$dump"
```

Only once that has worked, in the same shell, stop the app, then delete the
database's `-wal`, `-shm` and `-journal`, which belong to the database being
replaced, and copy the dump over the database, which keeps its owner and mode
(where there is no database left, give the new file the app's owner):

```sh
test -s "$dump" && cd /home/alice/.local/share/app &&
  rm -f app.db-wal app.db-shm app.db-journal &&
  cp "$dump" app.db && rm "$dump"
```

Otherwise, as when the Node is gone, run restic on the Receiver as heighliner's
user (`services.heighliner.user`, as with `sudo -u <user>`), with
`RESTIC_REPOSITORY=/srv/backups/<node ID>`, and copy the restored files to where
they belong. As another user, restic would leave files in the repository that
heighliner can't read. No other Node can read the repository
through the Receiver.

#### Restoring a Database

A Database's dump is restored for inspection into a new database of a Node's
local CouchDB, leaving the Database itself alone. Dump it to a private file
(`restic ls` lists the dumps), then load it on any Node that runs the local
CouchDB, not with `--on`, with its administrator credential:

```sh
dump=$(mktemp)
restic dump --retry-lock 1h latest --tag heighliner-backup=knowledge \
  /var/lib/heighliner/couchdb-dumps/knowledge/notes.ndjson >"$dump" &&
  sudo systemd-run --pipe --wait --quiet --collect --same-dir \
    -p LoadCredential=couchdb-password:/var/lib/heighliner-couchdb-password/password \
    heighliner db restore "$dump"
rm "$dump"
```

It reads the whole dump first, and makes nothing if it's cut short or isn't a
dump, or isn't a regular file, which it reads more than once. Then it makes a
database named `heighliner-restore$<time>-<random>`, which no Database can be
declared under, so the daemon never replicates it, backs it up or lets a
Database Client reach it, and only the local CouchDB's administrators can read
it. It loads every revision as it was dumped, with as much of its history as the
dump's `_revs_limit` keeps, and design documents last, so that their validation
doesn't refuse the others. It prints the database's URL, and fails if the local
CouchDB doesn't then hold every revision, naming the first line it didn't take;
the new database then holds only part of the dump. Read it, keeping the password
out of command lines, and once done delete it the same way, with `-X DELETE` on
its URL:

```sh
sudo sh -c '(printf "user = heighliner:"; cat /var/lib/heighliner-couchdb-password/password) |
  curl -fsS --config - "<the URL it printed>/_all_docs?include_docs=true&conflicts=true"'
```

`_all_docs` leaves out deleted documents. `/<document ID>?revs=true&open_revs=all`
on its URL, with `-H "Accept: application/json"`, gives every leaf of a
document, deleted ones included.
Heighliner copies nothing back into the Database; that is up to you or its
application.

## Partition limits

Heighliner tolerates partitions only as far as Tailscale does:

- A LAN cut off from the internet keeps syncing while its Nodes stay up.
- A Node that restarts during the outage can't reach the others until
  Tailscale's control server is reachable again, or, if it caches network maps
  (see [Tailscale setup](#tailscale-setup)), a DERP relay is.
- There's no LAN fallback outside Tailscale.

What each Node declares is edited in its own config file, so an edit made from
another Node fails while that Node can't be reached; edit its file directly
instead. A Node's edits reach the others when they reconnect.

## Retiring a Node

To stop using Heighliner while keeping the device on Tailscale, remove its
Replicas, Database Declarations, Backups, Apps and links from its config file. Check that
another Node has seen the changes before disabling the service. Disabling
it alone is reversible.
An unreachable Node with no remaining declarations disappears from the Fleet
page until it answers again.

If a device no longer appears among your Tailscale devices, Heighliner marks
it departed and excludes its Replicas from replication health. Check that
the device really has left, since changes in visibility can be temporary.
To remove its remaining declarations, choose **Forget Node** on the Fleet
page or run `heighliner forget <node-id> --yes` with the ID from
`heighliner status`. You can also remove individual Replicas.

If forgetting would leave a mirror without a sender, first give the Item
another sender or remove the remaining mirrors. Forgetting keeps files and
snapshots and leaves local documents in place. If the same Node returns,
its config file applies again.

## Development

Enter the development shell with `nix develop`, then run:

```sh
just build
just run
just test
just format
just check
```

`just build`, `just run` and `just test` use Cargo. To build or run the Nix
package, use `nix build` or `nix run`.

`just check` checks formatting, runs Clippy and ShellCheck, and runs
`nix flake check` (which builds and tests the package) without rewriting source
files. Formatting and shell checks cover tracked files; stage new files with
`git add` to include them.

On x86_64 Linux, `just verify` runs the [Verus proofs](verification/README.md)
for the clock and record merging. CI runs this separately from `just check`.

Install the formatting hook with `just install-hooks`. It formats fully staged
files and leaves partially staged files alone.

Update Nix dependencies with `nix flake update` and Rust dependencies with
`cargo update`.

## License

GPL-3.0-or-later. See [LICENSE](LICENSE).
