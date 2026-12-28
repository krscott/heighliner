# Heighliner

Heighliner is a control plane for the user's Tailscale fleet. It keeps data
replicated between nodes, continuing to work while LANs are cut off from each
other, moves Bluetooth peripherals between them, lets the UI act as a node's
keyboard and pointer, serves the web applications on its nodes to the user's
devices, syncs cloud storage with directories, and controls TVs on the nodes' LANs.

## Fleet

**Fleet**:
The set of tailnet devices owned by the user that run heighliner.
_Avoid_: Cluster, network, tailnet (the tailnet may contain non-members)

**Node**:
One member of the Fleet, identified by its Tailscale identity.
_Avoid_: Host, peer, device, machine

**Departed Node**:
A **Node** that no longer appears among the owner's tailnet devices.
An offline **Node** that still appears there remains a Fleet member.
_Avoid_: Removed node, dead node

**Guest**:
A tailnet device that may use only the controls the owner has granted it, such
as one **TV** or **Remote Input** on one **Node**. It is not a **Node**.
_Avoid_: User, client, friend

## Data

**Item**:
A directory tree that the Fleet tracks, with a permanent identity. Its
Replicas give it a name, which is not guaranteed unique, and may exclude some
of its contents, which is also how a single file is tracked.
_Avoid_: Tracked Item, share, folder, resource, sync

**Replica**:
One copy of an Item, at a specific path on a specific Node.
_Avoid_: Location, copy, mirror (mirror is a Role)

**Role**:
How a Replica takes part in its Item: a **source** only sends changes, a
**mirror** only receives them, and a **peer** does both.
_Avoid_: Mode, direction

**Direction**:
Whether an Item is **one-way** (one source; every other Replica is a mirror)
or **two-way** (one or more peers and any number of mirrors). It follows from
the Roles of the Item's Replicas.
_Avoid_: Sync mode, sync type

## Databases

**Database**:
A collection of documents with one permanent identity across the **Fleet**.
Each participating **Node** has a writable local copy with a stable local name.
_Type_: `DatabaseId`, `DatabaseName`
_Avoid_: Item, Replica

**Database Declaration**:
A **Node**'s choice to hold a **Database** under a given name and whether to
pause replication while keeping local writes available.
_Type_: `DatabaseDeclaration`

**Database Client**:
A local application's own account in a **Node**'s CouchDB, which reads and
writes the one **Database** that Node declares under a given name.
_Type_: `DatabaseClient`, `ClientName`

## Replication state

**Replica State**:
What a Replica knows about its own freshness: **current** (has everything its
reachable senders have), **syncing**, **behind** (connected to none of its
senders, because they are unreachable or paused;
last confirmed current at a known time), **error**, or **paused**.
_Avoid_: Sync status, health

**Fully Replicated**:
An **Item** with at least one **Replica** in the **Fleet**, all of whose
Replicas in the Fleet were confirmed current within one connected window.
_Avoid_: In sync, synced (ambiguous when part of the Fleet is unreachable)

## Conflicts and history

**Data Conflict**:
A file changed on two Replicas without either change having seen the other, for
example concurrent edits, or an edit on one Replica and a delete on another.
_Avoid_: Merge conflict, collision

**Displaced Version**:
A file's previous content that sync replaced or deleted, kept on the Node where
it was displaced.
_Avoid_: Backup, snapshot, old file

**Retention Window**:
How long Displaced Versions and the losing side of a Data Conflict are kept and
can be restored.
_Avoid_: TTL, grace period

## Backups

**Backup**:
Snapshots of chosen paths and Databases on a Node, taken with restic on a schedule and kept
at each of its Destinations, where the Node can add snapshots but not delete
them, for as long as its `keep` says. Declared in the Node's config file.
_Avoid_: Archive, sync (a Backup keeps history; replication doesn't)

**Destination**:
A directory on a Node, written `node:path`, holding a restic repository for
each Node whose Backups name it.
_Avoid_: Target, remote

**Receiver**:
A Node serving its Destinations to the Nodes whose Backups name them, and the
only one that deletes their snapshots, as their `keep` says.
_Avoid_: Backup server

**Waiting**:
A Backup at a Destination is waiting while its Node or Receiver is offline
and there is no result yet, or until the next attempt after an offline miss.

## Cloud storage

**Cloud Folder**:
A folder in a cloud storage account that a **Node** keeps in two-way sync with
a local directory of its own, declared by name in its config file.
_Avoid_: Mount, remote, drive, Item (Items sync between Nodes)

**Conflicting File**:
The older version of a file that both sides of a **Cloud Folder** changed, kept
beside the newer one under a name such as `budget.conflict1.xlsx`.
_Avoid_: Data Conflict (between **Replicas**)

## Peripherals

**Peripheral**:
A Bluetooth device paired with one or more Nodes, identified by its Bluetooth
address.
_Avoid_: Device, Bluetooth device, accessory

**Handoff**:
Moving a Peripheral's connection from whichever Nodes it is connected to onto
one other Node.
_Avoid_: Transfer, move, switch

## Audio

**Active Desktop**:
The user session on a **Node**’s main screen, including while locked.
The login screen and text consoles have no **Active Desktop**.

**Audio Output**:
A destination for playback on a **Node**, such as a speaker or headset.

**Audio Input**:
A source for recording on a **Node**, such as a microphone.
_Avoid_: Remote Input (keyboard and pointer)

## Input

**Remote Input**:
Keyboard and pointer input sent from the UI to a Node, as if from devices
plugged into it.
_Avoid_: Remote control, remote desktop (implies the screen), KVM, virtual keyboard

## Apps

**App**:
A web application on a **Node**'s localhost that the **Node** serves to the
owner's devices, declared by name in its config file.
_Avoid_: Service, site, link (a web link leads to what heighliner doesn't serve), section (a part of heighliner's own UI)

## TVs

**TV**:
A smart TV on a Node's LAN, declared in that Node's config file, which the
Node controls on the UI's and CLI's behalf. It is not on the tailnet and is
not a Node.
_Avoid_: Display, screen, device, Peripheral (a Peripheral is Bluetooth)

## Relationships

- An **Item** has one or more **Replicas**; each **Replica** is on exactly one **Node** and has exactly one **Role**.
- Tracking a path creates an **Item** with its first **Replica**; syncing it somewhere adds another **Replica**.
- An **Item** exists while it has a **Replica**; removing its last **Replica** untracks it.
- Each **Replica** gives its **Item** a name, excludes and retention, which every **Replica** of the **Item** should give alike; where they differ, each **Node** uses its own.
- An **Item**'s **Direction** follows from its **Replicas**' **Roles**; a source alongside another **Replica** that sends fits neither **Direction**.
- Each **Node** owns its **Replicas**, **Database Declarations**, **Backups**, **Apps** and **Cloud Folders**. Only that **Node** edits them while it belongs to the **Fleet**.
- A **Departed Node**'s **Replicas**, **Database Declarations**, **Backups**, **Apps** and **Cloud Folders** stay until a **Node** explicitly removes them.
- Removing a **Replica** or untracking an **Item** never deletes files.
- **Items** move by ongoing replication between **Replicas**; there is no one-shot copy or move.
- Removing a **Database Declaration** leaves the local documents in place.
- A **Data Conflict** is resolved by keeping one side and making the other a **Displaced Version**, which can be reversed within the **Retention Window**.
- **Nodes** that declare the same **Cloud Folder** each sync with the cloud directly, not with each other; its directory can't overlap a **Replica**'s.
- A local file that syncing a **Cloud Folder** replaced or deleted is a **Displaced Version**.
- A **Peripheral** can be handed off only to a **Node** it is paired with; a **Handoff** leaves it connected to that **Node** alone.
- A **Peripheral** may have a different name on each **Node** until one name is chosen for all of them.
- A **Node**'s **Active Desktop** can have a default **Audio Output** and a default **Audio Input**.
- A connected **Peripheral** can provide an **Audio Output**, an **Audio Input**, or both.
- A **Node** takes **Remote Input** only once it is enabled on that **Node**.
- Every **Node** shows the whole **Fleet**'s **Apps**; each is served only by the **Node** that declares it.
- Removing an **App** leaves the application running.
- A **TV** is reached only through the **Node** whose config file declares it.
