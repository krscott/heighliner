# Each Node declares what it owns in a config file; Backups use restic

Replication copies a deletion or a corruption to every Replica, so it can't
bring back a file once it is damaged or deleted. Heighliner gains Backups,
versioned snapshots of chosen paths, and with them a way to declare what each
Node holds in a file that can be reviewed and kept in version control.

Each Node reads one TOML file, its config file, holding what it owns: its
Replicas, each with the settings it gives its Item, and its Backups. The file
is the source of truth for what it declares. Removing an entry reconciles it
away: the Replica is removed and its files stay, or the Backup stops taking
snapshots and its snapshots stay until retention removes them. Edits from the
CLI or the web UI go to the owning Node's daemon, which writes its file and
then applies the change; if that Node can't be reached, the edit fails,
naming the Node and saying to edit its config file directly. The one
exception is a Departed Node. Any Node may drop its declarations while it
is absent (see [ADR 0010](0010-derive-departure-from-tailnet-membership.md)).

So there is no Item record that any Node can edit. An Item exists while some
Node declares a Replica of it, and each Replica gives the Item its name,
excludes and retention. Where Replicas disagree, it's a Problem, and each Node
uses its own. The Item's Direction follows from its Replicas' Roles.

The daemon writes its config file by resolving symlinks first, then writing a
temporary file next to the target and renaming it over the target, so the
write is atomic and a symlinked config, such as one in a checkout of the
user's configuration, stays a symlink. It edits the file with `toml_edit`, so
comments and ordering are kept, and reloads the file when it changes.

Backups use restic, separately from Items and Syncthing. Each destination is a
directory at `node:path` holding restic repositories. A Node named as a
destination runs restic's REST server in append-only mode on a Unix socket, and
heighliner serves it on its own port, behind the same WhoIs authorization as
everything else, giving each source Node its own repository. Only the receiver
runs `forget` and `prune`, with the retention the Backup declares, so a source
Node can add snapshots but can't delete history.

## Considered Options

- **Item records any Node can edit**, merged with the latest edit winning:
  edits keep working while Nodes can't reach each other, but nothing is
  declared in one place, and a Node's file couldn't be the source of truth
  for settings that any other Node can change.
- **One file for the whole Fleet**: every Node would have to be deployed with
  the same file, while a file per Node fits a per-host NixOS configuration.
- **Syncthing's versioning or filesystem snapshots**: both keep history on the
  same disk as the data, and Syncthing's only for files that sync replaced.
- **borg in append-only mode**: it needs SSH access to the receiver, outside
  heighliner's authorization.

## Consequences

This replaces ADR-0006's statement that Item and Replica edits work while
Nodes can't reach each other: an edit needs the Node that owns the Replica.

Retention is declared by the source Node, but any of the owner's devices can
edit any Node's config file through the UI or the CLI, receivers included,
and the next prune applies what it says. So a compromised device can shorten
retention and drop history at the next prune. Having the receiver refuse
shorter retention would add state without real protection, so the risk is
accepted. Append-only still stops a buggy or misused source from deleting
snapshots directly. The receiver keeps applying the last retention it saw for
a Backup once the Backup is removed, finding its snapshots by restic tags.

Every Node involved in a Backup reads the repository password from a file
the NixOS module names.
