# Sync Cloud Folders with rclone, on each Node by itself

A Cloud Folder keeps a folder in a cloud storage account, such as Google
Drive, in sync with a local directory. rclone moves the files: it speaks to
dozens of services, so another one is only another name in a config file, and
its two-way sync, bisync, knows deletions from additions and keeps both
versions of a file that changed on both sides.

The directory holds full copies rather than being a mount. A mount asks the
service for every listing, so file managers hang when it is slow and nothing
opens offline.

Every Node that wants the folder syncs with the service itself, with its own
login. Having one Node do so and Syncthing pass the files on would stop
everyone's sync with that Node. The two must not meet: each would sync the
other's changes, so a Cloud Folder may not overlap a Replica.

The daemon and Syncthing still can't reach the internet (ADR-0001). rclone
runs as a service of its own, off unless enabled, without their egress
limits, and the daemon drives it through its API on a unix socket that only
the user can open, as it does Syncthing.

## Consequences

- An enabled Node has a process that may reach any address with the user's
  permissions, and a login for the account in heighliner's state directory.
- Changes arrive on a schedule, not as they happen, since each sync lists the
  whole folder. A Node syncs its Cloud Folders one at a time, as bisync mixes
  up the logs of several runs in one rclone.
- A sync that would delete more than a tenth of a side's files stops until
  the user approves it. The service's own trash, where it has one, is the
  only way back for what syncing deletes there; what it replaces or deletes
  locally is kept for the Retention Window.
- Google's own documents aren't files, so they aren't synced, only counted.
- bisync is told nothing of a sync that failed part way but its listings,
  which heighliner puts back so that the next sync picks up from them. This
  relies on their file names, which tests with a real rclone cover.
- Only Google Drive is tried. Another service may lack modification times,
  hashes or a trash, on which bisync and the user rely.
