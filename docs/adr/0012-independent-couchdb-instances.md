# Plan for an independent CouchDB instance on each participating Node

Applications need to write locally while Nodes are disconnected. Each
participating Node will run its own CouchDB instance and continuously pull
changes from other participants through a restricted, authenticated endpoint.
This avoids depending on a reachable cluster for writes. Heighliner will
manage placement and report replication health. Applications will resolve
document conflicts, which the file conflict rules cannot interpret.

Following [ADR 0008](0008-per-node-config-files-and-restic-backups.md), each
Node declares its participation in its own config file. A permanent UUID
identifies the Database across Nodes so choosing the same local CouchDB name
cannot accidentally join unrelated data. Pausing replication leaves local
writes available. Removing the declaration leaves local data in place.
The owner's management devices are trusted administrators, so placement
provides no confidentiality boundary against them.
