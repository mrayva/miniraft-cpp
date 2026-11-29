# Offline migration from split legacy disk state

`miniraft-migrate-disk-state` copies an offline `TDiskState` store, including
its compacted snapshot and retained suffix, into a new `TDurableState` store.
Build it on Linux with:

```sh
cmake --build build --target miniraft-migrate-disk-state
```

Stop the replica and preserve a backup of all three source files first. Supply
the complete original voter set from an independently trusted deployment
record, and supply a commit index that is consistent with the application's
persisted state. Old 20-byte `TDiskState` metadata does not contain a commit
boundary, so the utility never guesses one. For versioned metadata, the
converter also checks any persisted commit boundary and voter binding against
the supplied values.

```sh
build/tools/miniraft-migrate-disk-state \
  --input-base /var/lib/miniraft/legacy/raft \
  --output-base /var/lib/miniraft/durable/raft \
  --node-id 2 \
  --voters 1,2,3 \
  --commit-index 128 \
  --dry-run
```

If the dry run succeeds and the supplied baselines have been independently
verified, repeat the command without `--dry-run`. The output base must be fresh
and distinct from the source base. The command checks the reopened durable image
before reporting success. It leaves the legacy entries, index and state files
untouched; point the node at the new durable base only after success.

The converter validates the source log, snapshot and stored vote; preserves the
term, vote, snapshot and retained suffix; records the verified commit index and
voter binding; and publishes the new image through the durable backend. A
configuration-bearing snapshot must carry a complete transition chain anchored
at index zero to the supplied original voter set. A legacy snapshot without
membership metadata must name that same voter set. Retained configuration
entries are then validated from the snapshot baseline through the supplied
commit boundary. The converter refuses unanchored history, unknown entry flags,
malformed terms and commit indices beyond the retained log. Raft resumes from
the preserved snapshot and suffix after migration.

## Snapshots kept as application generations

An application can keep its snapshot payload outside the Raft store, as the
SQL example does in `DATABASE.generations/ID.sqlite`; the legacy snapshot file
then holds only metadata and a reference to that generation. The converter needs
to read the payload to check it, so pass the generation location:

```sh
build/tools/miniraft-migrate-disk-state ... \
  --generation-directory /var/lib/miniraft/sql_file.db.generations \
  --generation-suffix .sqlite
```

The payload is read from `DIRECTORY/ID SUFFIX` and must match the size and
SHA-256 digest recorded in the reference. The new durable store keeps the same
reference and writes only snapshot metadata, so the generation files stay where
they are and must remain there; the node then opens the durable store with the
application's own resolver. Without these options such a store is refused. The
voter binding modes accept the same options. Library callers pass the resolver
to `CheckLegacyDiskStateMigration` and `MigrateLegacyDiskState`.

The dry run proves only that the files are internally consistent with the
values supplied. It cannot prove that the voter set is historically complete
or that the commit index matches the application's durable state. If either
fact is unknown, do not migrate. This utility does not upgrade the old files
in place or provide downgrade support.
