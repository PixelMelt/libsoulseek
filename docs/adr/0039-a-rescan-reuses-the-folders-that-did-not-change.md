# 39. A rescan reuses the folders that did not change

Status: Accepted (refines ADR 0020 and ADR 0030)
Nicotine+: No counterpart: Nicotine+ keeps its share databases on disk

## Context

The old index serves until the new one installs (ADR 0020), so a rescan held two whole catalogs. On a share of 2.66 million files in 197,000 folders the process served at 0.9 GB and peaked at 2.0 GB during a rescan, on a host with 3.8 GB. Each file was a 104-byte record plus three allocations: its name, the name in lower case, and a key that is the name's own bytes unless the name had to be escaped or was not UTF-8.

## Decision

- A `CatalogFolder` is its first file's index and an `Arc` of everything else: paths, key, buddy flag and files. File ids are positions in the whole catalog as before, found through the folder that holds them.
- `ShareSource::load` and `scan` receive a `PreviousCatalog`: the catalog being served, or for a scan that follows a load, the loaded one. `ShareCatalog::push_folder_reusing` keeps the previous `Arc` when the folder with that virtual path is equal in every field. A source that ignores it and calls `push_folder` stays correct and pays for a second catalog.
- A file stores its key only when it differs from its name, and computes its lower-case name when the index is built, resolved against or filtered by an excluded phrase.
- Setting attributes copies a folder that is shared, so a scan never changes the catalog being served.

The cache file format is unchanged.

## Consequences

On that share the same measurement gives 0.68 GB serving and 0.89 GB at the peak of a rescan, with the same search and resolve times. The word index is still built whole next to the old one and is now most of what a rescan adds. A folder with one new file is stored again in full. `LocalShares` still reads its whole cache file as the attribute cache during a scan (ADR 0030), so its peak falls less.
