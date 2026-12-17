# My Anna Directory

Title-only searchable catalog from the recovered August 2023 metadata snapshot.

| Verified source data | Count |
|---|---:|
| Nonblank title records | 11,778,243 |
| Distinct exact title strings | 6,300,460 |
| Source Parquet files | 18 |

This is the full recovered snapshot, not every record from the former live site. No actual book files, download links or hashes of books are included. Titles alone are preserved; duplicates are grouped for search.

## Open the directory

After the import succeeds, the static browser interface is `index.html` with `web-data/`. Enable GitHub Pages in Settings → Pages → Source: **GitHub Actions**. Then run the “Publish searchable directory” workflow in Actions (it also starts automatically after a successful import). You can also serve the repository with any static HTTP server. The catalog does not require an API key, an account or a database server.

The **Actions** tab shows the import status. The pipeline reconstructs all 18 title-only CSV shards, verifies each against the previously recovered uncompressed CSV's SHA-256 hash, checks the aggregate counts and commits the verified data and browser index. A failed or partial import is not labelled complete.

## Local advanced search

Once the import completes, clone/download the repository and run `python3 catalog.py`. It builds a local SQLite index the first time and opens the local interface at http://localhost:8765. This is an optional advanced word-prefix and phrase-search mode. Allow a few GB of local disk space. GitHub Pages uses the static interface instead.

## Data source

[P1ayer-1/annas-archive-index](https://huggingface.co/datasets/P1ayer-1/annas-archive-index), August 22, 2023, revision `fee9c9df9b41f0a2f3730a6863f3ce3ffd24bc46`. The source manifest records verified title counts and checksums. The snapshot has not been verified as representing the entire original archive. The rights to republish the underlying metadata compilation have not been independently reviewed; this repository contains bibliographic title strings only.

