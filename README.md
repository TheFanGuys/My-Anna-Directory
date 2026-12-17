# My Anna Directory

Searchable 2023 metadata snapshot, not a copy of the original book files.

[Open the live directory](https://thefanguys.github.io/My-Anna-Directory/) · [Import progress](https://github.com/TheFanGuys/My-Anna-Directory/actions)

| Verified title snapshot | Count |
|---|---:|
| Nonblank title records | 11,778,243 |
| Distinct exact title strings | 6,300,460 |
| Source Parquet files | 18 |

## Original file records upgrade

The **Recover file-level metadata** Actions workflow downloads all 18 metadata shards, joins each source record to its existing exact title, verifies every per-title count, and generates compressed edition blocks and author/year/language/format filter indexes. The existing title site remains available while the job runs. The file metadata is ready only when `web-data/editions/manifest.json` has `complete: true` and lists all 11,778,243 source records.

The edition data includes original source IDs, author, publisher, year, language, file format, reported/actual size, original or reported MD5, recorded cover URL, edition, pages, series, volume and the historical availability flag. Source IDs and hashes identify historical files; they are not download URLs. Long descriptions and torrent retrieval references are not imported. Filter results are title groups, potentially with multiple source editions.

The importer separately matches Project Gutenberg's public catalog by normalized title and author and uses its official RDF catalog to identify actual published HTML, EPUB and plain-text URLs for explicitly public-domain works. These links refer to the authorized copy, not necessarily the same source edition or byte-identical file. They may change as Gutenberg updates its files. The browser labels independent catalog searches separately. No original book contents are mirrored.

## Data sources

- [Recovered 2023 snapshot](https://huggingface.co/datasets/P1ayer-1/annas-archive-index), revision `fee9c9df9b41f0a2f3730a6863f3ce3ffd24bc46`. The source manifest records title counts and checksums. This is not verified as representing the entire former live archive.
- [Project Gutenberg official offline catalogs](https://www.gutenberg.org/ebooks/offline_catalogs).
- The rights to republish the original metadata compilation have not been independently reviewed.

## Local search

`python3 catalog.py` builds the optional original title-only SQLite index. The web app is served via GitHub Pages and needs no account or API key.
