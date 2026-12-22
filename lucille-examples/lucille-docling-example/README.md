# Docling Example

This example sends PDFs to [Docling](https://github.com/docling-project/docling), an MIT-licensed layout-aware document
parser. Docling keeps reading order, section headings and table structure, and OCRs pages that have no text layer.
Docling is a Python library, so the pipeline calls it through the `ApplyExternalPython` stage.

## What's in the example

- `conf/docling-example.conf`: FileConnector reads `data/`, `ParseFilePath` runs on every file, and
  `ApplyExternalPython` runs only when `file_extension` is `PDF`. A CSV indexer writes the results.
- `src/main/resources/docling_extract.py`: converts each PDF to Markdown, extracts tables into a structured field and
  optionally chunks the document with Docling's `HybridChunker`.
- `src/main/resources/requirements.txt`: the Docling version installed into the venv.

## Sample data

No sample data is checked in yet; put your files in `data/`. Docling's layout features show most on PDFs with dense
tables, nested headings or no text layer. The EIA's [Short-Term Energy Outlook](https://www.eia.gov/outlooks/steo/), a
U.S. government publication in the public domain, works well.

## Running it

Run these commands from the `lucille-docling-example` directory, with Python 3 on the `PATH` as `python3`. Building
with `-am` makes the example use the `lucille-core` from this checkout rather than an older one in your local Maven
repository:

```bash
(cd ../.. && mvn package -DskipTests -pl lucille-examples/lucille-docling-example -am)
./scripts/run_ingest.sh
```

Results are written to `output/docling-example.csv`. Add `DOCLING_CHUNK=true` before the script to also create
chunks.

The first run is slow: Lucille installs Docling and PyTorch into `python/venv` (over 1 GB), and the first document
downloads Docling's models. After that, a PDF takes roughly 30 to 40 seconds on a laptop CPU.

## Options

The script's options are environment variables, listed with their defaults at the top of `docling_extract.py`, because
`ApplyExternalPython` passes no stage config to the script. Size chunks for the embedding model that runs later in the
pipeline with `DOCLING_CHUNK_TOKENIZER` and `DOCLING_CHUNK_MAX_TOKENS`: embedding models cut off input past their own
limit.
