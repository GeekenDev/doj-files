# go-scan

CLI scanner that ports the `scripts/test.js` workflow to Go.

## What it does
- Discovers all dataset list files in `opt` matching `VOLxxxxx_efta_filenames.txt`
- Lets you select one or more datasets interactively (or with `--datasets`)
- Scans each EFTA PDF through the forward API
- Classifies response status, computes SHA-256 for valid PDF responses, and writes clean standardized output
- Writes a timestamped output file per run

## Run

From workspace root:

```powershell
go run .\go-scan
```

Optional non-interactive selection:

```powershell
go run .\go-scan --datasets VOL00001,VOL00009 --workers 20
```

## Flags
- `--opt-dir`: path to dataset lists directory (default auto-detects `opt`)
- `--output-dir`: output directory (default `go-scan/output`)
- `--datasets`: comma-separated dataset names or indices, e.g. `VOL00001,VOL00002` or `1,2`
- `--workers`: concurrent workers (default from `EFTA_WORKERS` or `10`)
- `--forward-url`: forward API URL (default from `FORWARD_API_URL` or `http://localhost:8080/api/forward`)
- `--forward-key`: forward API key (default from `FORWARD_API_KEY` or `my-auth-key-1`)
- `--resume`: resume from the latest `scan_results_*.tsv` in `--output-dir`, skip already processed dataset/EFTA rows, and append new rows to that same file
- `--rescan-404-from`: path to an existing scan TSV; scanner will re-run only rows whose `response_status` is exactly `404 not-found`

## Output format
Each run writes:

`go-scan/output/scan_results_<UTC timestamp>.tsv`

Columns:

`dataset efta_number request_url response_status http_status content_type sha256 error`
