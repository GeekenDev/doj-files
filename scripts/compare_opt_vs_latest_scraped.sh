#!/usr/bin/env bash
set -euo pipefail

opt_dir="${1:-opt}"
scraped_dir="${2:-scraped_data}"
out_dir="${3:-$scraped_dir/missing_files}"

if [[ ! -d "$opt_dir" ]]; then
  echo "OPT directory not found: $opt_dir" >&2
  exit 1
fi

if [[ ! -d "$scraped_dir" ]]; then
  echo "scraped_data directory not found: $scraped_dir" >&2
  exit 1
fi

if ! command -v python >/dev/null 2>&1; then
  echo "python is required for JSON parsing." >&2
  exit 1
fi

mkdir -p "$out_dir"

tmp_dir="$(mktemp -d)"
trap 'rm -rf "$tmp_dir"' EXIT

shopt -s nullglob
dataset_lists=("$opt_dir"/VOL*_efta_filenames.txt)
if [[ ${#dataset_lists[@]} -eq 0 ]]; then
  dataset_lists=("$opt_dir"/VOL*.OPT)
fi
shopt -u nullglob

if [[ ${#dataset_lists[@]} -eq 0 ]]; then
  echo "No dataset file lists found in $opt_dir" >&2
  exit 1
fi

for dataset_file in "${dataset_lists[@]}"; do
  dataset_base="$(basename "$dataset_file")"
  dataset_vol="$(echo "$dataset_base" | sed -E 's/^(VOL[0-9]{5}).*/\1/')"
  dataset_num="$(echo "$dataset_vol" | sed -E 's/^VOL0*([0-9]+)$/\1/')"

  if [[ -z "$dataset_num" ]]; then
    echo "Skipping unrecognized dataset filename: $dataset_base" >&2
    continue
  fi

  latest_json="$(ls -1 "$scraped_dir"/dataset_"$dataset_num"_*.json 2>/dev/null | sort | tail -n 1 || true)"
  if [[ -z "$latest_json" ]]; then
    echo "No scraped dataset file for dataset $dataset_num; skipping." >&2
    continue
  fi

  opt_list_tmp="$tmp_dir/opt_${dataset_num}.txt"
  if [[ "$dataset_file" == *.OPT ]]; then
    awk -F',' '
      NF >= 3 {
        path = $3
        gsub(/^[[:space:]]+|[[:space:]]+$/, "", path)
        if (path == "") next
        sub(/^.*[\\\/]/, "", path)
        if (path != "" && !seen[path]++) print path
      }
    ' "$dataset_file" | sed 's/\r$//' > "$opt_list_tmp"
  else
    awk '
      {
        gsub(/\r$/, "", $0)
        if ($0 != "" && !seen[$0]++) print $0
      }
    ' "$dataset_file" > "$opt_list_tmp"
  fi

  scraped_list_tmp="$tmp_dir/scraped_${dataset_num}.txt"
  python - "$latest_json" > "$scraped_list_tmp" <<'PY'
import json
import sys

path = sys.argv[1]
with open(path, "r", encoding="utf-8") as f:
    data = json.load(f)

seen = set()
for item in data:
    name = item.get("filename")
    if isinstance(name, str) and name and name not in seen:
        seen.add(name)
        print(name)
PY

  missing_file="$out_dir/${dataset_vol}_missing_from_latest_scrape.txt"
  awk 'NR==FNR { seen[$0]=1; next } !($0 in seen)' "$scraped_list_tmp" "$opt_list_tmp" > "$missing_file"

  missing_count="$(wc -l < "$missing_file" | tr -d '[:space:]')"
  echo "${dataset_vol} (dataset ${dataset_num}): ${missing_count} missing -> ${missing_file}"
done

