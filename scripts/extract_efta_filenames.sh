#!/usr/bin/env bash
set -euo pipefail

opt_dir="${1:-opt}"
output_dir="${2:-$opt_dir}"

if [[ ! -d "$opt_dir" ]]; then
  echo "Input directory not found: $opt_dir" >&2
  exit 1
fi

mkdir -p "$output_dir"

shopt -s nullglob
opt_files=("$opt_dir"/VOL*.OPT)
shopt -u nullglob

if [[ ${#opt_files[@]} -eq 0 ]]; then
  echo "No VOL*.OPT files found in: $opt_dir" >&2
  exit 1
fi

for opt_file in "${opt_files[@]}"; do
  base_name="$(basename "$opt_file" .OPT)"
  out_file="$output_dir/${base_name}_efta_filenames.txt"

  awk -F',' '
    NF >= 3 {
      path = $3
      gsub(/^[[:space:]]+|[[:space:]]+$/, "", path)
      if (path == "") next
      sub(/^.*[\\\/]/, "", path)
      if (path != "" && !seen[path]++) print path
    }
  ' "$opt_file" > "$out_file"

  count="$(wc -l < "$out_file" | tr -d "[:space:]")"
  echo "$base_name: $count unique filenames -> $out_file"
done
