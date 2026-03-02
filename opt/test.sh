#!/bin/bash

# Loop through all .txt files in the current directory
for file in *.txt; do
    # Check if at least one .txt file exists
    [ -e "$file" ] || { echo "No .txt files found."; exit 1; }
    
    # Count lines and print result
    line_count=$(wc -l < "$file")
    echo "$file: $line_count lines"
done
