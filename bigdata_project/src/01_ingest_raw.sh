#!/usr/bin/env bash
# Step 1 - download the ATP seasons and store them, unchanged, in the raw layer of S3.
#   bash src/01_ingest_raw.sh
# Idempotent: the files are downloaded again and overwritten with the same content.
set -euo pipefail
source "$(dirname "$0")/config.sh"

mkdir -p "$DATA_DIR"
for season in $SEASONS; do
  file="atp_matches_${season}.csv"
  curl -fsSL -o "$DATA_DIR/$file" "$DATASET_URL/$file"
done
echo "Downloaded on $(date -u +%Y-%m-%dT%H:%M:%SZ):"
ls -l "$DATA_DIR"
echo "Total raw size: $(du -cb "$DATA_DIR"/*.csv | tail -1 | cut -f1) bytes"
sha256sum "$DATA_DIR"/*.csv > "$DATA_DIR/SHA256SUMS"

aws s3 --profile default cp "$DATA_DIR/" "$RAW_PREFIX/" --recursive
echo "Raw layer:"
aws s3 --profile default ls "$RAW_PREFIX/" --human-readable --summarize
