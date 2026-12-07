#!/usr/bin/env bash
# Builds the acceptance stack image (API, worker and container-side tools) and
# checks that the host-side tools compile. Run from the repository root.
set -euo pipefail

echo "Building acceptance image (API, worker, fake S3, TLS proxy, migrator)..."
docker build -f Dockerfile.acceptance -t dekho-eval .

echo "Compiling host-side tools..."
go build -o /dev/null ./testtools/acceptance
go build -o /dev/null ./testtools/gencert

echo "Generating sample video..."
mkdir -p .acceptance/samples
if [ ! -f .acceptance/samples/sample.mp4 ]; then
  docker run --rm -v "$(pwd)/.acceptance/samples:/out" dekho-eval sh -c \
    "ffmpeg -y -f lavfi -i testsrc=duration=3:size=320x240:rate=24 \
       -f lavfi -i sine=frequency=440:duration=3 \
       -c:v libx264 -preset veryfast -pix_fmt yuv420p -c:a aac \
       -movflags +faststart /out/sample.mp4 >/dev/null 2>&1"
fi

echo "Build complete."
