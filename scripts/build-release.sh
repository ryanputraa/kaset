#!/bin/sh
# Builds Reverb for every release platform into dist/, with archives and a checksum file.
#
#   scripts/build-release.sh v0.1.0
#
# The release workflow runs this on a pushed tag; it works the same on any machine with Go.
set -eu

version=${1:?usage: scripts/build-release.sh VERSION}
cd "$(dirname "$0")/.."
rm -rf dist
mkdir -p dist

for target in linux/amd64 linux/arm64 darwin/amd64 darwin/arm64 windows/amd64 windows/arm64; do
	goos=${target%/*}
	goarch=${target#*/}
	name="reverb_${version#v}_${goos}_${goarch}"
	exe=reverb
	[ "$goos" = windows ] && exe=reverb.exe

	mkdir -p "dist/$name"
	CGO_ENABLED=0 GOOS=$goos GOARCH=$goarch go build -trimpath \
		-ldflags "-s -w -X main.version=$version" -o "dist/$name/$exe" ./cmd/reverb
	cp LICENSE README.md CHANGELOG.md "dist/$name/"

	if [ "$goos" = windows ]; then
		(cd dist && zip -qr "$name.zip" "$name")
	else
		tar -C dist -czf "dist/$name.tar.gz" "$name"
	fi
	rm -rf "dist/${name:?}"
done

cd dist
if command -v sha256sum >/dev/null; then
	sha256sum -- *.tar.gz *.zip >checksums.txt
else
	shasum -a 256 -- *.tar.gz *.zip >checksums.txt
fi
cat checksums.txt
