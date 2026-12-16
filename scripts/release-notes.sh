#!/bin/sh
# Prints the CHANGELOG.md section for one version, for the release notes.
#
#   scripts/release-notes.sh v0.1.0
set -eu

version=${1:?usage: scripts/release-notes.sh VERSION}
cd "$(dirname "$0")/.."
awk -v v="${version#v}" '
	/^## / { if (found) exit; if (index($0, "[" v "]")) { found = 1; next } }
	found { print }
' CHANGELOG.md
