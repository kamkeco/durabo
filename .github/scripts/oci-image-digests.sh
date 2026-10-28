#!/usr/bin/env bash
# Print the images in an OCI archive that docker buildx wrote (--output type=oci), one
# "<manifest digest> <platform>" line each. Attestation manifests (the SBOM and the provenance) are
# left out: they record when and how the image was built, so two builds of one commit differ there
# while their images must not. The release dry run builds the tools image twice and compares the
# two lists. Needs jq.
#   .github/scripts/oci-image-digests.sh <archive.tar>
set -euo pipefail

archive=${1:?usage: oci-image-digests.sh <archive.tar>}
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
tar -xf "$archive" -C "$dir"

# images <index file>: the image manifests an index lists, following nested indexes.
images() {
  local media_type digest platform
  jq -r '.manifests[]
    | select(.annotations["vnd.docker.reference.type"] != "attestation-manifest")
    | [.mediaType, .digest,
       ([.platform.os, .platform.architecture, .platform.variant] | map(select(. != null)) | join("/"))]
    | @tsv' "$1" |
    while IFS=$'\t' read -r media_type digest platform; do
      case $media_type in
        *.index.v1+json | *.manifest.list.v2+json) images "$dir/blobs/${digest/://}" ;;
        *) printf '%s %s\n' "$digest" "${platform:-unknown}" ;;
      esac
    done
}

found=$(images "$dir/index.json" | LC_ALL=C sort)
if [ -z "$found" ]; then
  echo "$archive: no image manifest in it" >&2
  exit 1
fi
printf '%s\n' "$found"
