#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
source integration/slurm/image.sh
prepare_slurm_image
network=$(docker network create --internal "cwtest-$$-$RANDOM")
cleanup() {
    if [[ -n ${id:-} ]]; then docker container rm -f "$id" >/dev/null; fi
    docker network rm "$network" >/dev/null
    cleanup_slurm_images
}
trap cleanup EXIT
id=$(docker create --init --network "$network" --hostname cwtest "${mounts[@]}" -e "CI=${CI:-}" "$image" test "$@")
docker start -a "$id"
