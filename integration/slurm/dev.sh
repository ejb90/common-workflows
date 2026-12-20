#!/usr/bin/env bash
# Keep one isolated cluster running while editing the checkout.
set -euo pipefail
cd "$(dirname "$0")/../.."
source integration/slurm/image.sh
name=common-workflows-slurm-dev
label=common-workflows.slurm-dev
action=${1:-help}
if (($#)); then shift; fi

usage() {
    cat <<'HELP'
Usage: bash integration/slurm/dev.sh COMMAND
  up                 Build and start the development cluster
  status             Show partition and queue
  test [pytest args] Run Slurm cases, e.g. test -k parallel
  shell              Open Bash as runner in /work
  exec COMMAND ...   Run a non-interactive command as runner in /work
  down               Remove the cluster, including all files in /work
HELP
}

container_id() {
    local id
    id=$(docker container inspect --format '{{.Id}}' "$name" 2>/dev/null) || return 0
    if [[ $(docker container inspect --format '{{index .Config.Labels "common-workflows.slurm-dev"}}' "$id") == "$PWD" ]]; then
        echo "$id"
    fi
}

start() {
    if docker container inspect "$name" >/dev/null 2>&1; then
        echo "Container $name already exists. Check dev.sh status." >&2
        exit 1
    fi
    prepare_slurm_image
    network=$(docker network create --internal --label "$label=$PWD" "$name")
    if ! id=$(docker run --init -d --name "$name" --hostname cwtest --network "$network" \
        --label "$label=$PWD" "${mounts[@]}" "$image" dev); then
        docker network rm "$network" >/dev/null
        exit 1
    fi
    echo "Starting controller, accounting and worker..."
    for _ in {1..90}; do
        if docker exec "$id" test -f /run/slurm/ready 2>/dev/null; then
            docker exec -u runner "$id" sinfo
            echo "Ready. Run bash integration/slurm/dev.sh test or bash integration/slurm/dev.sh shell"
            return
        fi
        [[ $(docker inspect -f '{{.State.Running}}' "$id") == true ]] || break
        sleep 1
    done
    docker logs "$id" >&2
    echo "Startup failed. Use dev.sh down to remove this cluster." >&2
    exit 1
}

case "$action" in
    up) start; exit ;;
    help|-h|--help) usage; exit ;;
    down|status|shell|test|exec) ;;
    *) usage >&2; exit 2 ;;
esac
id=$(container_id)
if [[ -z $id ]]; then
    echo "No development container for this checkout. Start it with dev.sh up." >&2
    exit 1
fi
runner=(docker exec -u runner -e HOME=/home/runner -w /work)
case "$action" in
    status) "${runner[@]}" "$id" sinfo; "${runner[@]}" "$id" squeue ;;
    test) "${runner[@]}" "$id" bash /opt/workflows/integration/slurm/pytest.sh "$@" ;;
    shell) "${runner[@]}" -it "$id" bash ;;
    exec) "${runner[@]}" "$id" "$@" ;;
    down)
        docker container rm -f "$id" >/dev/null
        if [[ $(docker network inspect --format '{{index .Labels "common-workflows.slurm-dev"}}' "$name") == "$PWD" ]]; then
            docker network rm "$name" >/dev/null
        fi
        cleanup_slurm_images
        echo "Development cluster removed."
        ;;
esac
