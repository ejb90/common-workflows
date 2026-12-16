# Shared by run.sh and dev.sh, from the repository root.
image=common-workflows-slurm:local
owner_label=common-workflows.slurm-image
inputs_label=common-workflows.slurm-inputs

cleanup_slurm_images() {
    # Docker's default image prune only removes dangling, unused images.
    docker image prune --force --filter "label=$owner_label=1" >/dev/null
}

prepare_slurm_image() {
    local inputs current folder
    inputs=$(LC_ALL=C shasum -a 256 pyproject.toml uv.lock integration/slurm/{Dockerfile,Dockerfile.dockerignore,start.sh,pytest.sh} |
        LC_ALL=C shasum -a 256 | cut -d' ' -f1)
    current=$(docker image inspect --format "{{index .Config.Labels \"$inputs_label\"}}" "$image" 2>/dev/null || true)
    if [[ $current != "$inputs" ]]; then
        echo "Building $image (new or changed Slurm environment)..."
        docker build -q -t "$image" --label "$owner_label=1" --label "$inputs_label=$inputs" \
            -f integration/slurm/Dockerfile .
    else
        echo "Reusing $image"
    fi
    cleanup_slurm_images
    mounts=()
    for folder in src tests examples; do
        mounts+=(--mount "type=bind,source=$PWD/$folder,target=/opt/workflows/$folder,readonly")
    done
}
