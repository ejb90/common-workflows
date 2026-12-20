FROM debian:trixie-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0
ARG SLURM=24.11.5-4+deb13u1
# Freeze transitive system dependencies as well as the Slurm packages.
RUN echo 'deb [check-valid-until=no] http://snapshot.debian.org/archive/debian/20261215T000000Z/ trixie main' > /etc/apt/sources.list \
    && rm /etc/apt/sources.list.d/debian.sources \
    && apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
    slurm-client=$SLURM slurmd=$SLURM slurmctld=$SLURM slurmdbd=$SLURM \
    slurm-wlm-mysql-plugin=$SLURM mariadb-server=1:11.8.9+ds-0+deb13u1 \
    munge=0.5.16-1.1~deb13u1 python3-venv ca-certificates \
    && useradd -m runner && rm -rf /var/lib/apt/lists/*
WORKDIR /opt/workflows
COPY pyproject.toml uv.lock ./
RUN python3 -m venv /opt/tools && /opt/tools/bin/pip install uv==0.9.26 \
    && /opt/tools/bin/uv sync --locked --no-install-project --python /usr/bin/python3
ENV PATH="/opt/workflows/.venv/bin:${PATH}" PYTHONPATH=/opt/workflows/src
# Run the CLI from the read-only source mount using the locked environment.
RUN printf '%s\n' '#!/opt/workflows/.venv/bin/python' 'from common_workflows.cli import main' 'main()' > /usr/local/bin/common-workflows \
    && chmod +x /usr/local/bin/common-workflows
COPY integration/slurm/start.sh integration/slurm/pytest.sh integration/slurm/
ENTRYPOINT ["bash", "integration/slurm/start.sh"]
