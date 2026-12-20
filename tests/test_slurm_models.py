from datetime import timedelta
from pathlib import Path

import pytest
from pydantic import ValidationError

from common_workflows import BashScheduler, SlurmScheduler, Task, Workflow, load_spec, resolve
from common_workflows.models import warnings_for


@pytest.mark.parametrize(
    ("values", "layout"),
    [
        ({}, (1, 1, 1)),
        ({"nodes": 3}, (3, 3, 1)),
        ({"ntasks": 6}, (1, 6, 6)),
        ({"ntasks_per_node": 3}, (1, 3, 3)),
        ({"nodes": 3, "ntasks": 12}, (3, 12, 4)),
        ({"nodes": 3, "ntasks_per_node": 4}, (3, 12, 4)),
        ({"ntasks": 12, "ntasks_per_node": 4}, (3, 12, 4)),
        ({"nodes": 3, "ntasks": 12, "ntasks_per_node": 4}, (3, 12, 4)),
    ],
)
def test_uniform_layout(values, layout):
    scheduler = SlurmScheduler(**values)
    assert (scheduler.nodes, scheduler.ntasks, scheduler.ntasks_per_node) == layout
    restored = SlurmScheduler.model_validate_json(scheduler.model_dump_json())
    assert restored in {scheduler}


@pytest.mark.parametrize(
    "values",
    [
        {"nodes": 2, "ntasks": 7},
        {"ntasks": 7, "ntasks_per_node": 2},
        {"nodes": 2, "ntasks": 7, "ntasks_per_node": 4},
        {"nodes": 0, "ntasks": 2},
        {"nodes": True},
        {"ntasks": 2.5},
        {"ntasks_per_node": -2},
        {"cpus_per_task": 0},
        {"cpus_per_node": 7, "ntasks_per_node": 2, "cpus_per_task": 4},
        {"memory_per_node_mb": 512, "memory_per_cpu_mb": 128},
        {"memory_per_node_mb": 0},
        {"memory_per_node_mb": 512, "max_memory_per_node_mb": 511},
        {
            "memory_per_cpu_mb": 100,
            "cpus_per_task": 2,
            "ntasks_per_node": 3,
            "max_memory_per_node_mb": 599,
        },
        {"wallclock": 60.1, "max_wallclock": 119},
        {"wallclock": 59, "max_wallclock": 59.9},
        {"wallclock": "1:61:00"},
        {"max_wallclock": 60},
        {"array": False, "array_parallelism": 10},
        {"array_parallelism": -1},
        {"max_array_size": 0},
        {"partition": "debug\n--account=other"},
        {"account": "account name"},
        {"partition": "--wrap"},
        {"unknown": 5},
    ],
)
def test_invalid_request(values):
    with pytest.raises(ValidationError):
        SlurmScheduler(**values)


def test_requested_resources_exclude_site_constraints_and_array_options():
    scheduler = SlurmScheduler(
        nodes=2,
        ntasks=8,
        cpus_per_task=2,
        cpus_per_node=8,
        memory_per_cpu_mb=500,
        max_memory_per_node_mb=4000,
        wallclock=timedelta(seconds=61),
        max_wallclock="00:02:00",
        partition="debug-cpu",
        account="group_A",
        array_parallelism=3,
    )
    assert scheduler.wallclock == 120
    assert scheduler.sbatch_args() == [
        "--nodes=2",
        "--ntasks=8",
        "--ntasks-per-node=4",
        "--cpus-per-task=2",
        "--time=2",
        "--partition=debug-cpu",
        "--account=group_A",
        "--mem-per-cpu=500",
    ]
    assert "--mem=512" in SlurmScheduler(memory_per_node_mb=512).sbatch_args()
    assert "--time=1441" in SlurmScheduler(wallclock="1-00:00:01").sbatch_args()


def test_yaml_profiles_and_roundtrip(tmp_path: Path):
    spec = tmp_path / "run.yaml"
    spec.write_text(
        """
schedulers:
  cpu:
    backend: slurm
    nodes: 3
    ntasks: 12
    wallclock: 61
workflow:
  scheduler: cpu
  tasks:
    - name: mesh
      commands: [mesh]
    - name: solve
      commands: [solve]
      scheduler: {backend: slurm, ntasks_per_node: 8}
    - name: collect
      commands: [collect]
      scheduler: {backend: bash}
"""
    )
    workflow, _ = load_spec(spec)
    steps = resolve(workflow)
    assert steps == resolve(Workflow.model_validate_json(workflow.model_dump_json()))
    assert steps["root/mesh"].scheduler == SlurmScheduler(
        name="cpu", nodes=3, ntasks=12, wallclock=120
    )
    assert steps["root/solve"].scheduler == SlurmScheduler(ntasks=8)
    assert steps["root/collect"].scheduler == BashScheduler()


def test_implicit_local_execution_rejected_in_mixed_tree():
    solve = Task(name="solve", commands=["solve"], scheduler=SlurmScheduler())
    collect = Task(name="collect", commands=["collect"])
    nested = Workflow(name="post", tasks=[collect])
    with pytest.raises(ValueError, match=r"explicit BashScheduler.*login node: root/post/collect"):
        resolve(Workflow(name="root", tasks=[solve, nested]))
    steps = resolve(Workflow(name="root", scheduler=BashScheduler(), tasks=[solve, nested]))
    assert isinstance(steps["root/post/collect"].scheduler, BashScheduler)
    assert isinstance(steps["root/solve"].scheduler, SlurmScheduler)


def test_bash_compatibility():
    task = Task(name="ok", commands=["true"], scheduler={"wallclock": 61})
    assert task.model_dump()["scheduler"] == {"backend": "bash", "name": "local", "wallclock": 61}
    workflow = Workflow(name="root", tasks=[task], max_parallel=3)
    assert warnings_for(workflow) == ["root: serial groups ignore max_parallel=3"]
