import nox

nox.options.parallel = 3
nox.options.error_on_missing_interpreters = True


@nox.session(
    python=["3.12", "3.13", "3.14"],
    venv_backend="uv",
    reuse_venv=True,
    allow_parallel=True,
)
def tests(session: nox.Session) -> None:
    """Run pytest with the project's locked dependencies."""
    environment = session.virtualenv.location
    session.run_install(
        "uv",
        "sync",
        "--locked",
        "--python",
        environment,
        env={"UV_PROJECT_ENVIRONMENT": environment},
    )
    session.run("python", "-m", "pytest", "-q", *session.posargs)
