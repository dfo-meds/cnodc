import logging
import pathlib

__VERSION__ = "0.1.0"

MY_DIR = pathlib.Path(__file__).absolute().resolve().parent


def init_pipeman(
    app_type: str, **kwargs
):
    import gcapp.boot as gcboot

    def _on_boot(s):
        s.register_cli("pipeman.service.cli", "service")

    return gcboot.boot_system(
        app_name="pipeman",
        app_components=[app_type],
        system_cls="pipeman.system.PipemanSystem",
        env_map_files=[
            MY_DIR / ".env_map.yaml",
        ],
        init_hooks=[
            _on_boot,
        ],
        plugin_packages=[
            "pipeman.programs",
        ],
        extra_config_paths=None if app_type != "tests" else ["./tests"],
        individual_log_levels={
            "pybufrkit.coder.log": logging.WARNING,
            "azure.core.pipeline.policies.http_logging_policy": logging.WARNING,
        },
        manual_overrides={
            "medsutil.email.DelayedEmailController": "pipeman.delayed_emails.DelayedEmailsQueuer",
            "nodb.interface.NODB": "nodb.controller.NODBPostgresController",
        },
        version_no=__VERSION__,
        **kwargs
    )

def init_for_tests(
    with_long_tests: bool = False,
    with_metrics: bool = False,
    with_fast_passwords: bool = True,
    with_integration_tests: bool = False,
):

    # Setup config and logging
    init_pipeman("tests", enable_metrics=with_metrics)

    # Prevent metrics from being loaded
    if not with_metrics:
        from gcapp import metrics

        metrics.DISABLE_METRICS.set()

    # speed up password hashing for tests only!
    if with_fast_passwords:
        import medsutil.secure as s

        s.DEFAULT_PASSWORD_HASH_ITERATIONS = 1
        s.MINIMUM_ITERATIONS = 2

    # skip long tests unless requested to run (there's a lot of them)
    if not with_long_tests:
        import tests.helpers.base_test_case as btc

        btc.SKIP_LONG_TESTS.set()

    # integration tests are long tests that test the interface between two pieces of software
    if not with_integration_tests:
        import tests.helpers.base_test_case as btc

        btc.SKIP_INTEGRATION_TESTS.set()
