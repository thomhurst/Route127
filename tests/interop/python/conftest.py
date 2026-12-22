"""Reports the SDK version and the scenario results in the form that run.sh reads."""

import pytest

from connection import SDK_VERSION


def pytest_report_header():
    return f"sdk: {SDK_VERSION}"


@pytest.hookimpl(wrapper=True)
def pytest_runtest_makereport(item, call):
    report = yield
    marker = item.get_closest_marker("scenario")
    # An error in the set-up or the clean-up of a test is also a failure of its scenario.
    if marker and (report.when == "call" or not report.passed):
        terminal = item.config.pluginmanager.get_plugin("terminalreporter")
        terminal.ensure_newline()
        terminal.write_line(f"scenario {marker.args[0]}: {report.outcome}")
    return report
