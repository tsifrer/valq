import asyncio
import logging
import sys

import pytest
import valkey.asyncio as valkey
from click.testing import CliRunner

from valq import Queue
from valq.cli import cli

runs = []


async def ping(value):
    runs.append(value)


queue = Queue("cli", tasks=[ping])
changes = []


async def record_change(queue, task_name, enabled):
    changes.append((queue.name, task_name, enabled, await queue.disabled()))


notifying = Queue("cli", tasks=[ping], on_task_state_change=record_change)
not_a_queue = object()


def test_help():
    result = CliRunner().invoke(cli, ["worker", "--help"])

    assert result.exit_code == 0
    assert "--burst" in result.output
    assert "--check" not in result.output


def test_worker_burst_runs_jobs_and_exits(valkey_url, mocker):
    mocker.patch.object(queue, "url", valkey_url)
    runs.clear()

    async def enqueue():
        client = valkey.from_url(valkey_url)
        await client.flushall()
        await client.aclose()
        await queue.tasks["tests.test_cli.ping"].enqueue("hi")
        await queue.close()

    asyncio.run(enqueue())
    result = CliRunner().invoke(cli, ["worker", "tests.test_cli:queue", "--burst"])

    assert result.exit_code == 0, result.output
    assert runs == ["hi"]


def test_disable_enable_and_list_share_state_with_the_python_api(valkey_url, mocker):
    mocker.patch.object(queue, "url", valkey_url)
    runner = CliRunner()
    target = "tests.test_cli:queue"

    async def flush():
        client = valkey.from_url(valkey_url)
        await client.flushall()
        await client.aclose()

    async def disabled_names():
        q = Queue("cli", url=valkey_url)
        names = await q.disabled()
        await q.close()
        return names

    asyncio.run(flush())

    result = runner.invoke(cli, ["disable", target, "tests.test_cli.ping"])
    assert result.exit_code == 0, result.output
    assert result.output == "disabled tests.test_cli.ping\n"
    assert asyncio.run(disabled_names()) == ["tests.test_cli.ping"]

    result = runner.invoke(cli, ["disable", target, "tests.test_cli.ping"])
    assert result.output == "tests.test_cli.ping was already disabled\n"

    result = runner.invoke(cli, ["disabled", target])
    assert result.output.split() == ["tests.test_cli.ping"]

    result = runner.invoke(cli, ["enable", target, "tests.test_cli.ping"])
    assert result.exit_code == 0, result.output
    assert asyncio.run(disabled_names()) == []
    assert runner.invoke(cli, ["disabled", target]).output == ""


def test_cli_state_changes_call_the_callback_before_the_queue_closes(
    valkey_url, mocker
):
    mocker.patch.object(notifying, "url", valkey_url)
    runner = CliRunner()
    target = "tests.test_cli:notifying"
    name = "tests.test_cli.ping"
    changes.clear()

    async def flush():
        client = valkey.from_url(valkey_url)
        await client.flushall()
        await client.aclose()

    asyncio.run(flush())

    for command in ["disable", "disable", "enable", "enable"]:
        result = runner.invoke(cli, [command, target, name])
        assert result.exit_code == 0, result.output
    result = runner.invoke(cli, ["disable", target, "typo"])
    assert result.exit_code != 0
    result = runner.invoke(cli, ["enable", target, "typo"])
    assert result.output == "typo was not disabled\n"

    assert changes == [("cli", name, False, [name]), ("cli", name, True, [])]


def test_cli_callback_failures_keep_the_command_result(valkey_url, mocker, caplog):
    mocker.patch.object(notifying, "url", valkey_url)
    mocker.patch.object(
        notifying,
        "on_task_state_change",
        mocker.AsyncMock(side_effect=RuntimeError("webhook down")),
    )
    runner = CliRunner()
    name = "tests.test_cli.ping"

    result = runner.invoke(cli, ["disable", "tests.test_cli:notifying", name])
    assert result.exit_code == 0, result.output
    assert result.output == f"disabled {name}\n"
    result = runner.invoke(cli, ["enable", "tests.test_cli:notifying", name])
    assert result.exit_code == 0, result.output
    assert result.output == f"enabled {name}\n"
    assert caplog.text.count("on_task_state_change failed") == 2


def test_disable_rejects_an_unknown_function():
    result = CliRunner().invoke(cli, ["disable", "tests.test_cli:queue", "typo"])

    assert result.exit_code != 0
    assert "has no task named 'typo'" in result.output


def test_worker_rejects_bad_path():
    result = CliRunner().invoke(cli, ["worker", "tests.test_cli"])

    assert result.exit_code != 0
    assert "module:queue" in result.output


def test_worker_rejects_non_queue():
    result = CliRunner().invoke(cli, ["worker", "tests.test_cli:not_a_queue"])

    assert result.exit_code != 0
    assert "is not an valq Queue" in result.output


@pytest.fixture
def bare_logging(mocker):
    mocker.patch("valq.cli.run_worker", mocker.AsyncMock())
    root, valq_logger = logging.getLogger(), logging.getLogger("valq")
    handlers, level, valq_level = root.handlers[:], root.level, valq_logger.level
    sys.modules.pop("tests.logging_app", None)

    def bare():
        root.handlers.clear()
        return root

    yield bare
    root.handlers[:] = handlers
    root.setLevel(level)
    valq_logger.setLevel(valq_level)
    sys.modules.pop("tests.logging_app", None)


def test_worker_sets_up_logging_when_the_app_does_not(bare_logging):
    root = bare_logging()

    result = CliRunner().invoke(cli, ["worker", "tests.test_cli:queue"])

    assert result.exit_code == 0, result.output
    assert len(root.handlers) == 1
    assert root.level == logging.INFO
    assert logging.getLogger("valq").handlers == []


def test_worker_leaves_logging_configured_by_the_app_alone(bare_logging):
    root = bare_logging()

    result = CliRunner().invoke(cli, ["worker", "tests.logging_app:queue"])

    from tests.logging_app import handler

    assert result.exit_code == 0, result.output
    assert root.handlers == [handler]
    assert logging.getLogger("valq").handlers == []


def test_verbose_turns_on_valq_debug_logging(bare_logging):
    bare_logging()

    result = CliRunner().invoke(cli, ["worker", "tests.test_cli:queue", "-v"])

    assert result.exit_code == 0, result.output
    assert logging.getLogger("valq").level == logging.DEBUG
