import asyncio
import logging
import os
import sys
from importlib import import_module

import click

from .queue import Queue
from .version import VERSION


def import_queue(path):
    if os.getcwd() not in sys.path:
        sys.path.insert(0, os.getcwd())
    module_name, sep, attr = path.partition(":")
    if not sep or not module_name or not attr:
        raise click.BadParameter(f"expected <module:queue>, got {path!r}")
    try:
        queue = getattr(import_module(module_name), attr)
    except (ImportError, AttributeError) as e:
        raise click.BadParameter(f"cannot import {path!r}: {e}") from e
    if not isinstance(queue, Queue):
        raise click.BadParameter(f"{path!r} is not an valq Queue")
    return queue


@click.group("valq")
@click.version_option(VERSION, "-V", "--version", prog_name="valq")
def cli():
    pass


@cli.command()
@click.argument("queue")
@click.option("--burst", is_flag=True, help="Exit once the queue is empty.")
@click.option("-v", "--verbose", is_flag=True, help="Enable debug logging.")
def worker(queue, burst, verbose):
    """Run a worker for QUEUE, given as <module:queue>."""
    queue = import_queue(queue)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    if verbose:
        logging.getLogger("valq").setLevel(logging.DEBUG)
    asyncio.run(run_worker(queue, burst))


async def run_worker(queue, burst):
    try:
        await queue.run(burst=burst)
    finally:
        await queue.close()


@cli.command()
@click.argument("queue")
@click.argument("function")
def disable(queue, function):
    """Disable FUNCTION on QUEUE, dropping its waiting jobs."""
    queue = import_queue(queue)
    if function not in queue.tasks:
        raise click.BadParameter(
            f"{queue!r} has no task named {function!r}", param_hint="FUNCTION"
        )
    changed = asyncio.run(with_queue(queue, lambda q: q.disable(function)))
    click.echo(
        f"disabled {function}" if changed else f"{function} was already disabled"
    )


@cli.command()
@click.argument("queue")
@click.argument("function")
def enable(queue, function):
    """Enable FUNCTION on QUEUE again."""
    queue = import_queue(queue)
    changed = asyncio.run(with_queue(queue, lambda q: q.enable(function)))
    click.echo(f"enabled {function}" if changed else f"{function} was not disabled")


@cli.command()
@click.argument("queue")
def disabled(queue):
    """List disabled functions on QUEUE."""
    queue = import_queue(queue)
    for name in asyncio.run(with_queue(queue, lambda q: q.disabled())):
        click.echo(name)


async def with_queue(queue, action):
    try:
        return await action(queue)
    finally:
        await queue.close()
