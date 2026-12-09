"""st-cli entry point."""

import logging

import click

from st_cli import __version__
from st_cli.constants import SITE, SITE_DOMAINS
from st_cli.commands import (
    aso_keywords_cmd,
    aso_rankings_cmd,
    auth_cmd,
    batch_cmd,
    fetch_cmd,
    landscape_cmd,
    landscape_report_cmd,
    snapshot_cmd,
    snapshot_report_cmd,
    status_cmd,
    version_cmd,
)


@click.group()
@click.version_option(version=__version__, prog_name="st")
@click.option("-v", "--verbose", is_flag=True, help="Verbose logging on stderr")
@click.option("--site", type=click.Choice(list(SITE_DOMAINS)), envvar="ST_SITE", default="global", show_default=True)
@click.pass_context
def cli(ctx: click.Context, verbose: bool, site: str) -> None:
    """Sensor Tower CLI — cookies from browser (st login) or ~/.config/st-cli."""
    token = SITE.set(site)
    ctx.call_on_close(lambda: SITE.reset(token))
    ctx.ensure_object(dict)
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.WARNING,
        format="%(levelname)s %(message)s",
    )


cli.add_command(auth_cmd.login)
cli.add_command(auth_cmd.logout)
cli.add_command(status_cmd.status)
cli.add_command(fetch_cmd.fetch)
cli.add_command(aso_keywords_cmd.aso_keywords)
cli.add_command(version_cmd.version)
cli.add_command(batch_cmd.batch)
cli.add_command(snapshot_cmd.snapshot)
cli.add_command(snapshot_report_cmd.snapshot_report)
cli.add_command(landscape_cmd.landscape)
cli.add_command(landscape_report_cmd.landscape_report)
cli.add_command(aso_rankings_cmd.aso_rankings)
