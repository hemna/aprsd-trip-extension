import click

from aprsd.cli_helper import AliasedGroup
from aprsd.main import cli


@cli.group(cls=AliasedGroup, aliases=['trip'], help="APRSD Extension to run the TRIP service")
@click.pass_context
def trip(ctx):
    pass
