"""Command line entry point (`lakehouse <command>`); commands arrive in later milestones."""

import logging

logger = logging.getLogger(__name__)


def main() -> None:
    """Run the lakehouse CLI (stub until M1 adds typer commands)."""
    logging.basicConfig(level=logging.INFO)
    logger.info("lakehouse CLI is a stub; commands arrive in later milestones")
