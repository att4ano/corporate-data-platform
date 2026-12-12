"""Run the acceptance scenario on a disposable Compose stack."""
from checks.acceptance import verify
from pipeline.postgres import connect


if __name__ == "__main__":
    with connect() as connection:
        verify(connection)
