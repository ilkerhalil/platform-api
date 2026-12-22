import os

from alembic import context
from sqlalchemy import create_engine

from platform_api.db.models import Base


def run() -> None:
    url = context.config.get_main_option("sqlalchemy.url") or os.environ["PLATFORM_DATABASE_URL"]
    engine = create_engine(url)
    with engine.connect() as connection:
        context.configure(connection=connection, target_metadata=Base.metadata)
        with context.begin_transaction():
            context.run_migrations()
    engine.dispose()


run()
