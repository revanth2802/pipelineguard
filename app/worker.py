import asyncio

from app.config import get_settings
from app.jobs import worker_loop
from app.storage import create_storage


def main() -> None:
    settings = get_settings()
    storage, storage_name = create_storage(settings)
    asyncio.run(worker_loop(settings, storage, storage_name))


if __name__ == "__main__":
    main()
