from app.config import get_settings
from app.jobs import enqueue_job
from app.storage import create_storage


def main() -> None:
    settings = get_settings()
    storage, _ = create_storage(settings)
    batch_id = storage.latest_batch_id()
    if not batch_id:
        print("No batch available; scheduled scan skipped.")
        return
    job = enqueue_job(storage, "scan", batch_id)
    print(f"Queued scheduled scan {job.id} for {batch_id}.")


if __name__ == "__main__":
    main()
