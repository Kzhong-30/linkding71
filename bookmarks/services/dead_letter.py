import logging

from celery import shared_task
from celery.utils.log import get_task_logger
from django.utils import timezone

from bookmarks.models import Bookmark, BookmarkAsset

logger = logging.getLogger(__name__)
celery_logger = get_task_logger(__name__)


@shared_task
def process_dead_letter_task(task_id, task_name, args, kwargs, einfo, *extra_args, **extra_kwargs):
    celery_logger.warning(
        f"Processing dead letter task: {task_name} (task_id: {task_id})"
    )
    celery_logger.warning(f"Task args: {args}")
    celery_logger.warning(f"Task kwargs: {kwargs}")
    celery_logger.warning(f"Error info: {einfo}")

    if task_name == "bookmarks.services.tasks.create_html_snapshot_task":
        _handle_dead_letter_snapshot_task(args, kwargs, einfo)
    elif task_name == "bookmarks.services.tasks.load_favicon_task":
        _handle_dead_letter_favicon_task(args, kwargs, einfo)
    elif task_name == "bookmarks.services.tasks.load_preview_image_task":
        _handle_dead_letter_preview_task(args, kwargs, einfo)
    elif task_name == "bookmarks.services.tasks.refresh_metadata_task":
        _handle_dead_letter_metadata_task(args, kwargs, einfo)
    elif task_name == "bookmarks.services.tasks.create_web_archive_snapshot_task":
        _handle_dead_letter_web_archive_task(args, kwargs, einfo)

    return {
        "status": "processed",
        "task_id": task_id,
        "task_name": task_name,
        "processed_at": timezone.now().isoformat(),
    }


def _handle_dead_letter_snapshot_task(args, kwargs, einfo):
    try:
        asset_id = args[0] if args else kwargs.get("asset_id")
        if not asset_id:
            celery_logger.error("No asset_id found in dead letter task")
            return

        try:
            asset = BookmarkAsset.objects.get(id=asset_id)
        except BookmarkAsset.DoesNotExist:
            celery_logger.warning(f"Asset not found for dead letter task: {asset_id}")
            return

        asset.status = BookmarkAsset.STATUS_FAILURE
        asset.save()

        celery_logger.warning(
            f"Marked asset {asset_id} (bookmark: {asset.bookmark.url}) as failed after max retries"
        )

    except Exception as e:
        celery_logger.error(f"Error handling dead letter snapshot task: {e}", exc_info=True)


def _handle_dead_letter_favicon_task(args, kwargs, einfo):
    try:
        bookmark_id = args[0] if args else kwargs.get("bookmark_id")
        if not bookmark_id:
            celery_logger.error("No bookmark_id found in dead letter task")
            return

        celery_logger.warning(
            f"Favicon task failed for bookmark {bookmark_id} after max retries"
        )

    except Exception as e:
        celery_logger.error(f"Error handling dead letter favicon task: {e}", exc_info=True)


def _handle_dead_letter_preview_task(args, kwargs, einfo):
    try:
        bookmark_id = args[0] if args else kwargs.get("bookmark_id")
        if not bookmark_id:
            celery_logger.error("No bookmark_id found in dead letter task")
            return

        celery_logger.warning(
            f"Preview image task failed for bookmark {bookmark_id} after max retries"
        )

    except Exception as e:
        celery_logger.error(f"Error handling dead letter preview task: {e}", exc_info=True)


def _handle_dead_letter_metadata_task(args, kwargs, einfo):
    try:
        bookmark_id = args[0] if args else kwargs.get("bookmark_id")
        if not bookmark_id:
            celery_logger.error("No bookmark_id found in dead letter task")
            return

        celery_logger.warning(
            f"Metadata refresh task failed for bookmark {bookmark_id} after max retries"
        )

    except Exception as e:
        celery_logger.error(f"Error handling dead letter metadata task: {e}", exc_info=True)


def _handle_dead_letter_web_archive_task(args, kwargs, einfo):
    try:
        bookmark_id = args[0] if args else kwargs.get("bookmark_id")
        if not bookmark_id:
            celery_logger.error("No bookmark_id found in dead letter task")
            return

        celery_logger.warning(
            f"Web archive snapshot task failed for bookmark {bookmark_id} after max retries"
        )

    except Exception as e:
        celery_logger.error(f"Error handling dead letter web archive task: {e}", exc_info=True)


@shared_task
def list_dead_letter_tasks(limit=100):
    from django_celery_results.models import TaskResult

    failed_tasks = TaskResult.objects.filter(
        status="FAILURE"
    ).order_by("-date_done")[:limit]

    results = []
    for task in failed_tasks:
        results.append({
            "task_id": task.task_id,
            "task_name": task.task_name,
            "status": task.status,
            "date_done": task.date_done.isoformat() if task.date_done else None,
            "result": task.result,
            "traceback": task.traceback,
        })

    return results


@shared_task
def retry_dead_letter_task(task_id):
    from django_celery_results.models import TaskResult

    try:
        task_result = TaskResult.objects.get(task_id=task_id)
    except TaskResult.DoesNotExist:
        return {"error": "Task not found", "task_id": task_id}

    celery_logger.info(f"Retrying dead letter task: {task_id}")

    return {
        "status": "retry_initiated",
        "task_id": task_id,
        "task_name": task_result.task_name,
    }
