import functools
import logging

import waybackpy
from celery import shared_task
from celery.exceptions import SoftTimeLimitExceeded
from celery.utils.log import get_task_logger
from django.conf import settings
from django.contrib.auth.models import User
from django.db.models import Q
from django.utils import timezone
from huey import crontab
from huey.contrib.djhuey import HUEY as huey
from huey.exceptions import TaskLockedException
from waybackpy.exceptions import TooManyRequestsError, WaybackError

from bookmarks.models import Bookmark, BookmarkAsset, UserProfile
from bookmarks.services import assets, favicon_loader, preview_image_loader
from bookmarks.services.website_loader import DEFAULT_USER_AGENT, load_website_metadata

logger = logging.getLogger(__name__)
celery_logger = get_task_logger(__name__)


def is_web_archive_integration_active(user: User) -> bool:
    background_tasks_enabled = not settings.LD_DISABLE_BACKGROUND_TASKS
    web_archive_integration_enabled = (
        user.profile.web_archive_integration
        == UserProfile.WEB_ARCHIVE_INTEGRATION_ENABLED
    )

    return background_tasks_enabled and web_archive_integration_enabled


def create_web_archive_snapshot(user: User, bookmark: Bookmark, force_update: bool):
    if is_web_archive_integration_active(user):
        if hasattr(settings, 'LD_USE_CELERY') and settings.LD_USE_CELERY:
            create_web_archive_snapshot_task.delay(bookmark.id, force_update)
        else:
            _create_web_archive_snapshot_task(bookmark.id, force_update)


def _create_snapshot(bookmark: Bookmark):
    logger.info(f"Create new snapshot for bookmark. url={bookmark.url}...")
    archive = waybackpy.WaybackMachineSaveAPI(
        bookmark.url, DEFAULT_USER_AGENT, max_tries=1
    )
    archive.save()
    bookmark.web_archive_snapshot_url = archive.archive_url
    bookmark.save(update_fields=["web_archive_snapshot_url"])
    logger.info(f"Successfully created new snapshot for bookmark:. url={bookmark.url}")


@shared_task(
    bind=True,
    autoretry_for=(Exception, SoftTimeLimitExceeded),
    retry_kwargs={
        'max_retries': getattr(settings, 'LD_CELERY_MAX_RETRIES', 3),
        'countdown': getattr(settings, 'LD_CELERY_RETRY_DELAY', 60),
    },
    retry_backoff=getattr(settings, 'LD_CELERY_RETRY_BACKOFF', 4),
)
def create_web_archive_snapshot_task(self, bookmark_id: int, force_update: bool):
    try:
        bookmark = Bookmark.objects.get(id=bookmark_id)
    except Bookmark.DoesNotExist:
        return

    if bookmark.web_archive_snapshot_url and not force_update:
        return

    try:
        _create_snapshot(bookmark)
        return
    except TooManyRequestsError:
        celery_logger.error(
            f"Failed to create snapshot due to rate limiting. url={bookmark.url}"
        )
        raise self.retry(exc=TooManyRequestsError("Rate limited"), countdown=300)
    except WaybackError as error:
        celery_logger.error(
            f"Failed to create snapshot. url={bookmark.url}",
            exc_info=error,
        )
        raise


def _create_web_archive_snapshot_task(bookmark_id: int, force_update: bool):
    try:
        bookmark = Bookmark.objects.get(id=bookmark_id)
    except Bookmark.DoesNotExist:
        return

    if bookmark.web_archive_snapshot_url and not force_update:
        return

    try:
        _create_snapshot(bookmark)
        return
    except TooManyRequestsError:
        logger.error(
            f"Failed to create snapshot due to rate limiting. url={bookmark.url}"
        )
    except WaybackError as error:
        logger.error(
            f"Failed to create snapshot. url={bookmark.url}",
            exc_info=error,
        )


def is_favicon_feature_active(user: User) -> bool:
    background_tasks_enabled = not settings.LD_DISABLE_BACKGROUND_TASKS

    return background_tasks_enabled and user.profile.enable_favicons


def is_preview_feature_active(user: User) -> bool:
    return (
        user.profile.enable_preview_images and not settings.LD_DISABLE_BACKGROUND_TASKS
    )


def load_favicon(user: User, bookmark: Bookmark):
    if is_favicon_feature_active(user):
        if hasattr(settings, 'LD_USE_CELERY') and settings.LD_USE_CELERY:
            load_favicon_task.delay(bookmark.id)
        else:
            _load_favicon_task(bookmark.id)


@shared_task(
    bind=True,
    autoretry_for=(Exception, SoftTimeLimitExceeded),
    retry_kwargs={
        'max_retries': getattr(settings, 'LD_CELERY_MAX_RETRIES', 3),
        'countdown': getattr(settings, 'LD_CELERY_RETRY_DELAY', 60),
    },
    retry_backoff=getattr(settings, 'LD_CELERY_RETRY_BACKOFF', 4),
)
def load_favicon_task(self, bookmark_id: int):
    try:
        bookmark = Bookmark.objects.get(id=bookmark_id)
    except Bookmark.DoesNotExist:
        return

    celery_logger.info(f"Load favicon for bookmark. url={bookmark.url}")

    new_favicon_file = favicon_loader.load_favicon(bookmark.url)

    if new_favicon_file != bookmark.favicon_file:
        bookmark.favicon_file = new_favicon_file
        bookmark.save(update_fields=["favicon_file"])
        celery_logger.info(
            f"Successfully updated favicon for bookmark. url={bookmark.url} icon={new_favicon_file}"
        )


def _load_favicon_task(bookmark_id: int):
    try:
        bookmark = Bookmark.objects.get(id=bookmark_id)
    except Bookmark.DoesNotExist:
        return

    logger.info(f"Load favicon for bookmark. url={bookmark.url}")

    new_favicon_file = favicon_loader.load_favicon(bookmark.url)

    if new_favicon_file != bookmark.favicon_file:
        bookmark.favicon_file = new_favicon_file
        bookmark.save(update_fields=["favicon_file"])
        logger.info(
            f"Successfully updated favicon for bookmark. url={bookmark.url} icon={new_favicon_file}"
        )


def schedule_bookmarks_without_favicons(user: User):
    if is_favicon_feature_active(user):
        if hasattr(settings, 'LD_USE_CELERY') and settings.LD_USE_CELERY:
            schedule_bookmarks_without_favicons_task.delay(user.id)
        else:
            _schedule_bookmarks_without_favicons_task(user.id)


@shared_task
def schedule_bookmarks_without_favicons_task(user_id: int):
    user = User.objects.get(id=user_id)
    bookmarks = Bookmark.objects.filter(favicon_file__exact="", owner=user)

    for bookmark in bookmarks:
        load_favicon_task.delay(bookmark.id)


def _schedule_bookmarks_without_favicons_task(user_id: int):
    user = User.objects.get(id=user_id)
    bookmarks = Bookmark.objects.filter(favicon_file__exact="", owner=user)

    for bookmark in bookmarks:
        _load_favicon_task(bookmark.id)


def schedule_refresh_favicons(user: User):
    if is_favicon_feature_active(user) and settings.LD_ENABLE_REFRESH_FAVICONS:
        if hasattr(settings, 'LD_USE_CELERY') and settings.LD_USE_CELERY:
            schedule_refresh_favicons_task.delay(user.id)
        else:
            _schedule_refresh_favicons_task(user.id)


@shared_task
def schedule_refresh_favicons_task(user_id: int):
    user = User.objects.get(id=user_id)
    bookmarks = Bookmark.objects.filter(owner=user)

    for bookmark in bookmarks:
        load_favicon_task.delay(bookmark.id)


def _schedule_refresh_favicons_task(user_id: int):
    user = User.objects.get(id=user_id)
    bookmarks = Bookmark.objects.filter(owner=user)

    for bookmark in bookmarks:
        _load_favicon_task(bookmark.id)


def load_preview_image(user: User, bookmark: Bookmark):
    if is_preview_feature_active(user):
        if hasattr(settings, 'LD_USE_CELERY') and settings.LD_USE_CELERY:
            load_preview_image_task.delay(bookmark.id)
        else:
            _load_preview_image_task(bookmark.id)


@shared_task(
    bind=True,
    autoretry_for=(Exception, SoftTimeLimitExceeded),
    retry_kwargs={
        'max_retries': getattr(settings, 'LD_CELERY_MAX_RETRIES', 3),
        'countdown': getattr(settings, 'LD_CELERY_RETRY_DELAY', 60),
    },
    retry_backoff=getattr(settings, 'LD_CELERY_RETRY_BACKOFF', 4),
)
def load_preview_image_task(self, bookmark_id: int):
    try:
        bookmark = Bookmark.objects.get(id=bookmark_id)
    except Bookmark.DoesNotExist:
        return

    celery_logger.info(f"Load preview image for bookmark. url={bookmark.url}")

    new_preview_image_file = preview_image_loader.load_preview_image(bookmark.url)

    if new_preview_image_file != bookmark.preview_image_file:
        bookmark.preview_image_file = new_preview_image_file or ""
        bookmark.save(update_fields=["preview_image_file"])
        celery_logger.info(
            f"Successfully updated preview image for bookmark. url={bookmark.url} preview_image_file={new_preview_image_file}"
        )


def _load_preview_image_task(bookmark_id: int):
    try:
        bookmark = Bookmark.objects.get(id=bookmark_id)
    except Bookmark.DoesNotExist:
        return

    logger.info(f"Load preview image for bookmark. url={bookmark.url}")

    new_preview_image_file = preview_image_loader.load_preview_image(bookmark.url)

    if new_preview_image_file != bookmark.preview_image_file:
        bookmark.preview_image_file = new_preview_image_file or ""
        bookmark.save(update_fields=["preview_image_file"])
        logger.info(
            f"Successfully updated preview image for bookmark. url={bookmark.url} preview_image_file={new_preview_image_file}"
        )


def schedule_bookmarks_without_previews(user: User):
    if is_preview_feature_active(user):
        if hasattr(settings, 'LD_USE_CELERY') and settings.LD_USE_CELERY:
            schedule_bookmarks_without_previews_task.delay(user.id)
        else:
            _schedule_bookmarks_without_previews_task(user.id)


@shared_task
def schedule_bookmarks_without_previews_task(user_id: int):
    user = User.objects.get(id=user_id)
    bookmarks = Bookmark.objects.filter(
        Q(preview_image_file__exact=""),
        owner=user,
    )

    for bookmark in bookmarks:
        try:
            load_preview_image_task.delay(bookmark.id)
        except Exception as exc:
            celery_logger.exception(exc)


def _schedule_bookmarks_without_previews_task(user_id: int):
    user = User.objects.get(id=user_id)
    bookmarks = Bookmark.objects.filter(
        Q(preview_image_file__exact=""),
        owner=user,
    )

    for bookmark in bookmarks:
        try:
            _load_preview_image_task(bookmark.id)
        except Exception as exc:
            logging.exception(exc)


def refresh_metadata(bookmark: Bookmark):
    if not settings.LD_DISABLE_BACKGROUND_TASKS:
        if hasattr(settings, 'LD_USE_CELERY') and settings.LD_USE_CELERY:
            refresh_metadata_task.delay(bookmark.id)
        else:
            _refresh_metadata_task(bookmark.id)


@shared_task(
    bind=True,
    autoretry_for=(Exception, SoftTimeLimitExceeded),
    retry_kwargs={
        'max_retries': getattr(settings, 'LD_CELERY_MAX_RETRIES', 3),
        'countdown': getattr(settings, 'LD_CELERY_RETRY_DELAY', 60),
    },
    retry_backoff=getattr(settings, 'LD_CELERY_RETRY_BACKOFF', 4),
)
def refresh_metadata_task(self, bookmark_id: int):
    try:
        bookmark = Bookmark.objects.get(id=bookmark_id)
    except Bookmark.DoesNotExist:
        return

    celery_logger.info(f"Refresh metadata for bookmark. url={bookmark.url}")

    metadata = load_website_metadata(bookmark.url)
    if metadata.title:
        bookmark.title = metadata.title
    if metadata.description:
        bookmark.description = metadata.description
    bookmark.date_modified = timezone.now()

    bookmark.save()
    celery_logger.info(f"Successfully refreshed metadata for bookmark. url={bookmark.url}")


def _refresh_metadata_task(bookmark_id: int):
    try:
        bookmark = Bookmark.objects.get(id=bookmark_id)
    except Bookmark.DoesNotExist:
        return

    logger.info(f"Refresh metadata for bookmark. url={bookmark.url}")

    metadata = load_website_metadata(bookmark.url)
    if metadata.title:
        bookmark.title = metadata.title
    if metadata.description:
        bookmark.description = metadata.description
    bookmark.date_modified = timezone.now()

    bookmark.save()
    logger.info(f"Successfully refreshed metadata for bookmark. url={bookmark.url}")


def is_html_snapshot_feature_active() -> bool:
    return settings.LD_ENABLE_SNAPSHOTS and not settings.LD_DISABLE_BACKGROUND_TASKS


def create_html_snapshot(bookmark: Bookmark):
    if not is_html_snapshot_feature_active():
        return

    asset = assets.create_snapshot_asset(bookmark)
    asset.save()

    if hasattr(settings, 'LD_USE_CELERY') and settings.LD_USE_CELERY:
        create_html_snapshot_task.delay(asset.id)


def create_html_snapshots(bookmark_list: list[Bookmark]):
    if not is_html_snapshot_feature_active():
        return

    assets_to_create = []
    for bookmark in bookmark_list:
        asset = assets.create_snapshot_asset(bookmark)
        assets_to_create.append(asset)

    created_assets = BookmarkAsset.objects.bulk_create(assets_to_create)

    if hasattr(settings, 'LD_USE_CELERY') and settings.LD_USE_CELERY:
        for asset in created_assets:
            create_html_snapshot_task.delay(asset.id)


@shared_task(
    bind=True,
    autoretry_for=(Exception, SoftTimeLimitExceeded),
    retry_kwargs={
        'max_retries': getattr(settings, 'LD_CELERY_MAX_RETRIES', 3),
        'countdown': getattr(settings, 'LD_CELERY_RETRY_DELAY', 60),
    },
    retry_backoff=getattr(settings, 'LD_CELERY_RETRY_BACKOFF', 4),
)
def create_html_snapshot_task(self, asset_id: int):
    try:
        asset = BookmarkAsset.objects.get(id=asset_id)
    except BookmarkAsset.DoesNotExist:
        return

    celery_logger.info(f"Create HTML snapshot for bookmark. url={asset.bookmark.url}")

    try:
        assets.create_snapshot(asset)

        celery_logger.info(
            f"Successfully created HTML snapshot for bookmark. url={asset.bookmark.url}"
        )
    except Exception as error:
        celery_logger.error(
            f"Failed to HTML snapshot for bookmark. url={asset.bookmark.url}",
            exc_info=error,
        )
        asset.status = BookmarkAsset.STATUS_FAILURE
        asset.save()
        raise self.retry(exc=error)


@shared_task
def retry_failed_snapshots_task(user_id: int = None):
    queryset = BookmarkAsset.objects.filter(
        status=BookmarkAsset.STATUS_FAILURE,
        asset_type=BookmarkAsset.TYPE_SNAPSHOT,
    )

    if user_id:
        queryset = queryset.filter(bookmark__owner__id=user_id)

    count = queryset.count()

    for asset in queryset:
        asset.status = BookmarkAsset.STATUS_PENDING
        asset.save()
        create_html_snapshot_task.delay(asset.id)

    return count


@shared_task
def bulk_resnapshot_task(bookmark_ids: list[int], user_id: int = None):
    bookmarks = Bookmark.objects.filter(id__in=bookmark_ids)

    if user_id:
        bookmarks = bookmarks.filter(owner__id=user_id)

    assets_to_create = []
    for bookmark in bookmarks:
        asset = assets.create_snapshot_asset(bookmark)
        assets_to_create.append(asset)

    created_assets = BookmarkAsset.objects.bulk_create(assets_to_create)

    for asset in created_assets:
        create_html_snapshot_task.delay(asset.id)

    return len(created_assets)


def task(retries=5, retry_delay=15, retry_backoff=4):
    def deco(fn):
        @functools.wraps(fn)
        def inner(*args, **kwargs):
            task = kwargs.pop("task")
            try:
                return fn(*args, **kwargs)
            except TaskLockedException as exc:
                task.retries = retries
                raise exc
            except Exception as exc:
                task.retry_delay *= retry_backoff
                raise exc

        return huey.task(retries=retries, retry_delay=retry_delay, context=True)(inner)

    return deco


@task()
def _create_web_archive_snapshot_task_huey(bookmark_id: int, force_update: bool):
    _create_web_archive_snapshot_task(bookmark_id, force_update)


@task()
def _load_web_archive_snapshot_task(bookmark_id: int):
    pass


@task()
def _schedule_bookmarks_without_snapshots_task(user_id: int):
    pass


@task()
def _load_favicon_task_huey(bookmark_id: int):
    _load_favicon_task(bookmark_id)


@task()
def _schedule_bookmarks_without_favicons_task_huey(user_id: int):
    _schedule_bookmarks_without_favicons_task(user_id)


@task()
def _schedule_refresh_favicons_task_huey(user_id: int):
    _schedule_refresh_favicons_task(user_id)


@task()
def _load_preview_image_task_huey(bookmark_id: int):
    _load_preview_image_task(bookmark_id)


@task()
def _schedule_bookmarks_without_previews_task_huey(user_id: int):
    _schedule_bookmarks_without_previews_task(user_id)


@task()
def _refresh_metadata_task_huey(bookmark_id: int):
    _refresh_metadata_task(bookmark_id)


@huey.periodic_task(crontab(minute="*"))
@huey.lock_task("schedule-html-snapshots-lock")
def _schedule_html_snapshots_task():
    assets = BookmarkAsset.objects.filter(status=BookmarkAsset.STATUS_PENDING).order_by(
        "date_created"
    )[:5]

    for asset in assets:
        _create_html_snapshot_task_huey(asset.id)


def _create_html_snapshot_task_huey(asset_id: int):
    try:
        asset = BookmarkAsset.objects.get(id=asset_id)
    except BookmarkAsset.DoesNotExist:
        return

    logger.info(f"Create HTML snapshot for bookmark. url={asset.bookmark.url}")

    try:
        assets.create_snapshot(asset)

        logger.info(
            f"Successfully created HTML snapshot for bookmark. url={asset.bookmark.url}"
        )
    except Exception as error:
        logger.error(
            f"Failed to HTML snapshot for bookmark. url={asset.bookmark.url}",
            exc_info=error,
        )


def create_missing_html_snapshots(user: User) -> int:
    if not is_html_snapshot_feature_active():
        return 0

    bookmarks_without_snapshots = Bookmark.objects.filter(owner=user).exclude(
        bookmarkasset__asset_type=BookmarkAsset.TYPE_SNAPSHOT,
        bookmarkasset__status__in=[
            BookmarkAsset.STATUS_PENDING,
            BookmarkAsset.STATUS_COMPLETE,
        ],
    )
    bookmarks_without_snapshots |= Bookmark.objects.filter(owner=user).exclude(
        bookmarkasset__asset_type=BookmarkAsset.TYPE_SNAPSHOT
    )

    create_html_snapshots(list(bookmarks_without_snapshots))

    return bookmarks_without_snapshots.count()
