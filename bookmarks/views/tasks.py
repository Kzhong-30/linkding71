import logging

from django.conf import settings
from django.contrib.auth.decorators import login_required
from django.http import JsonResponse
from django.utils import timezone
from django.views.decorators.http import require_POST, require_GET

from bookmarks.models import Bookmark, BookmarkAsset
from bookmarks.services.tasks import (
    bulk_resnapshot_task,
    create_html_snapshot_task,
    retry_failed_snapshots_task,
)

logger = logging.getLogger(__name__)


@require_GET
@login_required
def task_progress(request):
    user = request.user

    pending_count = BookmarkAsset.objects.filter(
        bookmark__owner=user,
        asset_type=BookmarkAsset.TYPE_SNAPSHOT,
        status=BookmarkAsset.STATUS_PENDING,
    ).count()

    complete_count = BookmarkAsset.objects.filter(
        bookmark__owner=user,
        asset_type=BookmarkAsset.TYPE_SNAPSHOT,
        status=BookmarkAsset.STATUS_COMPLETE,
    ).count()

    failed_count = BookmarkAsset.objects.filter(
        bookmark__owner=user,
        asset_type=BookmarkAsset.TYPE_SNAPSHOT,
        status=BookmarkAsset.STATUS_FAILURE,
    ).count()

    total_count = pending_count + complete_count + failed_count

    return JsonResponse({
        "total": total_count,
        "pending": pending_count,
        "complete": complete_count,
        "failed": failed_count,
        "progress": complete_count / total_count if total_count > 0 else 0,
        "timestamp": timezone.now().isoformat(),
    })


@require_GET
@login_required
def snapshot_status(request):
    user = request.user

    assets = BookmarkAsset.objects.filter(
        bookmark__owner=user,
        asset_type=BookmarkAsset.TYPE_SNAPSHOT,
    ).order_by("-date_created")[:50]

    results = []
    for asset in assets:
        results.append({
            "id": asset.id,
            "bookmark_id": asset.bookmark.id,
            "bookmark_url": asset.bookmark.url,
            "status": asset.status,
            "date_created": asset.date_created.isoformat(),
            "display_name": asset.display_name,
        })

    return JsonResponse({
        "assets": results,
    })


@require_POST
@login_required
def retry_failed_snapshots(request):
    user = request.user

    result = retry_failed_snapshots_task.delay(user.id)

    return JsonResponse({
        "message": "Retry task queued successfully",
        "task_id": result.id,
    })


@require_POST
@login_required
def bulk_resnapshot(request):
    user = request.user

    bookmark_ids = request.POST.getlist("bookmark_ids[]")
    if not bookmark_ids:
        bookmark_ids = request.POST.getlist("bookmark_ids")

    if not bookmark_ids:
        return JsonResponse(
            {"error": "No bookmark IDs provided"},
            status=400,
        )

    try:
        bookmark_ids = [int(bid) for bid in bookmark_ids]
    except ValueError:
        return JsonResponse(
            {"error": "Invalid bookmark IDs"},
            status=400,
        )

    bookmarks = Bookmark.objects.filter(id__in=bookmark_ids, owner=user)
    valid_ids = [b.id for b in bookmarks]

    if not valid_ids:
        return JsonResponse(
            {"error": "No valid bookmarks found"},
            status=400,
        )

    result = bulk_resnapshot_task.delay(valid_ids, user.id)

    return JsonResponse({
        "message": f"Queued {len(valid_ids)} bookmarks for resnapshot",
        "task_id": result.id,
        "bookmark_count": len(valid_ids),
    })


@require_POST
@login_required
def resnapshot_bookmark(request, bookmark_id: int):
    user = request.user

    try:
        bookmark = Bookmark.objects.get(id=bookmark_id, owner=user)
    except Bookmark.DoesNotExist:
        return JsonResponse(
            {"error": "Bookmark not found"},
            status=404,
        )

    if not settings.LD_ENABLE_SNAPSHOTS:
        return JsonResponse(
            {"error": "Snapshots are disabled"},
            status=400,
        )

    from bookmarks.services import assets

    asset = assets.create_snapshot_asset(bookmark)
    asset.save()

    if hasattr(settings, 'LD_USE_CELERY') and settings.LD_USE_CELERY:
        create_html_snapshot_task.delay(asset.id)

    return JsonResponse({
        "message": "Snapshot task queued successfully",
        "asset_id": asset.id,
    })
