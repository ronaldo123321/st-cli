"""按国家和日期计算 Sensor Tower 估算下载量的同组排名。"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from typing import Any

import click
import httpx

from st_cli.auth import get_credential
from st_cli.constants import DEFAULT_DATA_MODEL, SITE
from st_cli.output import print_payload, success_payload
from st_cli.st_api import get_csrf_token_for_top_apps_page
from st_cli.st_client import create_st_client

_PAGE_SIZE = 10000


def _fetch(
    client: httpx.Client,
    country: str,
    day: date,
    limit: int,
    app_ids: tuple[str, ...] = (),
    *,
    offset: int = 0,
) -> list[dict[str, Any]]:
    """读取目标应用或按下载量降序排列的市场榜首段。"""
    filters = {
        "start_date": day.isoformat(),
        "end_date": day.isoformat(),
        "os": "ios",
        "devices": ["iphone", "ipad"],
        "regions": [country],
    }
    if app_ids:
        filters["app_ids"] = [int(value) for value in app_ids]
    response = client.post(
        "/api/v2/apps/facets?query_identifier=TopAppsData",
        json={
            "filters": filters,
            "facets": [
                {"facet": "app_id", "alias": "appId"},
                {"facet": "downloads", "measure": "absolute", "alias": "downloads"},
                {"facet": "global_tag", "field_name": "App IQ Category", "alias": "app_iq"},
                {"facet": "global_tag", "field_name": "Store Category", "alias": "category"},
            ],
            "breakdowns": [["appId"]],
            "order_by": [{"downloads": "desc"}, {"appId": "asc"}],
            "limit": limit,
            "offset": offset,
            "data_model": DEFAULT_DATA_MODEL,
        },
    )
    response.raise_for_status()
    payload = response.json()
    if offset and payload.get("meta", {}).get("offset") != offset:
        raise ValueError("Sensor Tower did not confirm the requested offset")
    rows = payload["data"]
    if not isinstance(rows, list):
        raise ValueError("Invalid Sensor Tower data")
    seen = set()
    previous = float("inf")
    for row in rows:
        app_id = str(row["appId"])
        value = row["downloads"]
        if not app_id.isascii() or not app_id.isdigit() or app_id in seen:
            raise ValueError("Invalid or repeated iOS app ID in Sensor Tower data")
        if app_ids and app_id not in app_ids:
            raise ValueError("Unexpected app in filtered Sensor Tower data")
        seen.add(app_id)
        if value is None and app_ids:
            continue
        if type(value) not in (int, float) or not 0 <= value <= previous:
            raise ValueError("Invalid or unordered download estimates")
        previous = value
    return rows


def _market(
    client: httpx.Client, country: str, day: date, limit: int, minimum: float
) -> list[dict]:
    """按稳定顺序分页，覆盖目标下载量或达到预算后停止。"""
    rows = []
    seen = set()
    while len(rows) < limit:
        size = min(_PAGE_SIZE, limit - len(rows))
        page = _fetch(client, country, day, size, offset=len(rows))
        if not page:
            break
        ids = {str(row["appId"]) for row in page}
        if seen & ids or (rows and rows[-1]["downloads"] < page[0]["downloads"]):
            raise ValueError("Inconsistent Sensor Tower pagination")
        rows.extend(page)
        seen.update(ids)
        if page[-1]["downloads"] <= minimum or len(page) < size:
            break
    return rows


def _rank(
    target: dict[str, Any], peers: list[dict[str, Any]], dimension: str
) -> tuple[int | None, str]:
    """同组中下载量严格更高的应用数加一，并列同名次；覆盖不足时留空。"""
    value, label = target["downloads"], target[dimension]
    if value is None or value == 0:
        return None, "no_positive_estimate"
    if not label:
        return None, "missing_classification"
    if not peers or peers[-1]["downloads"] > value:
        return None, "insufficient_coverage"
    return 1 + sum(r[dimension] == label and r["downloads"] > value for r in peers), "ranked"


@click.command("app-rankings")
@click.option(
    "--app-id", "app_ids", multiple=True, required=True, help="可重复传入 iOS App Store ID。"
)
@click.option("--country", default="US", show_default=True)
@click.option("--start", required=True, type=click.DateTime(formats=["%Y-%m-%d"]))
@click.option("--end", required=True, type=click.DateTime(formats=["%Y-%m-%d"]))
@click.option(
    "--limit",
    type=click.IntRange(min=1),
    default=30000,
    show_default=True,
    help="每日用于计算排名的市场榜首段行数。",
)
def app_rankings(
    app_ids: tuple[str, ...], country: str, start: datetime, end: datetime, limit: int
) -> None:
    """输出逐日 iOS 估算下载排名，含 App IQ、商店分类及相对首日的变化（JSON）。"""
    country = country.upper()
    if len(country) != 2 or not country.isascii() or not country.isalpha():
        raise click.BadParameter("Use a two-letter country code.", param_hint="--country")
    if any(not v.isascii() or not v.isdigit() or v.startswith("0") for v in app_ids):
        raise click.BadParameter("Expected numeric App Store IDs.", param_hint="--app-id")
    if start > end:
        raise click.BadParameter("Must be on or after --start.", param_hint="--end")
    ids = tuple(dict.fromkeys(app_ids))
    cred = get_credential()
    if not cred:
        raise click.ClickException("Run st login for the selected site.")
    rows = []
    baseline = {}
    day = start.date()
    try:
        with create_st_client(cred.cookies) as client:
            token = get_csrf_token_for_top_apps_page(client)
            if token:
                client.headers["x-csrf-token"] = token
            while day <= end.date():
                targets = {str(r["appId"]): r for r in _fetch(client, country, day, len(ids), ids)}
                positive = [r["downloads"] for r in targets.values() if (r["downloads"] or 0) > 0]
                peers = _market(client, country, day, limit, min(positive)) if positive else []
                for app_id in ids:
                    target = targets.get(app_id)
                    for dim in ("app_iq", "category"):
                        label = target[dim] if target else None
                        rank, status = _rank(target, peers, dim) if target else (None, "no_data")
                        key = (app_id, dim, label)
                        if day == start.date():
                            baseline[key] = rank
                        first = baseline.get(key)
                        rows.append(
                            {
                                "date": day.isoformat(),
                                "country": country,
                                "platform": "ios",
                                "app_id": app_id,
                                "dimension": dim,
                                "group": label,
                                "estimated_downloads": target["downloads"] if target else None,
                                "rank": rank,
                                "status": status,
                                "change_from_start": first - rank if first and rank else None,
                            }
                        )
                day += timedelta(days=1)
    except (httpx.HTTPError, ValueError, KeyError, TypeError) as exc:
        raise click.ClickException(f"{day}: {exc}") from None
    print_payload(
        success_payload(
            {
                "site": SITE.get(),
                "source": "sensor_tower_estimated_downloads",
                "devices": ["iphone", "ipad"],
                "market_limit": limit,
                "classification_observed_at": datetime.now(timezone.utc).isoformat(),
                "rows": rows,
            }
        ),
        as_json=True,
        as_yaml=False,
    )
