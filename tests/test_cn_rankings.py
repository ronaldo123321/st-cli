"""验证站点隔离和逐日下载排名。"""

import json
from datetime import date

import httpx
import pytest
from click.testing import CliRunner

from st_cli import auth, constants
from st_cli.cli import cli
from st_cli.commands import app_rankings_cmd as rankings
from st_cli.st_client import create_st_client


def test_site_isolation(tmp_path, monkeypatch) -> None:
    """中国站退出登录应保留国际站旧凭证，参数优先于环境变量。"""
    monkeypatch.setattr(constants, "CONFIG_DIR", tmp_path)
    cn = tmp_path / "credential-cn.json"
    default = tmp_path / "credential.json"
    cn.touch()
    default.touch()
    runner = CliRunner()
    assert runner.invoke(cli, ["--site", "cn", "logout"], env={"ST_SITE": "global"}).exit_code == 0
    assert default.exists() and not cn.exists()
    cn.touch()
    assert runner.invoke(cli, ["logout"], env={"ST_SITE": "cn"}).exit_code == 0
    assert default.exists() and not cn.exists()
    assert runner.invoke(cli, ["--site", "unknown", "logout"]).exit_code != 0
    assert constants.SITE.get() == "global"


def test_client_blocks_other_origin() -> None:
    """验证中国站请求头及跨源拦截。"""
    token = constants.SITE.set("cn")
    try:
        with create_st_client({"test": "synthetic"}) as client:
            assert str(client.base_url) == "https://app.sensortower-china.com"
            assert client.headers["Origin"] == str(client.base_url)
            with pytest.raises(ValueError, match="outside"):
                client.get("https://app.sensortower.com/api")
    finally:
        constants.SITE.reset(token)


@pytest.mark.parametrize("site", ["global", "cn"])
def test_same_site_redirect_only(site, monkeypatch) -> None:
    """两个站点都能跟随同源跳转，跨域跳转在发出前拦截。"""
    monkeypatch.setattr("st_cli.st_client._sleep_before_request", lambda: None)
    calls = []

    def respond(transport, request: httpx.Request) -> httpx.Response:
        """记录到达传输层的请求，并模拟同源及跨域跳转。"""
        calls.append(request)
        if request.url.path == "/start":
            return httpx.Response(302, headers={"Location": "/result"})
        if request.url.path == "/external":
            return httpx.Response(302, headers={"Location": "https://example.invalid/result"})
        return httpx.Response(200)

    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", respond)
    token = constants.SITE.set(site)
    try:
        with create_st_client({"session": "synthetic"}) as client:
            assert client.get("/start").status_code == 200
            with pytest.raises(ValueError, match="outside"):
                client.get("/external")
            assert [r.url.path for r in calls] == ["/start", "/result", "/external"]
            assert all(r.url.host == client.base_url.host for r in calls)
            assert "session=synthetic" in calls[1].headers["Cookie"]
    finally:
        constants.SITE.reset(token)


def _row(app_id: str, downloads: int, iq: str = "Translation", cat: str = "Reference") -> dict:
    """构造一条不包含实际账户信息的测试记录。"""
    return {"appId": app_id, "downloads": downloads, "app_iq": iq, "category": cat}


def test_daily_ranks_and_change(monkeypatch) -> None:
    """覆盖同分并列、国家维度、两天变化及目标缺失。"""

    def respond(request: httpx.Request) -> httpx.Response:
        """返回按日期区分的市场榜或目标应用数据。"""
        body = json.loads(request.content)
        f = body["filters"]
        assert f["devices"] == ["iphone", "ipad"] and f["regions"] == ["US"]
        assert f["start_date"] == f["end_date"]
        value = 10 if f["start_date"].endswith("01") else 13
        target = _row("3", value)
        market = sorted(
            [_row("1", 12), _row("2", 10, "Other"), target], key=lambda row: -row["downloads"]
        )
        return httpx.Response(200, json={"data": [target] if f.get("app_ids") else market})

    monkeypatch.setattr(rankings, "get_credential", lambda: auth.Credential({"test": "synthetic"}))
    monkeypatch.setattr(rankings, "get_csrf_token_for_top_apps_page", lambda c: None)
    monkeypatch.setattr(
        rankings,
        "create_st_client",
        lambda _: httpx.Client(
            transport=httpx.MockTransport(respond), base_url="https://test.invalid"
        ),
    )
    res = CliRunner().invoke(
        cli,
        [
            "--site",
            "cn",
            "app-rankings",
            "--start",
            "2026-12-01",
            "--end",
            "2026-12-02",
            "--app-id",
            "3",
            "--app-id",
            "4",
        ],
    )
    assert res.exit_code == 0, res.output
    data = json.loads(res.output)["data"]
    rows = data["rows"]
    assert data["site"] == "cn" and len(rows) == 8
    assert [(r["rank"], r["change_from_start"]) for r in rows if r["app_id"] == "3"] == [
        (2, 0),
        (2, 0),
        (1, 1),
        (1, 1),
    ]
    assert all(r["status"] == "no_data" and r["rank"] is None for r in rows if r["app_id"] == "4")


def test_unknown_and_split_dimensions() -> None:
    """覆盖未进入取样范围、零估算、缺标签及两种分类的独立计数。"""
    peers = [_row("1", 20, "Other"), _row("2", 18, cat="Other"), _row("3", 16, cat="Other")]
    assert rankings._rank(_row("4", 8), peers, "category") == (None, "insufficient_coverage")
    assert rankings._rank(_row("4", 0), [], "category") == (None, "no_positive_estimate")
    assert rankings._rank(_row("4", 16, iq=""), peers, "app_iq") == (None, "missing_classification")
    assert rankings._rank(_row("5", 18), peers, "category") == (2, "ranked")
    assert rankings._rank(_row("5", 18), peers, "app_iq") == (1, "ranked")


@pytest.mark.parametrize("rows", [[_row("1", 2), _row("1", 1)], [_row("1", 2), _row("2", 3)]])
def test_invalid_market_fails(rows) -> None:
    """重复或顺序异常的上游行不能用于排名。"""
    with httpx.Client(
        base_url="https://test.invalid",
        transport=httpx.MockTransport(lambda req: httpx.Response(200, json={"data": rows})),
    ) as client:
        with pytest.raises(ValueError):
            rankings._fetch(client, "US", date(2026, 12, 1), 2)


def test_market_continues_until_target(monkeypatch) -> None:
    """跨页取齐高于目标的应用，达到目标后停止请求。"""
    monkeypatch.setattr(rankings, "_PAGE_SIZE", 2)
    offsets = []

    def respond(request: httpx.Request) -> httpx.Response:
        """模拟带有明确偏移量的服务端分页。"""
        offset = json.loads(request.content)["offset"]
        offsets.append(offset)
        return httpx.Response(
            200,
            json={
                "meta": {"offset": offset},
                "data": [_row(str(offset + i + 1), 5 - offset - i) for i in range(2)],
            },
        )

    with httpx.Client(base_url="https://test.invalid", transport=httpx.MockTransport(respond)) as c:
        peers = rankings._market(c, "US", date(2026, 12, 1), 10, 2)
    assert offsets == [0, 2]
    assert rankings._rank(_row("4", 2), peers, "app_iq") == (4, "ranked")
