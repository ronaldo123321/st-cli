"""Sensor Tower web app base URLs, config paths, and HTTP defaults."""

import os
from pathlib import Path

from contextvars import ContextVar

SITE = ContextVar("st_site", default="global")
SITE_DOMAINS = {"global": "sensortower.com", "cn": "sensortower-china.com"}


def site_domain() -> str:
    """返回当前站点允许访问的主域名。"""
    return SITE_DOMAINS[SITE.get()]


def site_origin() -> str:
    """返回当前站点的 HTTPS 地址。"""
    return f"https://app.{site_domain()}"


CONFIG_DIR = Path.home() / ".config" / "st-cli"


def credential_file() -> Path:
    """返回当前站点的本地凭证文件，保留国际站的旧路径。"""
    return CONFIG_DIR / ("credential.json" if SITE.get() == "global" else "credential-cn.json")


# 保留旧 Python 调用方导入的国际站默认值；CLI 按当前站点构造请求。
COOKIE_DOMAIN = "." + SITE_DOMAINS["global"]
COOKIE_DOMAIN_APP_HOST = "app" + COOKIE_DOMAIN
ST_ORIGIN = "https://" + COOKIE_DOMAIN_APP_HOST
ST_API = f"{ST_ORIGIN}/api"
CREDENTIAL_FILE = CONFIG_DIR / "credential.json"

# Optional: path to Chrome/Chromium `Cookies` sqlite (e.g. Profile 1)
ST_CHROME_COOKIES_DB = os.environ.get("ST_CHROME_COOKIES_DB")
ST_CHROME_KEY_FILE = os.environ.get("ST_CHROME_KEY_FILE")

# Align with innovation-crawler usage; bump when ST changes models.
DEFAULT_DATA_MODEL = "DM_2025_Q2"

GLOBAL_FACET_REGIONS = [
    "US",
    "AU",
    "CA",
    "CN",
    "FR",
    "DE",
    "GB",
    "IT",
    "JP",
    "RU",
    "KR",
    "DZ",
    "AO",
    "AR",
    "AT",
    "AZ",
    "BH",
    "BD",
    "BY",
    "BE",
    "BJ",
    "BO",
    "BR",
    "BG",
    "BF",
    "KH",
    "CM",
    "CL",
    "CO",
    "CG",
    "CR",
    "CI",
    "HR",
    "CY",
    "CZ",
    "DK",
    "DO",
    "EC",
    "EG",
    "SV",
    "EE",
    "FI",
    "GE",
    "GH",
    "GR",
    "GT",
    "HK",
    "HU",
    "IN",
    "ID",
    "IQ",
    "IE",
    "IL",
    "JO",
    "KZ",
    "KE",
    "KW",
    "LA",
    "LV",
    "LB",
    "LY",
    "LT",
    "LU",
    "MO",
    "MY",
    "ML",
    "MT",
    "MX",
    "MA",
    "MZ",
    "MM",
    "NL",
    "NZ",
    "NI",
    "NG",
    "NO",
    "OM",
    "PK",
    "PA",
    "PY",
    "PE",
    "PH",
    "PL",
    "PT",
    "QA",
    "RO",
    "SA",
    "SN",
    "RS",
    "SG",
    "SK",
    "SI",
    "ZA",
    "ES",
    "LK",
    "SE",
    "CH",
    "TW",
    "TZ",
    "TH",
    "TN",
    "TR",
    "UG",
    "UA",
    "AE",
    "UY",
    "UZ",
    "VE",
    "VN",
    "YE",
    "ZM",
    "ZW",
]


def _resolve_facet_regions() -> list[str]:
    """Default: all regions in ``GLOBAL_FACET_REGIONS`` (same as ``ST_FACET_REGIONS=global``).

    Override with ``ST_FACET_REGIONS`` or ``ST_REGIONS``: comma-separated codes (e.g. ``US``),
    or ``global`` / ``world`` / ``worldwide`` / ``ww`` for the built-in global list.
    """
    raw = os.environ.get("ST_FACET_REGIONS") or os.environ.get("ST_REGIONS")
    if raw is None:
        return list(GLOBAL_FACET_REGIONS)
    v = raw.strip()
    if not v:
        return list(GLOBAL_FACET_REGIONS)
    if v.lower() in {"global", "world", "worldwide", "ww"}:
        return list(GLOBAL_FACET_REGIONS)
    parts = [p.strip().upper() for p in v.split(",")]
    out = [p for p in parts if p]
    return out or list(GLOBAL_FACET_REGIONS)


DEFAULT_FACET_REGIONS = _resolve_facet_regions()

# At least one must be present after extraction (session actually logged in)
# Cookie requirements:
# - `sensor_tower_session` is commonly present after login and enough for autocomplete.
# - Some `/api/unified/*` endpoints additionally require ASP.NET session cookies.
REQUIRED_COOKIES = frozenset({"sensor_tower_session"})
ASPNET_SESSION_COOKIES = frozenset(
    {
        ".ASPXAUTH",
        "ASP.NET_SessionId",
        ".AspNet.ApplicationCookie",
        "sessionToken",
    }
)

# ST web app XHR to ``/api/*`` sends Origin + Referer + X-Requested-With (unlike reddit.com read API).
DEFAULT_HEADERS = {
    "Origin": ST_ORIGIN,
    "Referer": f"{ST_ORIGIN}/",
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/133.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
    "X-Requested-With": "XMLHttpRequest",
    "sec-ch-ua": '"Chromium";v="133", "Not(A:Brand";v="99", "Google Chrome";v="133"',
    "sec-ch-ua-mobile": "?0",
    "sec-ch-ua-platform": '"macOS"',
    "Sec-Fetch-Dest": "empty",
    "Sec-Fetch-Mode": "cors",
    "Sec-Fetch-Site": "same-origin",
}

# POST JSON body — merged with DEFAULT_HEADERS on client.post(..., json=...)
POST_JSON_HEADERS = {
    "Content-Type": "application/json",
}
