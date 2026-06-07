"""
IPO Calendar MCP Connector (SRC-IPOCAL: Nasdaq / Renaissance)
=============================================================

A Model Context Protocol server that gives Claude the IPO calendar — upcoming,
recently priced, freshly filed, and withdrawn deals — from Nasdaq's free
per-month calendar feed. Serves SRC-IPOCAL for two frameworks:

  * ipo_calendar      -> a month's deals across all buckets (upcoming / priced /
                         filed / withdrawn) with price range, shares, deal size,
                         exchange, and dates
  * ipo_window_status -> a derived "is the IPO window open?" read (recent priced
                         count + pipeline + total deal value) — Pre-IPO Rule V1
                         regime input, IPO Alpha macro layer
  * find_ipo          -> locate a specific deal by company or ticker across the
                         recent + upcoming window (IPO Alpha per-deal scoring)

WHAT THIS COVERS — AND WHAT IT DOESN'T (the up-front scoping):
  * Nasdaq's calendar gives pricing dates, file/price range, shares offered, deal
    size, exchange, and ticker. That's the timing + sizing layer.
  * It does NOT carry lock-up dates or S&P/index-inclusion status. Per the
    blueprint, lock-up structure comes from the S-1/424B4 (your EDGAR connector;
    typically 90-180 days), and S&P-inclusion watch is a web-search item.
  * The endpoint is UNOFFICIAL (it powers nasdaq.com/market-activity/ipos) and
    can be rate-limited or blocked (HTTP 403) from cloud IPs. When that happens
    the tools return a clear marker; the blueprint's stated fallback for this
    source is web search (acc: WEB_SEARCH).

PIT note: SRC-IPOCAL is PIT_NONE — file ranges and dates change as deals update.
Snapshot the as-filed range at score date (your archiver) or Day-1/30/90
predictions can't be backtested.

Data access: FREE, no API key (LIC_TOS_CHECK — polite client; rate-limited,
browser headers).

Transports: stdio (default) or streamable-http (MCP_TRANSPORT=http -> /mcp).
"""

from __future__ import annotations

import asyncio
import os
import re
import time
from datetime import date, datetime
from typing import Any

import httpx
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings

# ----------------------------------------------------------------------------
# Configuration
# ----------------------------------------------------------------------------

CAL_URL = "https://api.nasdaq.com/api/ipo/calendar"
MAX_RPS = float(os.environ.get("IPOCAL_MAX_RPS", "2"))
USER_AGENT = os.environ.get(
    "IPOCAL_USER_AGENT",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0 Safari/537.36",
)
NASDAQ_HEADERS = {
    "authority": "api.nasdaq.com",
    "accept": "application/json, text/plain, */*",
    "origin": "https://www.nasdaq.com",
    "referer": "https://www.nasdaq.com/",
    "accept-language": "en-US,en;q=0.9",
    "user-agent": USER_AGENT,
}

_security = TransportSecuritySettings(enable_dns_rebinding_protection=False)
mcp = FastMCP("ipo-calendar", transport_security=_security)


# ----------------------------------------------------------------------------
# Rate-limited fetch
# ----------------------------------------------------------------------------

class _RateLimiter:
    def __init__(self, rps: float) -> None:
        self._min_interval = 1.0 / rps
        self._last = 0.0
        self._lock = asyncio.Lock()

    async def wait(self) -> None:
        async with self._lock:
            delta = time.monotonic() - self._last
            if delta < self._min_interval:
                await asyncio.sleep(self._min_interval - delta)
            self._last = time.monotonic()


_limiter = _RateLimiter(MAX_RPS)


class _Blocked(Exception):
    pass


async def _fetch_month(month: str) -> dict:
    """GET one month (YYYY-MM) of the Nasdaq IPO calendar; return data dict."""
    await _limiter.wait()
    async with httpx.AsyncClient(timeout=30.0, headers=NASDAQ_HEADERS,
                                 follow_redirects=True) as c:
        r = await c.get(CAL_URL, params={"date": month})
        if r.status_code in (401, 403, 429):
            raise _Blocked(f"Nasdaq returned {r.status_code} (bot block / rate limit)")
        r.raise_for_status()
        body = r.json()
    return (body or {}).get("data") or {}


# ----------------------------------------------------------------------------
# Parsing helpers
# ----------------------------------------------------------------------------

def _rows(data: dict, bucket: str) -> list[dict]:
    node = data.get(bucket) or {}
    if bucket == "upcoming":
        node = node.get("upcomingTable") or {}
    rows = node.get("rows")
    return rows if isinstance(rows, list) else []


def _money(s: Any) -> float | None:
    if not s:
        return None
    m = re.sub(r"[^\d.]", "", str(s))
    try:
        return float(m) if m else None
    except ValueError:
        return None


def _int(s: Any) -> int | None:
    if not s:
        return None
    m = re.sub(r"[^\d]", "", str(s))
    return int(m) if m else None


def _price_range(s: Any) -> dict:
    if not s:
        return {"raw": None, "low": None, "high": None}
    nums = re.findall(r"\d+(?:\.\d+)?", str(s))
    vals = [float(n) for n in nums]
    return {"raw": str(s), "low": min(vals) if vals else None,
            "high": max(vals) if vals else None}


def _iso(s: Any) -> str | None:
    if not s:
        return None
    for fmt in ("%m/%d/%Y", "%Y-%m-%d"):
        try:
            return datetime.strptime(str(s).strip(), fmt).date().isoformat()
        except ValueError:
            continue
    return str(s)


def _norm(row: dict, bucket: str) -> dict:
    date_field = {"priced": "pricedDate", "upcoming": "expectedPriceDate",
                  "filed": "filedDate", "withdrawn": "withdrawDate"}.get(bucket)
    return {
        "company": row.get("companyName"),
        "ticker": row.get("proposedTickerSymbol"),
        "exchange": row.get("proposedExchange"),
        "price": _price_range(row.get("proposedSharePrice")),
        "shares_offered": _int(row.get("sharesOffered")),
        "deal_size_usd": _money(row.get("dollarValueOfSharesOffered")),
        "date": _iso(row.get(date_field)),
        "status": row.get("dealStatus"),
        "bucket": bucket,
    }


def _this_month() -> str:
    t = date.today()
    return f"{t.year:04d}-{t.month:02d}"


def _month_list(n: int) -> list[str]:
    t = date.today()
    out, y, m = [], t.year, t.month
    for _ in range(n):
        out.append(f"{y:04d}-{m:02d}")
        m -= 1
        if m == 0:
            m, y = 12, y - 1
    return out


# ----------------------------------------------------------------------------
# Tools
# ----------------------------------------------------------------------------

@mcp.tool()
async def ipo_calendar(month: str | None = None) -> dict:
    """The IPO calendar for one month: upcoming, priced, filed, and withdrawn.

    Args:
        month: "YYYY-MM" (default current month). Nasdaq reports per month.
    Returns:
        Normalized deals in each bucket — company, ticker, exchange, price range,
        shares offered, deal size, and the relevant date.
    """
    mo = month or _this_month()
    try:
        data = await _fetch_month(mo)
    except _Blocked as e:
        return {"month": mo, "available": False,
                "note": f"Nasdaq calendar unavailable from this host ({e}). "
                        "Per the blueprint, fall back to web search for the IPO "
                        "calendar (acc: WEB_SEARCH)."}
    except Exception as e:
        return {"month": mo, "available": False, "note": f"Fetch failed ({e})."}
    buckets = {b: [_norm(r, b) for r in _rows(data, b)]
               for b in ("upcoming", "priced", "filed", "withdrawn")}
    return {
        "month": mo, "available": True,
        "counts": {b: len(v) for b, v in buckets.items()},
        **buckets,
        "scope_note": "Lock-up dates and S&P/index-inclusion are not in this feed "
                      "— use EDGAR (S-1/424B4) for lock-ups and web search for "
                      "index inclusion. PIT_NONE: snapshot as-filed range for backtests.",
    }


@mcp.tool()
async def ipo_window_status(months: int = 3) -> dict:
    """A derived read on whether the IPO window is open (regime input).

    Counts recently priced deals over the last N months and the current pipeline,
    sums deal value, and gives a simple active/normal/quiet read. Serves Pre-IPO
    Rule V1 ("record regime before scoring") and IPO Alpha's macro layer.

    Args:
        months: Trailing months of priced deals to consider (default 3).
    Returns:
        Priced-deal counts by month, total priced value, current upcoming/filed
        counts, and a qualitative window read.
    """
    by_month, priced_total, priced_value = [], 0, 0.0
    blocked = False
    for mo in _month_list(months):
        try:
            data = await _fetch_month(mo)
        except _Blocked:
            blocked = True
            continue
        except Exception:
            continue
        priced = [_norm(r, "priced") for r in _rows(data, "priced")]
        priced_total += len(priced)
        priced_value += sum(p["deal_size_usd"] or 0 for p in priced)
        by_month.append({"month": mo, "priced_count": len(priced)})
    if blocked and not by_month:
        return {"available": False,
                "note": "Nasdaq calendar blocked from this host; use web search."}
    # current pipeline
    upcoming = filed = None
    try:
        cur = await _fetch_month(_this_month())
        upcoming = len(_rows(cur, "upcoming"))
        filed = len(_rows(cur, "filed"))
    except Exception:
        pass
    avg = priced_total / max(1, len(by_month))
    read = "active" if avg >= 10 else "normal" if avg >= 4 else "quiet"
    return {
        "months_considered": months,
        "priced_by_month": by_month,
        "priced_total": priced_total,
        "priced_total_value_usd": round(priced_value),
        "avg_priced_per_month": round(avg, 1),
        "current_upcoming_count": upcoming,
        "current_filed_count": filed,
        "window_read": read,
        "note": "Heuristic read from deal volume/value. Pair with FRED macro "
                "regime (rate/VIX) for the full IPO-window picture.",
    }


@mcp.tool()
async def find_ipo(query: str, months: int = 3) -> dict:
    """Find a specific IPO by company name or ticker across the recent window.

    Searches upcoming + priced + filed across the current and prior N-1 months.

    Args:
        query: Company name fragment or ticker (case-insensitive).
        months: How many months back to scan (default 3).
    Returns:
        Matching deals with their bucket (upcoming/priced/filed) and details.
    """
    q = query.strip().lower()
    matches, blocked = [], False
    for mo in _month_list(months):
        try:
            data = await _fetch_month(mo)
        except _Blocked:
            blocked = True
            continue
        except Exception:
            continue
        for b in ("upcoming", "priced", "filed"):
            for r in _rows(data, b):
                name = (r.get("companyName") or "").lower()
                tick = (r.get("proposedTickerSymbol") or "").lower()
                if q in name or (q and q == tick):
                    m = _norm(r, b)
                    m["month"] = mo
                    matches.append(m)
    if blocked and not matches:
        return {"query": query, "found": False,
                "note": "Nasdaq calendar blocked from this host; use web search."}
    # de-dupe by (ticker, company, bucket)
    seen, uniq = set(), []
    for m in matches:
        k = (m["ticker"], m["company"], m["bucket"])
        if k not in seen:
            seen.add(k)
            uniq.append(m)
    return {"query": query, "found": len(uniq) > 0,
            "match_count": len(uniq), "matches": uniq}


# ----------------------------------------------------------------------------
# Entry point
# ----------------------------------------------------------------------------

if __name__ == "__main__":
    import sys
    print(f"[ipo-calendar] build-1 | dns_rebinding_protection="
          f"{_security.enable_dns_rebinding_protection} | "
          f"source=nasdaq-ipo-calendar | "
          f"transport={os.environ.get('MCP_TRANSPORT', 'stdio')}",
          file=sys.stderr, flush=True)
    transport = os.environ.get("MCP_TRANSPORT", "stdio").lower()
    if transport in ("http", "streamable-http", "streamable_http"):
        mcp.settings.host = os.environ.get("HOST", "0.0.0.0")
        mcp.settings.port = int(os.environ.get("PORT", "8000"))
        mcp.run(transport="streamable-http")
    else:
        mcp.run(transport="stdio")
