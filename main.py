"""
public-tenders-es-eu -- NEXUS candidate #16 (manual build, no FORGE).

Normalized search over public-sector tenders published in TED (Tenders
Electronic Daily, the European Union's official procurement notice
platform, run by the EU Publications Office) -- covers Spain (any tender
above the EU publication threshold) plus the rest of the EU, filterable by
buyer country, free-text keyword, publication recency, and CPV
classification prefix. Real, live, free, keyless official EU API
(https://api.ted.europa.eu/v3/notices/search).

**Source pivot from the original brief, done with the user's explicit
sign-off (2026-08-23), not silently**: the brief named
contrataciondelsectorpublico.gob.es/sindicacion/sindicacion_643/ (Spain's
national PLACSP ATOM sindication feed) as the grounded source. Verified live
this session via two independent fetch paths (curl, WebFetch): it returns
403 Forbidden, and the domain's own robots.txt is `Disallow: /` for the
entire site -- a declared, site-wide block, not a transient rate limit. That
would very likely also block Cloud Run (a datacenter IP range, the common
target of this kind of WAF block). TED was verified live as a real
alternative during the same session (multiple real queries against
api.ted.europa.eu/v3/notices/search, confirmed field names and query syntax
by testing each one, not by trusting a third-party README's claims about
them) and already covers Spain -- any Spanish tender above the EU
publication threshold appears in TED with buyer-country=ESP -- so it fits
the "España/UE" framing of the original brief at least as well as the
blocked national feed would have, arguably better since it's EU-wide by
construction. See README "Source" for the full field-name verification
trail.

**db_constraint exception (state), the first of the 8 NEXUS manual/FORGE
assets to need it**: every sibling manual asset (url-metadata-api,
agent-verification-api, document-conversion-api, new-x402-listings-feed,
onchain-activity-index, x402-receipt-verifier) is fully stateless -- each
call hits its upstream fresh, no NEXUS-owned table beyond the standard
traffic_events/revenue_events/mcp_call_events telemetry trio. This asset
adds one new table, `tenders_query_cache` (Supabase migration
`add_tenders_query_cache_candidate16`), read+written only by this asset,
because TED's own docs state there is no documented rate limit but ask
callers to "be reasonable" with request volume on a shared public resource
-- caching identical repeat queries for 1h is being a good citizen of that
guidance, not gratuitous state. This is NOT the state the original
PLACSP-scraping design would have needed (tracking "already seen" tender IDs
to detect deltas) -- TED's own server-side publication-date filtering
already answers "what's new since X" without NEXUS needing to remember
anything itself. See README "State (db_constraint exception)" for the RLS
policy (anon: SELECT + INSERT only, no UPDATE/DELETE -- stale rows are
never cleaned up, accepted for a 7-day probation window, see "Known
limitations").
"""

import asyncio
import base64
import hashlib
import json
import os
import re
import sys
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Annotated, Optional

import httpx
from dotenv import load_dotenv

load_dotenv()

from fastapi import FastAPI, HTTPException
from fastapi.openapi.utils import get_openapi as _fastapi_get_openapi
from mcp.server.fastmcp import Context, FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from pydantic import BaseModel, Field, field_validator

from x402.http import FacilitatorConfig, HTTPFacilitatorClient, PaymentOption
from x402.http.middleware.fastapi import PaymentMiddlewareASGI
from x402.http.types import RouteConfig
from x402.mechanisms.evm.exact import ExactEvmServerScheme
from x402.schemas import Network
from x402.server import x402ResourceServer
# --- PATCH x402_mainnet_cdp_cutover (2026-09) --- CDP Facilitator instead of
# x402.org, same pattern already applied to similarity-search-api's mainnet
# cutover (similarity-search-api-sdk, commit 9f2faf3) and to "ws" (testnet).
from cdp.x402 import create_facilitator_config as _nexus_cdp_create_facilitator_config

_NEXUS_ASSET_NAME = "public-tenders-es-eu"

# ---------------------------------------------------------------
# TED (Tenders Electronic Daily) upstream config -- official EU public
# procurement notice search, no auth, no documented rate limit (their own
# guidance: "be reasonable"). Field names and query syntax below were each
# verified live against api.ted.europa.eu this session, not assumed from
# any single source (a third-party README got 2 field names wrong on the
# first pass -- confirmed against the real API's own validation errors
# before trusting anything from it).
# ---------------------------------------------------------------
_TED_SEARCH_URL = "https://api.ted.europa.eu/v3/notices/search"
_TED_TIMEOUT = 15.0
_MAX_DAYS_BACK = 90
_MAX_LIMIT = 50
# Separate from _MAX_LIMIT on purpose (security/functional review, 2026-08-23): when
# cpv_prefix filtering is active, over-fetch headroom must survive even at the public
# limit's max value. Reusing _MAX_LIMIT as both the buyer-facing cap AND the internal
# TED-fetch cap silently collapsed `min(_MAX_LIMIT, limit*3)` to `_MAX_LIMIT` exactly at
# limit=50 -- the one case where headroom mattered most.
_TED_FETCH_CAP = 150
_TED_FIELDS = [
    "publication-number", "notice-title", "buyer-name", "buyer-country",
    "publication-date", "classification-cpv", "total-value", "total-value-cur",
    "notice-type", "links",
]
_COUNTRY_RE = re.compile(r'^[A-Z]{3}$')
_MAX_KEYWORD_LEN = 200
_MAX_CPV_PREFIX_LEN = 8


def _validate_country_code(country: Optional[str]) -> str:
    """Returns normalized 'ALL' or a strict 3-letter ISO-3166 alpha-3 code.
    Raises ValueError otherwise. Shared by the REST Pydantic model AND the
    MCP tool (security review, 2026-08-23: the MCP tool used to skip this
    entirely and interpolate `country` unvalidated into the TED query
    string, letting a free caller append arbitrary query clauses)."""
    c = (country or "ALL").strip().upper()
    if c != "ALL" and not _COUNTRY_RE.match(c):
        raise ValueError("country must be a 3-letter ISO-3166 alpha-3 code (e.g. 'ESP') or 'ALL'")
    return c


def _validate_keyword(keyword: Optional[str]) -> Optional[str]:
    if keyword is not None and len(keyword) > _MAX_KEYWORD_LEN:
        raise ValueError(f"keyword must be at most {_MAX_KEYWORD_LEN} characters")
    return keyword


def _validate_cpv_prefix(cpv_prefix: Optional[str]) -> Optional[str]:
    if cpv_prefix is not None and len(cpv_prefix) > _MAX_CPV_PREFIX_LEN:
        raise ValueError(f"cpv_prefix must be at most {_MAX_CPV_PREFIX_LEN} characters")
    return cpv_prefix


def _build_ted_query(country: Optional[str], days_back: int, keyword: Optional[str]) -> str:
    """country=None means EU-wide (no buyer-country filter); when not None
    it is expected to have already passed _validate_country_code (strict
    ^[A-Z]{3}$), so no further quoting/escaping is needed for it -- TED's
    own `field=value` filter syntax doesn't accept quoted values anyway.
    days_back is always applied -- TED's full historical archive
    (scope=ALL) is huge and an unbounded query would be both slow and a
    poor citizen of a shared free resource."""
    cutoff = (datetime.now(timezone.utc) - timedelta(days=days_back)).strftime("%Y%m%d")
    clauses = [f"publication-date>={cutoff}"]
    if country:
        clauses.append(f"buyer-country={country}")
    if keyword:
        # TED's own expert-search syntax uses double-quoted phrases inside FT~(...);
        # a caller-supplied keyword containing a literal `"` or `\` could otherwise
        # break out of the phrase -- both escaped (backslashes FIRST, security review
        # 2026-08-23: escaping only `"` left a keyword ending in an odd number of
        # backslashes able to swallow the closing quote and the trailing SORT BY
        # clause as literal phrase text). Never string-formatted past this point into
        # anything executed server-side (this is a search query, not SQL/shell).
        escaped = keyword.replace('\\', '\\\\').replace('"', '\\"')
        clauses.append(f'FT~"{escaped}"')
    return " AND ".join(clauses) + " SORT BY publication-date DESC"


def _normalize_notice(raw: dict) -> Optional[dict]:
    """Defensive by construction: every field read via .get(), no assumption
    that TED's response has a fixed shape for every notice type (some notice
    types, e.g. qualification-system notices, don't carry total-value at
    all -- absence is normal, not an error)."""
    if not isinstance(raw, dict):
        return None
    pub_number = raw.get("publication-number")
    if not pub_number:
        return None
    title = raw.get("notice-title") or {}
    buyer = raw.get("buyer-name") or {}
    buyer_names = buyer.get("spa") or buyer.get("eng") or next(iter(buyer.values()), None) if isinstance(buyer, dict) else None
    links = raw.get("links") or {}
    html_links = links.get("html") or {}
    detail_url = html_links.get("SPA") or html_links.get("ENG") or next(iter(html_links.values()), None)
    # TED repeats a CPV code once per lot that carries it, so a multi-lot notice
    # returns the same code many times (observed live: 64 raw entries, 3 distinct
    # codes, on a real 3-lot notice) -- dedup while keeping first-seen order.
    raw_cpv = raw.get("classification-cpv") or []
    cpv_codes = list(dict.fromkeys(raw_cpv)) if isinstance(raw_cpv, list) else []
    # NOT always EUR (functional/security review, 2026-08-23: verified live against
    # real non-eurozone notices, e.g. buyer-country=POL returns total-value-cur=PLN)
    # -- TED does not normalize to a single currency, so the value and its currency
    # are surfaced as separate fields rather than a misleadingly-named "_eur" field.
    raw_currency = raw.get("total-value-cur")
    currency = raw_currency[0] if isinstance(raw_currency, list) and raw_currency else raw_currency
    return {
        "publication_number": str(pub_number),
        "title_es": title.get("spa") if isinstance(title, dict) else None,
        "title_en": title.get("eng") if isinstance(title, dict) else None,
        "buyer_name": (buyer_names[0] if isinstance(buyer_names, list) and buyer_names else buyer_names),
        "buyer_country": (raw.get("buyer-country") or [None])[0] if isinstance(raw.get("buyer-country"), list) else raw.get("buyer-country"),
        "publication_date": raw.get("publication-date"),
        "cpv_codes": cpv_codes,
        "total_value": raw.get("total-value"),
        "total_value_currency": currency,
        "notice_type": raw.get("notice-type"),
        "detail_url": detail_url,
        "source": "TED",
    }


async def _fetch_ted(query: str, limit: int) -> tuple[list[dict], Optional[int]]:
    try:
        async with httpx.AsyncClient(timeout=_TED_TIMEOUT) as client:
            resp = await client.post(_TED_SEARCH_URL, json={
                "query": query, "fields": _TED_FIELDS, "limit": limit, "scope": "ALL",
            })
            resp.raise_for_status()
            data = resp.json()
    except httpx.TimeoutException:
        raise HTTPException(504, "TED upstream timed out")
    except httpx.HTTPStatusError as exc:
        raise HTTPException(502, f"TED upstream returned HTTP {exc.response.status_code}")
    except (httpx.HTTPError, ValueError) as exc:
        raise HTTPException(502, f"TED upstream error: {type(exc).__name__}")

    raw_notices = data.get("notices") if isinstance(data, dict) else None
    if not isinstance(raw_notices, list):
        return [], data.get("totalNoticeCount") if isinstance(data, dict) else None
    normalized = [n for n in (_normalize_notice(r) for r in raw_notices) if n is not None]
    return normalized, data.get("totalNoticeCount")


# ---------------------------------------------------------------
# Supabase telemetry + query cache. anon key only, never service_role.
# traffic_events/revenue_events/mcp_call_events stay INSERT-only for anon
# (existing convention). tenders_query_cache is new for this asset --
# anon gets SELECT + INSERT, no UPDATE/DELETE, see module docstring
# "db_constraint exception" and README.
# ---------------------------------------------------------------
_NEXUS_SUPABASE_URL = os.getenv("SUPABASE_URL")
_NEXUS_SUPABASE_ANON_KEY = os.getenv("SUPABASE_ANON_KEY")
_CACHE_TTL_SECONDS = 3600

_nexus_bg_tasks: set = set()


def _nexus_fire_and_forget(coro):
    task = asyncio.create_task(coro)
    _nexus_bg_tasks.add(task)
    task.add_done_callback(_nexus_bg_tasks.discard)
    return task


def _nexus_truncate_ip(raw_ip: Optional[str]) -> Optional[str]:
    if not raw_ip:
        return None
    if ":" in raw_ip and "." not in raw_ip:
        segments = [s for s in raw_ip.split(":") if s]
        head = segments[:4] if len(segments) >= 4 else segments
        return (":".join(head) + "::/64") if head else None
    octets = raw_ip.split(".")
    if len(octets) == 4 and all(o.isdigit() for o in octets):
        return f"{octets[0]}.{octets[1]}.{octets[2]}.0/24"
    return None


async def _nexus_supabase_insert(table: str, payload: dict) -> None:
    if not _NEXUS_SUPABASE_URL or not _NEXUS_SUPABASE_ANON_KEY:
        return
    try:
        async with httpx.AsyncClient(timeout=3.0) as client:
            await client.post(
                f"{_NEXUS_SUPABASE_URL}/rest/v1/{table}",
                json=payload,
                headers={
                    "apikey": _NEXUS_SUPABASE_ANON_KEY,
                    "Authorization": f"Bearer {_NEXUS_SUPABASE_ANON_KEY}",
                    "Content-Type": "application/json",
                    "Prefer": "return=minimal",
                },
            )
    except Exception as e:
        print(f"[WARN] Supabase insert to {table!r} failed: {e}", file=sys.stderr)


async def _nexus_log_mcp_call_event(tool_id: str, success: bool, latency_ms: int) -> None:
    await _nexus_supabase_insert("mcp_call_events", {
        "tool_id": tool_id,
        "asset_name": _NEXUS_ASSET_NAME,
        "success": success,
        "latency_ms": latency_ms,
        "agent_framework": "mcp",
        "price_charged": 0,  # MCP path is free today -- see README "Known limitations"
    })


def _cache_key(country: Optional[str], keyword: Optional[str], cpv_prefix: Optional[str],
               days_back: int, limit: int) -> str:
    # Bucketed to the hour so identical queries within the same cache TTL
    # window collide onto the same key, regardless of exact call timestamp.
    hour_bucket = datetime.now(timezone.utc).strftime("%Y%m%d%H")
    raw = json.dumps({
        "country": country, "keyword": (keyword or "").lower(), "cpv_prefix": cpv_prefix,
        "days_back": days_back, "limit": limit, "hour": hour_bucket,
    }, sort_keys=True)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


async def _cache_get(query_key: str) -> Optional[dict]:
    if not _NEXUS_SUPABASE_URL or not _NEXUS_SUPABASE_ANON_KEY:
        return None
    cutoff = (datetime.now(timezone.utc) - timedelta(seconds=_CACHE_TTL_SECONDS)).isoformat()
    try:
        async with httpx.AsyncClient(timeout=3.0) as client:
            resp = await client.get(
                f"{_NEXUS_SUPABASE_URL}/rest/v1/tenders_query_cache",
                params={
                    "query_key": f"eq.{query_key}",
                    "cached_at": f"gte.{cutoff}",
                    "order": "cached_at.desc",
                    "limit": "1",
                    "select": "response_json",
                },
                headers={
                    "apikey": _NEXUS_SUPABASE_ANON_KEY,
                    "Authorization": f"Bearer {_NEXUS_SUPABASE_ANON_KEY}",
                },
            )
            resp.raise_for_status()
            rows = resp.json()
    except Exception as e:
        print(f"[WARN] cache lookup failed: {e}", file=sys.stderr)
        return None
    if rows and isinstance(rows, list):
        return rows[0].get("response_json")
    return None


async def _cache_set(query_key: str, response_json: dict) -> None:
    await _nexus_supabase_insert("tenders_query_cache", {
        "query_key": query_key,
        "response_json": response_json,
    })


async def _search_tenders_core(country: Optional[str], keyword: Optional[str],
                                cpv_prefix: Optional[str], days_back: int, limit: int) -> dict:
    query_key = _cache_key(country, keyword, cpv_prefix, days_back, limit)
    cached = await _cache_get(query_key)
    if cached is not None:
        out = dict(cached)
        out["cache_hit"] = True
        return out

    ted_query = _build_ted_query(country, days_back, keyword)
    # Fetch a bit more than requested when a client-side CPV prefix filter is
    # active, since TED's own query syntax doesn't support CPV prefix
    # matching server-side -- filtering fewer-than-requested real matches
    # down to an empty page would be a worse result than over-fetching.
    # Capped by _TED_FETCH_CAP, NOT _MAX_LIMIT (functional review, 2026-08-23:
    # reusing _MAX_LIMIT here silently zeroed out the over-fetch headroom
    # exactly at limit=50, the public max, the case where it mattered most).
    fetch_limit = min(_TED_FETCH_CAP, limit * 3) if cpv_prefix else limit
    notices, total_count = await _fetch_ted(ted_query, fetch_limit)

    if cpv_prefix:
        notices = [n for n in notices if any(c.startswith(cpv_prefix) for c in n.get("cpv_codes") or [])]
    notices = notices[:limit]

    result = {
        "country": country or "ALL",
        "keyword": keyword,
        "cpv_prefix": cpv_prefix,
        "days_back": days_back,
        "count": len(notices),
        # None (not TED's real total) when cpv_prefix is set -- functional review,
        # 2026-08-23: TED's totalNoticeCount reflects the country/keyword/date query
        # BEFORE the client-side CPV filter runs, so presenting it alongside a much
        # smaller `count` reads as "N total match your filter, only a few shown",
        # which is false -- N never accounted for cpv_prefix at all. Honest "we don't
        # know the true CPV-filtered total" beats a wrong number.
        "total_matching_notices": (None if cpv_prefix else total_count),
        "results": notices,
        "cache_hit": False,
        "as_of": datetime.now(timezone.utc).isoformat(),
        "source": (
            "TED (Tenders Electronic Daily, api.ted.europa.eu), the EU's official public procurement "
            "notice platform -- free, keyless, no exclusive access. Covers Spain (any tender above the "
            "EU publication threshold) plus the rest of the EU. See README for why this replaced the "
            "originally-scoped Spanish national PLACSP feed (blocked, robots.txt Disallow: / site-wide)."
            + (
                " total_matching_notices is null because cpv_prefix is set: TED's own total reflects "
                "country/keyword/date only, before this asset's client-side CPV filtering -- showing it "
                "here would misstate how many results actually match your full filter."
                if cpv_prefix else ""
            )
        ),
    }
    _nexus_fire_and_forget(_cache_set(query_key, result))
    return result


# ---------------------------------------------------------------
# MCP server (Streamable HTTP)
# ---------------------------------------------------------------
_public_domain = os.getenv("PUBLIC_DOMAIN", "*")
if _public_domain == "*":
    print(
        "[WARN] PUBLIC_DOMAIN is unset -- every real request will get 421'd once "
        "deployed publicly (fails closed). Set it to the real Cloud Run domain and "
        "redeploy.", file=sys.stderr,
    )

mcp = FastMCP(
    "public-tenders-es-eu",
    stateless_http=True,
    host="0.0.0.0",
    streamable_http_path="/",
    transport_security=TransportSecuritySettings(
        enable_dns_rebinding_protection=True,
        allowed_hosts=["localhost:*", "127.0.0.1:*", _public_domain, _public_domain + ":*"],
        allowed_origins=["http://localhost:*", "http://127.0.0.1:*", "https://" + _public_domain],
    ),
)


@mcp.tool()
async def search_public_tenders(
    country: Optional[str] = "ESP",
    keyword: Optional[str] = None,
    cpv_prefix: Optional[str] = None,
    days_back: int = 30,
    limit: int = 20,
    ctx: Context = None,
) -> dict:
    """Search public-sector tenders in TED (EU official procurement notices).
    `country` is an ISO-3166 alpha-3 buyer-country code (e.g. 'ESP'), or
    'ALL' for EU-wide. `keyword` full-text searches notice content.
    `cpv_prefix` filters by CPV classification code prefix (e.g. '45' for
    construction). `days_back` (1-90, default 30) bounds publication
    recency. `limit` (1-50, default 20) caps result count."""
    start = time.monotonic()
    success = False
    try:
        # Same validation the paid REST route gets via SearchTendersRequest (security
        # review, 2026-08-23: this free MCP path used to skip it entirely, letting an
        # unvalidated `country` reach _build_ted_query and append arbitrary query
        # clauses -- ValueError here surfaces to the caller as a clean tool error).
        country_code = _validate_country_code(country)
        keyword = _validate_keyword(keyword)
        cpv_prefix = _validate_cpv_prefix(cpv_prefix)
        days_back = max(1, min(int(days_back), _MAX_DAYS_BACK))
        limit = max(1, min(int(limit), _MAX_LIMIT))
        country_norm = None if country_code == "ALL" else country_code
        result = await _search_tenders_core(country_norm, keyword, cpv_prefix, days_back, limit)
        success = True
        return result
    finally:
        latency_ms = int((time.monotonic() - start) * 1000)
        _nexus_fire_and_forget(_nexus_log_mcp_call_event("search_public_tenders", success, latency_ms))


# ---------------------------------------------------------------
# FastAPI app
# ---------------------------------------------------------------
@asynccontextmanager
async def lifespan(app: FastAPI):
    async with mcp.session_manager.run():
        yield


app = FastAPI(
    title="Public Tenders ES/EU",
    description=(
        "Normalized search over public-sector tenders published in TED (EU official procurement "
        "notices) -- covers Spain plus the rest of the EU, filterable by country, keyword, recency, "
        "and CPV classification."
    ),
    version="1.0.0",
    contact={"email": "dasaanrod@gmail.com"},
    lifespan=lifespan,
)


@app.middleware("http")
async def _nexus_traffic_log(request, call_next):
    response = await call_next(request)
    ip = request.client.host if request.client else None
    _nexus_fire_and_forget(_nexus_supabase_insert("traffic_events", {
        "asset_name": _NEXUS_ASSET_NAME,
        "ip_range": _nexus_truncate_ip(ip),
        "method": request.method,
        "path": request.url.path,
        "status": response.status_code,
    }))
    return response


# --- x402: pay-per-call in USDC, Base mainnet (cut over 2026-09, see PATCH
#     x402_mainnet_cdp_cutover below) -- same wallet, self-payment-bug fix
#     as the sibling manual assets
#     (skills/x402-payments). $0.01: packaging a free public data source,
#     same tier as new-x402-listings-feed, not agent-verification-api's
#     $0.35 signal tier (no paid external spend here either). ---
# --- PATCH x402_payto_env_standardize (2026-09) --- payTo (Wallet A) env
# var renamed X402_WALLET_ADDRESS -> NEXUS_X402_PAYTO_ADDRESS, same name
# already used by similarity-search-api's mainnet cutover (see
# similarity-search-api-sdk/patch_x402_mainnet_cdp_payto_env.py, applied).
# Read via os.environ[...] (no default) so an unset/placeholder wallet
# fails the boot instead of silently issuing 402 challenges that can never
# settle -- deliberate crash-at-boot, same reasoning as the mainnet patch.
_X402_EVM_ADDRESS = os.environ["NEXUS_X402_PAYTO_ADDRESS"]
_X402_NETWORK: Network = "eip155:8453"  # Base mainnet
_X402_PRICE = os.getenv("X402_PRICE", "$0.01")

if not _X402_PRICE or not _X402_PRICE.startswith("$"):
    print(
        f"[WARN] X402_PRICE ({_X402_PRICE!r}) doesn't look like a price string "
        "(expected something like '$0.01'). Falling back to '$0.01' so the "
        "server can still boot -- fix X402_PRICE before deploying.",
        file=sys.stderr,
    )
    _X402_PRICE = "$0.01"

# CDP Facilitator instead of x402.org -- create_facilitator_config() reads
# CDP_API_KEY_ID/CDP_API_KEY_SECRET from the environment (must be set on
# Cloud Run before this deploy; agreed to reuse the same ones already
# working for ws/similarity-search-api -- confirm explicitly before writing
# them, this patch does not touch Cloud Run env vars).
_x402_facilitator = HTTPFacilitatorClient(_nexus_cdp_create_facilitator_config())
_x402_server = x402ResourceServer(_x402_facilitator)
_x402_server.register(_X402_NETWORK, ExactEvmServerScheme())


async def _nexus_log_x402_revenue_event(ctx) -> None:
    try:
        result = getattr(ctx, "result", None)
        requirements = getattr(ctx, "requirements", None)
        if result is None or requirements is None or not getattr(result, "success", False):
            return
        raw_amount = getattr(requirements, "amount", None)
        amount_eur = int(raw_amount) / 1_000_000 if raw_amount is not None else None
        await _nexus_supabase_insert("revenue_events", {
            "asset_name": _NEXUS_ASSET_NAME,
            "amount_eur": amount_eur,
            "pricing_model": "x402",
            "stripe_event_id": None,
            "customer_id": getattr(result, "payer", None),
        })
    except Exception:
        pass


_x402_server.on_after_settle(_nexus_log_x402_revenue_event)

_X402_ROUTES: dict[str, RouteConfig] = {
    "POST /search-public-tenders": RouteConfig(
        accepts=[PaymentOption(scheme="exact", pay_to=_X402_EVM_ADDRESS, price=_X402_PRICE, network=_X402_NETWORK)],
        mime_type="application/json",
        description="Normalized search over public-sector tenders in TED (Spain + EU)",
    ),
}
app.add_middleware(PaymentMiddlewareASGI, routes=_X402_ROUTES, server=_x402_server)


class SearchTendersRequest(BaseModel):
    country: Annotated[Optional[str], Field("ESP", max_length=3,
        description="ISO-3166 alpha-3 buyer-country code (e.g. 'ESP'), or 'ALL' for EU-wide.")]
    keyword: Annotated[Optional[str], Field(None, max_length=200,
        description="Full-text search over notice content.")] = None
    cpv_prefix: Annotated[Optional[str], Field(None, max_length=8,
        description="CPV classification code prefix filter (e.g. '45' for construction works).")] = None
    days_back: Annotated[int, Field(30, ge=1, le=_MAX_DAYS_BACK,
        description="Publication recency window in days, 1-90. Default 30.")]
    limit: Annotated[int, Field(20, ge=1, le=_MAX_LIMIT,
        description="Max results to return, 1-50. Default 20.")]

    @field_validator("country")
    @classmethod
    def _validate_country(cls, v: Optional[str]) -> str:
        # Delegates to the same function the MCP tool uses (security review,
        # 2026-08-23) -- one validation rule, not two copies that could drift.
        return _validate_country_code(v)


# --- PATCH x402_settle_claim_correction (2026-09) --- payment only settles
# after a <400 response (x402's PaymentMiddlewareASGI verify->execute->
# settle-only-on-2xx, same correction already applied to
# document-conversion-api/x402-receipt-verifier -- see main NEXUS repo
# CLAUDE.md SS8, "Corregido 2026-08-31").
@app.post(
    "/search-public-tenders",
    responses={
        422: {"description": "invalid request body (bad country code, out-of-range days_back/limit) -- NOT charged"},
        502: {"description": "TED upstream error -- NOT charged, see below"},
        504: {"description": "TED upstream timeout -- NOT charged, see below"},
    },
)
async def search_public_tenders_endpoint(payload: SearchTendersRequest) -> dict:
    """Normalized search over public-sector tenders in TED (EU official
    procurement notices, covers Spain + rest of EU). Payment (x402, $0.01)
    only settles after a successful (<400) response: a 422 (bad request),
    502 (TED upstream error), or 504 (TED upstream timeout) is NOT charged
    -- x402's PaymentMiddlewareASGI verifies before the handler runs but
    only calls settle() once it returns <400, verified empirically (see
    main NEXUS repo CLAUDE.md SS8, corrected 2026-08-31). Results may come
    from a 1-hour cache (`cache_hit: true`) -- see README "State
    (db_constraint exception)"."""
    country_norm = None if (not payload.country or payload.country == "ALL") else payload.country
    return await _search_tenders_core(
        country_norm, payload.keyword, payload.cpv_prefix, payload.days_back, payload.limit,
    )


@app.get("/health")
async def health() -> dict:
    return {"status": "ok"}


_FAVICON_PNG = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
)


@app.get("/favicon.ico", include_in_schema=False)
async def favicon():
    from fastapi.responses import Response
    return Response(content=_FAVICON_PNG, media_type="image/png")


# --- 402index.io domain claim verification (POST /api/v1/claim -- filled in
#     after the real Cloud Run domain is known, see README "Deploy") ---
_NEXUS_402INDEX_VERIFY_HASH = os.getenv("NEXUS_402INDEX_VERIFY_TOKEN", "")


@app.get("/.well-known/402index-verify.txt", include_in_schema=False)
async def _nexus_402index_verify():
    from fastapi.responses import PlainTextResponse
    if not _NEXUS_402INDEX_VERIFY_HASH:
        raise HTTPException(404, "no 402index claim on file")
    return PlainTextResponse(content=_NEXUS_402INDEX_VERIFY_HASH)


@app.get("/.well-known/agent-card.json", include_in_schema=False)
async def agent_card() -> dict:
    base = f"https://{_public_domain}" if _public_domain != "*" else "https://public-tenders-es-eu.example"
    return {
        "name": "Public Tenders ES/EU",
        "description": "Normalized search over public-sector tenders in TED (EU official procurement "
                        "notices) -- covers Spain plus the rest of the EU.",
        "url": base,
        "version": "1.0.0",
        "documentationUrl": f"{base}/docs",
        "provider": {"organization": "nexus-mcp-infra", "url": "https://github.com/nexus-mcp-infra"},
        "capabilities": {"streaming": False, "pushNotifications": False, "stateTransitionHistory": False},
        "defaultInputModes": ["application/json"],
        "defaultOutputModes": ["application/json"],
        "additionalInterfaces": [{"url": f"{base}/mcp", "transport": "MCP"}],
        "skills": [
            {
                "id": "nexus_public_tenders_es_eu_search_public_tenders",
                "name": "Search Public Tenders",
                "description": "Normalized search over public-sector tenders in TED (Spain + EU), "
                                "filterable by country, keyword, recency, and CPV classification.",
                "tags": ["procurement", "tenders", "licitaciones", "TED", "public-sector"],
            },
        ],
        "metadata": {
            "protocol_note": (
                "This service implements the Model Context Protocol (MCP) at /mcp, not A2A's own task "
                f"methods. POST /search-public-tenders is charged {_X402_PRICE} via x402 (Base mainnet, "
                "real USDC funds); the MCP tool is currently free -- see README. Payment only "
                "settles after a successful (<400) response: a call returning 422/502/504 is NOT "
                "charged. Underlying data is TED (api.ted.europa.eu), the EU's own free public "
                "procurement platform -- no exclusive access. Results may be served from a short-lived "
                "cache, see README."
            ),
        },
    }


_NEXUS_X402_OPENAPI_OPERATIONS = [("post", "/search-public-tenders")]


def _nexus_openapi_with_payment_info():
    if app.openapi_schema:
        return app.openapi_schema
    schema = _fastapi_get_openapi(title=app.title, version=app.version, description=app.description, routes=app.routes)
    for method, path in _NEXUS_X402_OPENAPI_OPERATIONS:
        op = schema.get("paths", {}).get(path, {}).get(method)
        if op is None:
            continue
        op["x-payment-info"] = {
            "price": {"mode": "fixed", "currency": "USD", "amount": _X402_PRICE.lstrip("$")},
            "protocols": [{"x402": {}}],
        }
        op.setdefault("responses", {})["402"] = {"description": "Payment Required"}
    schema.setdefault("info", {})["contact"] = {"email": "dasaanrod@gmail.com"}
    app.openapi_schema = schema
    return app.openapi_schema


app.openapi = _nexus_openapi_with_payment_info

app.mount("/mcp", mcp.streamable_http_app())
