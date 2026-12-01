"""
FDIC BankFind MCP server.

Gives Claude live, programmatic access to the FDIC BankFind Suite API
(https://api.fdic.gov/banks/docs/) for searching banks and building target lists.

Run:   python fdic_mcp.py            (stdio transport, for Claude Desktop / Claude Code)
Env:   FDIC_API_KEY   optional; sent as api_key if set (FDIC says keys aren't required today)
       FDIC_EXPORT_DIR optional; where build_target_list writes CSVs (default ~/fdic_exports)

Units: FDIC dollar fields (ASSET, DEP, EQ, NETINC, ...) are in THOUSANDS of dollars.
Tool inputs that say "_millions" are converted for you.
"""

from __future__ import annotations

import csv
import io
import os
import re
from datetime import datetime
from pathlib import Path
from typing import Any, Literal, Optional

import httpx
from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations

BASE_URL = os.environ.get("FDIC_BASE_URL", "https://api.fdic.gov/banks")
API_KEY = os.environ.get("FDIC_API_KEY", "").strip()
EXPORT_DIR = Path(os.environ.get("FDIC_EXPORT_DIR", Path.home() / "fdic_exports")).expanduser()
TIMEOUT = float(os.environ.get("FDIC_TIMEOUT", "30"))
# "file" writes CSVs to FDIC_EXPORT_DIR (local use); "inline" returns CSV text in the tool result
# (hosted use, where the container filesystem isn't reachable by the user).
EXPORT_MODE = os.environ.get("FDIC_EXPORT_MODE", "file").lower()
INLINE_CSV_MAX_ROWS = int(os.environ.get("FDIC_INLINE_CSV_MAX_ROWS", "1000"))

ENDPOINTS = ("institutions", "locations", "history", "summary", "failures", "financials", "sod", "demographics")
Endpoint = Literal["institutions", "locations", "history", "summary", "failures", "financials", "sod", "demographics"]

# Compact default field sets keep responses small enough for Claude's context.
INST_FIELDS = [
    "CERT", "NAME", "CITY", "STALP", "ZIP", "ASSET", "DEP", "EQ", "NETINC", "ROA", "ROE",
    "OFFICES", "BKCLASS", "REGAGNT", "NAMEHCR", "WEBADDR", "ACTIVE", "REPDTE", "ESTYMD", "FED_RSSD",
]
FIN_FIELDS = [
    "CERT", "REPDTE", "ASSET", "DEP", "EQ", "NETINC", "ROA", "ROE", "NIMY", "EEFFR",
    "LNLSNET", "NUMEMP",
]
LOC_FIELDS = ["CERT", "NAME", "OFFNAME", "ADDRESS", "CITY", "STALP", "ZIP", "COUNTY", "MAINOFF", "SERVTYPE", "ESTYMD"]
HIST_FIELDS = ["CERT", "INSTNAME", "CHANGECODE", "CHANGECODE_DESC", "EFFDATE", "ACQ_INSTNAME", "ACQ_CERT", "OUT_INSTNAME", "OUT_CERT"]
FAIL_FIELDS = ["CERT", "NAME", "CITY", "PSTALP", "FAILDATE", "QBFASSET", "QBFDEP", "COST", "RESTYPE1", "SAVR"]

FIELD_GUIDE = """
FDIC BankFind field cheat sheet (field names and filter VALUES must be UPPERCASE)

Filter syntax (Elasticsearch query string):
  STALP:TX                       exact match
  STALP:("TX","OK","LA")         any of several values
  ASSET:[1000000 TO 5000000]     inclusive range ($ thousands -> $1B-$5B); use * for open end
  !(BKCLASS:"OI")                negate
  combine with AND / OR, e.g.  STALP:TX AND ACTIVE:1 AND ASSET:[500000 TO *]

institutions (one row per bank, latest snapshot)
  CERT       FDIC certificate # (primary key used across endpoints)
  NAME, CITY, STALP (state code), STNAME, ZIP, COUNTY, WEBADDR
  ACTIVE     1 = currently insured/open, 0 = inactive
  ASSET, DEP, EQ, NETINC   total assets, deposits, equity, net income ($ thousands)
  ROA, ROE   return on assets / equity (%)
  OFFICES    number of offices/branches
  BKCLASS    N=national (OCC), SM=state member (Fed), NM=state nonmember (FDIC),
             SB=savings bank, SA=savings association, OI=insured US branch of foreign bank
  REGAGNT    primary federal regulator (OCC, FED, FDIC)
  NAMEHCR    holding company name;  FED_RSSD  Fed RSSD id
  ESTYMD     established date;  REPDTE  report date of latest data

financials (quarterly Call Report data; one row per bank per quarter)
  REPDTE     quarter end as YYYYMMDD (e.g. 20260630)
  NIMY       net interest margin (%);  EEFFR  efficiency ratio (%)
  LNLSNET    net loans & leases;  NUMEMP  full-time-equivalent employees
  (Hundreds more exist; see the Financial definitions YAML on the docs page.)

locations   branches: OFFNAME, ADDRESS, CITY, STALP, COUNTY, MAINOFF (1 = HQ), SERVTYPE
history     structure changes (mergers, charter changes, name changes): CHANGECODE, EFFDATE, ACQ_*/OUT_*
failures    failed banks since 1934: FAILDATE, COST (est. loss to DIF), RESTYPE1, QBFASSET
sod         annual Summary of Deposits by branch: YEAR, DEPSUMBR
summary     aggregate industry data by year/state: YEAR, STNAME, CB_SI
""".strip()


# Every tool only reads public FDIC data, so mark them read-only for clients and policy engines.
READ_ONLY = ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=True)

mcp = FastMCP(
    "fdic",
    instructions=(
        "Live FDIC BankFind data. Use search_banks for quick lookups, build_target_list to create "
        "an enriched prospect list (optionally exported to CSV), get_bank_profile for account research, "
        "and query_fdic for anything custom. Dollar fields are in $ thousands. Call field_guide for filter syntax."
    ),
)


# --------------------------------------------------------------------------- helpers

class FDICError(RuntimeError):
    pass


async def _get(endpoint: str, params: dict[str, Any]) -> dict[str, Any]:
    if endpoint not in ENDPOINTS:
        raise FDICError(f"Unknown endpoint '{endpoint}'. Choose from: {', '.join(ENDPOINTS)}")
    clean = {k: v for k, v in params.items() if v not in (None, "", [])}
    clean.setdefault("format", "json")
    if API_KEY:
        clean["api_key"] = API_KEY
    async with httpx.AsyncClient(timeout=TIMEOUT, headers={"Accept": "application/json"}) as client:
        try:
            resp = await client.get(f"{BASE_URL}/{endpoint}", params=clean)
        except httpx.HTTPError as e:
            raise FDICError(f"Could not reach FDIC API: {e}") from e
    if resp.status_code == 429:
        raise FDICError("FDIC rate limit hit (429). Wait a moment, or set FDIC_API_KEY for a higher limit.")
    if resp.status_code >= 400:
        raise FDICError(f"FDIC API returned {resp.status_code}: {resp.text[:500]}")
    try:
        return resp.json()
    except ValueError as e:
        raise FDICError(f"FDIC API returned non-JSON: {resp.text[:300]}") from e


def _rows(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """FDIC wraps each record as {"data": {...}, "score": ...}; unwrap it."""
    out = []
    for item in payload.get("data", []) or []:
        rec = item.get("data", item) if isinstance(item, dict) else item
        if isinstance(rec, dict):
            rec = {k: v for k, v in rec.items() if k != "ID"}
        out.append(rec)
    return out


def _total(payload: dict[str, Any]) -> Optional[int]:
    meta = payload.get("meta") or {}
    return meta.get("total")


def _q(value: str) -> str:
    """Quote and uppercase a filter value, escaping embedded quotes."""
    return '"' + str(value).upper().replace('"', '\\"') + '"'


def _any_of(field: str, values: list[str] | str | None) -> Optional[str]:
    if not values:
        return None
    if isinstance(values, str):
        values = [v.strip() for v in values.split(",") if v.strip()]
    if len(values) == 1:
        return f"{field}:{_q(values[0])}"
    return f"{field}:(" + ",".join(_q(v) for v in values) + ")"


def _range(field: str, lo: Optional[float], hi: Optional[float], scale: float = 1.0) -> Optional[str]:
    if lo is None and hi is None:
        return None
    lo_s = "*" if lo is None else str(int(round(lo * scale)))
    hi_s = "*" if hi is None else str(int(round(hi * scale)))
    return f"{field}:[{lo_s} TO {hi_s}]"


def _and(*parts: Optional[str]) -> Optional[str]:
    parts = [p for p in parts if p]
    if not parts:
        return None
    return " AND ".join(f"({p})" if " OR " in p else p for p in parts)


def _fields(default: list[str], custom: Optional[list[str] | str]) -> str:
    if not custom:
        return ",".join(default)
    if isinstance(custom, str):
        custom = [c.strip() for c in custom.split(",")]
    return ",".join(c.upper() for c in custom if c)


def _bank_filters(
    states, min_assets_millions, max_assets_millions, min_deposits_millions, max_deposits_millions,
    city, bank_class, regulator, holding_company, min_offices, max_offices, active_only, extra_filter,
) -> Optional[str]:
    return _and(
        "ACTIVE:1" if active_only else None,
        _any_of("STALP", [s.upper() for s in states] if isinstance(states, list) else states),
        _range("ASSET", min_assets_millions, max_assets_millions, 1000),
        _range("DEP", min_deposits_millions, max_deposits_millions, 1000),
        _range("OFFICES", min_offices, max_offices),
        _any_of("CITY", city),
        _any_of("BKCLASS", bank_class),
        _any_of("REGAGNT", regulator),
        f"NAMEHCR:{_q(holding_company)}" if holding_company else None,
        extra_filter,
    )


def _fmt_money_k(v: Any) -> Any:
    """$ thousands -> human string."""
    try:
        x = float(v) * 1000
    except (TypeError, ValueError):
        return v
    for unit, div in (("T", 1e12), ("B", 1e9), ("M", 1e6), ("K", 1e3)):
        if abs(x) >= div:
            return f"${x / div:,.2f}{unit}"
    return f"${x:,.0f}"


async def _latest_repdte() -> Optional[str]:
    payload = await _get("financials", {"fields": "REPDTE", "sort_by": "REPDTE", "sort_order": "DESC", "limit": 1})
    rows = _rows(payload)
    return str(rows[0]["REPDTE"]) if rows else None


async def _financials_for(certs: list[Any], repdte: str, fields: list[str]) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    certs = [str(c) for c in certs if c not in (None, "")]
    for i in range(0, len(certs), 100):
        chunk = certs[i : i + 100]
        filt = f"REPDTE:{repdte} AND CERT:(" + ",".join(chunk) + ")"
        payload = await _get("financials", {"filters": filt, "fields": ",".join(fields), "limit": len(chunk)})
        for r in _rows(payload):
            out[str(r.get("CERT"))] = r
    return out


# --------------------------------------------------------------------------- tools

@mcp.tool(annotations=READ_ONLY)
async def search_banks(
    states: Optional[list[str]] = None,
    min_assets_millions: Optional[float] = None,
    max_assets_millions: Optional[float] = None,
    min_deposits_millions: Optional[float] = None,
    max_deposits_millions: Optional[float] = None,
    name: Optional[str] = None,
    city: Optional[str] = None,
    bank_class: Optional[list[str]] = None,
    regulator: Optional[list[str]] = None,
    holding_company: Optional[str] = None,
    min_offices: Optional[int] = None,
    max_offices: Optional[int] = None,
    active_only: bool = True,
    extra_filter: Optional[str] = None,
    sort_by: str = "ASSET",
    sort_order: Literal["ASC", "DESC"] = "DESC",
    fields: Optional[list[str]] = None,
    limit: int = 25,
    offset: int = 0,
) -> dict[str, Any]:
    """Search FDIC-insured banks with friendly filters.

    states: 2-letter codes, e.g. ["TX","OK"]. Asset/deposit bounds are in $ MILLIONS.
    name: fuzzy name search (e.g. "frost"). bank_class: N, SM, NM, SB, SA, OI.
    regulator: OCC, FED, FDIC. holding_company: exact NAMEHCR value.
    extra_filter: raw FDIC filter ANDed in (e.g. 'ROA:[1 TO *]'). limit max 10000.
    Returns total match count plus rows (dollar fields in $ thousands, with *_fmt helpers).
    """
    filt = _bank_filters(states, min_assets_millions, max_assets_millions, min_deposits_millions,
                         max_deposits_millions, city, bank_class, regulator, holding_company,
                         min_offices, max_offices, active_only, extra_filter)
    params = {
        "filters": filt,
        "search": f"NAME:{name}" if name else None,
        "fields": _fields(INST_FIELDS, fields),
        "sort_by": sort_by.upper(),
        "sort_order": sort_order,
        "limit": max(1, min(limit, 10000)),
        "offset": max(0, offset),
    }
    payload = await _get("institutions", params)
    rows = _rows(payload)
    for r in rows:
        for k in ("ASSET", "DEP"):
            if k in r:
                r[f"{k}_fmt"] = _fmt_money_k(r[k])
    return {"total_matches": _total(payload), "returned": len(rows), "offset": offset,
            "filter_used": filt, "banks": rows}


@mcp.tool(annotations=READ_ONLY)
async def get_bank_profile(cert: int, quarters: int = 4) -> dict[str, Any]:
    """Account-research profile for one bank by FDIC CERT: institution details, last N quarters
    of key financials (assets, deposits, ROA/ROE, NIM, efficiency ratio, employees), HQ/branch
    count, and recent structure-change events (mergers, acquisitions, renames)."""
    inst = _rows(await _get("institutions", {"filters": f"CERT:{cert}", "limit": 1}))
    if not inst:
        return {"error": f"No institution found with CERT {cert}"}
    fin = _rows(await _get("financials", {
        "filters": f"CERT:{cert}", "fields": ",".join(FIN_FIELDS),
        "sort_by": "REPDTE", "sort_order": "DESC", "limit": max(1, min(quarters, 40)),
    }))
    hist = _rows(await _get("history", {
        "filters": f"CERT:{cert}", "fields": ",".join(HIST_FIELDS),
        "sort_by": "EFFDATE", "sort_order": "DESC", "limit": 10,
    }))
    i = inst[0]
    keep = ["CERT", "NAME", "CITY", "STALP", "STNAME", "ZIP", "COUNTY", "WEBADDR", "ACTIVE", "ASSET", "DEP",
            "EQ", "NETINC", "ROA", "ROE", "OFFICES", "BKCLASS", "REGAGNT", "CHRTAGNT", "NAMEHCR", "RSSDHCR",
            "FED_RSSD", "ESTYMD", "INSDATE", "REPDTE", "SPECGRPN", "CBSA", "MUTUAL"]
    summary = {k: i[k] for k in keep if k in i}
    summary["ASSET_fmt"] = _fmt_money_k(i.get("ASSET"))
    summary["DEP_fmt"] = _fmt_money_k(i.get("DEP"))
    return {"institution": summary, "financials_recent_quarters": fin, "structure_history": hist}


@mcp.tool(annotations=READ_ONLY)
async def get_financials(
    certs: list[int],
    quarters: int = 8,
    fields: Optional[list[str]] = None,
) -> dict[str, Any]:
    """Quarterly Call Report financials for one or more banks (by CERT), newest first.
    Default fields: ASSET, DEP, EQ, NETINC, ROA, ROE, NIMY, EEFFR, LNLSNET, NUMEMP.
    Pass `fields` for any other FDIC financial variable (uppercase)."""
    flds = _fields(FIN_FIELDS, fields)
    if "CERT" not in flds.split(","):
        flds = "CERT,REPDTE," + flds
    out = {}
    for c in certs[:50]:
        out[str(c)] = _rows(await _get("financials", {
            "filters": f"CERT:{c}", "fields": flds, "sort_by": "REPDTE",
            "sort_order": "DESC", "limit": max(1, min(quarters, 100)),
        }))
    return {"financials_by_cert": out}


@mcp.tool(annotations=READ_ONLY)
async def compare_banks(certs: list[int], fields: Optional[list[str]] = None) -> dict[str, Any]:
    """Side-by-side latest-quarter comparison of up to 100 banks by CERT (size, profitability,
    efficiency, headcount). Good for prioritizing accounts."""
    repdte = await _latest_repdte()
    if not repdte:
        return {"error": "Could not determine latest report date"}
    flds = [f.upper() for f in fields] if fields else list(FIN_FIELDS)
    if "CERT" not in flds:
        flds = ["CERT"] + flds
    certs = [str(c) for c in certs[:100]]
    fin = await _financials_for(certs, repdte, flds)
    names = _rows(await _get("institutions", {
        "filters": "CERT:(" + ",".join(certs) + ")", "fields": "CERT,NAME,CITY,STALP", "limit": len(certs)}))
    name_by = {str(n.get("CERT")): n for n in names}
    banks = [{**name_by.get(c, {"CERT": c}), **fin[c]} for c in certs if c in fin]
    missing = [c for c in certs if c not in fin]
    return {"report_date": repdte, "banks": banks, "no_data_for_certs": missing}


@mcp.tool(annotations=READ_ONLY)
async def build_target_list(
    states: Optional[list[str]] = None,
    min_assets_millions: Optional[float] = None,
    max_assets_millions: Optional[float] = None,
    min_deposits_millions: Optional[float] = None,
    max_deposits_millions: Optional[float] = None,
    city: Optional[str] = None,
    bank_class: Optional[list[str]] = None,
    regulator: Optional[list[str]] = None,
    min_offices: Optional[int] = None,
    max_offices: Optional[int] = None,
    min_employees: Optional[int] = None,
    max_employees: Optional[int] = None,
    min_roa: Optional[float] = None,
    max_efficiency_ratio: Optional[float] = None,
    extra_filter: Optional[str] = None,
    sort_by: str = "ASSET",
    max_results: int = 200,
    export_csv: bool = True,
    list_name: Optional[str] = None,
) -> dict[str, Any]:
    """Build an enriched bank target list: filter institutions, join the latest-quarter financials
    (employees, NIM, efficiency ratio, ROA/ROE), apply financial thresholds, and optionally export
    a CSV ready for CRM import. Asset/deposit bounds are in $ MILLIONS. max_results up to 5000.
    Returns the list (first 50 rows inline) plus the CSV path."""
    filt = _bank_filters(states, min_assets_millions, max_assets_millions, min_deposits_millions,
                         max_deposits_millions, city, bank_class, regulator, None,
                         min_offices, max_offices, True, extra_filter)
    max_results = max(1, min(max_results, 5000))
    inst_rows: list[dict[str, Any]] = []
    total = None
    offset = 0
    while len(inst_rows) < max_results:
        page = min(1000, max_results - len(inst_rows))
        payload = await _get("institutions", {
            "filters": filt, "fields": ",".join(INST_FIELDS), "sort_by": sort_by.upper(),
            "sort_order": "DESC", "limit": page, "offset": offset,
        })
        total = _total(payload) if total is None else total
        rows = _rows(payload)
        inst_rows.extend(rows)
        offset += len(rows)
        if len(rows) < page:
            break

    repdte = await _latest_repdte()
    fin = await _financials_for([r.get("CERT") for r in inst_rows], repdte, FIN_FIELDS) if repdte else {}

    merged = []
    for r in inst_rows:
        f = fin.get(str(r.get("CERT")), {})
        row = {
            "CERT": r.get("CERT"), "NAME": r.get("NAME"), "CITY": r.get("CITY"), "STATE": r.get("STALP"),
            "ZIP": r.get("ZIP"), "WEBSITE": r.get("WEBADDR"), "HOLDING_COMPANY": r.get("NAMEHCR"),
            "BANK_CLASS": r.get("BKCLASS"), "REGULATOR": r.get("REGAGNT"), "OFFICES": r.get("OFFICES"),
            "TOTAL_ASSETS_K": f.get("ASSET", r.get("ASSET")), "TOTAL_ASSETS": _fmt_money_k(f.get("ASSET", r.get("ASSET"))),
            "DEPOSITS_K": f.get("DEP", r.get("DEP")), "EQUITY_K": f.get("EQ", r.get("EQ")),
            "NET_INCOME_YTD_K": f.get("NETINC", r.get("NETINC")), "ROA_PCT": f.get("ROA", r.get("ROA")),
            "ROE_PCT": f.get("ROE", r.get("ROE")), "NIM_PCT": f.get("NIMY"), "EFFICIENCY_RATIO_PCT": f.get("EEFFR"),
            "NET_LOANS_K": f.get("LNLSNET"), "EMPLOYEES_FTE": f.get("NUMEMP"),
            "REPORT_DATE": f.get("REPDTE", r.get("REPDTE")), "FED_RSSD": r.get("FED_RSSD"),
        }

        def num(x):
            try:
                return float(x)
            except (TypeError, ValueError):
                return None

        emp, roa, eff = num(row["EMPLOYEES_FTE"]), num(row["ROA_PCT"]), num(row["EFFICIENCY_RATIO_PCT"])
        if min_employees is not None and (emp is None or emp < min_employees):
            continue
        if max_employees is not None and (emp is None or emp > max_employees):
            continue
        if min_roa is not None and (roa is None or roa < min_roa):
            continue
        if max_efficiency_ratio is not None and (eff is None or eff > max_efficiency_ratio):
            continue
        merged.append(row)

    csv_path = None
    csv_text = None
    if export_csv and merged:
        if EXPORT_MODE == "inline":
            buf = io.StringIO()
            w = csv.DictWriter(buf, fieldnames=list(merged[0].keys()))
            w.writeheader()
            w.writerows(merged[:INLINE_CSV_MAX_ROWS])
            csv_text = buf.getvalue()
        else:
            EXPORT_DIR.mkdir(parents=True, exist_ok=True)
            slug = re.sub(r"[^a-z0-9]+", "_", (list_name or "fdic_targets").lower()).strip("_")
            csv_path = EXPORT_DIR / f"{slug}_{datetime.now():%Y%m%d_%H%M%S}.csv"
            with open(csv_path, "w", newline="", encoding="utf-8") as fh:
                w = csv.DictWriter(fh, fieldnames=list(merged[0].keys()))
                w.writeheader()
                w.writerows(merged)

    return {
        "filter_used": filt,
        "institutions_matching_filter": total,
        "pulled": len(inst_rows),
        "after_financial_thresholds": len(merged),
        "financials_as_of": repdte,
        "csv_path": str(csv_path) if csv_path else None,
        "csv": csv_text,
        "preview": merged[:50] if csv_text is None else merged[:10],
        "note": "Dollar *_K fields are in $ thousands."
        + (" Save the 'csv' field to a file for CRM import." if csv_text else "")
        + (f" CSV capped at {INLINE_CSV_MAX_ROWS} rows." if csv_text and len(merged) > INLINE_CSV_MAX_ROWS else "")
        + (" Showing first 50 rows; full list is in the CSV." if csv_path and len(merged) > 50 else ""),
    }


@mcp.tool(annotations=READ_ONLY)
async def get_branches(cert: int, state: Optional[str] = None, limit: int = 200) -> dict[str, Any]:
    """Branch/office locations for a bank (by CERT), optionally limited to one state."""
    filt = _and(f"CERT:{cert}", f"STALP:{state.upper()}" if state else None)
    payload = await _get("locations", {"filters": filt, "fields": ",".join(LOC_FIELDS),
                                       "sort_by": "STALP", "sort_order": "ASC", "limit": max(1, min(limit, 10000))})
    rows = _rows(payload)
    by_state: dict[str, int] = {}
    for r in rows:
        by_state[r.get("STALP", "?")] = by_state.get(r.get("STALP", "?"), 0) + 1
    return {"total_locations": _total(payload), "count_by_state": by_state, "locations": rows}


@mcp.tool(annotations=READ_ONLY)
async def get_structure_changes(
    cert: Optional[int] = None,
    states: Optional[list[str]] = None,
    since_date: Optional[str] = None,
    change_codes: Optional[list[str]] = None,
    limit: int = 50,
) -> dict[str, Any]:
    """Mergers, acquisitions, charter conversions, and name changes. Filter by bank CERT and/or
    states, and since_date (YYYY-MM-DD). Great for trigger events (recent M&A = tech consolidation).
    Common change codes: 223 = merger/absorption, 520 = name change (pass as strings)."""
    filt = _and(
        f"CERT:{cert}" if cert else None,
        _any_of("PSTALP", [s.upper() for s in states]) if states else None,
        f"EFFDATE:[{since_date} TO *]" if since_date else None,
        "CHANGECODE:(" + ",".join(change_codes) + ")" if change_codes else None,
    )
    payload = await _get("history", {"filters": filt, "fields": ",".join(HIST_FIELDS + ["PSTALP"]),
                                     "sort_by": "EFFDATE", "sort_order": "DESC", "limit": max(1, min(limit, 10000))})
    return {"total": _total(payload), "filter_used": filt, "events": _rows(payload)}


@mcp.tool(annotations=READ_ONLY)
async def get_failures(
    states: Optional[list[str]] = None,
    since_date: Optional[str] = None,
    limit: int = 50,
) -> dict[str, Any]:
    """FDIC bank failures since 1934. since_date as YYYY-MM-DD."""
    filt = _and(
        _any_of("PSTALP", [s.upper() for s in states]) if states else None,
        f"FAILDATE:[{since_date} TO *]" if since_date else None,
    )
    payload = await _get("failures", {"filters": filt, "fields": ",".join(FAIL_FIELDS),
                                      "sort_by": "FAILDATE", "sort_order": "DESC", "limit": max(1, min(limit, 10000))})
    return {"total": _total(payload), "failures": _rows(payload)}


@mcp.tool(annotations=READ_ONLY)
async def query_fdic(
    endpoint: Endpoint,
    filters: Optional[str] = None,
    fields: Optional[str] = None,
    sort_by: Optional[str] = None,
    sort_order: Literal["ASC", "DESC"] = "DESC",
    limit: int = 25,
    offset: int = 0,
    search: Optional[str] = None,
    agg_by: Optional[str] = None,
    agg_term_fields: Optional[str] = None,
    agg_sum_fields: Optional[str] = None,
    agg_limit: Optional[int] = None,
) -> dict[str, Any]:
    """Raw access to any BankFind endpoint for custom questions.
    filters uses Elasticsearch query syntax with UPPERCASE fields/values (see field_guide),
    e.g. 'STALP:TX AND ACTIVE:1 AND ASSET:[1000000 TO *]'. fields is comma-separated.
    Aggregations (financials/history/failures/sod) via agg_* params return 'totals'."""
    params = {
        "filters": filters, "fields": fields.upper() if fields else None,
        "sort_by": sort_by.upper() if sort_by else None, "sort_order": sort_order if sort_by else None,
        "limit": max(0, min(limit, 10000)), "offset": max(0, offset), "search": search,
        "agg_by": agg_by, "agg_term_fields": agg_term_fields, "agg_sum_fields": agg_sum_fields,
        "agg_limit": agg_limit,
    }
    payload = await _get(endpoint, params)
    result = {"total": _total(payload), "returned": len(_rows(payload)), "rows": _rows(payload)}
    if payload.get("totals"):
        result["totals"] = payload["totals"]
    return result


@mcp.tool(annotations=READ_ONLY)
async def field_guide() -> str:
    """Cheat sheet of FDIC filter syntax, common field names, and code values."""
    return FIELD_GUIDE


@mcp.resource("fdic://field-guide")
def field_guide_resource() -> str:
    return FIELD_GUIDE


def main() -> None:
    """stdio by default; set FDIC_TRANSPORT=streamable-http (plus HOST/PORT) for container hosting."""
    transport = os.environ.get("FDIC_TRANSPORT", "stdio")
    if transport == "streamable-http":
        mcp.settings.host = os.environ.get("HOST", "0.0.0.0")
        mcp.settings.port = int(os.environ.get("PORT", "8000"))
        mcp.settings.streamable_http_path = "/mcp"
        mcp.settings.stateless_http = True
        mcp.run(transport="streamable-http")
    else:
        mcp.run()


if __name__ == "__main__":
    main()
