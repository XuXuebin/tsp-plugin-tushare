"""Tushare Pro 数据源 provider: 日K / 除权因子 / 财务数据 (v1.2.0).

单位与口径:
  - daily.vol 已是手 (原样透传); daily.amount 为千元 (×1000 转元)
  - adj_factor 为累积因子 → 转成单事件比值 (相邻比值, 仅保留 |r-1|>1e-9 的事件日);
    单日窗口自动前扩 1 个交易日作为基准, 避免漏掉当日除权
  - daily_basic.total_share / float_share 为万股 (×10000 转股)
"""
from __future__ import annotations

import json
import logging
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Any, Iterator

import polars as pl

from .client import TushareClient, TushareError

logger = logging.getLogger(__name__)

_DATASETS = ("daily", "adj_factor", "financial")
API_KEY_ENV = "TUSHARE_TOKEN"
SECRETS_FIELD = "tushare_api_key"

_CALL_INTERVAL = 0.35
_FIN_HISTORY_PERIODS = 8
_CACHE_MAX_DAYS = 16
_SHARES_DAYS = 120
_PREV_DAY_FALLBACK = 10  # 无交易日历权限时的前扩自然日 (覆盖春节/国庆长假)
_RATE_KEYS = ("每分钟", "每小时", "每天", "限频", "频率", "积分", "权限")

_DAILY_FIELDS = "ts_code,trade_date,open,high,low,close,vol,amount"
_DAILY_COLS = ["symbol", "date", "open", "high", "low", "close", "volume", "amount"]
_ADJ_FIELDS = "ts_code,trade_date,adj_factor"
_ADJ_COLS = ["symbol", "trade_date", "ex_factor"]
_BASIC_FIELDS = "ts_code,trade_date,total_share,float_share"
_SHARES_COLS = ["symbol", "period_end", "announce_date", "total_shares", "float_shares"]

# (逐股接口, 全市场 VIP 接口, 字段, 上游列→canonical 列)
_FIN_TABLES: dict[str, tuple[str, str, str, dict[str, str]]] = {
    "income": (
        "income", "income_vip",
        "ts_code,ann_date,end_date,total_revenue,operate_cost,sell_exp,admin_exp,rd_exp,"
        "operate_profit,finance_exp,total_profit,income_tax,n_income,n_income_attr_p,basic_eps",
        {"total_revenue": "revenue", "operate_cost": "operating_cost", "sell_exp": "selling_expense",
         "admin_exp": "admin_expense", "rd_exp": "rd_expense", "operate_profit": "operating_profit",
         "finance_exp": "financial_expense", "total_profit": "total_profit", "income_tax": "income_tax",
         "n_income": "net_income", "n_income_attr_p": "net_income_attributable", "basic_eps": "basic_eps"},
    ),
    "balance_sheet": (
        "balancesheet", "balancesheet_vip",
        "ts_code,ann_date,end_date,total_assets,total_cur_assets,total_non_cur_assets,"
        "money_cap,accounts_receiv,total_liab,total_hldr_eqy_exc_min_int",
        {"total_assets": "total_assets", "total_cur_assets": "total_current_assets",
         "total_non_cur_assets": "total_non_current_assets", "money_cap": "cash_and_equivalents",
         "accounts_receiv": "accounts_receivable", "total_liab": "total_liabilities",
         "total_hldr_eqy_exc_min_int": "total_equity"},
    ),
    "cash_flow": (
        "cashflow", "cashflow_vip",
        "ts_code,ann_date,end_date,n_cashflow_act,n_cashflow_inv_act,n_cash_flows_fnc_act,"
        "c_fr_sale_sg,c_pay_acq_const_fiolta,n_incr_cash_cash_equ",
        {"n_cashflow_act": "net_operating_cash_flow", "n_cashflow_inv_act": "net_investing_cash_flow",
         "n_cash_flows_fnc_act": "net_financing_cash_flow", "c_pay_acq_const_fiolta": "capex",
         "n_incr_cash_cash_equ": "net_cash_change"},
    ),
    "metrics": (
        "fina_indicator", "fina_indicator_vip",
        "ts_code,ann_date,end_date,roe,roa,grossprofit_margin,netprofit_margin,"
        "debt_to_assets,or_yoy,netprofit_yoy,ocf_to_or,inv_turnover_rate",
        {"roe": "roe", "roa": "roa", "grossprofit_margin": "gross_margin",
         "netprofit_margin": "net_margin", "debt_to_assets": "debt_to_asset_ratio",
         "or_yoy": "revenue_yoy", "netprofit_yoy": "net_income_yoy",
         "ocf_to_or": "operating_cash_to_revenue", "inv_turnover_rate": "inventory_turnover"},
    ),
}


def _raw_key() -> str:
    try:
        from app import secrets_store
        return secrets_store.get_env_backed_secret(SECRETS_FIELD, API_KEY_ENV) or ""
    except Exception:  # noqa: BLE001
        return os.getenv(API_KEY_ENV, "")


def _parse_tokens(api_key: str | None) -> list[str]:
    text = (api_key or "").strip()
    if not text:
        return []
    if text[0] in "[{":
        try:
            data = json.loads(text)
        except ValueError:
            data = None
        if isinstance(data, list):
            return [str(x).strip() for x in data if str(x).strip()]
        if isinstance(data, dict):
            for k in ("tokens", "keys", "token"):
                v = data.get(k)
                if isinstance(v, list):
                    out = [str(x).strip() for x in v if str(x).strip()]
                    if out:
                        return out
                elif isinstance(v, str) and v.strip():
                    text = v.strip()
                    break
    return [x.strip() for x in re.split(r"[,;\n\r]+", text) if x.strip()]


def availability() -> tuple[bool, str]:
    toks = _parse_tokens(_raw_key())
    return (True, f"ok ({len(toks)} 个 token)") if toks else (
        False, f"缺少 Token(可在下方输入框直接填写, 或配置环境变量 {API_KEY_ENV})"
    )


def probe_api_key(api_key: str) -> tuple[bool, str]:
    tokens = _parse_tokens(api_key)
    if not tokens:
        return False, "Key 为空"
    valid, details = 0, []
    for i, tok in enumerate(tokens, 1):
        client = TushareClient(tok, timeout=12.0)
        try:
            rows = client.call("daily", {"ts_code": "600519.SH", "start_date": "20260101", "end_date": "20260102"}, _DAILY_FIELDS)
            valid += 1
            details.append(f"#{i} 可用({len(rows)}行)")
        except TushareError as exc:
            details.append(f"#{i} 失败:{str(exc)[:70]}")
        finally:
            client.close()
    if valid == 0:
        return False, "全部 token 不可用: " + "; ".join(details)
    if valid == len(tokens):
        return True, f"ok ({valid} 个 token 全部可用, 插件将自动轮询摊平限频)"
    return True, f"部分可用 ({valid}/{len(tokens)}), 不可用的调用时自动跳过; " + "; ".join(details)


def _date_str(value: datetime | date | None) -> str | None:
    return value.strftime("%Y%m%d") if value is not None else None


def _quarter_ends(end: date, count: int) -> list[str]:
    """返回截至 end 最近 count 个财报季度末 (YYYYMMDD), 倒序。"""
    y, m = end.year, end.month
    q_month = ((m - 1) // 3) * 3
    if q_month == 0:
        y, q_month = y - 1, 12
    out: list[str] = []
    for _ in range(count):
        day = 31 if q_month in (3, 12) else 30
        out.append(f"{y:04d}{q_month:02d}{day:02d}")
        q_month -= 3
        if q_month == 0:
            y, q_month = y - 1, 12
    return out


def _empty_daily() -> pl.DataFrame:
    return pl.DataFrame(schema={
        "symbol": pl.Utf8, "date": pl.Date,
        **{c: pl.Float64 for c in _DAILY_COLS[2:]},
    })


def _empty_adj() -> pl.DataFrame:
    return pl.DataFrame(schema={"symbol": pl.Utf8, "trade_date": pl.Date, "ex_factor": pl.Float64})


def _normalize_daily_frame(df: pl.DataFrame) -> pl.DataFrame:
    if df.is_empty():
        return _empty_daily()
    if "ts_code" in df.columns and "symbol" not in df.columns:
        df = df.rename({"ts_code": "symbol"})
    if "trade_date" in df.columns and "date" not in df.columns:
        df = df.rename({"trade_date": "date"})
    if "vol" in df.columns and "volume" not in df.columns:
        df = df.rename({"vol": "volume"})
    return (
        df.with_columns(
            pl.col("symbol").cast(pl.Utf8),
            pl.col("date").cast(pl.Utf8).str.replace_all("-", "").str.slice(0, 8).str.to_date("%Y%m%d", strict=False),
            pl.col("open").cast(pl.Float64, strict=False),
            pl.col("high").cast(pl.Float64, strict=False),
            pl.col("low").cast(pl.Float64, strict=False),
            pl.col("close").cast(pl.Float64, strict=False),
            pl.col("volume").cast(pl.Float64, strict=False),
            (pl.col("amount").cast(pl.Float64, strict=False) * 1000.0).alias("amount"),
        )
        .select(_DAILY_COLS)
        .sort(["symbol", "date"])
    )


def _cumulative_to_events(df: pl.DataFrame, *, min_date: date | None = None) -> pl.DataFrame:
    """向量化转换: 累积 adj_factor → 单事件比值 ex_factor (严格满足连乘不变量)."""
    if df.is_empty():
        return _empty_adj()
    if "ts_code" in df.columns and "symbol" not in df.columns:
        df = df.rename({"ts_code": "symbol"})
    cleaned = (
        df.select(
            pl.col("symbol").cast(pl.Utf8),
            pl.col("trade_date").cast(pl.Utf8).str.replace_all("-", "").str.slice(0, 8).str.to_date("%Y%m%d", strict=False),
            pl.col("adj_factor").cast(pl.Float64, strict=False),
        )
        .filter(pl.col("trade_date").is_not_null() & pl.col("adj_factor").is_finite() & (pl.col("adj_factor") > 0))
        .unique(subset=["symbol", "trade_date"], keep="last")
        .sort(["symbol", "trade_date"])
        .with_columns(pl.col("adj_factor").shift(1).over("symbol").alias("_prev"))
        .filter(pl.col("_prev").is_not_null() & (pl.col("_prev") > 0))
        .with_columns((pl.col("adj_factor") / pl.col("_prev")).alias("ex_factor"))
        .filter((pl.col("ex_factor") - 1.0).abs() > 1e-9)
    )
    if min_date is not None:
        cleaned = cleaned.filter(pl.col("trade_date") >= min_date)
    return cleaned.select(_ADJ_COLS) if not cleaned.is_empty() else _empty_adj()


@dataclass
class _Cfg:
    name: str = "tushare"
    display_name: str = "Tushare Pro"
    datasets: dict = field(default_factory=lambda: dict.fromkeys(_DATASETS))
    path: None = None
    builtin: bool = True


class TushareProvider:
    name = "tushare"
    builtin = True

    def __init__(self) -> None:
        self.config = _Cfg()
        self._tokens: list[str] = _parse_tokens(_raw_key())
        self._token_idx = 0
        self._token_lock = threading.Lock()
        self._clients: dict[str, TushareClient] = {}
        self._daily_cache: dict[str, pl.DataFrame] = {}
        self._adj_cache: dict[str, pl.DataFrame] = {}
        self._basic_cache: dict[str, pl.DataFrame] = {}
        self._fin_cache: dict[tuple[str, str], pl.DataFrame] = {}
        self._cal_span: tuple[str, str] | None = None
        self._cal_days: list[str] = []
        self._last_warnings: list[str] = []
        self._vip_available: dict[str, bool] = {}

    def _client_for(self, token: str) -> TushareClient:
        if token not in self._clients:
            self._clients[token] = TushareClient(token)
        return self._clients[token]

    def _next_token(self) -> str:
        toks = self._tokens or _parse_tokens(_raw_key())
        if not toks:
            raise TushareError("未配置 Tushare Token")
        with self._token_lock:
            token = toks[self._token_idx % len(toks)]
            self._token_idx = (self._token_idx + 1) % len(toks)
        return token

    def _invoke(self, api_name: str, params: dict[str, Any], fields: str, *, as_frame: bool, retries: int = 1):
        toks = self._tokens or _parse_tokens(_raw_key())
        attempts = max(retries + 1, len(toks))
        last: Exception | None = None
        for attempt in range(attempts):
            token = self._next_token()
            try:
                client = self._client_for(token)
                if as_frame and hasattr(client, "call_frame"):
                    res = client.call_frame(api_name, params, fields)
                elif as_frame:
                    rows = client.call(api_name, params, fields)
                    res = pl.DataFrame(rows, infer_schema_length=None) if rows else pl.DataFrame()
                else:
                    res = client.call(api_name, params, fields)
                # 多 token 时配额已线性摊平，按 token 数缩短间隔
                interval = _CALL_INTERVAL / max(1, len(toks))
                if interval > 0:
                    time.sleep(interval)
                return res
            except TushareError as exc:
                last = exc
                msg = str(exc)
                if any(k in msg for k in _RATE_KEYS) and len(toks) > 1:
                    logger.warning("tushare token 轮换: %s", msg[:120])
                    continue
                if "限频" in msg or "频率" in msg:
                    time.sleep(15.0 * (attempt + 1))
                    continue
                break
        raise last if last else TushareError(f"{api_name} 调用失败")

    def _call(self, api_name: str, params: dict[str, Any], fields: str, retries: int = 1) -> list[dict[str, Any]]:
        return self._invoke(api_name, params, fields, as_frame=False, retries=retries)

    def _call_frame(self, api_name: str, params: dict[str, Any], fields: str, retries: int = 1) -> pl.DataFrame:
        # 测试 mock 了 _call 时自动兼容回退
        if getattr(self._call, "__func__", None) is not TushareProvider._call:
            rows = self._call(api_name, params, fields, retries=retries)
            return pl.DataFrame(rows, infer_schema_length=None) if rows else pl.DataFrame()
        return self._invoke(api_name, params, fields, as_frame=True, retries=retries)

    # ------------------------------------------------------------ 交易日历（并集缓存）

    def _calendar(self, start: datetime | date, end: datetime | date) -> list[str] | None:
        lo, hi = start.strftime("%Y%m%d"), end.strftime("%Y%m%d")
        if self._cal_span is not None and self._cal_span[0] <= lo and hi <= self._cal_span[1]:
            return [d for d in self._cal_days if lo <= d <= hi] or None
        req_lo = min(lo, self._cal_span[0]) if self._cal_span else lo
        req_hi = max(hi, self._cal_span[1]) if self._cal_span else hi
        try:
            rows = self._call("trade_cal", {"exchange": "SSE", "start_date": req_lo, "end_date": req_hi}, "cal_date,is_open")
        except TushareError:
            return None
        days = sorted({str(r.get("cal_date")) for r in rows if str(r.get("is_open")) in ("1", "1.0") and r.get("cal_date")})
        if not days:
            return None
        self._cal_span = (req_lo, req_hi)
        self._cal_days = days
        return [d for d in days if lo <= d <= hi] or None

    def _date_window(self, start_time: datetime | date | None, end_time: datetime | date | None,
                     *, include_prev: bool = False) -> tuple[list[str], date | None]:
        end = end_time or datetime.now()
        start = start_time or (end - timedelta(days=365))
        s_date = start.date() if isinstance(start, datetime) else start
        e_date = end.date() if isinstance(end, datetime) else end
        today = date.today()
        e_date = min(e_date, today)
        if s_date > e_date:
            return [], s_date
        fetch_start = s_date - timedelta(days=_PREV_DAY_FALLBACK) if include_prev else s_date
        cal = self._calendar(fetch_start, e_date)
        if cal:
            lo_s, hi_s = s_date.strftime("%Y%m%d"), e_date.strftime("%Y%m%d")
            window = [d for d in cal if lo_s <= d <= hi_s]
            if include_prev:
                earlier = [d for d in cal if d < lo_s]
                if earlier:
                    window = [earlier[-1], *window]
            return window, s_date
        cur, out = fetch_start, []
        while cur <= e_date:
            out.append(cur.strftime("%Y%m%d"))
            cur += timedelta(days=1)
        return out, s_date

    def _cached(self, cache: dict[str, pl.DataFrame], day: str, api: str, fields: str) -> pl.DataFrame:
        if day in cache:
            return cache[day]
        try:
            frame = self._call_frame(api, {"trade_date": day}, fields)
        except TushareError as exc:
            msg = f"{api} trade_date={day} 取数失败: {exc}"
            logger.warning("tushare %s", msg)
            self._last_warnings = (self._last_warnings + [msg])[-20:]
            return pl.DataFrame()  # 失败绝不写缓存
        if api == "daily_basic" and not frame.is_empty():
            cols = [c for c in ("total_share", "float_share") if c in frame.columns]
            if cols:
                frame = frame.with_columns([(pl.col(c).cast(pl.Float64, strict=False) * 10000.0).alias(c) for c in cols])
        cache[day] = frame
        if len(cache) > _CACHE_MAX_DAYS:
            for old in sorted(cache)[: len(cache) - _CACHE_MAX_DAYS]:
                cache.pop(old, None)
        return frame

    # ------------------------------------------------------------------ 维表

    def get_instruments(self, asset_type: str = "stock") -> list[dict]:
        if asset_type != "stock":
            return []
        rows = self._call("stock_basic", {"list_status": "L"}, "ts_code,symbol,name,area,market,exchange,list_date")
        share_map: dict[str, tuple[float | None, float | None]] = {}
        day = self._latest_basic_day()
        if day:
            frame = self._cached(self._basic_cache, day, "daily_basic", _BASIC_FIELDS)
            if not frame.is_empty():
                for sym, ts, fs in frame.select("ts_code", "total_share", "float_share").iter_rows():
                    share_map[sym] = (ts, fs)
        out: list[dict] = []
        for r in rows:
            code = r.get("ts_code")
            if not code:
                continue
            total, flt = share_map.get(code, (None, None))
            ld = str(r.get("list_date") or "")
            listing = f"{ld[:4]}-{ld[4:6]}-{ld[6:8]}" if len(ld) == 8 and ld.isdigit() else None
            out.append({
                "symbol": code, "name": r.get("name"), "code": r.get("symbol") or code.split(".")[0],
                "exchange": r.get("exchange"), "region": r.get("area"), "type": "stock",
                "ext": {"listing_date": listing, "total_shares": total, "float_shares": flt, "tick_size": None},
            })
        return out

    def _latest_basic_day(self) -> str | None:
        end = datetime.now()
        cal = self._calendar(end - timedelta(days=30), end)
        if not cal:
            return None
        today = end.strftime("%Y%m%d")
        for d in reversed([x for x in cal if x <= today]):
            if not self._cached(self._basic_cache, d, "daily_basic", _BASIC_FIELDS).is_empty():
                return d
        return None

    # ------------------------------------------------------------------ 日K（流式 + 向量化）

    def iter_daily(self, symbols: list[str], start_time: datetime | date | None = None,
                   end_time: datetime | date | None = None, asset_type: str = "stock",
                   on_chunk_done=None) -> Iterator[pl.DataFrame]:
        if asset_type != "stock":
            return
        unique_syms = list(dict.fromkeys(s for s in (symbols or []) if s))
        total = len(unique_syms)
        if total == 0:
            return
        days, _ = self._date_window(start_time, end_time)
        if days and len(days) < total:
            for i, day in enumerate(days, 1):
                raw = self._cached(self._daily_cache, day, "daily", _DAILY_FIELDS)
                if on_chunk_done is not None:
                    on_chunk_done(int(total * i / len(days)), total)
                if not raw.is_empty():
                    sub = raw.filter(pl.col("ts_code").is_in(unique_syms))
                    if not sub.is_empty():
                        yield _normalize_daily_frame(sub)
            return
        sd, ed = _date_str(start_time), _date_str(end_time)
        for i, sym in enumerate(unique_syms, 1):
            params: dict[str, Any] = {"ts_code": sym}
            if sd:
                params["start_date"] = sd
            if ed:
                params["end_date"] = ed
            try:
                raw = self._call_frame("daily", params, _DAILY_FIELDS)
            except TushareError as exc:
                logger.warning("tushare daily %s 失败: %s", sym, exc)
                raw = pl.DataFrame()
            if on_chunk_done is not None:
                on_chunk_done(i, total)
            if not raw.is_empty():
                yield _normalize_daily_frame(raw)

    def get_daily(self, symbols: list[str], start_time: datetime | date | None = None,
                  end_time: datetime | date | None = None, asset_type: str = "stock",
                  on_chunk_done=None) -> pl.DataFrame:
        chunks = list(self.iter_daily(symbols, start_time, end_time, asset_type, on_chunk_done))
        return pl.concat(chunks, how="vertical_relaxed").sort(["symbol", "date"]) if chunks else _empty_daily()

    # ------------------------------------------------------------------ 除权因子（单日窗口前扩 1 日）

    def get_adj_factors(self, symbols: list[str], start_time: datetime | date | None = None,
                        end_time: datetime | date | None = None, asset_type: str = "stock",
                        on_chunk_done=None) -> pl.DataFrame:
        if asset_type != "stock":
            return _empty_adj()
        unique_syms = list(dict.fromkeys(s for s in (symbols or []) if s))
        total = len(unique_syms)
        if total == 0:
            return _empty_adj()
        days, s_date = self._date_window(start_time, end_time, include_prev=True)
        if days and len(days) < total:
            parts: list[pl.DataFrame] = []
            for i, day in enumerate(days, 1):
                raw = self._cached(self._adj_cache, day, "adj_factor", _ADJ_FIELDS)
                if on_chunk_done is not None:
                    on_chunk_done(int(total * i / len(days)), total)
                if not raw.is_empty():
                    sub = raw.filter(pl.col("ts_code").is_in(unique_syms))
                    if not sub.is_empty():
                        parts.append(sub.select("ts_code", "trade_date", "adj_factor"))
            return _cumulative_to_events(pl.concat(parts, how="vertical_relaxed"), min_date=s_date) if parts else _empty_adj()
        sd_date = s_date - timedelta(days=_PREV_DAY_FALLBACK) if s_date else None
        sd, ed = _date_str(sd_date), _date_str(end_time)
        parts = []
        for i, sym in enumerate(unique_syms, 1):
            params: dict[str, Any] = {"ts_code": sym}
            if sd:
                params["start_date"] = sd
            if ed:
                params["end_date"] = ed
            try:
                raw = self._call_frame("adj_factor", params, _ADJ_FIELDS)
            except TushareError as exc:
                logger.warning("tushare adj_factor %s 失败: %s", sym, exc)
                raw = pl.DataFrame()
            if on_chunk_done is not None:
                on_chunk_done(i, total)
            if not raw.is_empty():
                parts.append(raw.select("ts_code", "trade_date", "adj_factor"))
        return _cumulative_to_events(pl.concat(parts, how="vertical_relaxed"), min_date=s_date) if parts else _empty_adj()

    # ------------------------------------------------------------------ 股本 & 财务（VIP 批量优先）

    def _shares(self, symbols: list[str], latest_only: bool) -> pl.DataFrame:
        unique_syms = list(dict.fromkeys(s for s in (symbols or []) if s))
        if not unique_syms:
            return pl.DataFrame()
        end = datetime.now()
        cal = self._calendar(end - timedelta(days=_SHARES_DAYS * 2 + 60), end)
        if not cal:
            return pl.DataFrame()
        today = end.strftime("%Y%m%d")
        cal = [d for d in cal if d <= today]
        if not cal:
            return pl.DataFrame()
        days = list(reversed(cal[-5:])) if latest_only else cal[-_SHARES_DAYS:]
        parts: list[pl.DataFrame] = []
        for day in days:
            frame = self._cached(self._basic_cache, day, "daily_basic", _BASIC_FIELDS)
            if frame.is_empty():
                continue
            sub = frame.filter(pl.col("ts_code").is_in(unique_syms))
            if not sub.is_empty():
                parts.append(sub.select(
                    pl.col("ts_code").cast(pl.Utf8).alias("symbol"),
                    pl.lit(day).alias("period_end"),
                    pl.lit(day).alias("announce_date"),
                    pl.col("total_share").cast(pl.Float64, strict=False).alias("total_shares"),
                    pl.col("float_share").cast(pl.Float64, strict=False).alias("float_shares"),
                ))
                if latest_only:
                    break
        if not parts:
            return pl.DataFrame()
        df = (
            pl.concat(parts, how="vertical_relaxed")
            .filter(pl.col("total_shares").is_not_null() | pl.col("float_shares").is_not_null())
            .sort(["symbol", "period_end"])
        )
        if latest_only:
            df = df.group_by("symbol", maintain_order=True).last()
        else:
            prev_t = pl.col("total_shares").shift(1).over("symbol")
            prev_f = pl.col("float_shares").shift(1).over("symbol")
            df = df.filter(
                pl.col("total_shares").ne_missing(prev_t) | pl.col("float_shares").ne_missing(prev_f)
            )
        return df.with_columns(
            pl.col("period_end").str.to_date("%Y%m%d", strict=False),
            pl.col("announce_date").str.to_date("%Y%m%d", strict=False),
        ).select(_SHARES_COLS).sort(["symbol", "period_end"])

    def _fetch_fin_vip(self, table: str, vip_api: str, fields: str, unique_syms: list[str], latest_only: bool) -> pl.DataFrame | None:
        if self._vip_available.get(table) is False:
            return None
        periods = _quarter_ends(date.today(), 3 if latest_only else _FIN_HISTORY_PERIODS + 2)
        parts: list[pl.DataFrame] = []
        for period in periods:
            key = (vip_api, period)
            frame = self._fin_cache.get(key)
            if frame is None:
                try:
                    frame = self._call_frame(vip_api, {"period": period}, fields)
                    self._vip_available[table] = True
                except TushareError as exc:
                    msg = str(exc)
                    if any(k in msg for k in ("积分", "权限", "不存在", "api_name")):
                        self._vip_available[table] = False
                        logger.info("tushare %s 不可用, 回退逐股接口: %s", vip_api, msg[:100])
                        return None
                    logger.warning("tushare %s period=%s 失败: %s", vip_api, period, msg[:120])
                    continue
                self._fin_cache[key] = frame
            if not frame.is_empty():
                sub = frame.filter(pl.col("ts_code").is_in(unique_syms))
                if not sub.is_empty():
                    parts.append(sub)
        return pl.concat(parts, how="vertical_relaxed") if parts else pl.DataFrame()

    def get_financials(self, table: str, symbols: list[str], latest_only: bool = True) -> pl.DataFrame:
        if table == "shares":
            return self._shares(symbols, latest_only)
        spec = _FIN_TABLES.get(table)
        unique_syms = list(dict.fromkeys(s for s in (symbols or []) if s))
        if spec is None or not unique_syms:
            return pl.DataFrame()
        api_name, vip_api, fields, col_map = spec
        raw = self._fetch_fin_vip(table, vip_api, fields, unique_syms, latest_only)
        if raw is None:
            # VIP 不可用时回退逐股；多 token 时并行吞吐
            workers = max(1, min(len(self._tokens) or 1, 6))
            def _one(sym: str) -> pl.DataFrame:
                try:
                    return self._call_frame(api_name, {"ts_code": sym}, fields)
                except TushareError as exc:
                    logger.warning("tushare %s %s 失败: %s", table, sym, exc)
                    return pl.DataFrame()
            with ThreadPoolExecutor(max_workers=workers) as pool:
                parts = [f for f in pool.map(_one, unique_syms) if not f.is_empty()]
            raw = pl.concat(parts, how="vertical_relaxed") if parts else pl.DataFrame()
        if raw.is_empty() or "end_date" not in raw.columns:
            return pl.DataFrame()
        rename_map = {"ts_code": "symbol", "end_date": "period_end", "ann_date": "announce_date", **col_map}
        renamed = (
            raw.filter(pl.col("end_date").is_not_null())
            .rename({k: v for k, v in rename_map.items() if k in raw.columns})
        )
        ann_expr = (
            pl.col("announce_date").cast(pl.Utf8).str.slice(0, 10).fill_null("")
            if "announce_date" in renamed.columns else pl.lit("")
        )
        df = renamed.with_columns(
            pl.col("period_end").cast(pl.Utf8).str.slice(0, 10),
            ann_expr.alias("announce_date"),
        )
        keep_cols = ["symbol", "period_end", "announce_date", *[v for v in col_map.values() if v in df.columns]]
        df = df.select(keep_cols)
        if latest_only:
            return df.sort(["symbol", "announce_date", "period_end"]).group_by("symbol", maintain_order=True).last()
        return df.sort(["symbol", "period_end"]).group_by("symbol", maintain_order=True).tail(_FIN_HISTORY_PERIODS)

    def test_dataset(self, dataset: str, symbols: list[str] | None = None) -> dict:
        probe = list(symbols or [])[:3] or ["600519.SH", "000001.SZ"]
        try:
            if dataset == "daily":
                df = self.get_daily(probe, datetime(2026, 1, 1), datetime(2026, 12, 31))
            elif dataset == "adj_factor":
                df = self.get_adj_factors(probe, datetime(2026, 1, 1), datetime(2026, 12, 31))
            elif dataset == "financial":
                df = self.get_financials("income", probe, latest_only=True)
            elif dataset == "shares":
                df = self.get_financials("shares", probe, latest_only=False)
            else:
                return {"provider": self.name, "dataset": dataset, "rows": 0, "columns": [], "preview": [], "error": "本插件不提供该数据集"}
            preview = [{k: (str(v) if isinstance(v, (date, datetime)) else v) for k, v in row.items()} for row in df.head(5).to_dicts()]
            return {"provider": self.name, "dataset": dataset, "rows": df.height, "columns": list(df.columns), "preview": preview, "warnings": list(self._last_warnings[-10:])}
        except Exception as exc:  # noqa: BLE001
            return {"provider": self.name, "dataset": dataset, "rows": 0, "columns": [], "preview": [], "error": f"{type(exc).__name__}: {exc}"}

    def close(self) -> None:
        for client in self._clients.values():
            client.close()
        self._clients.clear()
