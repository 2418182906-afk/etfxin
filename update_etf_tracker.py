#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
宽基 ETF 份额与场内市值追踪
特性：
- 零第三方科学计算库依赖（仅需 Python 标准库 + requests，无需安装 pandas/numpy）
- 场内市值采用同日不复权收盘价，核心ETF另保留复权份额序列
- 内置二分向后日期对齐 (bisect_asof_backward)、自动拆分折算识别、逐只 ETF 份额变化的估算金额
"""

import argparse
import bisect
import json
import math
import os
import re
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Lock
from urllib.parse import urlparse

import requests

from broad_market import (
    ALL_CODES,
    MARKET_TZ,
    START_DATE as BROAD_START_DATE,
    _record_date,
    _sse_date,
    build_broad_payload,
    history_backfill,
    latest_closed_date,
    load_exchange_calendar,
    sync_broad_market,
    write_text_atomic,
)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")
CACHE_PATH = os.path.join(DATA_DIR, "etf_share_cache.json")
HTML_OUT_PATH = os.path.join(BASE_DIR, "etf_share_tracker.html")

START_DATE = "2024-01-02"

INDICES_META = [
    {"code": "sh000688", "name": "科创50指数", "group": "科创50", "color": "#2b6cb0"},
    {"code": "sh000852", "name": "中证1000指数", "group": "中证1000", "color": "#82c91e"},
    {"code": "sh000905", "name": "中证500指数", "group": "中证500", "color": "#495057"},
    {"code": "sh000016", "name": "上证50指数", "group": "上证50", "color": "#fd7e14"},
    {"code": "sh000300", "name": "沪深300指数", "group": "沪深300", "color": "#15aabf"},
]

ETFS_META = [
    {
        "code": "510300",
        "name": "沪深300华泰",
        "full_name": "华泰柏瑞沪深300ETF",
        "group": "沪深300",
        "index_code": "sh000300",
        "index_name": "沪深300指数",
        "color": "#e6b800",
        "single_thresh": 20.0,
        "five_day_thresh": 50.0,
        "low_pct": 20.0,
        "high_pct": 80.0,
    },
    {
        "code": "510330",
        "name": "沪深300华夏",
        "full_name": "华夏沪深300ETF",
        "group": "沪深300",
        "index_code": "sh000300",
        "index_name": "沪深300指数",
        "color": "#e64980",
        "single_thresh": 14.0,
        "five_day_thresh": 35.0,
        "low_pct": 20.0,
        "high_pct": 80.0,
    },
    {
        "code": "510500",
        "name": "中证500南方",
        "full_name": "南方中证500ETF",
        "group": "中证500",
        "index_code": "sh000905",
        "index_name": "中证500指数",
        "color": "#7950f2",
        "single_thresh": 10.0,
        "five_day_thresh": 25.0,
        "low_pct": 20.0,
        "high_pct": 80.0,
    },
    {
        "code": "512500",
        "name": "中证500华夏",
        "full_name": "华夏中证500ETF",
        "group": "中证500",
        "index_code": "sh000905",
        "index_name": "中证500指数",
        "color": "#20c997",
        "single_thresh": 4.0,
        "five_day_thresh": 10.0,
        "low_pct": 20.0,
        "high_pct": 80.0,
    },
    {
        "code": "512100",
        "name": "中证1000南方",
        "full_name": "南方中证1000ETF",
        "group": "中证1000",
        "index_code": "sh000852",
        "index_name": "中证1000指数",
        "color": "#4c6ef5",
        "single_thresh": 7.0,
        "five_day_thresh": 30.0,
        "low_pct": 20.0,
        "high_pct": 80.0,
    },
    {
        "code": "560010",
        "name": "中证1000广发",
        "full_name": "广发中证1000ETF",
        "group": "中证1000",
        "index_code": "sh000852",
        "index_name": "中证1000指数",
        "color": "#94d82d",
        "single_thresh": 5.0,
        "five_day_thresh": 10.0,
        "low_pct": 20.0,
        "high_pct": 80.0,
    },
    {
        "code": "510050",
        "name": "上证50华夏",
        "full_name": "华夏上证50ETF",
        "group": "上证50",
        "index_code": "sh000016",
        "index_name": "上证50指数",
        "color": "#495057",
        "single_thresh": 15.0,
        "five_day_thresh": 35.0,
        "low_pct": 20.0,
        "high_pct": 80.0,
    },
    {
        "code": "588000",
        "name": "科创50华夏",
        "full_name": "华夏上证科创板50ETF",
        "group": "科创50",
        "index_code": "sh000688",
        "index_name": "科创50指数",
        "color": "#f76707",
        "single_thresh": 6.0,
        "five_day_thresh": 30.0,
        "low_pct": 20.0,
        "high_pct": 80.0,
    },
]


def _to_tx_symbol(code: str, exchange: str = "") -> str:
    c = str(code).strip()
    ex = str(exchange).upper()
    if c.startswith(("sh", "sz")):
        return c
    if "SH" in ex or "SSE" in ex or "沪" in ex or c.startswith(("5", "6")):
        return f"sh{c}"
    return f"sz{c}"


def _fetch_daily_bars(session, symbol, cutoff, adjustment=""):
    field = "qfqday" if adjustment else "day"
    url = "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get"
    try:
        response = session.get(
            url, params={"param": f"{symbol},day,{START_DATE},{cutoff},1500,{adjustment}"}, timeout=12
        )
        response.raise_for_status()
        payload = response.json()
        data = payload.get("data") if isinstance(payload, dict) else None
        bars = data.get(symbol) if isinstance(data, dict) else None
        rows = bars.get(field) if isinstance(bars, dict) else None
        if not isinstance(rows, list) or not rows:
            raise ValueError(f"行情缺少 {field} 数据")
    except (requests.RequestException, ValueError) as exc:
        print(f"[行情] {symbol} {field}: {exc}", flush=True)
        return {}

    result = {}
    conflicts = set()
    for row in rows:
        if not isinstance(row, list) or len(row) < 3:
            continue
        day = _record_date(row[0])
        try:
            close = float(row[2])
        except (TypeError, ValueError):
            continue
        if day and START_DATE <= day <= cutoff and math.isfinite(close) and close > 0:
            if day in result and result[day] != close:
                conflicts.add(day)
            result[day] = close
    if conflicts:
        print(f"[行情] {symbol} {field} 收盘价重复且不一致：{', '.join(sorted(conflicts))}", flush=True)
    return {day: close for day, close in result.items() if day not in conflicts}


def fetch_etf_daily_closes(codes, existing, session, cutoff):
    """读取不复权收盘价。核心ETF的前复权价仅用于识别拆分。"""
    closes = {code: dict(series) for code, series in existing.items()}
    unavailable = []
    core_codes = {item["code"] for item in ETFS_META}
    for code in sorted(codes):
        symbol = _to_tx_symbol(code)
        series = closes.setdefault(code, {})
        recent = _fetch_daily_bars(session, symbol, cutoff)
        if not recent:
            unavailable.append(code)
        series.update(recent)
        if code in core_codes:
            adjusted = _fetch_daily_bars(session, symbol, cutoff, adjustment="qfq")
            series.update({f"{day}__qfq": close for day, close in adjusted.items()})
    return closes, unavailable


def _bisect_asof_backward(sorted_dates: list, sorted_vals: list, target_date: str):
    """
    纯粹 Python 标准库实现的向后日期对齐（等价于 pd.merge_asof(..., direction='backward')）。
    返回 (matched_date, matched_value)，若 target_date 早于所有可用日期则返回 (None, None)。
    """
    if not sorted_dates:
        return None, None
    idx = bisect.bisect_right(sorted_dates, target_date) - 1
    if idx < 0:
        return None, None
    return sorted_dates[idx], sorted_vals[idx]


def _quantile_99(values: list) -> float:
    """纯标准库计算 99% 分位数，用于异常大额申赎审计"""
    if not values:
        return float("inf")
    s = sorted(values)
    n = len(s)
    if n == 1:
        return s[0]
    pos = 0.99 * (n - 1)
    lo = int(math.floor(pos))
    hi = int(math.ceil(pos))
    if lo == hi:
        return s[lo]
    return s[lo] + (s[hi] - s[lo]) * (pos - lo)


def _reconcile_single_fund(
    code: str,
    share_dict: dict,
    nav_dict: dict,
    trading_calendar: list,
    external_events: list = None,
) -> tuple[list, list]:
    """
    对单只 ETF 执行：
    1. 向后日期对齐（bisect_asof_backward），同时保留 share_date 与 nav_date
    2. 自动检测份额拆分/折算与现金分红，构造向最新日期对齐的累计复权因子 adj_factor
    3. 计算还原份额 adj_share = raw_share * adj_factor 与日度份额变化估算金额(亿元)
    """
    if not share_dict or not nav_dict or not trading_calendar:
        return [], []

    s_dates = sorted(k for k, v in share_dict.items() if v is not None and float(v) > 0)
    s_vals = [float(share_dict[k]) for k in s_dates]

    n_dates = sorted(k for k, v in nav_dict.items() if "__" not in str(k) and v is not None and float(v) > 0)
    n_vals = [float(nav_dict[k]) for k in n_dates]

    if not s_dates or not n_dates:
        return [], []

    min_dt = max(trading_calendar[0], s_dates[0])
    records = []
    positions = {day: i for i, day in enumerate(trading_calendar)}

    for dt in trading_calendar:
        if dt < min_dt:
            continue
        sh_dt, sh_v = _bisect_asof_backward(s_dates, s_vals, dt)
        nv_dt, nv_v = _bisect_asof_backward(n_dates, n_vals, dt)
        if sh_dt != dt or nv_dt is None or sh_v <= 0 or nv_v <= 0:
            continue
        qfq_v = nav_dict.get(f"{nv_dt}__qfq")
        records.append(
            {
                "trade_date": dt,
                "fund_code": code,
                "share_date": sh_dt,
                "nav_date": nv_dt,
                "raw_share": sh_v,
                "raw_nav": nv_v,
                "qfq_nav": float(qfq_v) if qfq_v is not None else None,
                "step_ratio": 1.0,
                "is_cash_div": False,
                "event_tag": "",
            }
        )

    n = len(records)
    if n == 0:
        return [], []

    # 1. 若外部传入事件列表（split / merge / dividend_reinvest / dividend_cash）
    if external_events:
        ev_by_date = {}
        for ev in external_events:
            if str(ev.get("fund_code", "")).strip() == code:
                ev_by_date.setdefault(str(ev.get("ex_date", "")).strip(), []).append(ev)
        for rec in records:
            for ev in ev_by_date.get(rec["trade_date"], []):
                et = str(ev.get("event_type", "")).strip()
                rt = float(ev.get("ratio", 1.0))
                if et == "dividend_cash":
                    rec["is_cash_div"] = True
                    rec["event_tag"] = "现金分红(不调份额)"
                elif et in ("split", "merge", "dividend_reinvest") and rt > 0:
                    rec["step_ratio"] *= rt
                    rec["event_tag"] = f"{et}({rt})"

    # 2. 自动兜底探测：识别份额拆分/折算（如 1:2 拆分导致份额翻倍、净值腰斩）并过滤现金分红
    for i in range(1, n):
        cur = records[i]
        prev = records[i - 1]
        if (cur["step_ratio"] != 1.0
                or positions[cur["trade_date"]] - positions[prev["trade_date"]] != 1
                or cur["nav_date"] != cur["trade_date"]
                or prev["nav_date"] != prev["trade_date"]):
            continue
        sr = cur["raw_share"] / prev["raw_share"]
        nr = cur["raw_nav"] / prev["raw_nav"]
        aum_ratio = sr * nr

        qfq_r = None
        if cur["qfq_nav"] and prev["qfq_nav"] and prev["qfq_nav"] > 0:
            qfq_r = cur["qfq_nav"] / prev["qfq_nav"]

        # 现金分红特征：不复权净值小幅除息回落，份额基本不变，且前复权价连续
        if 0.80 <= nr <= 0.995 and 0.97 <= sr <= 1.03 and (qfq_r is not None and abs(nr - qfq_r) > 0.003):
            cur["is_cash_div"] = True
            cur["event_tag"] = "自动识别:现金分红(仅打标)"
        # 份额拆分/合并特征：单日份额突变 >40% 或缩水 >30%，且净值反向跳变使总资产规模连续
        elif (sr >= 1.40 or sr <= 0.70) and (0.85 <= aum_ratio <= 1.15):
            est_ratio = round(sr * 2.0) / 2.0 if sr >= 1.40 else round(sr, 2)
            if est_ratio > 0:
                cur["step_ratio"] = est_ratio
                cur["event_tag"] = f"自动识别:份额折算({est_ratio}x)"

    # 3. 逆向累乘计算向最新交易日对齐的 adj_factor（最新日 adj_factor = 1.0）
    running_factor = 1.0
    for i in range(n - 1, -1, -1):
        records[i]["adj_factor"] = round(running_factor, 6)
        records[i]["adj_share"] = round(records[i]["raw_share"] * running_factor, 4)
        running_factor *= records[i]["step_ratio"]

    # 4. 相邻完整交易日才有单日变化。
    abs_deltas = []
    for i, rec in enumerate(records):
        prev = records[i - 1] if i else None
        adjacent = prev and positions[rec["trade_date"]] - positions[prev["trade_date"]] == 1
        delta = round(rec["adj_share"] - prev["adj_share"], 4) if adjacent else None
        close = rec["raw_nav"] if rec["nav_date"] == rec["trade_date"] else None
        rec["delta_adj_share"] = delta
        # 旧缓存键名沿用，金额按交易日份额口径估算。
        factor = rec["adj_factor"]
        rec["net_flow_yiyuan"] = (
            round(delta / factor * close, 4)
            if delta is not None and close is not None and factor > 0 else None
        )
        rec["aum_yiyuan"] = round(rec["raw_share"] * close, 4) if close is not None else None
        if delta is not None:
            abs_deltas.append(abs(delta))

    # 5. 生成异常审计日志
    q99 = _quantile_99(abs_deltas) if len(abs_deltas) > 5 else float("inf")
    anomalies = []
    for r in records:
        delta = r["delta_adj_share"]
        if r["event_tag"] or (delta is not None and abs(delta) > q99):
            anomalies.append(
                {
                    "trade_date": r["trade_date"],
                    "fund_code": code,
                    "raw_share": r["raw_share"],
                    "adj_factor": r["adj_factor"],
                    "delta_adj_share": r["delta_adj_share"],
                    "raw_nav": r["raw_nav"],
                    "net_flow_yiyuan": r["net_flow_yiyuan"],
                    "reason": r["event_tag"] or f"单日份额变化超历史99分位({q99:.2f}亿份)",
                }
            )

    return records, anomalies


def reconcile_all_etfs(
    fund_share_maps: dict,
    etf_navs: dict,
    trading_calendar: list,
    external_events: list = None,
) -> tuple[dict, list]:
    """
    批量对齐复权并执行强校验断言（assert）：
    返回 lookup[(fund_code, trade_date)] -> record 与 anomalies 异常日志列表
    """
    cal = sorted(set(trading_calendar))
    assert cal == sorted(cal) and len(cal) == len(set(cal)), "交易日历存在重复或未排序！"

    lookup = {}
    all_anomalies = []
    latest_dt = cal[-1] if cal else ""
    hist_mismatch_cnt = 0

    for code, sh_map in (fund_share_maps or {}).items():
        nv_map = (etf_navs or {}).get(code, {})
        recs, anom = _reconcile_single_fund(code, sh_map, nv_map, cal, external_events=external_events)
        all_anomalies.extend(anom)

        for r in recs:
            key = (code, r["trade_date"])
            # ==================== 强制校验断言（失败即抛错） ====================
            assert key not in lookup, f"校验失败：存在重复的 (fund_code, trade_date) = {key}"
            assert r["share_date"] <= r["trade_date"], f"校验失败：share_date 未来函数 {r}"
            assert r["nav_date"] <= r["trade_date"], f"校验失败：nav_date 未来函数 {r}"
            assert r["adj_share"] >= 0.0, f"校验失败：出现负的还原份额 {r}"
            assert r["raw_nav"] > 0.0, f"校验失败：出现非正的收盘价 {r}"
            # ====================================================================
            if r["trade_date"] < latest_dt and r["share_date"] != r["nav_date"]:
                hist_mismatch_cnt += 1
            lookup[key] = r

    if hist_mismatch_cnt > 0:
        print(f"[Audit-Warn] 历史区间存在 {hist_mismatch_cnt} 条交易所披露延迟记录，已通过向后对齐安全处理。")

    all_anomalies.sort(key=lambda x: (x["trade_date"], x["fund_code"]))
    return lookup, all_anomalies


def sync_data(force_full: bool = False) -> dict:
    """同步指数日线、ETF份额和收盘价，保留已完成的日期快照。"""
    os.makedirs(DATA_DIR, exist_ok=True)
    path = Path(CACHE_PATH)
    cache = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}

    etf_by_date = cache.get("etf_by_date", {})
    indices_data = cache.get("indices_data", {})
    cutoff = latest_closed_date()
    today = cutoff.isoformat()
    calendar_months, calendar_errors = load_exchange_calendar(
        START_DATE, cutoff, cache.get("calendar_months", {})
    )
    official_dates = {day for month in calendar_months.values() for day in month}
    trading_dates = sorted(day for day in official_dates | set(etf_by_date)
                           | {day for series in indices_data.values() for day in series}
                           if START_DATE <= day <= today)
    unavailable_indices = []
    with requests.Session() as session:
        for item in INDICES_META:
            code = item["code"]
            closes = _fetch_daily_bars(session, code, today)
            if not closes:
                unavailable_indices.append(item["name"])
            indices_data.setdefault(code, {}).update({day: round(value, 2) for day, value in closes.items()})

        trading_dates = sorted(set(trading_dates) | {
            day for series in indices_data.values() for day in series if START_DATE <= day <= today
        })
        if not trading_dates:
            raise RuntimeError("没有可用的交易所日历、指数日线或ETF缓存")

        broad_cache = sync_broad_market(force_full=force_full, trading_dates=trading_dates)
        closes, unavailable_etfs = fetch_etf_daily_closes(ALL_CODES, cache.get("etf_navs", {}), session, today)

    target_codes = {item["code"] for item in ETFS_META}
    historical = [day for day in trading_dates if day < BROAD_START_DATE]
    core_full_active = cache.get("core_history_full", False)
    start_core_full = force_full and not core_full_active
    core_queue, core_batch = history_backfill(
        historical, [day for day in historical if not target_codes <= etf_by_date.get(day, {}).keys()],
        cache.get("core_history_queue", []), start_core_full,
    )

    def fetch_core(day):
        try:
            return day, _sse_date(day)
        except Exception as exc:
            print(f"[核心ETF] {day}: {exc}")
            return day, {}

    def update_core(day, rows):
        if not target_codes <= rows.keys():
            return False
        etf_by_date[day] = {code: rows[code]["shares_yi"] for code in sorted(target_codes)}
        return True

    if core_batch:
        with ThreadPoolExecutor(max_workers=8) as pool:
            retry = [day for day, rows in pool.map(fetch_core, core_batch) if not update_core(day, rows)]
        attempted = set(core_batch)
        core_queue = [day for day in core_queue if day not in attempted] + retry
    for day, rows in broad_cache["by_date"].items():
        update_core(day, rows)

    for day, rows in broad_cache["pending_rows"].items():
        if day not in etf_by_date or not target_codes <= etf_by_date[day].keys():
            update_core(day, rows)

    valid_dates = sorted(day for day in etf_by_date
                         if day <= today and target_codes <= etf_by_date[day].keys())
    last_core_day = valid_dates[-1] if valid_dates else ""
    core_dates = sorted(day for day in set(trading_dates) | set(valid_dates) | broad_cache["pending_rows"].keys()
                        if day <= last_core_day)

    # 对 8 大核心宽基 ETF 执行复权还原与日期对齐审计
    core_share_maps = {}
    for d in valid_dates:
        day_map = etf_by_date.get(d, {})
        for c, sh_val in day_map.items():
            if sh_val is not None and float(sh_val) > 0:
                core_share_maps.setdefault(c, {})[d] = float(sh_val)

    core_lookup, core_anomalies = reconcile_all_etfs(core_share_maps, closes, core_dates)
    etf_adj_by_date = {d: {} for d in valid_dates}
    for (c, d), rec in core_lookup.items():
        if d in etf_adj_by_date:
            etf_adj_by_date[d][c] = round(float(rec["adj_share"]), 4)

    broad_payload = build_broad_payload(broad_cache, closes, trading_dates)

    new_cache = {
        "updated_at": datetime.now(MARKET_TZ).strftime("%Y-%m-%d %H:%M:%S"),
        "start_date": core_dates[0] if core_dates else START_DATE,
        "end_date": last_core_day,
        "total_days": len(core_dates),
        "indices_meta": INDICES_META,
        "etfs_meta": ETFS_META,
        "dates": core_dates,
        "calendar_months": calendar_months,
        "calendar_errors": calendar_errors,
        "quote_refresh_unavailable": {"indices": unavailable_indices, "etfs": unavailable_etfs},
        "core_history_queue": core_queue,
        "core_history_full": bool(core_queue and (start_core_full or core_full_active)),
        "indices_data": indices_data,
        "etf_by_date": {d: etf_by_date[d] for d in valid_dates},
        "etf_adj_by_date": etf_adj_by_date,
        "etf_navs": closes,  # 兼容旧缓存键名，内容为收盘价。
        "audit_anomalies": core_anomalies[-30:],
        "broad_market": broad_payload,
    }

    write_text_atomic(path, json.dumps(new_cache, ensure_ascii=False, indent=2, allow_nan=False))

    print(
        f"[Sync] 数据同步与复权核算完成: {new_cache['start_date']} ~ {new_cache['end_date']} "
        f"(共 {new_cache['total_days']} 个交易日, 审计标记 {len(core_anomalies)} 条)"
    )
    return new_cache


def build_frontend_payload(cache: dict) -> dict:
    """将缓存数据整理为前端高密度列式JSON结构（优先输出复权还原后的连续份额序列）"""
    dates = cache["dates"]
    indices_series = {
        code: [cache["indices_data"].get(code, {}).get(day) for day in dates]
        for code in (item["code"] for item in INDICES_META)
    }

    adj_source = cache.get("etf_adj_by_date", {})
    raw_source = cache.get("etf_by_date", {})
    etf_series = {}
    for item in ETFS_META:
        code = item["code"]
        vals = []
        for day in dates:
            raw = raw_source.get(day, {}).get(code)
            adjusted = adj_source.get(day, {}).get(code, raw)
            vals.append(round(adjusted, 4) if raw is not None and adjusted is not None else None)
        etf_series[code] = vals

    return {
        "updated_at": cache["updated_at"],
        "start_date": cache["start_date"],
        "end_date": cache["end_date"],
        "total_days": cache["total_days"],
        "dates": dates,
        "calendar_errors": cache.get("calendar_errors", []),
        "quote_refresh_unavailable": cache.get("quote_refresh_unavailable", {}),
        "indices_meta": INDICES_META,
        "etfs_meta": ETFS_META,
        "indices_series": indices_series,
        "etf_series": etf_series,
        "broad_market": cache.get("broad_market", {}),
    }


def generate_html(cache: dict) -> str:
    path = Path(HTML_OUT_PATH)
    template = path.read_text(encoding="utf-8")
    pattern = re.compile(r"^    window\.ETF_TRACKER_DATA = (.*);$", re.MULTILINE)
    matches = list(pattern.finditer(template))
    if len(matches) != 1:
        raise ValueError("网页模板中的数据标记必须恰好出现一次")
    existing = json.loads(matches[0][1])
    data = build_frontend_payload(cache)
    for field in ("end_date", "market_value_date"):
        before = existing.get("broad_market", {}).get(field) or ""
        after = data.get("broad_market", {}).get(field) or ""
        if after < before:
            raise ValueError(f"网页发布日期将回退（{field}：{before} → {after or '无数据'}）")
    if (data.get("end_date") or "") < (existing.get("end_date") or ""):
        raise ValueError("网页核心ETF份额日期将回退")

    # 数据来自公开接口，避免原始字符串结束内联 script。
    payload = json.dumps(data, ensure_ascii=False, allow_nan=False).replace("<", r"\u003c")
    html = pattern.sub(lambda _: f"    window.ETF_TRACKER_DATA = {payload};", template)
    write_text_atomic(path, html)
    print(f"[Build] 已生成网页：{path}")
    return str(path)


SYNC_LOCK = Lock()


class TrackerRequestHandler(SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=BASE_DIR, **kwargs)

    def do_GET(self):
        parsed = urlparse(self.path)
        if parsed.path in ("/", "/index.html"):
            self.path = "/etf_share_tracker.html"
        return super().do_GET()

    def do_POST(self):
        parsed = urlparse(self.path)
        if parsed.path == "/api/sync":
            try:
                with SYNC_LOCK:
                    cache = sync_data(force_full=False)
                    generate_html(cache)
                body = json.dumps(
                    {
                        "ok": True,
                        "start_date": cache["start_date"],
                        "end_date": cache["end_date"],
                        "total_days": cache["total_days"],
                        "updated_at": cache["updated_at"],
                    },
                    ensure_ascii=False,
                ).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            except Exception as e:
                body = json.dumps({"ok": False, "error": str(e)}, ensure_ascii=False).encode("utf-8")
                self.send_response(500)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            return
        self.send_response(404)
        self.end_headers()


def main():
    parser = argparse.ArgumentParser(description="宽基 ETF 份额追踪看板")
    parser.add_argument("--serve", action="store_true", help="启动本地Web服务器")
    parser.add_argument("--port", type=int, default=8765, help="本地Web服务器端口 (默认: 8765)")
    parser.add_argument("--force-full", action="store_true", help="启动分批刷新全量历史数据，后续更新自动续跑")
    args = parser.parse_args()

    cache = sync_data(force_full=args.force_full)
    generate_html(cache)

    if args.serve:
        addr = ("127.0.0.1", args.port)
        httpd = ThreadingHTTPServer(addr, TrackerRequestHandler)
        print(f"[Server] 本地交互服务已启动: http://127.0.0.1:{args.port}")
        httpd.serve_forever()


if __name__ == "__main__":
    main()
