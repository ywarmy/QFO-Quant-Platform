"""
本地财务同步（mytdx gpcw 专业财报）
==================================
把本机 ``tdx_fin``（基于 mytdx gpcw 财报缓存 ``~/.hermes/data/gpcw``）的财务指标
写进 ``stock_financials``，供选股器的 ROE/毛利率/净利率/同比 等条件与估值展示使用。

依赖
----
* gpcw 财报缓存已存在（``~/.hermes/scripts/gpcw_sync.py`` 维护）。
* ``tdx_fin.py`` 在 ``QFO_FIN_SCRIPT_DIR``（默认 ``~/.hermes/scripts``）下可导入；
  缺失时本步骤**静默跳过**并打警告 —— 选股器会把财报字段当可选数据（outerjoin）。

口径（与交易系统一致）
----------------------
* ``roe`` = 加权 ROE（gpcw[280]，百分数）；``roa`` = 总资产净利率（gpcw 比率族）。
* 营收/净利同比为**累计同比**（gpcw calculate_*_yoy_growth_ratio），与 Tushare
  fina_indicator 的累计口径一致。
* 每股指标（eps）为当期基本每股收益，非 TTM。
"""

from __future__ import annotations

import os
import sys
import time
from typing import Dict, List, Optional

import structlog
from sqlalchemy import text as sa_text

from core.database import db_session
from jobs.sync_base import report_progress, write_watermark

log = structlog.get_logger("sync_financial_local")

FIN_SCRIPT_DIR = os.path.expanduser(os.getenv("QFO_FIN_SCRIPT_DIR", "~/.hermes/scripts"))


def _load_tdx_fin():
    """导入本机 tdx_fin（失败返回 None，不抛异常）。"""
    if FIN_SCRIPT_DIR not in sys.path:
        sys.path.insert(0, FIN_SCRIPT_DIR)
    try:
        import tdx_fin  # type: ignore
        if not tdx_fin.available():
            log.warning("gpcw_unavailable", hint="gpcw 财报缓存缺失，先跑 gpcw_sync.py --sync")
            return None
        return tdx_fin
    except Exception as exc:  # noqa: BLE001
        log.warning("tdx_fin_import_failed", error=str(exc)[:120], dir=FIN_SCRIPT_DIR)
        return None


def _row_of(code: str, ind: Dict) -> Optional[Dict]:
    """tdx_fin.indicators() → stock_financials 行。"""
    report_date = ind.get("report_date")
    if not report_date:
        return None
    return {
        "code": code,
        "report_date": report_date,
        "ann_date": None,                         # gpcw 无公告日，PIT 查询按报告期近似
        "roe": _f(ind.get("index_weighted_avg_roe", ind.get("roe"))),
        "roa": _f(ind.get("total_assets_net_ratio")),
        "gross_profit_margin": _f(ind.get("sale_gross_margin")),
        "net_profit_margin": _f(ind.get("sale_net_interest_ratio")),
        "revenue_yoy": _f(ind.get("calculate_operating_income_yoy_growth_ratio")),
        "net_profit_yoy": _f(ind.get("calculate_parent_holder_net_profit_yoy_growth_ratio")),
        "eps": _f(ind.get("basic_eps")),
        "cashflow_oper": None,                      # gpcw 无经营现金流绝对值字段，留空不猜
        "debt_to_assets": _f(ind.get("assets_debt_ratio")),
    }


def _f(value) -> Optional[float]:
    try:
        if value is None:
            return None
        return round(float(value), 4)
    except (TypeError, ValueError):
        return None


_INSERT_SQL = """
INSERT INTO stock_financials
    (code, report_date, ann_date, roe, roa, gross_profit_margin, net_profit_margin,
     revenue_yoy, net_profit_yoy, eps, cashflow_oper, debt_to_assets, updated_at)
VALUES (:code, :report_date, :ann_date, :roe, :roa, :gross_profit_margin,
        :net_profit_margin, :revenue_yoy, :net_profit_yoy, :eps, :cashflow_oper,
        :debt_to_assets, datetime('now'))
ON CONFLICT (code, report_date) DO UPDATE SET
    roe=excluded.roe, roa=excluded.roa,
    gross_profit_margin=excluded.gross_profit_margin,
    net_profit_margin=excluded.net_profit_margin,
    revenue_yoy=excluded.revenue_yoy, net_profit_yoy=excluded.net_profit_yoy,
    eps=excluded.eps, debt_to_assets=excluded.debt_to_assets,
    updated_at=datetime('now')
"""


def sync_financials(task_id: Optional[str] = None) -> dict:
    """全市场最新报告期财务指标 → stock_financials。"""
    t_start = time.time()
    tdx_fin = _load_tdx_fin()
    if tdx_fin is None:
        return {"rows": 0, "skipped": "tdx_fin_unavailable"}

    with db_session() as db:
        codes = [r[0] for r in db.execute(sa_text(
            "SELECT code FROM stock_basic_info WHERE is_active = 1"
        )).fetchall()]

    total = len(codes)
    rows: List[Dict] = []
    missing = 0
    batch = 500
    for i, code in enumerate(codes):
        pure = str(code).split(".")[0][-6:]
        try:
            ind = tdx_fin.indicators(pure)
        except Exception as exc:  # noqa: BLE001
            log.debug("fin_indicator_failed", code=pure, error=str(exc)[:80])
            ind = None
        if not ind:
            missing += 1
            continue
        row = _row_of(code, ind)
        if row:
            rows.append(row)

        # 每 10% 写一次，避免长事务 + 便于前端看到进度
        if len(rows) >= batch:
            _flush(rows)
            rows = []
            if task_id:
                report_progress(task_id, min(int((i + 1) / total * 100), 99), 100,
                                f"财务指标 {i + 1}/{total}（缺 {missing}）")

    if rows:
        _flush(rows)

    write_watermark("financials", "latest", str(time.strftime("%Y-%m-%d")), t_start, "success")
    log.info("financials_done", codes=total, rows=total - missing,
             missing=missing, duration=round(time.time() - t_start, 1))
    return {"rows": total - missing, "missing": missing, "codes": total,
            "duration": round(time.time() - t_start, 1)}


def _flush(rows: List[Dict]):
    with db_session() as db:
        db.execute(sa_text(_INSERT_SQL), rows)
