"""
本地行情同步服务（mytdx + 本地 K 线）
=====================================
替代 ``data_sync_service.DataSyncService`` 中的 Tushare 行情链路，
在 ``QFO_DATA_SOURCE=mytdx``（默认）时由 DataSyncService 分派到这里。

职责
----
1. **股票静态信息**：本地 ``stock_list.csv``（code/name/board）+ ``delisted.csv``
   （退市股标记 is_active=False，供存活偏差校正）。
2. **日线**：本地 ``adj_*.csv`` 全量导入（前复权，毫秒级、零网络），
   再用 mytdx 补齐本地文件之后的新交易日（含除权检测：重叠日 close 偏差 > 0.5%
   判定前复权序列整体重算，整段重写该股历史，避免假跳空污染均线）。
3. **基准 ETF**：``510300.SH`` 等宽基 ETF 日线（回测基准收益来源），本地无 CSV，走 mytdx。
4. **水位/进度**：复用 ``jobs.sync_base`` 的 write_watermark / report_progress，
   前端数据中心看到的阶段与进度与 Tushare 链路一致。

已知边界（务必写进文档，不要当成 bug）
-----------------------------------
* 财务、资金流向、两融、龙虎榜、新闻等表 **不填充**（mytdx 无对应历史接口或未被本平台消费）。
* 宽基指数模式（hs300/zz500/zz1000）需要指数成分表（``index_weight``），本地无数据时
  由上层降级为「全市场」并在进度里注明。
* 入库价格为**前复权**序列（adj_factor=1.0）：回测/因子口径正确，但界面上的历史绝对价
  与当日真实成交价不同（这是前复权的正常表现）。
"""

from __future__ import annotations

import os
import time
import traceback
from datetime import date, datetime, timedelta
from typing import Dict, Iterable, List, Optional, Sequence, Set

import pandas as pd
import structlog
from sqlalchemy import text as sa_text

from core.database import db_session, engine
from models.quant_data import EtfBasicInfo, StockBasicInfo
from data_sources.local_kline_source import DELISTED_FILE, BOARD_FILES, LocalKlineSource, board_of
from data_sources.mytdx_source import MytdxSource, to_full_code
from jobs.sync_base import report_progress, write_watermark
from utils.asset_type import to_ts_code

log = structlog.get_logger("sync_local")

# 基准 ETF（回测基准 / 指数代理）：code → (名称, 分类, 跟踪指数)
BENCHMARK_ETFS: Dict[str, tuple] = {
    "510300.SH": ("沪深300ETF", "宽基", "沪深300"),
    "510500.SH": ("中证500ETF", "宽基", "中证500"),
    "512100.SH": ("中证1000ETF", "宽基", "中证1000"),
    "159915.SZ": ("创业板ETF", "宽基", "创业板指"),
    "588000.SH": ("科创50ETF", "宽基", "科创50"),
}

_INSERT_SQL = """
INSERT INTO stock_daily_bars
    (code, trade_date, open, high, low, close, pre_close, change, pct_chg,
     volume, amount, adj_factor)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (code, trade_date) DO UPDATE SET
    open=excluded.open, high=excluded.high, low=excluded.low, close=excluded.close,
    pre_close=COALESCE(excluded.pre_close, stock_daily_bars.pre_close),
    change=COALESCE(excluded.change, stock_daily_bars.change),
    pct_chg=COALESCE(excluded.pct_chg, stock_daily_bars.pct_chg),
    volume=excluded.volume, amount=excluded.amount, adj_factor=excluded.adj_factor
"""

_INSERT_ETF_SQL = """
INSERT INTO etf_daily_bars
    (code, trade_date, open, high, low, close, pre_close, change, pct_chg,
     volume, amount, adj_factor)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (code, trade_date) DO UPDATE SET
    open=excluded.open, high=excluded.high, low=excluded.low, close=excluded.close,
    pre_close=COALESCE(excluded.pre_close, etf_daily_bars.pre_close),
    change=COALESCE(excluded.change, etf_daily_bars.change),
    pct_chg=COALESCE(excluded.pct_chg, etf_daily_bars.pct_chg),
    volume=excluded.volume, amount=excluded.amount, adj_factor=excluded.adj_factor
"""

# 除权检测容差：重叠日 close 相对偏差超过该阈值 → 判定前复权序列整体重算
EXRIGHTS_TOL = 0.005


def _parse_date(value: Optional[str]) -> Optional[date]:
    if not value:
        return None
    s = str(value).replace("-", "")[:8]
    try:
        return date(int(s[:4]), int(s[4:6]), int(s[6:8]))
    except ValueError:
        return None


def _chunks(seq: Sequence, size: int):
    for i in range(0, len(seq), size):
        yield seq[i:i + size]


class LocalSyncService:
    """本地 K 线 + mytdx 同步实现（不依赖 Tushare）。"""

    def __init__(self,
                 local: Optional[LocalKlineSource] = None,
                 mytdx: Optional[MytdxSource] = None):
        self.local = local or LocalKlineSource()
        self.mytdx = mytdx or MytdxSource()
        self.batch_size = int(os.getenv("LOCAL_WRITE_BATCH", "20000"))

    # ================================================================
    #  1. 股票静态信息
    # ================================================================

    def sync_stock_basic(self, task_id: Optional[str] = None) -> int:
        items = self.local.get_stock_list()
        if not items:
            log.warning("local_stock_basic_empty", hint="~/.hermes/data/kline/stock_list.csv 不存在或为空")
            return 0

        records = [{
            "code": to_ts_code(item.code),
            "name": item.name,
            "industry": item.industry or "未知",
            "market": item.market or "未知",
            "list_date": None,
            "delist_date": None,
            "is_active": 1,
        } for item in items]

        # 退市股：delisted.csv 里出现但不在在市区 → is_active=0
        delisted_path = os.path.join(self.local.dir, "delisted.csv")
        delisted_codes: Set[str] = set()
        if os.path.exists(delisted_path):
            try:
                df = pd.read_csv(delisted_path, header=None, names=["code", "date", "open", "close",
                                                                   "high", "low", "volume", "amount"],
                                 dtype={"code": str}, usecols=[0, 1])
                delisted_codes = {str(c).zfill(6) for c in df["code"].unique()}
            except Exception as exc:  # noqa: BLE001
                log.warning("delisted_parse_failed", error=str(exc)[:120])
        active_pure = {item.code for item in items}
        delisted_only = delisted_codes - active_pure
        records += [{
            "code": to_ts_code(code), "name": code, "industry": "未知", "market": "退市",
            "list_date": None, "delist_date": None, "is_active": 0,
        } for code in sorted(delisted_only)]

        sql = sa_text("""
            INSERT INTO stock_basic_info
                (code, name, industry, market, list_date, delist_date, is_active, updated_at)
            VALUES (:code, :name, :industry, :market, :list_date, :delist_date, :is_active, datetime('now'))
            ON CONFLICT (code) DO UPDATE SET
                name=excluded.name, industry=excluded.industry, market=excluded.market,
                is_active=excluded.is_active, updated_at=datetime('now')
        """)
        with db_session() as db:
            for chunk in _chunks(records, 2000):
                db.execute(sql, chunk)
        log.info("sync_basic_done", total=len(records), delisted=len(delisted_only))
        if task_id:
            report_progress(task_id, 1, 1, f"股票列表 {len(records)} 只（含退市 {len(delisted_only)}）")
        return len(records)

    # ================================================================
    #  2. 日线同步
    # ================================================================

    def sync_bars(self, start_date: str, end_date: str, mode: str = "all",
                  task_id: Optional[str] = None,
                  custom_codes: Optional[List[str]] = None,
                  force_refill: bool = False,
                  code_filter: Optional[Set[str]] = None) -> dict:
        """
        本地 CSV 导入 + mytdx 补齐。

        Args:
            code_filter: 目标代码集合（6 位纯码，可选）。None = 全部本地覆盖的票。
        """
        t_start = time.time()
        start = _parse_date(start_date)
        end = _parse_date(end_date)
        if end is None:
            end = date.today()

        if task_id:
            report_progress(task_id, 2, 100, "读取本地 K 线文件...")

        # ── 阶段 1：本地 CSV 批量导入 ──
        local_rows = self._import_local(code_filter, start, end, task_id)
        log.info("local_import_done", rows=local_rows, start=str(start), end=str(end))

        # ── 阶段 2：mytdx 补齐本地缺口（新交易日 / 未收录代码）──
        if task_id:
            report_progress(task_id, 62, 100, "检查本地缺口，mytdx 补齐新交易日...")
        topup = self._topup_mytdx(code_filter, start, end, task_id, force_refill=force_refill)

        # ── 阶段 3：写水位 ──
        with db_session() as db:
            row = db.execute(sa_text("SELECT MAX(trade_date) FROM stock_daily_bars")).fetchone()
            db_max = str(row[0]) if row and row[0] else str(end)
        write_watermark("bars", mode, db_max, t_start, "success")

        result = {
            "synced": topup.get("synced", 0),
            "failed": topup.get("failed", 0),
            "failed_codes": topup.get("failed_codes", []),
            "no_trade": topup.get("no_trade", 0),
            "no_trade_codes": topup.get("no_trade_codes", []),
            "rows": local_rows + topup.get("rows", 0),
            "watermark": db_max,
        }
        log.info("local_bars_done", **{k: v for k, v in result.items() if k != "failed_codes"})
        if task_id:
            report_progress(task_id, 75, 100,
                            f"日线完成：本地 {local_rows:,} 行 + mytdx {topup.get('rows', 0):,} 行")
        return result

    # ---------- 本地导入 ----------

    def _import_local(self, codes: Optional[Set[str]], start: Optional[date],
                      end: Optional[date], task_id: Optional[str] = None) -> int:
        """把本地 adj_*.csv 区间数据写入 stock_daily_bars（前复权，adj_factor=1.0）。

        退市股归档（``delisted.csv``）优先导入，随后在市文件的同码同日行会覆盖它
        （INSERT OR REPLACE 语义），保证在市票始终以最新前复权为准。
        """
        total = 0
        keys = list(BOARD_FILES.keys())
        # ── 退市归档（存活偏差校正）──
        if os.getenv("QFO_INCLUDE_DELISTED", "1") not in ("0", "false", "False"):
            df = self.local._read(DELISTED_FILE)
            if not df.empty:
                rows = self._frame_rows(df, codes, start, end)
                if rows:
                    self._write_bars(rows)
                    total += len(rows)
                    log.info("delisted_imported", rows=len(rows))

        for idx, key in enumerate(keys):
            df = self.local._read(BOARD_FILES[key][0])
            if df.empty:
                continue
            rows = self._frame_rows(df, codes, start, end)
            if not rows:
                continue
            self._write_bars(rows)
            total += len(rows)
            if task_id:
                pct = 5 + int((idx + 1) / len(keys) * 55)
                report_progress(task_id, pct, 100, f"本地 K 线导入 {key}：累计 {total:,} 行")
        return total

    def _frame_rows(self, df: pd.DataFrame, codes: Optional[Set[str]],
                    start: Optional[date], end: Optional[date]) -> List[tuple]:
        d = df
        if codes is not None:
            d = d[d["code"].isin(codes)]
            if d.empty:
                return []
        if start is not None:
            d = d[d["date"] >= start]
        if end is not None:
            d = d[d["date"] <= end]
        if d.empty:
            return []

        d = d.sort_values(["code", "date"], kind="mergesort")
        close = d["close"].astype("float64")
        pre_close = close.groupby(d["code"]).shift(1)
        change = close - pre_close
        pct = (change / pre_close.replace(0.0, float("nan"))) * 100.0
        pct = pct.replace([float("inf"), float("-inf")], float("nan"))

        code_map = {c: to_ts_code(c) for c in d["code"].unique()}
        ts_codes = d["code"].map(code_map)

        # 列序必须与 _INSERT_SQL 一致
        out = pd.DataFrame({
            "code": ts_codes,
            "trade_date": d["date"].astype(str),
            "open": d["open"].round(4),
            "high": d["high"].round(4),
            "low": d["low"].round(4),
            "close": close.round(4),
            "pre_close": pre_close.round(4),
            "change": change.round(4),
            "pct_chg": pct.round(4),
            "volume": d["volume"],
            "amount": (d["amount"] / 1000.0).round(2),  # 元 → 千元
            "adj_factor": 1.0,
        })
        # NaN/Inf → None（sqlite3 会把 NaN 写为 NULL，但 inf 会直接报错）
        out = out.astype(object).where(pd.notna(out), None)
        return list(out.itertuples(index=False, name=None))

    @staticmethod
    def _write_bars(rows: List[tuple], sql: str = _INSERT_SQL, chunk: int = 20000) -> None:
        """单事务分块 executemany（绕过 ORM，7M 行级别可接受）。"""
        if not rows:
            return
        raw = engine.raw_connection()
        try:
            cur = raw.cursor()
            cur.execute("BEGIN")
            for i in range(0, len(rows), chunk):
                cur.executemany(sql, rows[i:i + chunk])
            raw.commit()
        except Exception:
            raw.rollback()
            raise
        finally:
            raw.close()

    # ---------- mytdx 补齐 ----------

    def _topup_mytdx(self, codes: Optional[Set[str]], start: Optional[date],
                     end: date, task_id: Optional[str] = None,
                     force_refill: bool = False) -> dict:
        """本地文件落后于 end 的票，用 mytdx 补；重叠日不一致则整段重写。"""
        local_latest = self.local.latest_date()
        # 本地已覆盖到 end → 无需网络
        if not force_refill and local_latest is not None and local_latest >= end:
            log.info("mytdx_topup_skipped", local_latest=str(local_latest), end=str(end))
            return {"synced": 0, "failed": 0, "failed_codes": [], "no_trade": 0,
                    "no_trade_codes": [], "rows": 0, "skipped": True}

        targets = self._mytdx_targets(codes, local_latest)
        if not targets:
            return {"synced": 0, "failed": 0, "failed_codes": [], "no_trade": 0,
                    "no_trade_codes": [], "rows": 0}

        log.info("mytdx_topup_start", targets=len(targets), from_date=str(local_latest), end=str(end))
        all_rows: List[tuple] = []
        failed: List[str] = []
        batch = 200
        for i, code in enumerate(targets):
            try:
                all_rows.extend(self._fetch_code_rows(code, local_latest, end))
            except Exception as exc:  # noqa: BLE001
                failed.append(code)
                log.warning("mytdx_code_failed", code=code, error=str(exc)[:120])

            if len(all_rows) >= self.batch_size:
                self._write_bars(all_rows)
                all_rows = []
            if task_id and (i + 1) % batch == 0:
                pct = 62 + int((i + 1) / len(targets) * 30)
                report_progress(task_id, pct, 100,
                                f"mytdx 补齐 {i + 1}/{len(targets)} 只（失败 {len(failed)}）")

        if all_rows:
            self._write_bars(all_rows)

        # 统计实际写入行数
        rows_written = 0
        with db_session() as db:
            row = db.execute(sa_text(
                "SELECT COUNT(*) FROM stock_daily_bars WHERE trade_date >= :d"
            ), {"d": str(local_latest)}).fetchone()
            rows_written = int(row[0]) if row and row[0] else 0

        return {"synced": len(targets) - len(failed), "failed": len(failed),
                "failed_codes": failed[:20], "no_trade": 0, "no_trade_codes": [],
                "rows": rows_written, "skipped": False}

    def _mytdx_targets(self, codes: Optional[Set[str]],
                       local_latest: Optional[date]) -> List[str]:
        """需要走 mytdx 的代码：本地文件缺该票 / 本地更早于最新交易日。"""
        local_codes = set(self.local.codes()) if codes is None else set(codes)
        available = set(self.local.codes())
        targets = []
        for code in sorted(local_codes):
            if code not in available:
                targets.append(code)  # 本地无 CSV（新上市 / 北交所等）
                continue
            cov = self.local.coverage(code)
            if cov is None or local_latest is None or cov[1] < local_latest:
                targets.append(code)
        return targets

    def _fetch_code_rows(self, code: str, since: Optional[date], end: date) -> List[tuple]:
        """单只票 mytdx 拉取（前复权）。重叠日 closing 偏差 → 整段重写。"""
        latest_db = self._db_latest(code)
        anchor = min([d for d in (since, latest_db) if d is not None], default=date(2005, 1, 1))
        fetch_start = anchor - timedelta(days=7)

        df = self.mytdx.get_history_df(code, fetch_start, end, adjust="qfq")
        if df.empty:
            log.debug("mytdx_no_data", code=code)
            return []

        # 除权检测：先用数据库里同日 close 对拍
        overlap = self._db_closes(code, df["date"].min(), df["date"].max())
        if overlap:
            drift = _max_drift(overlap, df)
            if drift > EXRIGHTS_TOL:
                log.info("exrights_detected", code=code, drift=round(drift, 4),
                         action="rewrite_full_history")
                df = self.mytdx.get_history_df(code, date(2005, 1, 1), end, adjust="qfq")
                return self._frame_rows(_to_local_frame(df, code), {code}, None, end)

        return self._frame_rows(_to_local_frame(df, code), {code}, None, end)

    @staticmethod
    def _db_latest(code: str) -> Optional[date]:
        with db_session() as db:
            row = db.execute(sa_text(
                "SELECT MAX(trade_date) FROM stock_daily_bars WHERE code = :c"
            ), {"c": to_ts_code(code)}).fetchone()
        return _parse_date(str(row[0])) if row and row[0] else None

    @staticmethod
    def _db_closes(code: str, d0, d1) -> Dict[str, float]:
        with db_session() as db:
            rows = db.execute(sa_text(
                "SELECT trade_date, close FROM stock_daily_bars "
                "WHERE code = :c AND trade_date BETWEEN :d0 AND :d1"
            ), {"c": to_ts_code(code), "d0": str(d0), "d1": str(d1)}).fetchall()
        return {str(r[0]): float(r[1]) for r in rows if r[1]}

    # ================================================================
    #  2.5 每日因子（换手率/量比/市值）
    # ================================================================

    def sync_factors_latest(self, trade_date: Optional[str] = None,
                            task_id: Optional[str] = None) -> dict:
        """按最新交易日回填 ``stock_daily_factors`` 的换手率/量比/市值。

        数据来源（全部本地或 mytdx，无需 Tushare）：
        * 成交量/收盘价 → ``stock_daily_bars``
        * 总股本/流通股本 → mytdx ``helpers.daily_share_capital``（0x0203 财务快照，
          股本单位；只在送转/增发后变化，用当日快照算当日换手率误差可忽略）

        不填充 PE/PB/PS/股息率/ROE（需要历史财报与分红数据，mytdx 无对应历史序列），
        对应筛选条件在界面上会返回空集——这是数据源能力边界，不是 bug。
        """
        from sqlalchemy import text as _t

        with db_session() as db:
            if not trade_date:
                row = db.execute(_t("SELECT MAX(trade_date) FROM stock_daily_bars")).fetchone()
                if not row or not row[0]:
                    return {"rows": 0, "skipped": "no_bars"}
                trade_date = str(row[0])
            bars = db.execute(_t(
                "SELECT code, close, volume FROM stock_daily_bars WHERE trade_date = :d"
            ), {"d": trade_date}).fetchall()

        if not bars:
            log.warning("factors_no_bars", trade_date=trade_date)
            return {"rows": 0, "skipped": "no_bars"}

        # 前 5 日均量（量比用）
        with engine.connect() as conn:
            prev = conn.execute(_t(
                "SELECT code, trade_date, volume FROM stock_daily_bars "
                "WHERE trade_date < :d AND trade_date >= date(:d, '-15 days') "
                "ORDER BY code, trade_date DESC"
            ), {"d": trade_date}).fetchall()
        vol_hist: Dict[str, List[float]] = {}
        for code, _dt, vol in prev:
            bucket = vol_hist.setdefault(code, [])
            if len(bucket) < 5:                       # 只要最近 5 个交易日
                bucket.append(float(vol or 0))

        pairs = [(c, float(close or 0), float(vol or 0)) for c, close, vol in bars]
        caps: Dict[str, tuple] = {}
        src = self.mytdx
        batch = 500
        for i in range(0, len(pairs), batch):
            chunk = pairs[i:i + batch]
            codes = [to_full_code(c) for c, _, _ in chunk]
            try:
                table = src._pool.get().helpers.daily_share_capital(codes)
                for r in table.rows:
                    caps[to_ts_code(r.full_code[-6:])] = (r.total_shares, r.circulating_shares)
            except Exception as exc:  # noqa: BLE001
                log.warning("share_capital_failed", batch=i, error=str(exc)[:120])
            if task_id and (i // batch) % 4 == 0:
                report_progress(task_id, 75 + int(i / max(len(pairs), 1) * 10), 100,
                                f"因子：股本快照 {i}/{len(pairs)}")

        records = []
        for code, close, vol in pairs:
            total_sh, circ_sh = caps.get(code, (None, None))
            turnover = None
            circ_mv = total_mv = None
            if circ_sh:
                turnover = round(vol * 100.0 / circ_sh * 100.0, 4)      # 手→股
                circ_mv = round(close * circ_sh / 1e4, 2)               # 万元
            if total_sh:
                total_mv = round(close * total_sh / 1e4, 2)
            hist = vol_hist.get(code) or []
            vwap_ratio = None
            if len(hist) >= 5:
                avg5 = sum(hist[:5]) / 5.0
                if avg5 > 0:
                    vwap_ratio = round(vol / avg5, 4)
            records.append({
                "code": code, "trade_date": trade_date,
                "turnover_rate": turnover, "volume_ratio": vwap_ratio,
                "total_mv": total_mv, "circ_mv": circ_mv,
            })

        if records:
            with db_session() as db:
                db.execute(_t("""
                    INSERT INTO stock_daily_factors
                        (code, trade_date, turnover_rate, volume_ratio, total_mv, circ_mv)
                    VALUES (:code, :trade_date, :turnover_rate, :volume_ratio, :total_mv, :circ_mv)
                    ON CONFLICT (code, trade_date) DO UPDATE SET
                        turnover_rate=excluded.turnover_rate,
                        volume_ratio=excluded.volume_ratio,
                        total_mv=excluded.total_mv,
                        circ_mv=excluded.circ_mv
                """), records)

        write_watermark("factors", "latest", trade_date, time.time(), "success")
        log.info("factors_done", trade_date=trade_date, rows=len(records),
                 covered_share_capital=len(caps))
        return {"rows": len(records), "trade_date": trade_date,
                "share_capital_covered": len(caps)}

    # ================================================================
    #  3. 基准 ETF（回测基准）
    # ================================================================

    def sync_etf_benchmark(self, lookback_days: int = 2400,
                           task_id: Optional[str] = None) -> dict:
        """同步宽基 ETF 日线（默认约 10 年），写 etf_daily_bars + etf_basic_info。"""
        t_start = time.time()
        end = date.today()
        start = end - timedelta(days=lookback_days)
        rows_total = 0
        failed: List[str] = []

        # 基础信息
        with db_session() as db:
            for code, (name, category, bench) in BENCHMARK_ETFS.items():
                db.execute(sa_text("""
                    INSERT INTO etf_basic_info
                        (code, name, fund_type, management, benchmark, list_date,
                         is_active, category, sub_category, industry, updated_at)
                    VALUES (:code, :name, 'ETF', NULL, :bench, NULL, 1, :cat, :bench, NULL, datetime('now'))
                    ON CONFLICT (code) DO UPDATE SET
                        name=excluded.name, category=excluded.category,
                        benchmark=excluded.benchmark, is_active=1, updated_at=datetime('now')
                """), {"code": code, "name": name, "bench": bench, "cat": category})

        for code in BENCHMARK_ETFS:
            try:
                df = self.mytdx.get_history_df(code, start, end, adjust="qfq")
                if df.empty:
                    failed.append(code)
                    continue
                pure = code.split(".")[0][-6:]
                rows = self._frame_rows(_to_local_frame(df, pure), {pure}, None, end)
                # ETF 表列序与股票表一致，复用同一 INSERT（仅表名不同）
                self._write_bars(rows, sql=_INSERT_ETF_SQL)
                rows_total += len(rows)
            except Exception as exc:  # noqa: BLE001
                failed.append(code)
                log.warning("etf_benchmark_failed", code=code, error=str(exc)[:120])

        write_watermark("etf_daily", "benchmark", str(end), t_start,
                        "success" if not failed else "partial")
        log.info("etf_benchmark_done", rows=rows_total, failed=failed)
        return {"rows": rows_total, "failed": len(failed), "failed_codes": failed,
                "count": len(BENCHMARK_ETFS) - len(failed)}


# ── 模块级工具 ──

def _to_local_frame(df: pd.DataFrame, code: str) -> pd.DataFrame:
    """mytdx 返回的 df → 本地源列结构（code/date/open/close/high/low/volume/amount 元）。"""
    out = df.copy()
    pure = str(code).split(".")[0][-6:]
    out["code"] = pure
    out["date"] = pd.to_datetime(out["date"]).dt.date
    out["amount"] = pd.to_numeric(out["amount"], errors="coerce") * 1000.0  # 千元 → 元
    return out[["code", "date", "open", "close", "high", "low", "volume", "amount"]]


def _max_drift(db_closes: Dict[str, float], df: pd.DataFrame) -> float:
    """重叠日 close 最大相对偏差。"""
    worst = 0.0
    for row in df.itertuples(index=False):
        key = str(row.date)
        prev = db_closes.get(key)
        if not prev:
            continue
        worst = max(worst, abs(float(row.close) - prev) / prev)
    return worst
