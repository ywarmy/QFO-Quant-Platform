"""
mytdx 数据源（本地 TDX 协议直连）
=================================
把 mytdx（本机自研 TDX 客户端，`~/Projects/mytdx`，wheel 安装）接入 QFO 的数据源抽象层。

设计要点
--------
* **不依赖 Tushare / AkShare / BaoStock**，无需 token，直连 TDX 行情主站（7709）。
* 主站选择复用 mytdx 已落盘的延迟排名文件
  （``~/.hermes/data/mytdx/tdx_server_ranking.json``），按 rank 顺序容错切换。
* 每线程一个客户端（``threading.local``）：TDX 会话是单线程协议，
  共用会串包；线程池并发同步时各自建会话，进程退出前统一 close。
* K 线取**服务端前复权**（``adjust=1``，响应头回显 ``adjust_mode_raw``），
  与本地 ``adj_*.csv`` 口径一致（实测 600519 2026-11-27 OHLC 逐值相同）。
* 单位口径（实测锚点 600519 2026-11-27）：
  ``volume_wire`` = 股（÷100 = 手）、``amount`` = ``unit.get_volume(amount_raw)`` = 元。
  QFO 入库口径：成交量 **手**、成交额 **千元**（读取侧 ×1000 还原为元）。

免责声明：本模块只做行情/静态名单取数，不构成任何投资建议。
"""

from __future__ import annotations

import json
import os
import threading
import time
from datetime import date, datetime
from typing import Dict, Iterator, List, Optional

import pandas as pd
import structlog

from .base import DataSourceBase, StockInfo
from utils.asset_type import to_ts_code

log = structlog.get_logger("mytdx_source")

# ── 路径常量（可用环境变量覆盖）──
RANKING_PATH = os.path.expanduser(
    os.getenv("MYTDX_RANKING", "~/.hermes/data/mytdx/tdx_server_ranking.json")
)
KLINE_DIR = os.path.expanduser(os.getenv("QFO_KLINE_DIR", "~/.hermes/data/kline"))

# 兜底主站（排名文件缺失时使用；均为实测可用主站）
DEFAULT_HOSTS = [
    "124.70.199.56",
    "124.71.187.122",
    "111.229.247.189",
    "115.238.90.165",
]

# QFO 代码格式（000001.SZ）→ mytdx 全码（sz000001）
_EXCHANGE_BY_PREFIX = {
    "60": "sh", "68": "sh", "51": "sh", "52": "sh", "56": "sh", "58": "sh",
    "00": "sz", "30": "sz", "15": "sz", "16": "sz", "39": "sz",
    "43": "bj", "83": "bj", "87": "bj", "92": "bj",
}


def to_full_code(code: str) -> str:
    """6 位码 / 000001.SZ / sh600000 → mytdx 全码（sh600000）。"""
    raw = code.strip().upper()
    if raw.startswith(("SH", "SZ", "BJ")) and raw[:2].isalpha():
        return raw[:2].lower() + raw[2:]
    pure = raw.split(".")[0]
    suffix = raw.split(".")[1] if "." in raw else ""
    if suffix in ("SH", "SZ", "BJ"):
        return suffix.lower() + pure
    return _EXCHANGE_BY_PREFIX.get(pure[:2], "sz") + pure


def load_ranked_hosts(limit: int = 6) -> List[str]:
    """读取 mytdx 主站延迟排名（rank 升序），失败时回落内置列表。"""
    try:
        with open(RANKING_PATH, "r", encoding="utf-8") as f:
            data = json.load(f)
        hosts = [
            str(h["host"]).split(":")[0]
            for h in sorted(data.get("hosts", []), key=lambda x: x.get("rank", 999))
            if h.get("ok", True)
        ]
        if hosts:
            return hosts[:limit]
    except FileNotFoundError:
        log.info("mytdx_ranking_missing", path=RANKING_PATH)
    except Exception as exc:  # noqa: BLE001 - 排名文件损坏不应阻断取数
        log.warning("mytdx_ranking_broken", error=str(exc)[:120])
    return DEFAULT_HOSTS[:limit]


class _ClientPool:
    """线程本地 TDX 客户端池（每线程一条会话，失败自动换主站）。"""

    def __init__(self, hosts: Optional[List[str]] = None):
        self._hosts = hosts or load_ranked_hosts()
        self._local = threading.local()
        self._created: List = []
        self._lock = threading.Lock()

    def get(self):
        cli = getattr(self._local, "cli", None)
        if cli is not None:
            return cli

        import mytdx

        last_exc: Optional[Exception] = None
        for host in self._hosts:
            try:
                cli = mytdx.open_calc_client(host=host, timeout=10.0)
                log.info("mytdx_connected", host=host)
                break
            except Exception as exc:  # noqa: BLE001
                last_exc = exc
                log.warning("mytdx_connect_failed", host=host, error=str(exc)[:100])
        else:
            raise RuntimeError(f"mytdx 全部主站不可用: {self._hosts}（最后错误 {last_exc}）")

        self._local.cli = cli
        with self._lock:
            self._created.append(cli)
        return cli

    def reset(self):
        cli = getattr(self._local, "cli", None)
        if cli is not None:
            try:
                cli.close()
            except Exception:  # noqa: BLE001
                pass
            self._local.cli = None

    def close_all(self):
        with self._lock:
            clients, self._created = self._created, []
        for cli in clients:
            try:
                cli.close()
            except Exception:  # noqa: BLE001
                pass
        self.reset()


def _decode_amount(bar) -> float:
    """K 线成交额：优先按自定义浮点解码（元），异常时回落原始值。"""
    import mytdx

    try:
        val = mytdx.unit.get_volume(bar.amount_raw)
        return float(val) if val > 0 else float(bar.amount_raw)
    except Exception:  # noqa: BLE001
        return float(bar.amount_raw)


def bar_to_row(bar) -> Dict[str, object]:
    """KlineBar → 统一行（date/open/high/low/close/volume 手/amount 千元）。"""
    t = bar.time
    return {
        "date": date(int(t[0]), int(t[1]), int(t[2])),
        "open": float(bar.open),
        "high": float(bar.high),
        "low": float(bar.low),
        "close": float(bar.close),
        "volume": round(float(bar.volume_wire) / 100.0, 2),      # 股 → 手
        "amount": round(_decode_amount(bar) / 1000.0, 2),         # 元 → 千元
    }


class MytdxSource(DataSourceBase):
    """mytdx 行情数据源（A 股 / ETF / 指数 K 线 + 静态名单）。"""

    name = "mytdx"
    description = "mytdx - 本地 TDX 协议直连（无需 Token）"
    requires_token = False

    _ADJUST_MAP = {"qfq": 1, "hfq": 2, "none": 0, "": 0}

    def __init__(self, hosts: Optional[List[str]] = None):
        self._pool = _ClientPool(hosts)
        self._stock_list_cache: Optional[List[StockInfo]] = None

    # ── 基础 ──

    def test_connection(self) -> bool:
        try:
            snaps = self._pool.get().get_snapshot(["sh600519"])
            ok = bool(snaps)
            log.info("mytdx_test_connection", ok=ok)
            return ok
        except Exception as exc:  # noqa: BLE001
            log.warning("mytdx_test_connection_failed", error=str(exc)[:120])
            return False

    def close(self):
        self._pool.close_all()

    # ── 名称 / 名单 ──

    @staticmethod
    def _local_names() -> Dict[str, Dict[str, str]]:
        """本地代码表（code → {name, board}），缺失返回空 dict。"""
        path = os.path.join(KLINE_DIR, "stock_list.csv")
        if not os.path.exists(path):
            return {}
        try:
            df = pd.read_csv(path, dtype={"code": str})
            return {
                str(r["code"]).zfill(6): {
                    "name": str(r.get("name", "") or ""),
                    "board": str(r.get("board", "") or ""),
                }
                for _, r in df.iterrows()
            }
        except Exception as exc:  # noqa: BLE001
            log.warning("local_stock_list_broken", error=str(exc)[:120])
            return {}

    def get_stock_list(self) -> List[StockInfo]:
        if self._stock_list_cache is not None:
            return self._stock_list_cache

        names = self._local_names()
        try:
            codes = self._pool.get().get_all_a_shares()
        except Exception as exc:  # noqa: BLE001
            log.warning("mytdx_stock_list_failed", error=str(exc)[:120])
            codes = [to_full_code(c) for c in names.keys()]

        items: List[StockInfo] = []
        for full in codes:
            pure = full[-6:]
            info = names.get(pure, {})
            items.append(
                StockInfo(
                    code=pure,
                    name=info.get("name", "") or pure,
                    industry=info.get("board", "") or "未知",
                    market=info.get("board", "") or "未知",
                )
            )
        self._stock_list_cache = items
        log.info("mytdx_stock_list", count=len(items), named=sum(1 for i in items if i.name != i.code))
        return items

    def get_stock_info(self, code: str) -> Optional[StockInfo]:
        pure = code.split(".")[0][-6:]
        info = self._local_names().get(pure, {})
        if not info:
            return None
        return StockInfo(code=pure, name=info.get("name", "") or pure,
                         industry=info.get("board", "") or "未知",
                         market=info.get("board", "") or "未知")

    # ── K 线 ──

    def _iter_bars(self, code: str, adjust: str = "qfq", max_bars: Optional[int] = None):
        """分页遍历日线（时间升序），**按请求带复权模式**。

        ``iter_klines`` 不支持 adjust（默认不复权），因此这里复用同样的分页语义
        （``start`` 向历史方向前进、页内升序、最后反转拼接）但走 ``get_klines_adjusted``。
        """
        cli = self._pool.get()
        full = to_full_code(code)
        kind = "index" if full.startswith(("sh000", "sz399")) else "auto"
        adj_code = self._ADJUST_MAP.get((adjust or "none").lower(), 1)

        pages: List[list] = []
        total, offset = 0, 0
        while True:
            series = cli.get_klines_adjusted(full, "day", start=offset, count=800,
                                            adjust=adj_code, kind=kind)
            bars = list(series.bars)
            if not bars:
                break
            pages.append(bars)
            total += len(bars)
            if len(bars) < 800:
                break
            if max_bars is not None and total >= max_bars:
                break
            offset += len(bars)

        ordered = [b for chunk in reversed(pages) for b in chunk]
        if max_bars is not None and len(ordered) > max_bars:
            ordered = ordered[-max_bars:]
        return ordered

    def get_stock_history(self, code: str, start_date: str, end_date: str,
                          adjust: str = "qfq") -> Optional[pd.DataFrame]:
        """按日期区间取日线（升序）。列：date(YYYY-MM-DD)/open/high/low/close/volume(手)/amount(千元)。"""
        rows: List[Dict[str, object]] = []
        for bar in self._iter_bars(code, adjust):
            row = bar_to_row(bar)
            d = row["date"]
            if start_date and d < self._parse(start_date):
                continue
            if end_date and d > self._parse(end_date):
                break
            rows.append(row)
        if not rows:
            return None
        df = pd.DataFrame(rows)
        df["date"] = df["date"].astype(str)
        return df.reset_index(drop=True)

    def get_history_df(self, code: str, start_date: Optional[date] = None,
                       end_date: Optional[date] = None, adjust: str = "qfq") -> pd.DataFrame:
        """同 get_stock_history，但始终返回 DataFrame（无数据返回空表）。"""
        df = self.get_stock_history(
            code,
            start_date.strftime("%Y-%m-%d") if start_date else "1990-01-01",
            end_date.strftime("%Y-%m-%d") if end_date else "2099-12-31",
            adjust=adjust,
        )
        return df if df is not None else pd.DataFrame(
            columns=["date", "open", "high", "low", "close", "volume", "amount"]
        )

    # ── ETF ──

    def get_etf_list(self) -> List[str]:
        """ETF 全码列表（sh510300 形式）。"""
        try:
            return list(self._pool.get().get_all_etfs())
        except Exception as exc:  # noqa: BLE001
            log.warning("mytdx_etf_list_failed", error=str(exc)[:120])
            return []

    def get_etf_history(self, code: str, start_date: str, end_date: str,
                        adjust: str = "qfq") -> Optional[pd.DataFrame]:
        return self.get_stock_history(code, start_date, end_date, adjust=adjust)

    # ── 工具 ──

    @staticmethod
    def _parse(value: str) -> date:
        s = str(value).replace("-", "")[:8]
        return date(int(s[:4]), int(s[4:6]), int(s[6:8]))

    @property
    def hosts(self) -> List[str]:
        return list(self._pool._hosts)


# ── 便捷函数 ──

_SHARED: Optional[MytdxSource] = None


def shared_source() -> MytdxSource:
    """进程级共享实例（同步任务复用同一批会话）。"""
    global _SHARED
    if _SHARED is None:
        _SHARED = MytdxSource()
    return _SHARED
