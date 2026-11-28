"""
本地 K 线数据源（~/.hermes/data/kline/*.csv）
=============================================
读取本机生产监控系统长期维护的前复权日线：

| 文件 | 板块 | 代码前缀 |
|---|---|---|
| ``adj_sh_main.csv`` | 沪市主板 | 60x / 603 / 605 / 601 |
| ``adj_sz_main.csv`` | 深市主板 | 000 / 001 / 003 |
| ``adj_sme.csv``    | 中小板（已并入深主板） | 002 |
| ``adj_chnext.csv`` | 创业板 | 300 / 301 |
| ``adj_star.csv``   | 科创板 | 688 |
| ``delisted.csv``   | 已退市（回测存活偏差校正用） | 任意 |

CSV 结构（**无表头**，注意列序不是 OHLC）：
``code,date,open,close,high,low,vol(手),amount(元)``
—— 第 4 列是 close、第 5 列才是 high（按 OHLC 顺序读会把 high/low 弄反）。

口径说明
--------
* 磁盘上的 ``adj_*.csv`` **恒为前复权**（与 mytdx ``adjust=1`` 逐值一致，
  实测锚点 600519 / 2026-11-27 OHLC 完全相同），故入库时 ``adj_factor`` 统一写 1.0，
  即 bars 表内直接存放前复权价序列；下游 ``close * adj_factor / latest`` 计算退化为恒等。
* ``vol`` 单位手、``amount`` 单位元（QFO 库内约定为千元，写库前 ÷1000）。
* 本模块只读、不写任何文件，也不访问网络。
"""

from __future__ import annotations

import os
from datetime import date
from typing import Dict, Iterator, List, Optional, Tuple

import pandas as pd
import structlog

from .base import DataSourceBase, StockInfo

log = structlog.get_logger("local_kline_source")

KLINE_DIR = os.path.expanduser(os.getenv("QFO_KLINE_DIR", "~/.hermes/data/kline"))

# 无表头 CSV 的列名（按磁盘真实列序，切勿按 OHLC 习惯排）
_COLS = ["code", "date", "open", "close", "high", "low", "volume", "amount"]

BOARD_FILES: Dict[str, Tuple[str, ...]] = {
    "sh_main": ("adj_sh_main.csv",),
    "sz_main": ("adj_sz_main.csv",),
    "sme": ("adj_sme.csv",),
    "chnext": ("adj_chnext.csv",),
    "star": ("adj_star.csv",),
}
DELISTED_FILE = "delisted.csv"
STOCK_LIST_FILE = "stock_list.csv"

# 代码前缀 → 板块文件键（与上面 BOARD_FILES 对应）
_PREFIX_BOARD = {
    "60": "sh_main", "601": "sh_main", "603": "sh_main", "605": "sh_main",
    "00": "sz_main", "001": "sz_main", "003": "sz_main",
    "002": "sme", "30": "chnext", "688": "star", "689": "star",
}


def board_of(code: str) -> str:
    """6 位代码 → 板块键（未知返回空串）。"""
    pure = str(code).split(".")[0][-6:]
    for n in (3, 2):
        if pure[:n] in _PREFIX_BOARD:
            return _PREFIX_BOARD[pure[:n]]
    return ""


class LocalKlineSource(DataSourceBase):
    """本地 CSV 日线数据源（离线、毫秒级）。"""

    name = "local"
    description = "本地前复权日线 CSV（~/.hermes/data/kline）"
    requires_token = False

    def __init__(self, kline_dir: Optional[str] = None):
        self.dir = os.path.expanduser(kline_dir) if kline_dir else KLINE_DIR
        self._frames: Dict[str, pd.DataFrame] = {}

    # ── 文件层 ──

    def path_of(self, key: str) -> str:
        return os.path.join(self.dir, BOARD_FILES[key][0])

    def _read(self, filename: str) -> pd.DataFrame:
        """读取单个 CSV（缓存），统一列名与类型。"""
        if filename in self._frames:
            return self._frames[filename]
        path = os.path.join(self.dir, filename)
        if not os.path.exists(path):
            log.warning("local_csv_missing", path=path)
            return pd.DataFrame(columns=_COLS)
        df = pd.read_csv(
            path,
            header=None,
            names=_COLS,
            dtype={"code": str},
            engine="c",
            low_memory=False,
        )
        # 兼容带表头的老文件（首行 code 列不是 6 位数字）
        first = str(df.iloc[0]["code"]) if len(df) else ""
        if not first.isdigit():
            df = df.iloc[1:].reset_index(drop=True)
        df["code"] = df["code"].str.zfill(6)
        df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.date
        for col in ("open", "close", "high", "low", "volume", "amount"):
            df[col] = pd.to_numeric(df[col], errors="coerce").astype("float64")
        df = df.dropna(subset=["date", "close"])
        self._frames[filename] = df
        return df

    def iter_frames(self) -> Iterator[pd.DataFrame]:
        """逐板块产出 DataFrame（供全量导入，避免一次把 7M 行读进内存两次）。"""
        for key in BOARD_FILES:
            df = self._read(BOARD_FILES[key][0])
            if not df.empty:
                yield df

    def codes(self) -> List[str]:
        seen: Dict[str, None] = {}
        for df in self.iter_frames():
            for c in df["code"].unique():
                seen.setdefault(str(c), None)
        return list(seen)

    def coverage(self, code: str) -> Optional[Tuple[date, date, int]]:
        """单只票的 (最早, 最晚, 行数)。"""
        key = board_of(code)
        if not key:
            return None
        df = self._read(BOARD_FILES[key][0])
        sub = df[df["code"] == str(code).zfill(6)]
        if sub.empty:
            return None
        return sub["date"].min(), sub["date"].max(), len(sub)

    # ── DataSourceBase 接口 ──

    def test_connection(self) -> bool:
        ok = os.path.isdir(self.dir) and any(
            os.path.exists(os.path.join(self.dir, f)) for (f,) in BOARD_FILES.values()
        )
        log.info("local_test_connection", dir=self.dir, ok=ok)
        return ok

    def get_stock_list(self) -> List[StockInfo]:
        path = os.path.join(self.dir, STOCK_LIST_FILE)
        if not os.path.exists(path):
            log.warning("local_stock_list_missing", path=path)
            # 回落：从 K 线文件里扫出代码（无名）
            return [StockInfo(code=c, name=c, industry="未知", market="未知") for c in self.codes()]
        df = pd.read_csv(path, dtype={"code": str})
        items: List[StockInfo] = []
        for _, r in df.iterrows():
            code = str(r["code"]).zfill(6)
            if len(code) != 6 or not code.isdigit():
                continue
            board = str(r.get("board", "") or "未知")
            items.append(StockInfo(code=code, name=str(r.get("name", "") or code),
                                   industry=board, market=board))
        log.info("local_stock_list", count=len(items))
        return items

    def get_stock_info(self, code: str) -> Optional[StockInfo]:
        pure = str(code).split(".")[0][-6:]
        for item in self.get_stock_list():
            if item.code == pure:
                return item
        return None

    def get_stock_history(self, code: str, start_date: str, end_date: str,
                          adjust: str = "qfq") -> Optional[pd.DataFrame]:
        """区间日线（升序）。列：date/open/high/low/close/volume(手)/amount(千元)。"""
        pure = str(code).split(".")[0][-6:]
        key = board_of(pure)
        if not key:
            return None
        df = self._read(BOARD_FILES[key][0])
        sub = df[df["code"] == pure]
        if sub.empty:
            return None
        s = pd.to_datetime(str(start_date).replace("-", "")[:8], format="%Y%m%d", errors="coerce")
        e = pd.to_datetime(str(end_date).replace("-", "")[:8], format="%Y%m%d", errors="coerce")
        dates = pd.to_datetime(sub["date"])
        if pd.notna(s):
            sub = sub[dates >= s]
            dates = dates[dates >= s]
        if pd.notna(e):
            sub = sub[dates <= e]
        if sub.empty:
            return None
        out = sub[["date", "open", "high", "low", "close", "volume", "amount"]].copy()
        out["amount"] = out["amount"] / 1000.0        # 元 → 千元
        out["date"] = out["date"].astype(str)
        return out.reset_index(drop=True)

    def latest_date(self) -> Optional[date]:
        """全库最新交易日。"""
        latest: Optional[date] = None
        for df in self.iter_frames():
            if df.empty:
                continue
            d = df["date"].max()
            if latest is None or d > latest:
                latest = d
        return latest

    def clear_cache(self):
        self._frames.clear()
