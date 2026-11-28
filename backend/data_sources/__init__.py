"""
数据源模块
支持 mytdx（默认，本地 TDX 直连）、本地 K 线 CSV、Tushare, Baostock, AkShare
"""

from .base import DataSourceBase
from .local_kline_source import LocalKlineSource

try:
    from .mytdx_source import MytdxSource
except ImportError:      # 未安装 mytdx 时不阻断 Tushare 链路
    MytdxSource = None

from .akshare_source import AkShareSource
from .baostock_source import BaostockSource

# Tushare 需要 Token，单独处理
try:
    from .tushare_source import TushareSource
except ImportError:
    TushareSource = None

__all__ = [
    'DataSourceBase',
    'LocalKlineSource',
    'MytdxSource',
    'AkShareSource',
    'BaostockSource',
    'TushareSource'
]
