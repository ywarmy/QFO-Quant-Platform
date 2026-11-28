# 本地数据源接入说明（mytdx + 本地 K 线）

> 本 fork（`ywarmy/QFO-Quant-Platform`）把行情数据链路换成 **本机自研 TDX 客户端 mytdx + 本地前复权日线 CSV**，
> 不再依赖 Tushare Token。上游的全部功能、UI、回测引擎保持不变，仅"取数层"替换。

---

## 1. 为什么改

| 痛点（Tushare 链路） | 本 fork 的做法 |
|---|---|
| 需要 Token，且 2000/5000 积分才能拿到财务/转债/资金流 | mytdx 直连 TDX 行情主站（7709），**无账号无 Token** |
| 首次全量同步要按交易日逐日拉，动辄数小时 + 限频熔断 | 本地 CSV 全量导入 **780 万行 / 22 秒** |
| 断网/限频即无法回测 | 日线完全离线可用（`QFO_DATA_SOURCE=local`） |
| 财务要另买积分 | 复用本机 gpcw 专业财报缓存（mytdx 财务协议），5224 只 / 1.3 秒 |

---

## 2. 数据链路

```
                 ┌──────────────────────────────────────────┐
                 │  ~/.hermes/data/kline/                   │
                 │  adj_sh_main.csv / adj_sz_main.csv /     │
                 │  adj_sme.csv / adj_chnext.csv /          │
                 │  adj_star.csv / delisted.csv /           │
                 │  stock_list.csv                          │
                 └───────────────┬──────────────────────────┘
                                 │ 全量/区间导入（毫秒级，零网络）
                                 ▼
   mytdx (TDX 7709) ──增量补齐──▶ stock_daily_bars  ◀── SQLite (quant_data.db)
        │                              │
        │ 0x0203 股本快照              ├─▶ stock_daily_factors（换手率/量比/市值）
        └──────────────────────────────┴─▶ stock_basic_info（代码/名称/板块）
   gpcw 财报（tdx_fin）──────────────▶ stock_financials（ROE/毛利率/同比/EPS）
   mytdx K 线 ──基准 ETF─────────────▶ etf_daily_bars（510300/510500/512100/159915/588000）
```

### 关键代码

| 文件 | 职责 |
|---|---|
| `backend/data_sources/mytdx_source.py` | TDX 直连源（K 线/名单/ETF）。主站按 `~/.hermes/data/mytdx/tdx_server_ranking.json` 延迟排名容错切换 |
| `backend/data_sources/local_kline_source.py` | 本地 CSV 只读源（日线/名单/覆盖度） |
| `backend/jobs/sync_local.py` | 本地导入 + mytdx 补齐 + 除权检测 + 每日因子 + 基准 ETF |
| `backend/jobs/sync_financial_local.py` | gpcw 财报 → `stock_financials` |
| `backend/jobs/data_sync_service.py` | 按 `QFO_DATA_SOURCE` 分派：本地链路走 `_local_full_sync`，Tushare 链路原样保留 |
| `backend/utils/trade_date.py` | 交易日历改用 mytdx `WorkdayService`（基准指数 sh000001 的 K 线） |

---

## 3. 配置

`backend/.env`：

```ini
QFO_DATA_SOURCE=mytdx          # mytdx（本地K线+mytdx补齐） / local（纯离线） / tushare（原链路）
QFO_KLINE_DIR=/Users/army/.hermes/data/kline
# MYTDX_HOSTS=124.70.199.56,124.71.187.122   # 留空=按延迟排名自动选
LOCAL_WRITE_BATCH=20000        # 批量写库块大小
QFO_INCLUDE_DELISTED=1         # 是否导入退市归档（存活偏差校正）
QFO_FIN_SCRIPT_DIR=~/.hermes/scripts   # tdx_fin.py 所在目录
```

运行期修改（前端 设置 → 数据源）会写回 `.env`，**重启后端后生效**
（`settings.resolve_data_source()` 在进程启动时固定）。

---

## 4. 单位与口径（踩过的坑，勿改）

| 项 | 本地 CSV | mytdx bar | 数据库 `stock_daily_bars` |
|---|---|---|---|
| 列序 | `code,date,open,close,high,low,vol,amount`（**第 4 列是 close，第 5 列才是 high**） | — | — |
| 成交量 | 手 | `volume_wire` = **股** → ÷100 = 手 | 手 |
| 成交额 | 元 | `unit.get_volume(amount_raw)` = **元** | **千元**（读取侧 ×1000） |
| 复权 | 前复权 | 必须 `get_klines_adjusted(adjust=1)`；`iter_klines()` **不支持 adjust**，静默给不复权 | 存前复权序列，`adj_factor=1.0` |

**除权自愈**：入库前用数据库同日 close 与 mytdx 新值对拍，相对偏差 > 0.5% 判定前复权序列整体重算，
整段重写该股历史（`EXRIGHTS_TOL`），避免"只 append 当日一行"造成假跳空污染均线。

---

## 5. 覆盖与实测

| 项 | 实测值 |
|---|---|
| 日线 | **7,801,601 行 / 5,431 只 / 2005-01-04 ~ 2026-11-27**（含退市 439,294 行） |
| 本地 CSV 有效区间 | 2020-04-23 起（板块文件），退市归档可回溯至 2005 |
| 全量导入耗时 | **≈22 s**（WAL + executemany 分块 2 万行） |
| 基准 ETF | 11,031 行 / 5 只（510300.SH 起 2017-01-19） |
| 财务 | 5,224 只 / 报告期 2026-09-30 / 1.3 s |
| 每日因子 | 5,118 只 / 2026-11-27（换手率均值 ≈3.97%） |
| 全市场因子打分 | 5,032 只 / 0.9 s |
| 单只回测（5 只 / 2024-2026 / 月度调仓） | 0.5 s |

---

## 6. 能力边界（不是 bug）

* **PE / PB / PS / 股息率 / 经营现金流**：需历史估值与现金流序列，mytdx 无对应历史接口 → 留空。
  选股器已把财报列为可选 JOIN，勾选这些条件只会返回空集。
* **资金流向 / 两融 / 龙虎榜 / 大宗 / 股东户数 / 可转债**：不填充（上游对应 Tushare 5000 积分接口）。
* **宽基指数池（hs300/zz500/zz1000）**：依赖 `index_weight` 成分表；本地无数据时**降级为全市场**并打 warning。
* **界面历史价格为前复权序列**：回测/因子口径正确，但显示价与当日真实成交价不同（前复权的正常表现）。
* **仓位/组合/风险管理**中的换手率、量比仅覆盖**最新交易日**（历史每日换手需历史股本，未做近似）。

---

## 7. 验收命令

```bash
# 生效数据源与覆盖
curl -s http://127.0.0.1:18002/api/system/data_source | python3 -m json.tool
curl -s http://127.0.0.1:18002/api/system/data_source?probe=1   # 额外做一次 mytdx 实时探活

# 数仓状态（股票数 / 最新交易日 / ETF / 转债）
curl -s http://127.0.0.1:18002/api/data_center/status

# 单只 K 线（前复权）
curl -s "http://127.0.0.1:18002/api/stocks/history/600519.SH" | head -c 300

# 选股（价格+换手+ROE 组合）
curl -s -X POST http://127.0.0.1:18002/api/screener/ -H 'Content-Type: application/json' \
  -d '{"pct_chg_min":2,"turnover_rate_min":3,"roe_min":10,"page_size":5}'

# 回测（含本地 ETF 基准）
curl -s -X POST http://127.0.0.1:18002/api/backtest/run -H 'Content-Type: application/json' \
  -d '{"codes":["600519.SH","000001.SZ"],"start_date":"2024-01-01","end_date":"2026-11-20"}'
```

**锚点校验**（数据正确性回归）：`600519.SH 2026-11-27` 应满足
`open=1469.99 / high=1481.41 / low=1452.99 / close=1472.36 / volume=39808(手) / amount=5,849,112.58(千元)`。

---

## 8. 切回 Tushare

```bash
sed -i '' 's/^QFO_DATA_SOURCE=.*/QFO_DATA_SOURCE=tushare/' backend/.env
# 填入 TUSHARE_TOKEN 后重启后端
```

Tushare 的完整链路（积分门槛、熔断、逐日批量、转债/资金流/两融）代码**一行未删**，
`DataSyncService` 按数据源分派，互不影响。

---

## 9. 局域网 / 其他机器访问（macOS 必读）

### 启动方式

```bash
cd backend && ./run_server.sh          # 默认 0.0.0.0:18002
```

其他机器访问 `http://<本机局域网IP>:18002`（如 `http://192.168.50.8:18002`）。
**不要用 localhost**——那是对方机器自己。

### 两个必踩的 macOS 拦截点

| 拦截点 | 症状 | 处理 |
|---|---|---|
| **应用防火墙**（系统设置 → 网络 → 防火墙） | 连接被直接 drop，握手都不成 | 放行运行后端的 python 二进制：`sudo /usr/libexec/ApplicationFirewall/socketfilterfw --add <python 绝对路径> && sudo ... --unblockapp <同上>` |
| **本地网络隐私权限（TCC）** | **TCP 能握手、请求发出去但无响应**（curl 表现为 `000` / 超时，但 `nc -vz` 成功） | 换用已获授权的运行时，或到「系统设置 → 隐私与安全性 → 本地网络」把对应 python / 终端打开 |

实测对照（同一台机、同一端口方式、同为 `python -m http.server`）：

| 运行时 | 局域网访问 |
|---|---|
| `/usr/bin/python3`（系统 3.9） | ✅ 200 |
| uv 托管 cpython-3.11（venv311 基座，Hermes venv 同源） | ✅ 200 |
| `/opt/homebrew/bin/python3.11`（Homebrew） | ❌ 超时 |
| Homebrew python3.14（`.venv` 基座） | ❌ 超时（即使已在防火墙放行） |

⇒ **本仓库推荐用 `backend/.venv311`**（见 `run_server.sh`），它基于 uv 托管的 cpython-3.11，
局域网访问开箱可用，无需点系统设置。Homebrew python 的 `.venv` 仅适合本机 `localhost` 使用。

### 快速自检（在**另一台**机器上）

```bash
curl -m 5 -I http://192.168.50.8:18002/        # 期望 HTTP/1.1 200
nc  -vz -G 3 192.168.50.8 18002                # 期望 succeeded
```

若 `nc` 成功但 `curl` 超时 = 命中「本地网络隐私」，换 venv311；若 `nc` 也失败 = 防火墙 / 路由器 AP 隔离 / 不同网段。
