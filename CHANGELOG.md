# 更新日志

## 1.2.0 (2026-12-21)
- **修复（严重）**：`get_adj_factors` 在单日窗口（`start == end`）下向前多取 1 个交易日（无日历权限时前扩 10 个自然日）作为基准因子，修复当日除权事件被静默丢弃的问题。
- **性能**：
  - 财务四表优先走 `*_vip` 按季批量接口（`income_vip` / `balancesheet_vip` / `cashflow_vip` / `fina_indicator_vip`），全市场请求数从 ~2.2 万次降到 ~12–40 次；积分不足自动记忆回退逐股并支持多 token 并发。
  - 新增 `iter_daily()` 流式接口与 `TushareClient.call_frame()`，日 K / 除权 / 股本全链路 Polars 向量化（去掉 `to_dicts()` 往返，50k 行实测 `5.4×` 提速）。
  - `trade_cal` 改为区间并集缓存；全市场日缓存上限收紧至 16 天；`_shares` 用 `ne_missing` 修复空值切换丢失；`token_idx` 轮询加线程锁。
- **兼容与清理**：保留 `call()` 回退兼容老 mock；移除死代码 `_CnfreeConfig` / `_interval` / `_client`。

## 未发布（文档）
- 「已知边界」改为逐能力表格：明确 `daily`/`adj_factor`/`financial` 支持，
  `minute`（限频 1 次/小时）、`depth5`（无接口）、`realtime`（`rt_k` 无权限）**不声明**的原因，
  并标注 `daily` 不含 ETF、`amount` 为千元。纯文档改动，未升版本号。

## 1.1.0 (2026-11-21)
- **新增**：**多 Token 轮询**。Key 输入框支持逗号 / 换行 / JSON 数组三种写法；
  保存前逐个实探并报告可用数量；调用时 round-robin 轮换 token，触发限频或积分不足时
  自动切换下一个重试同一接口（Tushare 限频按 token 计，多 token 可线性摊平每分钟配额）。
- 兼容性：单 Token 行为与旧版完全一致。

## 1.0.6 (2026-11-20)
- **新增**：`get_instruments` —— 补全标的维表（stock_basic 全市场），并顺带用 daily_basic
  填上总股本 / 流通股本。用于替代宿主回退 TickFlow 免费通道时只拿到 2,469 只标的的问题。

## 1.0.1 (2026-11-19)
- **新增**：`trade_date` 批量模式 —— 按交易日取全市场并按日缓存，全市场日 K 从 ~50 分钟降到 ~4 分钟。

## 1.0.0 (2026-11-19)
- 首个版本：日 K / 除权因子 / 财务三表与指标，纯 httpx 直连官方 HTTP API。
