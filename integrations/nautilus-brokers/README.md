# NautilusTrader · Schwab 与长桥

这两个 Python 适配器可注册到 NautilusTrader 的 `TradingNode`。从仓库根目录运行以下命令安装扩展。后续命令都在扩展目录中执行。

```bash
cd integrations/nautilus-brokers
python3.12 -m venv .venv
.venv/bin/python -m pip install -e '.[test]'
```

扩展基于 NautilusTrader `v1.231.0`，使用该版本的官方 Python wheel、schwab-py 1.6.0 和 longbridge 5.6.1。

| 券商 | 模式 | 行情与订单去向 |
| --- | --- | --- |
| Schwab | `paper` | Schwab 行情 + Nautilus 本地模拟撮合，初始现金 100,000 USD |
| Schwab | `real` | Schwab 行情 + 指定 Schwab 账户的真实订单 |
| 长桥 | `paper` | 长桥行情 + 香港或新加坡账户的长桥模拟盘，使用专用模拟 Token |
| 长桥 | `real` | 长桥行情 + 实盘 Token 对应账户的真实订单 |
| 长桥 | `local-paper` | 长桥行情 + Nautilus 本地模拟撮合，初始现金 100,000 USD 和 100,000 HKD，可用于美国账户 |

Schwab 的个人交易 API 没有公开的 paperMoney 下单接口。本地模拟账户在每次启动时重新初始化。长桥的券商模拟盘会保留订单和余额，支持范围取决于开户地区，订单也遵守其模拟盘交易时段。[Schwab 接口说明](https://github.com/alexgolec/schwab-py#why-should-i-not-use-schwab-py) · [长桥账户规则](https://open.longbridge.com/zh-HK/docs/qa/general)

## 离线验证

`check` 构建实际行情及执行客户端，打印所选路由后退出。此命令无需凭证。测试使用模拟券商响应，覆盖策略、风控、本地成交，以及两家券商部分成交后撤销剩余委托的流程。

```bash
.venv/bin/nautilus-broker check schwab --mode paper
.venv/bin/nautilus-broker check schwab --mode real
.venv/bin/nautilus-broker check longbridge --mode paper
.venv/bin/nautilus-broker check longbridge --mode real
.venv/bin/python -m pytest -q
```

## 连接 Schwab

在 Schwab Developer Portal 为应用申请 Market Data 权限。实盘还需 Accounts and Trading 权限。记下与应用登记值完全相同的 HTTPS 回调地址。[Schwab 开发者入口](https://developer.schwab.com/products/trader-api--individual) · [OAuth 登录说明](https://schwab-py.readthedocs.io/en/latest/auth.html)

在本机 Bash 输入应用凭证。下面的 `read -s` 将隐藏输入，值保存在当前终端环境。首次 OAuth 登录会打开本机浏览器。仅接行情和本地模拟盘时，完成登录即可。

```bash
read -rsp 'Schwab App Key: ' SCHWAB_APP_KEY; echo
read -rsp 'Schwab App Secret: ' SCHWAB_APP_SECRET; echo
export SCHWAB_APP_KEY SCHWAB_APP_SECRET
export SCHWAB_TOKEN_PATH="$HOME/.local/state/nautilus-brokers/schwab-token.json"
.venv/bin/nautilus-schwab-login --callback-url 'https://127.0.0.1:8182/'
```

请将示例回调地址替换为已登记的值。实盘另需指定目标账户哈希及其类型（`CASH` 或 `MARGIN`），适配器会核对账户类型。运行 `watch` 后可查看双边报价，用 Ctrl+C 退出。

```bash
.venv/bin/nautilus-broker watch schwab --mode paper --symbol AAPL
# 实盘只读联调：先列出授权账户尾号及对应哈希，按实际账户选择
.venv/bin/nautilus-schwab-login --callback-url 'https://127.0.0.1:8182/' --accounts
read -rsp 'Schwab account hash: ' SCHWAB_ACCOUNT_HASH; echo
export SCHWAB_ACCOUNT_HASH
export SCHWAB_ACCOUNT_TYPE=CASH
.venv/bin/nautilus-broker watch schwab --mode real --symbol AAPL
```

Schwab 的报价来自定时拉取。实盘使用 SQLite 保存客户端单号和券商单号的对应关系，默认在 `~/.local/state/nautilus-brokers/schwab.sqlite3`，可通过 `SCHWAB_JOURNAL_PATH` 设置。出现下单超时且没有券商单号时，应通过 Schwab 委托记录核对状态，再决定后续操作。

## 连接长桥

在长桥开发者中心获取 App Key、App Secret，以及目标账户的 Access Token。香港或新加坡用户可在那里开通模拟账户。确认 Token 所属账户后，在本机终端设置当前模式的变量。适配器使用 API Key 认证。[长桥接入指南](https://open.longbridge.com/docs/getting-started) · [模拟账户规则](https://open.longbridge.com/zh-HK/docs/qa/general)

```bash
read -rsp 'Longbridge App Key: ' LONGBRIDGE_APP_KEY; echo
read -rsp 'Longbridge App Secret: ' LONGBRIDGE_APP_SECRET; echo
export LONGBRIDGE_APP_KEY LONGBRIDGE_APP_SECRET

read -rsp 'Longbridge PAPER token: ' LONGBRIDGE_PAPER_ACCESS_TOKEN; echo
export LONGBRIDGE_PAPER_ACCESS_TOKEN
.venv/bin/nautilus-broker watch longbridge --mode paper --symbol AAPL.US
```

适配器检查 Token 的账户渠道，并用同一凭证向券商认证。渠道不符或无法识别时会中止连接。`local-paper` 只建立券商行情连接。它和实盘都读取 `LONGBRIDGE_REAL_ACCESS_TOKEN`。

```bash
read -rsp 'Longbridge REAL token: ' LONGBRIDGE_REAL_ACCESS_TOKEN; echo
export LONGBRIDGE_REAL_ACCESS_TOKEN
.venv/bin/nautilus-broker watch longbridge --mode real --symbol AAPL.US
.venv/bin/nautilus-broker watch longbridge --mode local-paper --symbol AAPL.US
```

香港和新加坡开户可配置港股或美股。美国开户（LBUS）实盘只接受 `.US` 标的，使用美国账户的资产、持仓及订单查询接口。适配器在 `~/.local/state/nautilus-brokers/longbridge-us.sqlite3` 保存本地委托的原始有效期和单号，可用 `LONGBRIDGE_US_JOURNAL_PATH` 设置路径。请跨次启动保留这份记录。由其他平台发出的委托可能缺少可核实的有效期，需在券商端核对。历史成交出现延迟时，适配器等待明细以核对数量和成交价。[长桥 SDK 对应版本](https://github.com/longbridge/openapi/blob/v5.6.1/rust/src/trade/context.rs)

## 接入自己的策略

`watch` 只注册一个显示报价的 Actor。要运行策略，可使用同一个 `build_node` 注册自己的 Nautilus `Strategy`，按正常的 `subscribe_quote_ticks`、`submit_order`、`cancel_order` 接口操作。访问实盘需在创建节点时显式传 `mode="real"`。配置中的 `symbols` 使用券商原始代码，策略内的 `InstrumentId` 包含场所，例如 `AAPL.SCHWAB`、`AAPL.US.LONGBRIDGE` 或 `700.HK.LONGBRIDGE`。

```python
from nautilus_brokers.node import build_node
from my_strategy import MyStrategy  # 替换为自己的 Nautilus 策略

node = build_node("longbridge", mode="paper", symbols=("AAPL.US", "700.HK"))
try:
    node.trader.add_strategy(MyStrategy())
    node.run(raise_exception=True)
finally:
    node.kernel.cancel_all_tasks()
    node.dispose()
```

两家券商的逐笔成交回报将手续费记为零。实际手续费、税费及净收益请以券商账单为准。长桥使用 SDK 盘口推送生成一档报价，盘口没有交易所时间戳，程序记录本机接收时间。

本项目以股票和 ETF 的整股、单腿市价及限价委托为范围。Schwab 对接美股整股、常规时段做多交易，市价单用 `DAY`。长桥对接美股和港股，实际可交易品种、手数、订单类型和时段由账户权限及市场规则决定。行情深度、期权、组合单、历史 K 线和逐笔策略回放不在本实现范围内。
