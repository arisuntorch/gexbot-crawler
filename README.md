# gexbot-crawler

自动从 [gexbot.com](https://gexbot.com) 下载 SPX 历史数据，保存为 Parquet 文件。

智能跳过已下载的日期，随时可重复运行。

## 下载的数据类型

| 目录 | 说明 | 端点 |
|------|------|------|
| `classic_zero` | Classic latest DTE | `hist/SPX/classic/zero/{date}` |
| `classic_one` | Classic next DTE | `hist/SPX/classic/one/{date}` |
| `state/gex_full` | State GEX 90d agg | `hist/SPX/state/gex_full/{date}` |
| `state/gex_zero` | State GEX latest | `hist/SPX/state/gex_zero/{date}` |
| `state/gex_one` | State GEX next | `hist/SPX/state/gex_one/{date}` |
| `state/volume_zero` | State options latest (gamma/delta/charm/vanna) | `hist/SPX/state/volume_zero/{date}` |
| `state/volume_one` | State options next | `hist/SPX/state/volume_one/{date}` |
| `orderflow` | Orderflow data | `hist/SPX/orderflow/orderflow/{date}` |

## 安装

**Python 3.11 或 3.12**

```bash
pip install -r requirements.txt
playwright install chromium
```

## 配置

复制 `.env.example` 为 `.env` 并填写：

```bash
cp .env.example .env
```

```env
GEXBOT_EMAIL=your@email.com
GEXBOT_PASSWORD=your_password
GEXBOT_OUTPUT=data
GEXBOT_START_DATE=2025-11-03
```

## 运行

```bash
python gexbot_crawler.py
```

脚本会打开浏览器，自动登录，逐类型、逐日期下载缺失数据。

## 输出结构

```
data/
├── classic_zero/
│   ├── 2025-11-13.parquet
│   └── ...
├── classic_one/
├── state/
│   ├── gex_full/
│   ├── gex_zero/
│   ├── gex_one/
│   ├── volume_zero/
│   └── volume_one/
└── orderflow/
```

## 注意

- 需要有效的 gexbot.com 订阅账号
- 数据文件较大（每个 Parquet 文件约 3–45 MB）
- 首次运行会下载大量数据，请耐心等待
