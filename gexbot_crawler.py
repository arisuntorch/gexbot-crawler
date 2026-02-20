"""
GEXBot Historical Data Crawler

Downloads SPX historical data from gexbot.com and saves as Parquet files.
Only fetches missing dates — safe to re-run at any time.

Data types downloaded:
  classic_zero     : Classic latest DTE    (hist/SPX/classic/zero/{date})
  classic_one      : Classic next DTE      (hist/SPX/classic/one/{date})
  state/gex_full   : State GEX 90d agg     (hist/SPX/state/gex_full/{date})
  state/gex_zero   : State GEX latest      (hist/SPX/state/gex_zero/{date})
  state/gex_one    : State GEX next        (hist/SPX/state/gex_one/{date})
  state/volume_zero: State options latest  (hist/SPX/state/volume_zero/{date})
  state/volume_one : State options next    (hist/SPX/state/volume_one/{date})
  orderflow        : Orderflow data        (hist/SPX/orderflow/orderflow/{date})
"""

import asyncio
import json
import os
import re
import time
from datetime import datetime, timedelta
from pathlib import Path

import httpx
import pandas as pd
from dotenv import load_dotenv
from playwright.async_api import async_playwright, Response
from tqdm import tqdm

load_dotenv()

# ==================== 用户配置（修改这里）====================
OUTPUT_ROOT = Path(os.getenv("GEXBOT_OUTPUT", "data"))     # 数据存储目录
EMAIL       = os.getenv("GEXBOT_EMAIL", "")                # gexbot.com 账号
PASSWORD    = os.getenv("GEXBOT_PASSWORD", "")             # gexbot.com 密码
START_DATE  = os.getenv("GEXBOT_START_DATE", "2025-11-03") # 最早抓取日期
# =============================================================

MIN_FILE_SIZE    = 50 * 1024
WAIT_AFTER_LOAD  = 180
DOWNLOAD_TIMEOUT = httpx.Timeout(connect=60.0, read=300.0, write=30.0, pool=60.0)

DATA_CONFIGS = [
    {"folder": "classic_zero",       "page": "classic",   "mode": "classic_latest"},
    {"folder": "classic_one",        "page": "classic",   "mode": "classic_next"},
    {"folder": "state/gex_full",     "page": "state",     "mode": "state_gex_90d"},
    {"folder": "state/gex_zero",     "page": "state",     "mode": "state_gex_latest"},
    {"folder": "state/gex_one",      "page": "state",     "mode": "state_gex_next"},
    {"folder": "state/volume_zero",  "page": "state",     "mode": "state_vol_latest"},
    {"folder": "state/volume_one",   "page": "state",     "mode": "state_vol_next"},
    {"folder": "orderflow",          "page": "orderflow", "mode": "orderflow_latest"},
]


# ==================== 工具函数 ====================

def get_all_trading_days() -> list[str]:
    """生成从 START_DATE 到昨天的所有交易日（跳过周末）"""
    dates = []
    start = datetime.strptime(START_DATE, "%Y-%m-%d")
    end   = datetime.now() - timedelta(days=1)
    cur   = start
    while cur <= end:
        if cur.weekday() < 5:
            dates.append(cur.strftime("%Y-%m-%d"))
        cur += timedelta(days=1)
    return dates


def get_missing_dates(folder: Path, all_dates: list[str]) -> list[str]:
    """返回 folder 中缺失的日期"""
    existing = {f.stem for f in folder.glob("*.parquet")}
    return [d for d in all_dates if d not in existing]


def convert_to_parquet(json_data: bytes, output_path: Path) -> bool:
    """JSON bytes → Parquet 文件"""
    try:
        data = json.loads(json_data.decode("utf-8"))
        if not data:
            return False
        df = pd.DataFrame(data)
        if "timestamp" in df.columns:
            df["timestamp"] = pd.to_datetime(df["timestamp"], unit="s", utc=True)
            df["timestamp"] = df["timestamp"].dt.tz_convert("Asia/Shanghai")
        for col in df.columns:
            if df[col].dtype == "object":
                sample = df[col].dropna().iloc[0] if len(df[col].dropna()) > 0 else None
                if isinstance(sample, (list, dict)):
                    df[col] = df[col].apply(lambda x: json.dumps(x) if x is not None else None)
        df.to_parquet(output_path, engine="pyarrow", index=False)
        return True
    except Exception as e:
        print(f"    [转换错误] {e}")
        return False


# ==================== 爬虫 ====================

class GexbotCrawler:
    def __init__(self):
        self.captured_data = None
        self.downloading   = False
        self.blob_url      = None

    async def handle_response(self, response: Response):
        url = response.url
        if "/hist/" in url and "noredirect" in url and response.status == 200 and not self.blob_url:
            try:
                body     = await response.body()
                data     = json.loads(body.decode("utf-8"))
                blob_url = data.get("url", "")
                if blob_url and "blob.core.windows.net" in blob_url:
                    self.blob_url = blob_url
                    asyncio.create_task(self.download_blob(blob_url))
            except Exception as e:
                print(f"    [响应解析错误] {e}")

    async def download_blob(self, url: str):
        if self.captured_data or self.downloading:
            return
        self.downloading = True
        try:
            headers = {
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
                "Accept": "*/*",
            }
            async with httpx.AsyncClient(
                http2=True, timeout=DOWNLOAD_TIMEOUT,
                headers=headers, follow_redirects=True,
            ) as client:
                t0 = time.time()
                async with client.stream("GET", url) as resp:
                    if resp.status_code == 200:
                        total  = int(resp.headers.get("content-length", 0))
                        chunks = []
                        with tqdm(
                            total=total, unit="B", unit_scale=True, unit_divisor=1024,
                            desc="    下载", ncols=80,
                            bar_format="{desc}: {percentage:3.0f}%|{bar:25}| {n_fmt}/{total_fmt} [{rate_fmt}]",
                        ) as pbar:
                            async for chunk in resp.aiter_bytes(512 * 1024):
                                chunks.append(chunk)
                                pbar.update(len(chunk))
                        body    = b"".join(chunks)
                        elapsed = time.time() - t0
                        speed   = len(body) / elapsed / 1024 / 1024 if elapsed > 0 else 0
                        print(f"    [OK] {len(body)/1024/1024:.1f} MB, {elapsed:.1f}s, {speed:.1f} MB/s")
                        if len(body) >= MIN_FILE_SIZE:
                            self.captured_data = body
                    else:
                        print(f"    [FAIL] HTTP {resp.status_code}")
        except Exception as e:
            print(f"    [下载错误] {type(e).__name__}: {e}")
        finally:
            self.downloading = False

    async def login(self, page) -> bool:
        if await page.locator('button:has-text("account")').count() > 0:
            print("  已登录")
            return True
        if not EMAIL or not PASSWORD:
            print("[ERR] 未配置账号：请在 .env 中设置 GEXBOT_EMAIL / GEXBOT_PASSWORD")
            return False
        await page.locator('button:has-text("login")').click()
        await asyncio.sleep(1)
        await page.get_by_role("textbox", name="Email").fill(EMAIL)
        await page.get_by_role("textbox", name="Password").fill(PASSWORD)
        await page.get_by_role("button", name="Submit").click()
        for _ in range(30):
            await asyncio.sleep(1)
            if await page.locator('button:has-text("account")').count() > 0:
                print("  登录成功")
                return True
        print("[ERR] 登录失败，请检查账号密码")
        return False

    async def set_mode(self, page, mode: str):
        """点击对应 UI 模式按钮"""
        await asyncio.sleep(0.8)

        if mode == "classic_latest":
            await page.locator('button').filter(has_text=re.compile(r"^latest")).first.click()

        elif mode == "classic_next":
            await page.locator('button').filter(has_text=re.compile(r"^next")).first.click()

        elif mode == "state_gex_90d":
            # button value="gex_full" → GEX profile 90d (agg)
            await page.locator('button[value="gex_full"]').click()

        elif mode == "state_gex_latest":
            # button value="gex_zero" → GEX profile latest
            await page.locator('button[value="gex_zero"]').click()

        elif mode == "state_gex_next":
            # button value="gex_one" → GEX profile next
            await page.locator('button[value="gex_one"]').click()

        elif mode == "state_vol_latest":
            # button value="0" → options profile latest
            await page.locator('button[value="0"]').click()

        elif mode == "state_vol_next":
            # button value="1" → options profile next
            await page.locator('button[value="1"]').click()

        elif mode == "orderflow_latest":
            # 将所有 next 按钮（pressed=true）改为 latest
            await page.evaluate("""
                () => {
                    document.querySelectorAll('button').forEach(b => {
                        const t = b.textContent.trim();
                        if (t.startsWith('next') && b.getAttribute('aria-pressed') === 'true') b.click();
                    });
                }
            """)

        await asyncio.sleep(0.6)

    async def open_date_picker(self, page) -> bool:
        for sel in ['button:has-text("Select date")', 'button:has-text("Today")']:
            try:
                btn = page.locator(sel).first
                if await btn.count() > 0:
                    await btn.click(timeout=6000)
                    return True
            except Exception:
                pass
        opened = await page.evaluate("""
            () => {
                for (const b of document.querySelectorAll('button')) {
                    const t = (b.textContent || '').trim();
                    if (t.includes('Select date') || t.includes('Today') ||
                        /^\\d{1,2}\\/\\d{1,2}\\/\\d{4}$/.test(t)) {
                        b.click(); return true;
                    }
                }
                return false;
            }
        """)
        return bool(opened)

    async def select_date(self, page, date: str) -> bool:
        """打开日历 → 导航到目标月份 → 点击日期"""
        target         = datetime.strptime(date, "%Y-%m-%d")
        month_names    = ["Jan","Feb","Mar","Apr","May","Jun","Jul","Aug","Sep","Oct","Nov","Dec"]
        target_display = f"{month_names[target.month - 1]} {str(target.year)[-2:]}"
        target_day     = str(target.day)

        for attempt in range(3):
            if await self.open_date_picker(page):
                break
            await asyncio.sleep(2)
        else:
            print(f"    [ERR] 无法打开日历")
            return False

        await asyncio.sleep(1.2)

        for _ in range(24):
            result = await page.evaluate(f"""
                (targetDisplay) => {{
                    for (const el of document.querySelectorAll('div,span')) {{
                        const t = el.textContent.trim();
                        if (/^(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)\\s+\\d{{2}}$/.test(t)) {{
                            if (t === targetDisplay) return 'found';
                            const btn = el.parentElement?.querySelector('button');
                            if (btn && !btn.disabled) {{ btn.click(); return 'clicked'; }}
                            return 'no_btn';
                        }}
                    }}
                    return 'no_month';
                }}
            """, target_display)
            if result == "found":
                break
            if result in ("no_btn", "no_month"):
                print(f"    [ERR] 月份导航失败: {result}")
                await page.keyboard.press("Escape")
                return False
            await asyncio.sleep(0.4)

        clicked = await page.evaluate(f"""
            (day) => {{
                for (const el of document.querySelectorAll('div,span')) {{
                    let t = el.textContent.trim();
                    if (t.startsWith('"') && t.endsWith('"')) t = t.slice(1, -1);
                    if (t === day && el.children.length === 0 &&
                        window.getComputedStyle(el).cursor === 'pointer') {{
                        el.click(); return true;
                    }}
                }}
                return false;
            }}
        """, target_day)

        if not clicked:
            print(f"    [跳过] {date} 不可点击（节假日/无数据）")
            await page.keyboard.press("Escape")
            return False

        await asyncio.sleep(0.5)
        await page.keyboard.press("Escape")
        await asyncio.sleep(0.4)
        return True

    async def click_load_history(self, page) -> bool:
        for attempt in range(3):
            try:
                btn = page.locator('button:has-text("load history")').first
                if await btn.count() > 0 and await btn.is_enabled():
                    await btn.click(timeout=6000)
                    return True
            except Exception:
                pass
            ok = await page.evaluate("""
                () => {
                    for (const b of document.querySelectorAll('button')) {
                        if (b.textContent.trim().toLowerCase().includes('load history') && !b.disabled) {
                            b.click(); return true;
                        }
                    }
                    return false;
                }
            """)
            if ok:
                return True
            await asyncio.sleep(1)
        return False

    async def download_one(self, page, mode: str, date: str, output_path: Path) -> bool:
        """下载单个日期的数据"""
        self.captured_data = None
        self.downloading   = False
        self.blob_url      = None

        page.on("response", self.handle_response)
        try:
            await self.set_mode(page, mode)

            date_ok = await self.select_date(page, date)
            if not date_ok:
                return False

            load_ok = await self.click_load_history(page)
            if not load_ok:
                print(f"    [INFO] load history 未点击，等待自动加载...")

            # 等待数据捕获（auto-load 或 load history 均可触发）
            for sec in range(WAIT_AFTER_LOAD):
                if self.captured_data:
                    break
                await asyncio.sleep(1)
                if sec > 0 and sec % 30 == 0:
                    print(f"    等待... {sec}s")

            if not self.captured_data:
                print(f"    [超时] {date}")
                return False

            if convert_to_parquet(self.captured_data, output_path):
                size = output_path.stat().st_size / 1024
                print(f"    [保存] {output_path.name} ({size:.0f} KB)")
                return True
            else:
                backup = output_path.with_suffix(".json")
                backup.write_bytes(self.captured_data)
                print(f"    [备份 JSON] {backup.name}")
                return False

        finally:
            try:
                page.remove_listener("response", self.handle_response)
            except Exception:
                pass

    async def process_config(self, page, config: dict, all_dates: list[str]):
        """处理一种数据类型的所有缺失日期"""
        folder     = config["folder"]
        mode       = config["mode"]
        page_name  = config["page"]
        output_dir = OUTPUT_ROOT / folder
        output_dir.mkdir(parents=True, exist_ok=True)

        missing = get_missing_dates(output_dir, all_dates)
        if not missing:
            print(f"  [{folder}] 全部已存在，跳过")
            return

        print(f"\n{'='*60}")
        print(f"  [{folder}]  缺失 {len(missing)} 天  |  模式: {mode}")
        print(f"{'='*60}")

        url = f"https://www.gexbot.com/{page_name}"
        for attempt in range(3):
            try:
                await page.goto(url, wait_until="networkidle", timeout=60000)
                await asyncio.sleep(3)
                break
            except Exception as e:
                if attempt < 2:
                    print(f"  [重试 {attempt+1}] 页面超时...")
                    await asyncio.sleep(5)
                else:
                    print(f"  [ERR] 无法加载: {e}")
                    return

        if page_name == "classic":
            try:
                await page.locator('button').filter(has_text=re.compile(r"^latest")).first.click()
                await asyncio.sleep(2)
            except Exception:
                pass

        for i, date in enumerate(missing):
            output_path = output_dir / f"{date}.parquet"
            print(f"\n  [{i+1}/{len(missing)}] {date}")
            await self.download_one(page, mode, date, output_path)

            try:
                await page.reload(wait_until="networkidle", timeout=60000)
                await asyncio.sleep(3)
                if page_name == "classic":
                    try:
                        await page.locator('button').filter(has_text=re.compile(r"^latest")).first.click()
                        await asyncio.sleep(1)
                    except Exception:
                        pass
            except Exception:
                await asyncio.sleep(3)

    async def run(self):
        all_dates = get_all_trading_days()
        print(f"\n{'='*70}")
        print(f"GEXBot Data Crawler")
        print(f"{'='*70}")
        print(f"日期范围 : {all_dates[0]} ~ {all_dates[-1]} ({len(all_dates)} 天)")
        print(f"数据类型 : {len(DATA_CONFIGS)} 种")
        print(f"输出目录 : {OUTPUT_ROOT}")

        print(f"\n{'='*40}")
        print("缺失文件预览:")
        for cfg in DATA_CONFIGS:
            d = OUTPUT_ROOT / cfg["folder"]
            d.mkdir(parents=True, exist_ok=True)
            missing = get_missing_dates(d, all_dates)
            print(f"  {cfg['folder']:30s}  缺失 {len(missing):3d} 天")
        print(f"{'='*40}")

        async with async_playwright() as p:
            browser = await p.chromium.launch(headless=False, slow_mo=80)
            context = await browser.new_context(viewport={"width": 1400, "height": 900})
            page    = await context.new_page()

            try:
                await page.goto("https://www.gexbot.com/", wait_until="networkidle")
                if not await self.login(page):
                    return

                for config in DATA_CONFIGS:
                    await self.process_config(page, config, all_dates)

                print(f"\n{'='*70}")
                print("全部完成！")
                print(f"{'='*70}")
                await asyncio.sleep(30)

            except Exception as e:
                import traceback
                print(f"\n[ERR] {e}")
                traceback.print_exc()
            finally:
                await browser.close()


if __name__ == "__main__":
    asyncio.run(GexbotCrawler().run())
