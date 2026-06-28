from __future__ import annotations

import os
import time
import zipfile
import urllib.request
import urllib.error
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from typing import Iterator

try:
    from tqdm import tqdm
except ImportError:
    tqdm = None

# ============================================================
# 用户配置
# ============================================================

# 需要下载的币种（USDT 永续合约）
SYMBOLS = [
    "ETHUSDT",
    "SOLUSDT",
    "BNBUSDT",
]

# 统一结束日期
END_DATE = datetime(2026, 5, 31)

# ------------------------------------------------------------
# 数据类型：aggTrades（月度）
# ------------------------------------------------------------
DATA_TYPES = {
    "aggTrades": {
        "url_path": "aggTrades/{symbol}",
        "file_pattern": "{symbol}-aggTrades-{date}.zip",   # date 格式为 YYYY-MM
        "base_start_date": datetime(2021, 1, 1),
        "end_date": END_DATE,
    },
}

# ------------------------------------------------------------
# 币种自身起始日期（如有特殊需要可在此配置）
# ------------------------------------------------------------
SYMBOL_START_DATES = {}

# ------------------------------------------------------------
# 下载目录
# ------------------------------------------------------------
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
ROOT_DIR = os.path.join(SCRIPT_DIR, "downloaded_data")

# ------------------------------------------------------------
# 网络与并发参数
# ------------------------------------------------------------
MAX_WORKERS = 5          # 降低并发，避免连接中断
MAX_RETRIES = 4
TIMEOUT_SECONDS = 120    # 大文件需要更长超时时间
CHUNK_SIZE = 1024 * 1024
VERIFY_EXISTING_FILES = True
PRINT_DAMAGED_FILES = True
PAUSE_WHEN_FINISHED = True

# 月度根地址
BASE_URL = "https://data.binance.vision/data/futures/um/monthly/"

os.makedirs(ROOT_DIR, exist_ok=True)

# ============================================================
# 下载任务
# ============================================================

@dataclass(frozen=True)
class DownloadTask:
    symbol: str
    data_type: str
    date_str: str   # 对于月度，date_str 为 "YYYY-MM"
    url: str
    save_path: str

    @property
    def filename(self) -> str:
        return os.path.basename(self.save_path)

    @property
    def description(self) -> str:
        return f"{self.symbol}\t{self.data_type}\t{self.date_str}"

# ============================================================
# 通用工具函数
# ============================================================

def safe_remove(file_path: str) -> None:
    if os.path.exists(file_path):
        try:
            os.remove(file_path)
        except OSError:
            pass

def month_range(start_date: datetime, end_date: datetime) -> Iterator[datetime]:
    """按月份迭代，返回每个月的第一天"""
    current = start_date.replace(day=1)
    end = end_date.replace(day=1)
    while current <= end:
        yield current
        # 下个月第一天
        if current.month == 12:
            current = current.replace(year=current.year + 1, month=1)
        else:
            current = current.replace(month=current.month + 1)

def is_valid_zip(file_path: str) -> tuple[bool, str]:
    if not os.path.exists(file_path):
        return False, "文件不存在"
    
    size = os.path.getsize(file_path)
    if size <= 0:
        return False, "文件大小为0"
    if size < 1024:  # 小于1KB视为异常
        return False, f"文件过小 ({size} bytes)"
    
    try:
        with zipfile.ZipFile(file_path, mode="r") as zf:
            if not any(name.lower().endswith(".csv") and not name.endswith("/") for name in zf.namelist()):
                return False, "ZIP内没有CSV"
            bad = zf.testzip()
            if bad is not None:
                return False, f"CRC校验失败：{bad}"
        return True, ""
    except zipfile.BadZipFile:
        return False, "无效或损坏的ZIP"
    except Exception as e:
        return False, str(e)

def get_effective_start_date(symbol: str, data_type_info: dict) -> datetime:
    base = data_type_info["base_start_date"]
    symbol_start = SYMBOL_START_DATES.get(symbol, base)
    return max(base, symbol_start)

# ============================================================
# 显示日期规则
# ============================================================

def print_effective_date_table() -> None:
    print("\n实际下载起始日期（月度文件）：")
    print("-" * 80)
    for symbol in SYMBOLS:
        print(f"\n{symbol}：")
        for data_type, info in DATA_TYPES.items():
            start = get_effective_start_date(symbol, info)
            end = info["end_date"]
            print(f"  {data_type:<28}{start:%Y-%m} 至 {end:%Y-%m}")

# ============================================================
# 生成下载任务（按月）
# ============================================================

def generate_group_tasks(symbol: str, data_type: str, info: dict) -> tuple[list[DownloadTask], int, int]:
    start_date = get_effective_start_date(symbol, info)
    end_date = info["end_date"]
    if start_date > end_date:
        return [], 0, 0

    save_dir = os.path.join(ROOT_DIR, symbol, data_type)
    os.makedirs(save_dir, exist_ok=True)

    url_prefix = BASE_URL + info["url_path"].format(symbol=symbol) + "/"

    tasks = []
    skipped = 0
    damaged = 0

    # 按月迭代
    for month_start in month_range(start_date, end_date):
        # 生成 YYYY-MM 格式
        date_str = month_start.strftime("%Y-%m")
        filename = info["file_pattern"].format(symbol=symbol, date=date_str)
        url = url_prefix + filename
        save_path = os.path.join(save_dir, filename)

        if os.path.exists(save_path):
            if VERIFY_EXISTING_FILES:
                valid, error = is_valid_zip(save_path)
                if valid:
                    skipped += 1
                    continue
                damaged += 1
                if PRINT_DAMAGED_FILES:
                    print(f"\n⚠️ 发现损坏文件：{save_path}\n   原因：{error}\n   将删除后重新下载。")
                safe_remove(save_path)
            else:
                skipped += 1
                continue

        tasks.append(DownloadTask(symbol, data_type, date_str, url, save_path))

    return tasks, skipped, damaged

# ============================================================
# 下载单个文件（增强版，处理空文件）
# ============================================================

def download_file(task: DownloadTask) -> tuple[str, str]:
    temp_path = task.save_path + ".part"
    last_error = "未知错误"

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            safe_remove(temp_path)
            req = urllib.request.Request(
                task.url,
                headers={"User-Agent": "Mozilla/5.0 BinanceDataDownloader/4.0"}
            )
            with urllib.request.urlopen(req, timeout=TIMEOUT_SECONDS) as resp:
                if getattr(resp, "status", 200) != 200:
                    raise RuntimeError(f"HTTP状态码异常：{resp.status}")
                
                # 检查 Content-Length（如果有）
                content_length = resp.headers.get('Content-Length')
                if content_length is not None and int(content_length) < 1024:
                    raise RuntimeError(f"服务器返回文件过小 ({content_length} bytes)")

                with open(temp_path, "wb") as out:
                    downloaded = 0
                    while True:
                        chunk = resp.read(CHUNK_SIZE)
                        if not chunk:
                            break
                        out.write(chunk)
                        downloaded += len(chunk)

                # 检查实际下载大小
                if downloaded < 1024:
                    safe_remove(temp_path)
                    raise RuntimeError(f"下载文件过小 ({downloaded} bytes)")

            valid, error = is_valid_zip(temp_path)
            if not valid:
                safe_remove(temp_path)
                raise RuntimeError(f"ZIP校验失败：{error}")

            os.replace(temp_path, task.save_path)
            return "success", ""

        except urllib.error.HTTPError as e:
            safe_remove(temp_path)
            if e.code == 404:
                return "not_found", "404 Not Found"
            last_error = f"HTTP {e.code}: {e.reason}"
        except urllib.error.URLError as e:
            last_error = f"网络错误：{e.reason}"
        except TimeoutError:
            last_error = "连接或读取超时"
        except ConnectionError as e:
            last_error = f"连接错误：{e}"
        except Exception as e:
            last_error = str(e)

        safe_remove(temp_path)
        if attempt < MAX_RETRIES:
            wait_seconds = attempt * 3
            time.sleep(wait_seconds)

    safe_remove(temp_path)
    return "failed", last_error

# ============================================================
# 处理一个分组
# ============================================================

def process_group(symbol: str, data_type: str, info: dict) -> dict:
    start_date = get_effective_start_date(symbol, info)
    end_date = info["end_date"]

    print("\n" + "=" * 80)
    print(f"正在处理：{symbol} / {data_type}（月度文件）")
    print(f"日期范围：{start_date:%Y-%m} 至 {end_date:%Y-%m}")
    print("=" * 80)

    tasks, skipped, damaged = generate_group_tasks(symbol, data_type, info)
    print(f"已存在且有效：{skipped:,}")
    print(f"损坏需重新下载：{damaged:,}")
    print(f"本组需要下载：{len(tasks):,}")

    result = {
        "symbol": symbol,
        "data_type": data_type,
        "start_date": start_date,
        "end_date": end_date,
        "skipped": skipped,
        "damaged": damaged,
        "success": 0,
        "not_found": 0,
        "failed": 0,
        "not_found_files": [],
        "failed_files": [],
    }

    if not tasks:
        print("本组无需下载。")
        return result

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        future_map = {executor.submit(download_file, task): task for task in tasks}
        iterator = as_completed(future_map)
        if tqdm is not None:
            iterator = tqdm(iterator, total=len(tasks), desc=f"{symbol} {data_type}")

        for future in iterator:
            task = future_map[future]
            try:
                status, error = future.result()
            except Exception as e:
                status, error = "failed", f"线程异常：{e}"

            if status == "success":
                result["success"] += 1
            elif status == "not_found":
                result["not_found"] += 1
                result["not_found_files"].append((task.description, task.url, error))
            else:
                result["failed"] += 1
                result["failed_files"].append((task.description, task.url, error))

    print(f"\n本组结果：\n  成功：{result['success']:,}\n  404： {result['not_found']:,}\n  失败：{result['failed']:,}")
    return result

# ============================================================
# 保存报告
# ============================================================

def save_reports(all_results: list[dict]) -> None:
    not_found_path = os.path.join(ROOT_DIR, "404_files.txt")
    failed_path = os.path.join(ROOT_DIR, "failed_downloads.txt")

    not_found_rows = []
    failed_rows = []
    for r in all_results:
        not_found_rows.extend(r["not_found_files"])
        failed_rows.extend(r["failed_files"])

    if not_found_rows:
        with open(not_found_path, "w", encoding="utf-8") as f:
            f.write("symbol\tdata_type\tdate\terror\turl\n")
            for desc, url, err in not_found_rows:
                f.write(f"{desc}\t{err}\t{url}\n")
    else:
        safe_remove(not_found_path)

    if failed_rows:
        with open(failed_path, "w", encoding="utf-8") as f:
            f.write("symbol\tdata_type\tdate\terror\turl\n")
            for desc, url, err in failed_rows:
                f.write(f"{desc}\t{err}\t{url}\n")
    else:
        safe_remove(failed_path)

def save_summary_report(all_results: list[dict]) -> str:
    summary_path = os.path.join(ROOT_DIR, "download_summary.tsv")
    with open(summary_path, "w", encoding="utf-8") as f:
        f.write("symbol\tdata_type\tstart_date\tend_date\tskipped\tdamaged\tsuccess\tnot_found\tfailed\n")
        for r in all_results:
            f.write(f"{r['symbol']}\t{r['data_type']}\t{r['start_date']:%Y-%m}\t{r['end_date']:%Y-%m}\t"
                    f"{r['skipped']}\t{r['damaged']}\t{r['success']}\t{r['not_found']}\t{r['failed']}\n")
    return summary_path

# ============================================================
# 主程序
# ============================================================

def main() -> None:
    print("=" * 80)
    print("Binance ETHUSDT/SOLUSDT/BNBUSDT aggTrades 月度历史数据下载工具")
    print("=" * 80)

    print(f"币种数量：{len(SYMBOLS)}")
    print(f"数据类型：{', '.join(DATA_TYPES.keys())}")
    print(f"下载目录：{ROOT_DIR}")
    print(f"并发线程：{MAX_WORKERS}")
    print(f"重试次数：{MAX_RETRIES}")
    print(f"统一结束日期：{END_DATE:%Y-%m}")

    print_effective_date_table()
    print("\n" + "=" * 80)

    all_results = []
    total_groups = len(SYMBOLS) * len(DATA_TYPES)
    group_number = 0
    interrupted = False

    try:
        for symbol in SYMBOLS:
            for data_type, info in DATA_TYPES.items():
                group_number += 1
                print(f"\n总体分组进度：{group_number}/{total_groups}")
                result = process_group(symbol, data_type, info)
                all_results.append(result)
                save_reports(all_results)
                save_summary_report(all_results)

    except KeyboardInterrupt:
        interrupted = True
        print("\n\n⚠️ 用户手动中断程序。")
    except Exception as e:
        interrupted = True
        print(f"\n\n❌ 程序发生异常：{e}")
    finally:
        save_reports(all_results)
        summary_path = save_summary_report(all_results)

        total_skipped = sum(r["skipped"] for r in all_results)
        total_damaged = sum(r["damaged"] for r in all_results)
        total_success = sum(r["success"] for r in all_results)
        total_not_found = sum(r["not_found"] for r in all_results)
        total_failed = sum(r["failed"] for r in all_results)

        print("\n" + "=" * 80)
        if interrupted:
            print("程序已停止，已保存当前进度报告")
        else:
            print("全部下载处理完成")
        print("=" * 80)

        print(f"已存在并跳过：{total_skipped:,}")
        print(f"损坏后重新下载：{total_damaged:,}")
        print(f"成功下载：{total_success:,}")
        print(f"数据不存在404：{total_not_found:,}")
        print(f"真正下载失败：{total_failed:,}")

        print(f"\n数据目录：{ROOT_DIR}")
        print(f"汇总报告：{summary_path}")

        if total_not_found:
            print(f"404报告：{os.path.join(ROOT_DIR, '404_files.txt')}")
        if total_failed:
            print(f"失败报告：{os.path.join(ROOT_DIR, 'failed_downloads.txt')}")

        print("\n目录结构示例：")
        print("downloaded_data/")
        print("├── ETHUSDT/")
        print("│   └── aggTrades/")
        print("│       ├── ETHUSDT-aggTrades-2021-01.zip")
        print("│       └── ...")
        print("├── SOLUSDT/")
        print("│   └── aggTrades/")
        print("└── BNBUSDT/")
        print("    └── aggTrades/")

        print("\n本脚本下载的数据：")
        print("1. aggTrades（月度）：聚合成交数据，每月一个文件")
        print("2. 日期范围：2021-01 至 2026-05")
        print("3. 文件命名格式：{SYMBOL}-aggTrades-{YYYY-MM}.zip")
        print("4. 每个文件为 ZIP 压缩包，内含 CSV 文件")

        if PAUSE_WHEN_FINISHED:
            input("\n按 Enter 键退出...")

if __name__ == "__main__":
    main()