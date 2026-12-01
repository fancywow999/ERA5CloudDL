#!/usr/bin/env python3
"""
ERA5 逐小时气压层风场 (u, v) 云端自动下载并上传至 OneDrive 脚本。

设计要点：
1. 严格串行请求 CDS（并发数 = 1），避免触发 "Maximum number queued requests"。
2. 幂等/断点续传：每次运行先通过 rclone 检查 OneDrive 目标目录，跳过已存在且非空的文件。
3. 两级容错：
   - 单月失败自动重试（区分队列满/429、临时网络/服务故障、致命鉴权/协议错误）。
   - 软时间上限（默认 300 分钟）：在 GitHub Actions 6 小时硬超时前优雅退出，交由下一轮自动接力。
4. 保持 CDS 原始 NetCDF 格式，即下即传即删，不占云端磁盘空间。
"""

from __future__ import annotations

import argparse
import calendar
import json
import logging
import os
import random
import re
import subprocess
import sys
import tempfile
import time
import zipfile
from dataclasses import dataclass
from pathlib import Path

# 默认任务参数（2021-2025 年 4-9 月，925/850/700 hPa，21-34°N, 104-117°E）
DATASET_NAME = "reanalysis-era5-pressure-levels"
DEFAULT_YEARS = [2021, 2022, 2023, 2024, 2025]
DEFAULT_MONTHS = [4, 5, 6, 7, 8, 9]
PRESSURE_LEVELS = ["700", "850", "925"]
VARIABLES = ["u_component_of_wind", "v_component_of_wind"]
AREA_NWSE = [34, 104, 21, 117]  # [North, West, South, East]
FILENAME_TEMPLATE = "ERA5_uv_{year:04d}{month:02d}.nc"

DEFAULT_CDS_URL = "https://cds.climate.copernicus.eu/api"
DEFAULT_REMOTE_NAME = "onedrive"
DEFAULT_REMOTE_DIR = ""

# 完整性与重试控制
MIN_VALID_FILE_BYTES = 1 * 1024 * 1024  # 1 MB（正常单月文件约 25-50 MB）
MAX_RETRIES_PER_MONTH = 4
COOLDOWN_BETWEEN_REQUESTS_SEC = 10

# NetCDF / ZIP 魔数
HDF5_MAGIC = b"\x89HDF\r\n\x1a\n"
NETCDF3_MAGIC = b"CDF"
ZIP_MAGIC = b"PK\x03\x04"

# 安全校验正则
SAFE_REMOTE_NAME_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
SAFE_REMOTE_DIR_RE = re.compile(r"^/[A-Za-z0-9_./-]{1,256}$")


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("era5_cloud_dl")


class FatalCDSError(RuntimeError):
    """致命错误（如 Token 无效、未勾选许可协议），不应继续盲目重试。"""


class QueueLimitError(RuntimeError):
    """CDS 排队数达上限或 429 限流，应等待较长时间后再重试。"""


@dataclass
class RunStats:
    total_targets: int = 0
    skipped_existing: int = 0
    succeeded: int = 0
    failed: list[str] | None = None
    deferred: list[str] | None = None

    def __post_init__(self) -> None:
        if self.failed is None:
            self.failed = []
        if self.deferred is None:
            self.deferred = []


def parse_int_list(raw: str, min_val: int, max_val: int, name: str) -> list[int]:
    """将逗号分隔的整数列表解析并严格校验范围。"""
    values: list[int] = []
    for token in raw.split(","):
        token = token.strip()
        if not token:
            continue
        if not token.isdigit():
            raise ValueError(f"{name} 包含非法字符: {token!r}")
        num = int(token)
        if not (min_val <= num <= max_val):
            raise ValueError(f"{name} 超出允许范围 [{min_val}, {max_val}]: {num}")
        if num not in values:
            values.append(num)
    if not values:
        raise ValueError(f"{name} 不能为空")
    return sorted(values)


def validate_remote_target(remote_name: str, remote_dir: str) -> tuple[str, str]:
    """校验 rclone remote 名称与目标路径，防止路径穿越或参数注入。"""
    if not SAFE_REMOTE_NAME_RE.match(remote_name):
        raise ValueError(f"非法的 rclone remote 名称: {remote_name!r}")

    normalized_dir = "/" + remote_dir.strip().strip("/")
    if not SAFE_REMOTE_DIR_RE.match(normalized_dir) or ".." in normalized_dir.split("/"):
        raise ValueError(f"非法的 OneDrive 目标目录: {remote_dir!r}")

    return remote_name, normalized_dir


def build_rclone_cmd(rclone_config: str | None, *args: str) -> list[str]:
    """构造安全的 rclone 参数列表（不经过 shell）。"""
    cmd = ["rclone"]
    if rclone_config:
        cmd.extend(["--config", rclone_config])
    cmd.extend(args)
    return cmd


def list_remote_files(
    remote_name: str, remote_dir: str, rclone_config: str | None
) -> dict[str, int]:
    """
    查询 OneDrive 目标目录下已有文件及其字节大小。
    若目标目录尚未创建，返回空字典（上传时 rclone 会自动创建目录）。
    """
    remote_spec = f"{remote_name}:{remote_dir}"
    cmd = build_rclone_cmd(rclone_config, "lsjson", "--files-only", remote_spec)
    result = subprocess.run(cmd, capture_output=True, text=True, check=False)

    if result.returncode != 0:
        stderr_lower = result.stderr.lower()
        if "directory not found" in stderr_lower or "not found" in stderr_lower:
            logger.info("远端目录 %s 尚不存在，将在首次上传时自动创建。", remote_spec)
            return {}
        raise RuntimeError(
            f"无法列出 OneDrive 目录 {remote_spec} (exit={result.returncode}): "
            f"{result.stderr.strip()}"
        )

    items = json.loads(result.stdout or "[]")
    return {
        str(item["Name"]): int(item.get("Size", 0))
        for item in items
        if isinstance(item, dict) and "Name" in item
    }


def upload_and_verify(
    local_file: Path,
    remote_name: str,
    remote_dir: str,
    remote_filename: str,
    rclone_config: str | None,
) -> None:
    """将本地文件上传至 OneDrive，并校验远端文件大小一致。"""
    local_size = local_file.stat().st_size
    remote_file_spec = f"{remote_name}:{remote_dir}/{remote_filename}"

    cmd = build_rclone_cmd(
        rclone_config,
        "copyto",
        str(local_file),
        remote_file_spec,
        "--retries",
        "5",
        "--retries-sleep",
        "15s",
        "--low-level-retries",
        "10",
        "--stats-one-line",
        "--stats",
        "30s",
    )
    logger.info("开始上传至 OneDrive: %s (%.2f MB)", remote_file_spec, local_size / 1e6)
    result = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if result.returncode != 0:
        raise RuntimeError(
            f"rclone 上传失败 (exit={result.returncode}): {result.stderr.strip()}"
        )

    # 上传后通过目录列表复核远端文件大小，避免不同 rclone 版本对单文件 lsjson 的差异
    remote_files = list_remote_files(remote_name, remote_dir, rclone_config)
    remote_size = remote_files.get(remote_filename, -1)
    if remote_size != local_size:
        raise RuntimeError(
            f"远端文件大小校验不一致: local={local_size}, remote={remote_size}"
        )
    logger.info("上传并校验完成: %s", remote_file_spec)


def verify_or_unwrap_netcdf(downloaded_path: Path, work_dir: Path, final_name: str) -> Path:
    """
    校验下载文件是否为有效的 NetCDF（保持 CDS 原始格式不修改内容）。
    若 CDS 偶发返回包含单个 .nc 的 ZIP 压缩包，则安全解包出该 .nc 文件。
    """
    work_dir_resolved = work_dir.resolve()
    target_path = (work_dir_resolved / os.path.basename(final_name)).resolve()
    if not str(target_path).startswith(str(work_dir_resolved) + os.sep):
        raise ValueError("目标文件路径超出工作目录范围")

    with downloaded_path.open("rb") as f:
        header = f.read(8)

    if header.startswith(HDF5_MAGIC) or header.startswith(NETCDF3_MAGIC):
        if downloaded_path.stat().st_size < MIN_VALID_FILE_BYTES:
            raise RuntimeError(
                f"下载的 NetCDF 文件异常偏小: {downloaded_path.stat().st_size} bytes"
            )
        if downloaded_path.resolve() != target_path:
            downloaded_path.replace(target_path)
        return target_path

    if header.startswith(ZIP_MAGIC):
        logger.warning("检测到 CDS 返回了 ZIP 封装文件，正在安全提取其中的 .nc 文件...")
        with zipfile.ZipFile(downloaded_path, "r") as zf:
            nc_members = [
                info
                for info in zf.infolist()
                if not info.is_dir() and info.filename.lower().endswith(".nc")
            ]
            if len(nc_members) != 1:
                raise RuntimeError(
                    f"ZIP 中期望恰好包含 1 个 .nc 文件，实际找到 {len(nc_members)} 个"
                )
            member = nc_members[0]
            # 防止 Zip Slip 路径穿越，仅读取字节并写入受控目标路径
            if ".." in Path(member.filename).parts or Path(member.filename).is_absolute():
                raise RuntimeError(f"检测到非法 ZIP 条目路径: {member.filename!r}")
            with zf.open(member, "r") as src, target_path.open("wb") as dst:
                while True:
                    chunk = src.read(1024 * 1024)
                    if not chunk:
                        break
                    dst.write(chunk)

        downloaded_path.unlink(missing_ok=True)
        with target_path.open("rb") as f:
            unpacked_header = f.read(8)
        if not (unpacked_header.startswith(HDF5_MAGIC) or unpacked_header.startswith(NETCDF3_MAGIC)):
            raise RuntimeError("ZIP 解包后的文件不是有效的 NetCDF 格式")
        if target_path.stat().st_size < MIN_VALID_FILE_BYTES:
            raise RuntimeError(
                f"解包后的 NetCDF 文件异常偏小: {target_path.stat().st_size} bytes"
            )
        return target_path

    raise RuntimeError(f"下载文件格式异常，既非 NetCDF 也非 ZIP (magic={header!r})")


def classify_error(exc: Exception) -> str:
    """将异常分类，决定重试策略：fatal / queue_limit / transient。"""
    msg = str(exc).lower()

    fatal_keywords = [
        "401",
        "403",
        "unauthorized",
        "required licences not accepted",
        "licence",
        "license",
        "authentication failed",
        "invalid api key",
    ]
    if any(k in msg for k in fatal_keywords):
        return "fatal"

    queue_keywords = [
        "maximum number queued requests",
        "too many requests",
        "429",
        "queue limit",
        "rate limit",
    ]
    if any(k in msg for k in queue_keywords):
        return "queue_limit"

    return "transient"


def build_cds_request(year: int, month: int) -> dict[str, object]:
    """构造单月 ERA5 逐小时气压层风场请求参数。"""
    days_in_month = calendar.monthrange(year, month)[1]
    return {
        "product_type": ["reanalysis"],
        "variable": VARIABLES,
        "year": [f"{year:04d}"],
        "month": [f"{month:02d}"],
        "day": [f"{d:02d}" for d in range(1, days_in_month + 1)],
        "time": [f"{h:02d}:00" for h in range(24)],
        "pressure_level": PRESSURE_LEVELS,
        "data_format": "netcdf",
        "download_format": "unarchived",
        "area": AREA_NWSE,
    }


def download_month_with_retry(
    cds_client: object,
    year: int,
    month: int,
    filename: str,
    remote_name: str,
    remote_dir: str,
    rclone_config: str | None,
) -> None:
    """对单个月份执行下载、校验、上传、清理，内置分类退避重试。"""
    request_payload = build_cds_request(year, month)

    for attempt in range(1, MAX_RETRIES_PER_MONTH + 1):
        try:
            with tempfile.TemporaryDirectory(prefix=f"era5_{year:04d}{month:02d}_") as tmp:
                work_dir = Path(tmp)
                raw_download_path = work_dir / f"raw_{filename}"

                logger.info(
                    "[%04d-%02d] 第 %d/%d 次尝试向 CDS 提交请求...",
                    year,
                    month,
                    attempt,
                    MAX_RETRIES_PER_MONTH,
                )
                start_t = time.monotonic()
                cds_client.retrieve(DATASET_NAME, request_payload, str(raw_download_path))
                dl_elapsed = time.monotonic() - start_t
                logger.info(
                    "[%04d-%02d] CDS 下载完成，耗时 %.1f 秒",
                    year,
                    month,
                    dl_elapsed,
                )

                valid_nc_path = verify_or_unwrap_netcdf(raw_download_path, work_dir, filename)
                upload_and_verify(
                    local_file=valid_nc_path,
                    remote_name=remote_name,
                    remote_dir=remote_dir,
                    remote_filename=filename,
                    rclone_config=rclone_config,
                )
            return

        except Exception as exc:  # noqa: BLE001
            category = classify_error(exc)
            if category == "fatal":
                raise FatalCDSError(
                    "检测到 CDS 认证或协议错误（请检查 CDS_API_KEY 是否正确，"
                    "以及是否已在 CDS 网页端勾选同意 ERA5 pressure levels 数据许可协议）: "
                    f"{exc}"
                ) from exc

            if attempt >= MAX_RETRIES_PER_MONTH:
                raise RuntimeError(
                    f"[{year:04d}-{month:02d}] 连续 {MAX_RETRIES_PER_MONTH} 次尝试均失败: {exc}"
                ) from exc

            if category == "queue_limit":
                # 队列满 / 429：采用较长退避（2min -> 4min -> 8min + 随机抖动）
                wait_sec = (120 * (2 ** (attempt - 1))) + random.randint(5, 25)
                logger.warning(
                    "[%04d-%02d] 触发 CDS 排队/限流限制，等待 %d 秒后重试 (%d/%d): %s",
                    year,
                    month,
                    wait_sec,
                    attempt,
                    MAX_RETRIES_PER_MONTH,
                    exc,
                )
            else:
                # 临时网络/服务波动：指数退避（30s -> 90s -> 270s + 随机抖动）
                wait_sec = (30 * (3 ** (attempt - 1))) + random.randint(3, 15)
                logger.warning(
                    "[%04d-%02d] 出现临时错误，等待 %d 秒后重试 (%d/%d): %s",
                    year,
                    month,
                    wait_sec,
                    attempt,
                    MAX_RETRIES_PER_MONTH,
                    exc,
                )
            time.sleep(wait_sec)


def write_github_output(key: str, value: str) -> None:
    """如果在 GitHub Actions 中运行，写入 step output 供后续步骤读取。"""
    output_path = os.environ.get("GITHUB_OUTPUT")
    if not output_path:
        return
    with open(output_path, "a", encoding="utf-8") as fh:
        fh.write(f"{key}={value}\n")


def write_github_summary(stats: RunStats, remote_spec: str) -> None:
    """如果在 GitHub Actions 中运行，输出清晰的 Markdown 进度汇总。"""
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not summary_path:
        return

    completed = stats.skipped_existing + stats.succeeded
    lines = [
        "## ERA5 逐月风场下载进度汇总",
        "",
        f"- **OneDrive 目标路径**：`{remote_spec}`",
        f"- **总进度**：**{completed} / {stats.total_targets}** 个文件已就绪",
        f"- **本次跳过（已存在）**：{stats.skipped_existing}",
        f"- **本次新下载并上传**：{stats.succeeded}",
        f"- **本次因时间上限顺延至下轮**：{len(stats.deferred)}",
        f"- **本次失败（待下轮重试）**：{len(stats.failed)}",
        "",
    ]
    if completed == stats.total_targets:
        lines.append(
            "> **全部目标文件已下载并校验完成！** 若为完整任务（2021–2025 年 4–9 月），工作流将在下一步自动关闭定时巡检。"
        )
    if stats.failed:
        lines.append("### 本次失败文件")
        for f in stats.failed:
            lines.append(f"- `{f}`")
    if stats.deferred:
        lines.append("### 顺延至下轮的文件")
        for f in stats.deferred:
            lines.append(f"- `{f}`")

    with open(summary_path, "a", encoding="utf-8") as fh:
        fh.write("\n".join(lines) + "\n")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="串行下载 ERA5 气压层逐小时 u/v 风场并自动上传至 OneDrive"
    )
    parser.add_argument(
        "--years",
        default=",".join(str(y) for y in DEFAULT_YEARS),
        help="逗号分隔年份，默认 2021,2022,2023,2024,2025",
    )
    parser.add_argument(
        "--months",
        default=",".join(str(m) for m in DEFAULT_MONTHS),
        help="逗号分隔月份，默认 4,5,6,7,8,9",
    )
    parser.add_argument(
        "--remote-name",
        default=DEFAULT_REMOTE_NAME,
        help="rclone 配置中的 remote 名称，默认 onedrive",
    )
    parser.add_argument(
        "--remote-dir",
        default=os.environ.get("ONEDRIVE_TARGET_DIR", DEFAULT_REMOTE_DIR),
        help="OneDrive 目标文件夹路径（建议通过环境变量 ONEDRIVE_TARGET_DIR 传入）",
    )
    parser.add_argument(
        "--rclone-config",
        default=os.environ.get("RCLONE_CONFIG"),
        help="rclone.conf 文件路径（可选，默认读取 RCLONE_CONFIG 环境变量或默认位置）",
    )
    parser.add_argument(
        "--max-run-minutes",
        type=int,
        default=300,
        help="单次运行软时间上限（分钟），默认 300（留出 1 小时缓冲避免触发 6 小时硬超时）",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="仅检查 OneDrive 已有文件并列出待下载清单，不实际请求 CDS",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    years = parse_int_list(args.years, 1940, 2030, "years")
    months = parse_int_list(args.months, 1, 12, "months")
    if not args.remote_dir:
        raise ValueError("必须通过 --remote-dir 或环境变量 ONEDRIVE_TARGET_DIR 指定 OneDrive 目标目录")
    remote_name, remote_dir = validate_remote_target(args.remote_name, args.remote_dir)

    if args.max_run_minutes < 10 or args.max_run_minutes > 340:
        raise ValueError("--max-run-minutes 必须在 10 到 340 之间")

    targets = [(y, m, FILENAME_TEMPLATE.format(year=y, month=m)) for y in years for m in months]
    stats = RunStats(total_targets=len(targets))
    remote_spec = f"{remote_name}:{remote_dir}"

    logger.info("目标总数: %d 个逐月文件 -> %s", len(targets), remote_spec)
    existing_files = list_remote_files(remote_name, remote_dir, args.rclone_config)
    logger.info("OneDrive 目标目录当前已有 %d 个文件", len(existing_files))

    pending: list[tuple[int, int, str]] = []
    for year, month, filename in targets:
        size = existing_files.get(filename, 0)
        if size >= MIN_VALID_FILE_BYTES:
            stats.skipped_existing += 1
        else:
            if filename in existing_files:
                logger.warning(
                    "远端文件 %s 体积异常偏小 (%d bytes)，将重新下载覆盖",
                    filename,
                    size,
                )
            pending.append((year, month, filename))

    logger.info(
        "检查完成：已就绪 %d 个，待下载 %d 个",
        stats.skipped_existing,
        len(pending),
    )

    is_full_scope = years == DEFAULT_YEARS and months == DEFAULT_MONTHS

    if not pending:
        logger.info("所有目标文件均已存在于 OneDrive，无需下载！")
        write_github_output("all_done", "true" if (is_full_scope and not args.dry_run) else "false")
        write_github_summary(stats, remote_spec)
        return 0

    if args.dry_run:
        logger.info("[DRY-RUN] 以下 %d 个文件待下载：", len(pending))
        for _, _, fname in pending:
            logger.info("  - %s", fname)
        write_github_output("all_done", "false")
        write_github_summary(stats, remote_spec)
        return 0

    cds_key = os.environ.get("CDSAPI_KEY", "").strip()
    cds_url = os.environ.get("CDSAPI_URL", DEFAULT_CDS_URL).strip()
    if not cds_key:
        logger.error("未设置环境变量 CDSAPI_KEY，请在 GitHub Secrets 中配置 CDS_API_KEY。")
        return 1

    import cdsapi  # 延迟导入，确保 --dry-run 即使在无 cdsapi 环境也能做基础检查

    # 显式传入 url/key，避免把密钥落盘到 ~/.cdsapirc
    cds_client = cdsapi.Client(url=cds_url, key=cds_key, quiet=False)

    run_start = time.monotonic()
    max_run_sec = args.max_run_minutes * 60

    for idx, (year, month, filename) in enumerate(pending):
        elapsed = time.monotonic() - run_start
        if elapsed >= max_run_sec:
            remaining = [fname for _, _, fname in pending[idx:]]
            stats.deferred.extend(remaining)
            logger.info(
                "已运行 %.1f 分钟，达到软时间上限 (%d 分钟)。优雅停止，剩余 %d 个文件留待下一轮自动接力。",
                elapsed / 60.0,
                args.max_run_minutes,
                len(remaining),
            )
            break

        try:
            download_month_with_retry(
                cds_client=cds_client,
                year=year,
                month=month,
                filename=filename,
                remote_name=remote_name,
                remote_dir=remote_dir,
                rclone_config=args.rclone_config,
            )
            stats.succeeded += 1
        except FatalCDSError as exc:
            logger.error("%s", exc)
            stats.failed.append(filename)
            write_github_summary(stats, remote_spec)
            return 1
        except Exception as exc:  # noqa: BLE001
            logger.error("处理 %s 失败，继续处理后续月份: %s", filename, exc)
            stats.failed.append(filename)

        # 每次请求结束后稍作缓冲，让 CDS 释放当前排队槽位后再发下一个请求
        if idx < len(pending) - 1:
            time.sleep(COOLDOWN_BETWEEN_REQUESTS_SEC)

    all_done = (
        is_full_scope
        and not stats.failed
        and not stats.deferred
        and (stats.skipped_existing + stats.succeeded) == stats.total_targets
    )
    write_github_output("all_done", "true" if all_done else "false")
    write_github_summary(stats, remote_spec)
    logger.info(
        "本轮运行结束：跳过 %d | 新完成 %d | 顺延 %d | 失败 %d",
        stats.skipped_existing,
        stats.succeeded,
        len(stats.deferred),
        len(stats.failed),
    )

    # 若有失败文件，返回非零码以便 GitHub 界面醒目标记（定时任务仍会在下轮自动重试）
    return 1 if stats.failed else 0


if __name__ == "__main__":
    sys.exit(main())
