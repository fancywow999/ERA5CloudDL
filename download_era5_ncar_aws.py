#!/usr/bin/env python3
"""
基于 AWS Open Data 公开托管的 NSF NCAR ERA5 (https://nsf-ncar-era5.s3.amazonaws.com)
多进程高速拉取真正逐小时（24 步/天）、0.25°×0.25° 气压层多变量资料（支持 u, v, z, t, q, w, r, d, vo），
对齐新版 CDS NetCDF 维度规范（valid_time, pressure_level, latitude, longitude），
按月写出标准 NetCDF4（如 ERA5_uvz_YYYYMM.nc）并自动上传至 OneDrive。

性能优化设计：
1. 使用 ProcessPoolExecutor（多进程而非多线程），彻底绕开 libhdf5/h5py 进程级全局 C 锁。
2. 每个子进程用 curl 将单日 NetCDF4 (~1.57 GB) 流式下载到独立临时目录，
   本地 SSD 毫秒级切片提取目标气压层 × 目标区域，
   随后立即删除原始 1.57 GB 临时文件（4 进程峰值临时盘占约 6.3 GB，安全可控）。
3. 幂等/断点续传：每次运行通过 rclone 检查 OneDrive，自动跳过已存在且有效的文件。
"""

from __future__ import annotations

import argparse
import calendar
import json
import logging
import multiprocessing
import os
import random
import re
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path

import numpy as np

# 默认任务参数
DEFAULT_YEARS = [2021, 2022, 2023, 2024, 2025]
DEFAULT_MONTHS = [4, 5, 6, 7, 8, 9]
DEFAULT_LEVELS_HPA = [925, 900, 875, 850, 825, 800, 775, 750, 700]
DEFAULT_VARS = ["u", "v", "z"]
DEFAULT_AREA_NWSE = (34.0, 104.0, 21.0, 117.0)  # (North, West, South, East)
DEFAULT_FILE_PREFIX = "ERA5_uvz"

NCAR_HTTPS_BASE = "https://nsf-ncar-era5.s3.amazonaws.com/e5.oper.an.pl"

# 严格白名单：气压层变量 -> NCAR S3 文件代码、网格后缀与文件内候选变量名
VAR_CATALOG: dict[str, dict[str, object]] = {
    "u": {"code": "128_131_u", "grid": "ll025uv", "candidates": ["U", "u", "u_component_of_wind"]},
    "v": {"code": "128_132_v", "grid": "ll025uv", "candidates": ["V", "v", "v_component_of_wind"]},
    "z": {"code": "128_129_z", "grid": "ll025sc", "candidates": ["Z", "z", "geopotential"]},
    "t": {"code": "128_130_t", "grid": "ll025sc", "candidates": ["T", "t", "temperature"]},
    "q": {"code": "128_133_q", "grid": "ll025sc", "candidates": ["Q", "q", "specific_humidity"]},
    "w": {"code": "128_135_w", "grid": "ll025sc", "candidates": ["W", "w", "vertical_velocity"]},
    "r": {"code": "128_157_r", "grid": "ll025sc", "candidates": ["R", "r", "relative_humidity"]},
    "d": {"code": "128_155_d", "grid": "ll025sc", "candidates": ["D", "d", "divergence"]},
    "vo": {"code": "128_138_vo", "grid": "ll025sc", "candidates": ["VO", "vo", "vorticity"]},
}

DEFAULT_REMOTE_NAME = "onedrive"
DEFAULT_REMOTE_DIR = ""

MIN_VALID_FILE_BYTES = 1 * 1024 * 1024  # 1 MB
MAX_RETRIES_PER_DAY = 3
DEFAULT_WORKERS = 4
HDF5_MAGIC = b"\x89HDF\r\n\x1a\n"

SAFE_REMOTE_NAME_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
SAFE_REMOTE_DIR_RE = re.compile(r"^/[A-Za-z0-9_./-]{1,256}$")
SAFE_FILE_PREFIX_RE = re.compile(r"^[A-Za-z0-9_-]{1,48}$")


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("era5_ncar_aws")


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


def parse_int_list(raw: str, min_val: int, max_val: int, name: str, reverse: bool = False) -> list[int]:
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
    return sorted(values, reverse=reverse)


def parse_var_list(raw: str) -> list[str]:
    """解析并校验气压层变量白名单。"""
    selected: list[str] = []
    for token in raw.split(","):
        v = token.strip().lower()
        if not v:
            continue
        if v not in VAR_CATALOG:
            raise ValueError(f"不支持的变量 {v!r}，可选: {sorted(VAR_CATALOG)}")
        if v not in selected:
            selected.append(v)
    if not selected:
        raise ValueError("vars 不能为空")
    return selected


def parse_area(raw: str) -> tuple[float, float, float, float]:
    """解析 N,W,S,E 经纬度范围（当前支持东经 0~180°E 区域）。"""
    parts = [p.strip() for p in raw.split(",") if p.strip()]
    if len(parts) != 4:
        raise ValueError(f"area 必须为 N,W,S,E 四个数字，收到: {raw!r}")
    north, west, south, east = (float(x) for x in parts)
    if not (-90.0 <= south < north <= 90.0):
        raise ValueError(f"纬度范围非法: south={south}, north={north}")
    if not (0.0 <= west < east <= 360.0):
        raise ValueError(f"经度范围非法（NCAR 原始为 0~360°）: west={west}, east={east}")
    return north, west, south, east


def validate_remote_target(remote_name: str, remote_dir: str) -> tuple[str, str]:
    """校验 rclone remote 名称与目标路径，防止路径穿越或参数注入。"""
    if not SAFE_REMOTE_NAME_RE.match(remote_name):
        raise ValueError(f"非法的 rclone remote 名称: {remote_name!r}")

    normalized_dir = "/" + remote_dir.strip().strip("/")
    if not SAFE_REMOTE_DIR_RE.match(normalized_dir) or ".." in normalized_dir.split("/"):
        raise ValueError("非法的 OneDrive 目标目录")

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
    """查询 OneDrive 目标目录下已有文件及其字节大小（不打印敏感路径）。"""
    remote_spec = f"{remote_name}:{remote_dir}"
    cmd = build_rclone_cmd(rclone_config, "lsjson", "--files-only", remote_spec)
    result = subprocess.run(cmd, capture_output=True, text=True, check=False)

    if result.returncode != 0:
        stderr_lower = result.stderr.lower()
        if "directory not found" in stderr_lower or "not found" in stderr_lower:
            logger.info("远端目标目录尚不存在，将在首次上传时自动创建。")
            return {}
        raise RuntimeError(f"无法列出 OneDrive 目标目录 (exit={result.returncode})")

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
    """将本地 NetCDF4 文件上传至 OneDrive，并复核远端文件大小一致。"""
    local_size = local_file.stat().st_size
    if local_size < MIN_VALID_FILE_BYTES:
        raise RuntimeError(f"待上传文件异常偏小: {local_size} bytes")

    with local_file.open("rb") as fh:
        if not fh.read(8).startswith(HDF5_MAGIC):
            raise RuntimeError(f"待上传文件不是有效的 NetCDF4/HDF5 格式: {local_file.name}")

    remote_file_spec = f"{remote_name}:{remote_dir}/{remote_filename}"
    cmd = build_rclone_cmd(
        rclone_config,
        "copyto",
        str(local_file),
        remote_file_spec,
        "--retries",
        "5",
        "--retries-sleep",
        "10s",
        "--low-level-retries",
        "10",
        "--stats-one-line",
        "--stats",
        "30s",
    )
    logger.info("上传至 OneDrive: %s (%.2f MB)", remote_filename, local_size / 1e6)
    result = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if result.returncode != 0:
        raise RuntimeError(f"rclone 上传 {remote_filename} 失败 (exit={result.returncode})")

    remote_files = list_remote_files(remote_name, remote_dir, rclone_config)
    remote_size = remote_files.get(remote_filename, -1)
    if remote_size != local_size:
        raise RuntimeError(
            f"远端文件大小校验不一致: local={local_size}, remote={remote_size}"
        )
    logger.info("上传并校验完成: %s", remote_filename)


def ncar_daily_https_url(year: int, month: int, day: int, out_var_name: str) -> str:
    """构造严格校验后的 NCAR ERA5 AWS S3 逐日 HTTPS 下载地址。"""
    meta = VAR_CATALOG[out_var_name]
    ym = f"{year:04d}{month:02d}"
    ymd = f"{year:04d}{month:02d}{day:02d}"
    return f"{NCAR_HTTPS_BASE}/{ym}/e5.oper.an.pl.{meta['code']}.{meta['grid']}.{ymd}00_{ymd}23.nc"


def find_first_present(candidates: list[str], available: set[str], label: str) -> str:
    for name in candidates:
        if name in available:
            return name
    raise KeyError(
        f"未找到 {label}（候选: {candidates}，实际: {sorted(available)}）"
    )


def make_coord_slice(coord_values: np.ndarray, vmin: float, vmax: float) -> slice:
    if float(coord_values[0]) > float(coord_values[-1]):
        return slice(vmax, vmin)
    return slice(vmin, vmax)


def download_and_slice_one_file(
    year: int,
    month: int,
    day: int,
    out_var_name: str,
    target_levels: list[int],
    area_nwse: tuple[float, float, float, float],
) -> tuple[str, int, object, float, float]:
    """
    独立子进程任务：
    1. 使用 curl 将单日 NCAR NetCDF4 (~1.57 GB) 高速流式下载到独立临时目录；
    2. 在本地 SSD 用 h5netcdf 毫秒级切片提取目标气压层 × 目标区域；
    3. 退出 with 块立即删除原始 1.57 GB 临时文件，仅返回内存中的切片 DataArray。
    """
    import xarray as xr

    north, west, south, east = area_nwse
    url = ncar_daily_https_url(year, month, day, out_var_name)
    var_candidates = list(VAR_CATALOG[out_var_name]["candidates"])  # type: ignore[arg-type]

    for attempt in range(1, MAX_RETRIES_PER_DAY + 1):
        try:
            with tempfile.TemporaryDirectory(
                prefix=f"ncar_{out_var_name}_{year:04d}{month:02d}{day:02d}_"
            ) as tmp:
                work_dir = Path(tmp).resolve()
                local_raw = (work_dir / "daily.nc").resolve()
                if not str(local_raw).startswith(str(work_dir) + os.sep):
                    raise ValueError("临时文件路径越界")

                t_dl0 = time.monotonic()
                curl_cmd = [
                    "curl",
                    "-fsSL",
                    "--connect-timeout",
                    "20",
                    "--max-time",
                    "300",
                    "--retry",
                    "3",
                    "--retry-delay",
                    "5",
                    "-o",
                    str(local_raw),
                    url,
                ]
                res = subprocess.run(curl_cmd, capture_output=True, text=True, check=False)
                if res.returncode != 0:
                    raise RuntimeError(
                        f"curl 下载失败 (exit={res.returncode}): {res.stderr.strip()}"
                    )
                dl_sec = time.monotonic() - t_dl0

                t_sl0 = time.monotonic()
                with xr.open_dataset(local_raw, engine="h5netcdf") as ds:
                    dims_coords = set(ds.dims) | set(ds.coords)
                    data_vars = set(ds.data_vars)

                    lvl_dim = find_first_present(
                        ["level", "pressure_level", "isobaricInhPa"], dims_coords, "气压层维度"
                    )
                    lat_dim = find_first_present(["latitude", "lat"], dims_coords, "纬度维度")
                    lon_dim = find_first_present(["longitude", "lon"], dims_coords, "经度维度")
                    var_name = find_first_present(var_candidates, data_vars, f"变量 {out_var_name}")

                    target_set = set(target_levels)
                    ds_levels = ds[lvl_dim].values
                    selected_levels = [
                        lv for lv in ds_levels if int(round(float(lv))) in target_set
                    ]
                    if len(selected_levels) != len(target_set):
                        raise RuntimeError(
                            f"{url} 气压层不完整: 期望 {sorted(target_set)}, 找到 {selected_levels}"
                        )

                    lat_slice = make_coord_slice(ds[lat_dim].values, south, north)
                    lon_slice = make_coord_slice(ds[lon_dim].values, west, east)

                    da = (
                        ds[var_name]
                        .sel(
                            {
                                lvl_dim: selected_levels,
                                lat_dim: lat_slice,
                                lon_dim: lon_slice,
                            }
                        )
                        .load()
                    )
                    da.name = out_var_name
                sl_sec = time.monotonic() - t_sl0
                return out_var_name, day, da, dl_sec, sl_sec

        except Exception as exc:  # noqa: BLE001
            if attempt >= MAX_RETRIES_PER_DAY:
                raise RuntimeError(
                    f"[{year:04d}-{month:02d}-{day:02d} {out_var_name}] 连续失败: {exc}"
                ) from exc
            wait_sec = 5 * attempt + random.randint(1, 5)
            time.sleep(wait_sec)

    raise RuntimeError(f"无法获取 {url}")


def standardize_to_new_cds(
    month_ds: object,
    year: int,
    month: int,
    var_names: list[str],
    target_levels: list[int],
    area_nwse: tuple[float, float, float, float],
) -> object:
    """
    统一对齐新版 CDS NetCDF 的维度与坐标规范：
    - 维度顺序：(valid_time, pressure_level, latitude, longitude)
    - 坐标排序：pressure_level 降序，latitude 降序，longitude 升序
    - 清理 NCAR 附加坐标（如 utc_date）
    """
    dims = set(month_ds.dims)
    t_dim = find_first_present(["time", "valid_time"], dims, "时间维度")
    lvl_dim = find_first_present(["pressure_level", "level", "isobaricInhPa"], dims, "气压层维度")
    lat_dim = find_first_present(["latitude", "lat"], dims, "纬度维度")
    lon_dim = find_first_present(["longitude", "lon"], dims, "经度维度")

    rename_map: dict[str, str] = {}
    if t_dim != "valid_time":
        rename_map[t_dim] = "valid_time"
    if lvl_dim != "pressure_level":
        rename_map[lvl_dim] = "pressure_level"
    if lat_dim != "latitude":
        rename_map[lat_dim] = "latitude"
    if lon_dim != "longitude":
        rename_map[lon_dim] = "longitude"
    if rename_map:
        month_ds = month_ds.rename(rename_map)

    keep_coords = {"valid_time", "pressure_level", "latitude", "longitude"}
    extra_coords = [c for c in month_ds.coords if c not in keep_coords]
    if extra_coords:
        month_ds = month_ds.drop_vars(extra_coords)

    month_ds = month_ds.sortby("pressure_level", ascending=False)
    month_ds = month_ds.sortby("latitude", ascending=False)
    month_ds = month_ds.sortby("longitude", ascending=True)
    month_ds = month_ds.transpose("valid_time", "pressure_level", "latitude", "longitude")

    north, west, south, east = area_nwse
    month_ds.attrs.update(
        {
            "title": f"ERA5 hourly pressure-level {','.join(var_names)} ({year:04d}-{month:02d})",
            "source": "NSF NCAR Research Data Archive ERA5 on AWS Open Data (s3://nsf-ncar-era5)",
            "area": f"{south:g}-{north:g}N, {west:g}-{east:g}E",
            "pressure_levels_hPa": ", ".join(str(lv) for lv in sorted(target_levels, reverse=True)),
            "conventions_note": (
                "Standardized to new CDS ERA5 NetCDF schema "
                "(valid_time, pressure_level, latitude, longitude); "
                "z is native ERA5 geopotential (m**2 s**-2, divide by 9.80665 for gpm)"
            ),
        }
    )
    return month_ds


def process_month(
    year: int,
    month: int,
    filename: str,
    var_names: list[str],
    target_levels: list[int],
    area_nwse: tuple[float, float, float, float],
    remote_name: str,
    remote_dir: str,
    rclone_config: str | None,
    workers: int,
) -> None:
    """多进程并行下载并本地切片某月全部逐日文件，拼接为完整逐月 NetCDF4 并上传校验。"""
    import xarray as xr

    days_in_month = calendar.monthrange(year, month)[1]
    expected_steps = days_in_month * 24

    t0 = time.monotonic()
    total_cnt = days_in_month * len(var_names)
    logger.info(
        "[%04d-%02d] 启动 %d 进程并发拉取 %d 天 × %d 变量 (%s) × %d 层（共 %d 个日文件）...",
        year,
        month,
        workers,
        days_in_month,
        len(var_names),
        ",".join(var_names),
        len(target_levels),
        total_cnt,
    )

    daily_by_var: dict[str, dict[int, object]] = {v: {} for v in var_names}
    dl_times: list[float] = []
    sl_times: list[float] = []

    mp_ctx = multiprocessing.get_context("spawn")
    with ProcessPoolExecutor(max_workers=workers, mp_context=mp_ctx) as pool:
        futures = [
            pool.submit(
                download_and_slice_one_file,
                year,
                month,
                d,
                v,
                target_levels,
                area_nwse,
            )
            for d in range(1, days_in_month + 1)
            for v in var_names
        ]

        done_cnt = 0
        for fut in as_completed(futures):
            var_key, d_num, da, dl_sec, sl_sec = fut.result()
            dl_times.append(dl_sec)
            sl_times.append(sl_sec)
            daily_by_var[var_key][d_num] = da
            done_cnt += 1
            if done_cnt % 30 == 0 or done_cnt == total_cnt:
                logger.info(
                    "[%04d-%02d] 进度 %d/%d（单文件均值：下载 %.1fs，本地切片 %.1fs）",
                    year,
                    month,
                    done_cnt,
                    total_cnt,
                    sum(dl_times) / len(dl_times),
                    sum(sl_times) / len(sl_times),
                )

    ordered = [
        xr.Dataset({v: daily_by_var[v][d] for v in var_names})
        for d in range(1, days_in_month + 1)
    ]
    t_dim = find_first_present(["time", "valid_time"], set(ordered[0].dims), "时间维度")
    month_ds = xr.concat(ordered, dim=t_dim)

    actual_steps = month_ds.sizes[t_dim]
    if actual_steps != expected_steps:
        raise RuntimeError(
            f"{filename} 时间步数异常: 期望 {expected_steps}（逐小时），实际 {actual_steps}"
        )

    month_ds = standardize_to_new_cds(month_ds, year, month, var_names, target_levels, area_nwse)
    elapsed = time.monotonic() - t0
    logger.info(
        "[%04d-%02d] 拼接与标准化完成！总耗时 %.1f 秒，形状: %s，气压层: %s",
        year,
        month,
        elapsed,
        dict(month_ds.sizes),
        [int(x) for x in month_ds["pressure_level"].values],
    )

    with tempfile.TemporaryDirectory(prefix=f"era5_{year:04d}{month:02d}_") as tmp:
        work_dir = Path(tmp).resolve()
        local_nc = (work_dir / os.path.basename(filename)).resolve()
        if not str(local_nc).startswith(str(work_dir) + os.sep):
            raise ValueError("临时文件路径越界")

        encoding = {v: {"zlib": True, "complevel": 2} for v in var_names}
        month_ds.to_netcdf(local_nc, engine="netcdf4", encoding=encoding)
        upload_and_verify(
            local_file=local_nc,
            remote_name=remote_name,
            remote_dir=remote_dir,
            remote_filename=filename,
            rclone_config=rclone_config,
        )


def write_github_summary(stats: RunStats) -> None:
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not summary_path:
        return

    completed = stats.skipped_existing + stats.succeeded
    lines = [
        "## ERA5 逐小时气压层资料云端下载进度汇总（NSF NCAR AWS S3 多进程版）",
        "",
        f"- **本子任务进度**：**{completed} / {stats.total_targets}** 个文件已就绪",
        f"- **跳过（已存在）**：{stats.skipped_existing}",
        f"- **本次新下载并上传**：{stats.succeeded}",
        f"- **顺延**：{len(stats.deferred)} | **失败**：{len(stats.failed)}",
        "",
    ]
    if stats.failed:
        lines.append("### 失败文件")
        for f in stats.failed:
            lines.append(f"- `{f}`")

    with open(summary_path, "a", encoding="utf-8") as fh:
        fh.write("\n".join(lines) + "\n")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="基于 AWS Open Data NSF NCAR ERA5 多进程高速拉取逐小时气压层资料并上传 OneDrive"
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
        "--vars",
        default=",".join(DEFAULT_VARS),
        help="逗号分隔气压层变量（可选 u,v,z,t,q,w,r,d,vo），默认 u,v,z",
    )
    parser.add_argument(
        "--levels",
        default=",".join(str(lv) for lv in DEFAULT_LEVELS_HPA),
        help="逗号分隔气压层 (hPa)，默认 925,900,875,850,825,800,775,750,700",
    )
    parser.add_argument(
        "--area",
        default=",".join(f"{x:g}" for x in DEFAULT_AREA_NWSE),
        help="区域范围 N,W,S,E，默认 34,104,21,117",
    )
    parser.add_argument(
        "--file-prefix",
        default=DEFAULT_FILE_PREFIX,
        help="输出文件前缀（生成 <prefix>_YYYYMM.nc），默认 ERA5_uvz",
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
        help="rclone.conf 文件路径",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=DEFAULT_WORKERS,
        help="多进程并发数，默认 4（与 GitHub runner 4 核及临时盘容量匹配）",
    )
    parser.add_argument(
        "--max-run-minutes",
        type=int,
        default=270,
        help="软时间上限（分钟），默认 270（预留缓冲低于 300 分钟硬超时）",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="仅测试 OneDrive 连通性与单日多进程本地切片，不上传",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    years = parse_int_list(args.years, 1940, 2030, "years")
    months = parse_int_list(args.months, 1, 12, "months")
    var_names = parse_var_list(args.vars)
    target_levels = parse_int_list(args.levels, 1, 1000, "levels", reverse=True)
    area_nwse = parse_area(args.area)

    file_prefix = args.file_prefix.strip()
    if not SAFE_FILE_PREFIX_RE.match(file_prefix):
        raise ValueError(f"非法的文件名前缀: {file_prefix!r}")

    if not args.remote_dir:
        raise ValueError("必须通过 --remote-dir 或环境变量 ONEDRIVE_TARGET_DIR 指定 OneDrive 目标目录")
    remote_name, remote_dir = validate_remote_target(args.remote_name, args.remote_dir)

    if not (1 <= args.workers <= 8):
        raise ValueError("--workers 必须在 1 到 8 之间")
    if not (10 <= args.max_run_minutes <= 340):
        raise ValueError("--max-run-minutes 必须在 10 到 340 之间")

    targets = [(y, m, f"{file_prefix}_{y:04d}{m:02d}.nc") for y in years for m in months]
    stats = RunStats(total_targets=len(targets))

    logger.info(
        "目标总数: %d 个逐月文件 (%s, %d层, area=%s) -> %s:<ONEDRIVE_TARGET_DIR>",
        len(targets),
        ",".join(var_names),
        len(target_levels),
        area_nwse,
        remote_name,
    )
    existing_files = list_remote_files(remote_name, remote_dir, args.rclone_config)
    logger.info("OneDrive 目标目录当前已有 %d 个文件", len(existing_files))

    pending: list[tuple[int, int, str]] = []
    for year, month, filename in targets:
        if existing_files.get(filename, 0) >= MIN_VALID_FILE_BYTES:
            stats.skipped_existing += 1
        else:
            pending.append((year, month, filename))

    logger.info("检查完成：已就绪 %d 个，待下载 %d 个", stats.skipped_existing, len(pending))

    if not pending:
        logger.info("目标文件均已存在于 OneDrive，无需下载！")
        write_github_summary(stats)
        return 0

    if args.dry_run:
        import xarray as xr

        sample_year, sample_month = pending[0][0], pending[0][1]
        data_map: dict[str, object] = {}
        for v in var_names:
            _, _, da, dl_s, sl_s = download_and_slice_one_file(
                sample_year, sample_month, 1, v, target_levels, area_nwse
            )
            data_map[v] = da
            logger.info("[DRY-RUN] %04d-%02d-01 %s: 下载 %.1fs / 切片 %.1fs", sample_year, sample_month, v, dl_s, sl_s)
        sample = standardize_to_new_cds(
            xr.Dataset(data_map), sample_year, sample_month, var_names, target_levels, area_nwse
        )
        logger.info(
            "[DRY-RUN] 标准化后维度: %s, 变量: %s, pressure_level=%s",
            dict(sample.sizes),
            list(sample.data_vars),
            [int(x) for x in sample["pressure_level"].values],
        )
        write_github_summary(stats)
        return 0

    run_start = time.monotonic()
    max_run_sec = args.max_run_minutes * 60

    for idx, (year, month, filename) in enumerate(pending):
        elapsed = time.monotonic() - run_start
        if elapsed >= max_run_sec:
            remaining = [fname for _, _, fname in pending[idx:]]
            stats.deferred.extend(remaining)
            logger.info(
                "已运行 %.1f 分钟，达到软时间上限，剩余 %d 个文件留待下轮自动接力。",
                elapsed / 60.0,
                len(remaining),
            )
            break

        try:
            process_month(
                year=year,
                month=month,
                filename=filename,
                var_names=var_names,
                target_levels=target_levels,
                area_nwse=area_nwse,
                remote_name=remote_name,
                remote_dir=remote_dir,
                rclone_config=args.rclone_config,
                workers=args.workers,
            )
            stats.succeeded += 1
        except Exception as exc:  # noqa: BLE001
            logger.error("处理 %s 失败，继续后续月份: %s", filename, exc)
            stats.failed.append(filename)

    write_github_summary(stats)
    logger.info(
        "运行结束：跳过 %d | 新完成 %d | 顺延 %d | 失败 %d",
        stats.skipped_existing,
        stats.succeeded,
        len(stats.deferred),
        len(stats.failed),
    )
    return 1 if stats.failed else 0


if __name__ == "__main__":
    sys.exit(main())
