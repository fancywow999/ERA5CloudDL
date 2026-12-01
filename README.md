# ERA5 云端自动下载并归档至 OneDrive

通过 **GitHub Actions + Python + `rclone`** 在云端全自动获取 ERA5 逐小时气压层风场，标准化为新版 CDS NetCDF 格式并上传至 OneDrive，无需本地挂机。

## 1. 数据范围与输出规范

| 参数 | 配置 |
| :--- | :--- |
| 数据源 | AWS Open Data — NSF NCAR ERA5 (`s3://nsf-ncar-era5`，与 ECMWF ERA5 同源，零排队免密钥) |
| 备用脚本 | `download_era5.py`（官方 CDS API 串行版） |
| 空间范围 | 21—34°N，104—117°E，0.25°×0.25° |
| 气压层 | 925、850、700 hPa（降序，对齐新版 CDS） |
| 变量与维度 | `u`、`v`；维度顺序 `(valid_time, pressure_level, latitude, longitude)` |
| 时间范围 | 2021—2025 年 4—9 月，逐小时（24 步/天，共 30 个逐月文件） |
| 文件命名 | `ERA5_uv_202104.nc` ~ `ERA5_uv_202509.nc`（NetCDF4 无损 zlib 压缩） |
| OneDrive 目标目录 | 通过 GitHub Secret `ONEDRIVE_TARGET_DIR` 配置（不在公开代码与日志中暴露） |

## 2. 核心设计

- **5 年并行 + 4 进程本地高速切片**（[download_era5_ncar_aws.py](download_era5_ncar_aws.py)）：
  - GitHub Actions 按年份拆成 5 个独立并行任务（2021–2025）。
  - 每个任务内部使用 `ProcessPoolExecutor(4)` 避开 HDF5 全局锁，`curl` 流式下载单日原始文件到本地临时盘后毫秒级切片并立即删除原文件，峰值临时盘约 6.3 GB。
- **幂等断点续传**：启动时通过 `rclone` 检查目标目录，自动跳过已存在且大于 1 MB 的文件。
- **自动关闭定时巡检**：全部 30 个文件上传并校验完毕后，`finalize` 任务自动调用 `gh workflow disable` 关闭定时工作流。
- **公有仓库隐私与安全防护**：
  - 所有凭证与目标路径均保存在 GitHub Secrets 中，日志不打印敏感路径。
  - 工作流仅允许 `workflow_dispatch` 与 `schedule` 触发，不开启 `pull_request` 触发器。

## 3. GitHub Secrets 配置

在仓库 `Settings -> Secrets and variables -> Actions` 中配置：

| Secret 名称 | 说明 |
| :--- | :--- |
| `RCLONE_CONF` | 本机配置好 `onedrive` 后的 `~/.config/rclone/rclone.conf` 完整内容 |
| `ONEDRIVE_TARGET_DIR` | OneDrive 目标保存目录（例如 `/Data/ERA5/output`） |
| `CDS_API_KEY` | 可选，仅在使用备用脚本 `download_era5.py` 时需要 |
