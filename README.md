# ERA5CloudDL

通过 **GitHub Actions + Python + `rclone`** 在云端全自动下载 ERA5 逐小时气压层数据并直接归档至 OneDrive，无需本地挂机。

本项目内置**双路线**，按数据时间范围自由切换：

1. **历史高速路线（AWS Open Data NSF NCAR S3）** — 覆盖 `1940-01` 至约 3–4 个月前，零排队免密钥，多年动态并行 + 4 进程本地切片，输出自动对齐新版 CDS NetCDF 规范。
   - 脚本：[download_era5_ncar_aws.py](download_era5_ncar_aws.py)
   - 工作流：[.github/workflows/download_era5_s3.yml](.github/workflows/download_era5_s3.yml)
2. **近期补齐路线（ECMWF 官方 CDS API）** — 覆盖 `1940-01` 至约 5 天前（ERA5T），严格串行（并发=1）+ 分类退避重试 + 5 小时软上限续跑。
   - 脚本：[download_era5_cds.py](download_era5_cds.py)
   - 工作流：[.github/workflows/download_era5_cds.yml](.github/workflows/download_era5_cds.yml)

详细选型对比、常用变量代码对照、踩坑避雷经验与复用命令请见完整文档：**[ERA5_CLOUD_DOWNLOAD_GUIDE.md](ERA5_CLOUD_DOWNLOAD_GUIDE.md)**。

## 必需的 GitHub Secrets

- `RCLONE_CONF`：配置好 `[onedrive]` 的 `rclone.conf` 内容
- `ONEDRIVE_TARGET_DIR`：OneDrive 目标目录路径（脱敏存放在 Secret，不写入代码与日志）
- `CDS_API_KEY`：新版 CDS Personal Access Token（仅使用官方 CDS 路线时需要）
