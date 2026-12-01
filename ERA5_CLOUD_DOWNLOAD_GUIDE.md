# ERA5 云端双路线自动下载指南（GitHub Actions → OneDrive）

本指南沉淀了在 **GitHub Actions 公有仓库（零计费）** 上全自动拉取 ERA5 资料并直传 **个人版 OneDrive** 的完整方案与实测避坑经验，方便后续任何新需求直接复用，不再绕弯路。

---

## 一、双路线选型决策表（先看时间范围再选路线）

| 维度 | 路线 A：历史高速通道（**AWS NCAR S3**） | 路线 B：近期补齐通道（**官方 CDS API**） |
| :--- | :--- | :--- |
| **对应脚本** | `download_era5_ncar_aws.py` | `download_era5_cds.py` |
| **对应工作流** | `.github/workflows/download_era5_s3.yml` | `.github/workflows/download_era5_cds.yml` |
| **数据源** | AWS Open Data `s3://nsf-ncar-era5`（NSF NCAR RDA 官方镜像，与 ECMWF ERA5 同源） | ECMWF 新版 Climate Data Store (`https://cds.climate.copernicus.eu/api`) |
| **时间覆盖** | **1940-01 至约 3–4 个月前**（与 ERA5 最终稳定版同步滞后 3–4 个月） | **1940-01 至约 5 天前**（含 ERA5T 近实时资料） |
| **适用场景** | **偏历史资料、多年大批量下载（强烈首选）** | **最近 3–4 个月内最新数据**，或 S3 未收录的特殊变量/派生产品 |
| **排队与并发** | **零排队、免密钥**，支持动态多年并行（5 年并行 × 4 进程本地切片） | **需排队（MARS 磁带库）**，必须**严格串行（并发=1）**避免触发队列上限 |
| **实测速度** | 30 个逐月逐小时文件约 **1.5 小时**全量完成 | 视 CDS 拥堵程度，单月数分钟至数十分钟不等 |
| **输出格式** | 已自动标准化为**新版 CDS 一致结构**（`valid_time`, `pressure_level` 降序, `latitude` 降序, `longitude` 升序, `u/v`） | CDS 原始 NetCDF4 格式（若偶发返回 ZIP 会自动安全解包） |

> **典型组合用法**：若需求跨越多年直到上个月（例如 2021–2026 年），先用**路线 A（S3）**高速下完 2021–2026 年中已入桶的历史月份，再用**路线 B（CDS）**补齐最近 3–4 个月，两套输出维度和命名规范完全一致，可直接合并读取。

---

## 二、常用 ERA5 变量在 S3 与 CDS 的对照速查

如需把脚本扩展到风场以外的要素，直接参考下表替换变量即可：

### 1. 气压层逐小时分析场（NCAR S3 路径：`e5.oper.an.pl/{YYYYMM}/e5.oper.an.pl.{code}.ll025{grid}.{YYYYMMDD}00_{YYYYMMDD}23.nc`）

| 物理量 | CDS API 变量名 | 输出短名 | NCAR S3 `code` | NCAR S3 网格后缀 |
| :--- | :--- | :---: | :--- | :---: |
| 纬向风 u | `u_component_of_wind` | `u` | `128_131_u` | `ll025uv` |
| 经向风 v | `v_component_of_wind` | `v` | `128_132_v` | `ll025uv` |
| 位势 z（除 9.80665 得位势高度） | `geopotential` | `z` | `128_129_z` | `ll025sc` |
| 温度 t | `temperature` | `t` | `128_130_t` | `ll025sc` |
| 比湿 q | `specific_humidity` | `q` | `128_133_q` | `ll025sc` |
| 垂直速度 w (Pa/s) | `vertical_velocity` | `w` | `128_135_w` | `ll025sc` |
| 相对湿度 r | `relative_humidity` | `r` | `128_157_r` | `ll025sc` |
| 散度 d / 涡度 vo | `divergence` / `vorticity` | `d` / `vo` | `128_155_d` / `128_138_vo` | `ll025sc` |

> **提示**：查询 S3 桶当前最新已更新到哪个月，可用一行匿名命令查看：
> ```bash
> curl -s "https://nsf-ncar-era5.s3.amazonaws.com/?list-type=2&prefix=e5.oper.an.pl/&delimiter=/&start-after=e5.oper.an.pl/202501/" | grep -oE '20[0-9]{4}/' | tail -n 5
> ```

### 2. 地面单层常见变量（NCAR S3 路径前缀：`e5.oper.an.sfc/{YYYYMM}/` 为逐月打包，`e5.oper.fc.sfc.accumu/` 为降水/辐射等累积量）

- `2m_temperature` → `128_167_2t`（`e5.oper.an.sfc`）
- `mean_sea_level_pressure` → `128_151_msl`（`e5.oper.an.sfc`）
- `10m_u_component_of_wind` / `10m_v_component_of_wind` → `128_165_10u` / `128_166_10v`（`e5.oper.an.sfc`）
- `total_precipitation` → 建议优先走 CDS `reanalysis-era5-single-levels` 或核对 `e5.oper.fc.sfc.accumu` 预报步长累加规则。

---

## 三、已验证的避坑经验（下次直接绕开）

1. **为什么不用 ECMWF 官方 CDS ARCO（`geoChunked.zarr` / `timeChunked.zarr`）？**
   - 实测 ECMWF 官方 ARCO 气压层目前**只有 6 小时分辨率**（00/06/12/18 UTC），且仅含 13 层；**只要需要逐小时（24 步/天）数据，气压层不能用它**。
2. **为什么 S3 脚本必须用 `ProcessPoolExecutor` + `curl` 本地切片，不能用多线程直读？**
   - `h5py`/`libhdf5` 在单进程内有全局 C 锁，多线程远程读会退化成单线程（单月耗时 ~50 分钟）。
   - 改为 `ProcessPoolExecutor(4)` + `curl` 流式下载到独立临时目录（峰值 4×1.57 GB ≈ 6.3 GB，远小于 runner 14+ GB 盘）再本地毫秒切片并立刻删盘，稳定提速且不撑爆磁盘。
3. **NCAR S3 与新版 CDS 的坐标对齐要点**
   - NCAR 原始维度是 `(time, level, latitude, longitude)`、变量为大写 `U/V`、气压层升序、经度 `0°~359.75°`；
   - `download_era5_ncar_aws.py` 已自动统一为新版 CDS 规范：`(valid_time, pressure_level, latitude, longitude)`、小写 `u/v`、`pressure_level` 降序、`latitude` 降序、并清理 `utc_date`。
   - **跨西经提醒**：若未来研究区包含西经（`lon < 0`），NCAR 经度需先由 `0~360` 转换为 `-180~180` 再切片（东经区域 `0~180°E` 无需转换）。
4. **GitHub Actions 计费与公有仓库安全规范**
   - **私有仓库**：按 `并行任务数 × 运行分钟数` 扣减每月 2,000 分钟（\$12）额度，5 路并行很容易吃光额度。
   - **公有仓库**：标准 Linux runner **永久免费不限时长（\$0）**。只需做到：
     1. 密钥和个人目录路径**全部放在 GitHub Secrets**（`RCLONE_CONF`、`ONEDRIVE_TARGET_DIR`、`CDS_API_KEY`），代码与日志均不打印路径；
     2. 工作流**只保留 `workflow_dispatch`（必要时加 `schedule`），绝不加 `pull_request` 触发器**；
     3. 提交历史只用 GitHub noreply 邮箱，不暴露本机主机名。
5. **CDS 路线注意事项**
   - 新版 CDS 网站上必须对目标数据集**手动勾选同意过一次 Terms of use**，否则报 403；
   - CDS 气压层存在 MARS 物理磁带库中，排队慢属正常，**并发数必须严格为 1**，否则触发 `Maximum number queued requests`。

---

## 四、GitHub Secrets 清单

在仓库 `Settings -> Secrets and variables -> Actions` 中维护以下 3 个 Secret：

| Secret 名称 | 用途 | 适用路线 |
| :--- | :--- | :---: |
| `RCLONE_CONF` | 本机配置好 `[onedrive]` 后的 `~/.config/rclone/rclone.conf` 完整文本 | A + B |
| `ONEDRIVE_TARGET_DIR` | OneDrive 目标保存目录（如 `/Data/ERA5/你的任务文件夹`） | A + B |
| `CDS_API_KEY` | 新版 CDS 个人页面的 Personal Access Token（纯字符串，无 `UID:` 前缀） | 仅 B（CDS） |

---

## 五、下次复用：3 步快速开跑

### 1. 开跑前检查：同步 OneDrive Token 与更新目标目录
由于本仓库为公有仓库且平时不挂定时任务（不把加密凭证写入分支），**若距离上次运行已隔较久（或接近/超过 90 天）**，开跑前先顺手刷新本机 OneDrive 令牌并覆盖同步到 `RCLONE_CONF` Secret（5 秒搞定）：
```bash
# 刷新本机 OneDrive 令牌并同步到 GitHub Secret（若本机已过期则先运行 rclone config reconnect onedrive:）
rclone lsd onedrive:/ >/dev/null && \
  gh secret set RCLONE_CONF --repo <你的用户名>/ERA5CloudDL < ~/.config/rclone/rclone.conf
```

若本次需要保存到新的 OneDrive 文件夹，顺手更新 `ONEDRIVE_TARGET_DIR` Secret：
```bash
printf '%s' '/Data/ERA5/你的新目录名' | gh secret set ONEDRIVE_TARGET_DIR --repo <你的用户名>/ERA5CloudDL
```
> 若这次还需要换经纬度范围、气压层或新变量，直接修改对应脚本顶部的常量（或直接告诉我按本文档修改推送）即可。

### 2. 按数据时间段选择对应工作流触发

- **走路线 A（历史高速 S3，推荐主力）**：
  ```bash
  # 先可选跑一次 dry_run 验证连通性
  gh workflow run download_era5_s3.yml --repo <你的用户名>/ERA5CloudDL \
    -f years="2016,2017,2018,2019,2020" -f months="4,5,6,7,8,9" -f dry_run=true

  # 正式开跑（动态按年份并行，最多 5 路同时跑）
  gh workflow run download_era5_s3.yml --repo <你的用户名>/ERA5CloudDL \
    -f years="2016,2017,2018,2019,2020" -f months="4,5,6,7,8,9" -f dry_run=false
  ```

- **走路线 B（近期 3–4 个月内最新数据，官方 CDS 串行）**：
  ```bash
  gh workflow run download_era5_cds.yml --repo <你的用户名>/ERA5CloudDL \
    -f years="2026" -f months="9,10,11" -f dry_run=false
  ```

### 3. 查看云端进度与 OneDrive 验收
```bash
# 查看最近任务状态
gh run list --repo <你的用户名>/ERA5CloudDL --limit 5

# 检查 OneDrive 目录已落盘文件
rclone ls onedrive:/Data/ERA5/你的新目录名
```
