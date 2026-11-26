# ISO Packer

把 `BDMV` / `VIDEO_TS` 原盘目录封装成 ISO，再经 CloudDrive2（下文简称 CD2）的挂载目录传到网盘。面向个人或小型 VPS 部署。

源码、Dockerfile、Compose 配置和本地启动脚本都在 `v2.0/`（沿用的目录名）。版本号以 [`v2.0/iso-packer/VERSION`](v2.0/iso-packer/VERSION) 为准。

## 上传规则（防止网盘风控）

重新封装出来的 ISO 在网盘上都是新文件，没法秒传，每次都是完整上传。为了不被网盘风控：

- **一次只传一个。** 上一个 ISO 由 CD2 确认传完之后，才开始封装、写入下一个；自动拉取也会等。
- **避开 NAS 的秒传时段。** 系统设置 → 上传暂停，有两个设置：
  - 网盘秒传间隔：默认 6 小时，从 0 点算起（对应 NAS 上的 `0 */6 * * *`）。
  - 安全间隔：默认 2 小时。每次秒传开始后的这段时间里，本软件的上传暂停。默认每天暂停 00–02、06–08、12–14、18–20 点。
- **只暂停本软件自己的上传**，也就是写在 CD2 成品目录里的 ISO。同一个 CD2 里 NAS 等其他程序的上传不受影响。
- **不从网盘读回文件。** 写进挂载目录后只核对大小；CD2 报告上传完成后，刷新一次成品目录，比对文件名和大小。看不到文件就 5 分钟后再核对。
- 写入一旦开始就写完，不会中途停下，避免 CD2 先传半截文件再删掉。
- 只有本软件关心的网盘目录（远程监控目录、拉取目标目录）发生变化时才会去刷新，并且 60 秒内的多次变化合并成一次。

暂停时间都按北京时间算，跟服务器和浏览器所在时区无关。也可以在封装中心或设置页手动暂停，或者暂停到指定时间。

## 功能

- 自动识别 `/watch` 里的原盘目录，用 `genisoimage` 生成 ISO，用 `xorriso` 校验。
- 封装中心：查看当前的拉取、封装、校验、转存、上传进度，以及远程候选队列。
- 从网盘远程目录发现原盘，经 CD2 网盘内复制拉到监控目录（手动或自动）。
- 文件浏览：监控目录、输出目录、网盘挂载目录，支持复制、移动、删除、重命名。
- 首页：已交付原盘资产、发行日历；可用 TMDB 补中文名和海报。
- 日志中心、媒体检测（找同片的不同版本）、Web 登录保护、健康检查。

### 目录与文件

- `/watch`：待封装原盘的临时输入目录。
- `/output`：本机生成 ISO 的临时目录。封装中使用 `.iso.partial`，完成并校验后才改名为 `.iso`。
- CD2 成品目录：最终成品在这里看。等待云端上传完成期间，`/output` 里的 ISO 会保留，CD2 明确报告完成后才清理。
- 成品目录已有同名、同大小的 ISO 时，当作同一个文件，不再重复上传；大小不同则停下，等人工处理。
- 同一站点、同一影片标了 `V1`/`V2`/`V3` 的版本，高版本上传完成后才清理低版本；不同站点、没有版本标记的都保留。

## 部署

```yaml
services:
  iso-packer:
    image: ebichu/iso-packer:latest
    container_name: iso-packer
    restart: unless-stopped
    ports:
      - "15865:15865"
    environment:
      - TZ=Asia/Shanghai
      - PYTHONUNBUFFERED=1
    volumes:
      - ./data:/data
      - /path/to/watch:/watch
      - /path/to/output:/output
      - /CloudNAS:/CloudNAS:rslave
    network_mode: bridge
    extra_hosts:
      - "host.docker.internal:host-gateway"
```

```bash
docker compose pull iso-packer
docker compose up -d --no-deps --no-build iso-packer
curl http://127.0.0.1:15865/healthz
```

首次打开页面时会要求设置登录密码。

镜像：`ebichu/iso-packer:latest` 是正式版，`test` 是测试版，每次构建另有 `sha-<12 位提交号>` 用于固定版本和回滚。镜像只由 GitHub Actions 构建：正式发布要手动选择与 `VERSION` 一致、并且指向当前提交的 `v<版本号>` 标签。

## 本地预览（Windows）

```powershell
cd v2.0
.\start-local.bat
```

脚本默认打开这些保护开关，只监听本机，不做真实的自动封装、拉取和 CD2 队列读取：

```text
ISO_PACKER_DISABLE_AUTH=1            免登录
ISO_PACKER_DISABLE_CD2_PULL=1        不创建真实拉取任务
ISO_PACKER_DISABLE_CD2_STATUS_POLL=1 不持续读取 CD2 队列
ISO_PACKER_DISABLE_WORKER=1          不自动扫描、不做启动恢复
ISO_PACKER_BIND_HOST=127.0.0.1
```

手动文件操作仍会真的执行，请用测试数据。

## 检查

```powershell
cd v2.0\iso-packer
python -B -m unittest discover -p "test_*.py"
python -B -m unittest discover -s scripts -p "test_*.py"
python -B scripts\smoke_v2.py
node --test scripts\test_upload_controls.cjs scripts\test_frontend_races.cjs scripts\test_logic_audit_frontend.cjs
```

在 Windows 上跑测试时，如果临时目录是 `C:\Users\ADMINI~1\...` 这种短路径，要先把 `TEMP`、`TMP` 设成完整路径，否则有几项路径比对会失败。

Linux 上的真实封装验收用 [`v2.0/iso-packer/scripts/acceptance_runtime.py`](v2.0/iso-packer/scripts/acceptance_runtime.py)：生成合成原盘，跑真实的 `genisoimage` 和 `xorriso`，同时检查页面接口的响应。

## 不要提交

`data/`、运行日志、Web 密码、CD2 Token、TMDB Token、VPS 地址。配置和密钥放在运行时数据目录、环境变量或 Web 设置页里。
