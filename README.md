# Kafka Client

纯 Rust + GPUI 原生桌面 Kafka 客户端，定位为面向开发、测试与运维人员的**只读数据浏览与消费观测工具**。界面由 GPUI 在 Windows 上通过 Direct3D 11 原生渲染，界面组件来自 Ely GPUI Components（`ely-core`）。Kafka 通信基于静态链接的 `librdkafka`，传输加密与 SASL SCRAM 由 OpenSSL 提供支持。

## 功能特性

- **连接管理**：多集群连接配置保存、切换激活连接、连接测试（节点拓扑预览）。
  - 支持 `PLAINTEXT`、`SSL`、`SASL_PLAINTEXT`、`SASL_SSL` 与 SASL `PLAIN` / `SCRAM-SHA-256` / `SCRAM-SHA-512`。
  - 自定义 CA 路径与证书校验开关；支持附加 librdkafka 高级键值参数。
  - **只读保护**：连接可开启只读保护（后端强制约束新建 Topic 等操作，并在顶部栏显示徽标），适合连接受保护的生产集群。
  - SASL 密码使用 Windows DPAPI 加密后落盘（绑定当前 Windows 用户）。
- **多集群并行（单窗口集群多页签）**：顶部采用单条紧凑工具栏，左侧直接排列浏览器式集群页签（系统标题栏已显示产品名，不再重复占用一行标题栏），可在同一窗口内同时打开多个 Kafka 集群页签。
  - 每个页签独立保存绑定连接、当前工作页面、Topic 列表、查看中的 Topic 详情与查询结果、消费者组详情与搜索/导出条件，来回切页签即切即看、互不串数据。
  - 支持同一集群开多个页签对比不同 Topic（同名集群页签自动编号）；后台导出任务切换页签后继续运行，进度与取消只作用于所属页签。
  - 打开/切换入口：顶部右侧「打开集群」下拉列出全部已保存连接并附「连接管理…」入口（点选已有页签则直接切回，无则新建页签）；连接管理每行的「在此页打开」（替换当前页签集群）或「新页签打开」（新建独立页签）；页签上的 `×` 关闭页签。当前激活集群页签高亮标识当前集群，开启「只读保护」时顶部右侧常驻警示徽标。
- **三层信息架构与专属图标**：自绘窗口标题栏（与最小化/最大化/关闭同级）放「打开集群」「设置」「关于」、主题切换等应用全局入口；其下独立一行集群页签栏只负责切换/打开/关闭集群；左侧栏只放当前集群内部功能（概览、Topic、消费者组、消息导出、集群运维）。层级清晰不混排，连接管理从「打开集群 → 连接管理…」进入。应用图标采用三条并行车道汇成流向箭头的原创几何造型，寓意消息队列的分区并行与消费流向（`scripts/generate-icon.ps1` 生成多尺寸 `assets/icon.ico` 与 `assets/icon.png`）。
- **集群概览（默认首页）**：Broker 节点与 Leader 分区分布、业务 Topic 数、分区总数、欠复制与离线分区指标，附 Controller 节点与 Cluster ID 信息及集群运维入口。
- **Topic 管理**：
  - 列表搜索、内部 Topic 显隐；支持新建 Topic（指定分区数与副本因子）辅助开发测试准备。
  - Topic 详情按二级 Tab 组织：「消息浏览」（默认）、「分区与 Offset」、「Topic 配置」（只读过滤查看）。
  - 消息浏览默认提供分区下拉、起始 Offset、条数等精简条件；「高级筛选」面板可展开 Key/Value 过滤（子串或正则）、结束 Offset、时间戳定位与 `read_committed` 事务隔离。
  - 消息列表支持本地即时搜索（对已拉取的消息按 Key、Value、Headers、Offset 等秒级过滤，无需重新请求 Kafka）；详情弹窗支持格式化 JSON 高亮、带滑块滚动条的正文浏览（每次从内容最顶部打开）与一键复制；查询结果可一键导出本次拉取的消息。
- **清晰的视觉层级**：每个视图仅保留至多一个实心主操作按钮，行内操作使用轻量链接入口；二级页签使用组件库原生 `Tabs`（滑动强调线与细底线，支持键盘切换）；高级筛选开关收纳于折叠面板并在折叠时以计数徽标提示；状态与权限标签采用柔和语义色徽标，卡片以细边框与浅底色区分画布层级。
- **统一数据表格体验**：Topic 列表、消息列表、分区表、配置表、消费者组列表、Lag 表与组成员表统一支持分页（20/50/100/200 条每页）、点击表头升降序排序（Offset、分区、Lag 等按数值大小比较）、行悬停高亮与超长省略展示；表格直接完整展示当前页行并由页面自然滚动，消息列表在顶部工具栏同步提供紧凑翻页与条数切换控件，最大化窗口下首屏可直接浏览十余行完整数据；每个集群页签独立记忆页码、每页条数与排序状态。
- **消息导出**：按最大条数将 Topic 消息导出为 JSONL 或 CSV 文件（单次上限 20 万条），带进度条与中途取消支持。默认导出**最新 N 条**日志记录，也可选择从最早保留位点或指定起始 Offset 导出；采用**无消费者组的纯日志位点直读**（不加入/创建消费组、不提交或存储位点），若所选范围无日志记录则不生成文件、不覆盖已有文件并明确提示原因；CSV 含完整表头，非 UTF-8 二进制字段以 `value_base64` / `key_base64` 列（JSONL 同名字段）保真保留。
- **消费者组观测**：组列表搜索、排序与分页及「隐藏空组」开关；组详情顶部展示状态、组类型（Classic/Consumer）、分配协议、活跃成员数与 Coordinator 节点；二级 Tab（「Offset & Lag」展示消费进度、总积压 Lag 合计与分级着色滞后量，支持按 Topic 远端过滤重查、本地 Lag 阈值筛选与 Lag 数值排序；「组成员」查看成员分配分区数与按 Topic 聚合的分区明细）。
- **集群运维（只读，左侧栏「当前集群工具」组入口）**：内部二级 Tab 组织，全部为只读查询与本地规则分析：
  - **节点与 Broker 配置**：展示 Cluster ID、Controller 端点、当前凭证集群授权操作列表，节点机架（Rack）、副本分区数与 Leader 数分布；支持下拉切换 Broker 查看配置（`log.dirs` 日志目录提示、「仅看非默认」开关、配置项/值关键字过滤、来源中文标签、敏感配置脱敏提示与排序分页）。
  - **ACL 权限查询**：按资源类型（全部 / Topic / Group / Cluster / Transactional ID）拉取 ACL 绑定列表；支持本地即时关键字筛选（资源名/Principal/Host/操作，不重复请求集群）与 ALLOW/DENY 过滤，统计 ALLOW/DENY 条数；结果表支持分页与排序。
  - **有效权限诊断**：输入 Principal（可省略 `User:` 前缀）、目标资源名与操作类型，基于 Kafka Authorizer 规则（DENY 优先于 ALLOW、LITERAL 精确与 PREFIXED 前缀匹配、通配 Principal 如 `User:*`、ALL 操作包含）在本地实时计算「允许 ALLOW / 拒绝 DENY / 无匹配规则默认拒绝」并列出全部命中规则明细，随输入即时刷新。
- **版本升级（检查更新与一键升级）**：
  - 入口位于右上角「关于 → 检查更新」及「偏好设置」的版本与更新卡片；可在偏好设置中开启/关闭「启动时自动检查新版本」（默认开启，后台静默检查，只有发现新版本时才弹出提示）。
  - 自动对比 GitHub 最新正式 Release 的版本号；支持弹窗内查看更新说明、后台显示下载进度与取消下载，或跳转浏览器手动下载。
  - 「下载并更新」在独立线程下载便携 zip（支持 HTTPS 与系统根证书、系统环境代理）并用 PowerShell 预先解压校验；校验通过后点击「重启并更新」由后台隐藏脚本等待当前进程退出、备份旧文件并替换、失败自动回滚并启动旧版，成功则自动启动新版本，全程不弹终端窗口、不覆盖目录内个人文件。
- **多语言与外观**：简体中文 / English 切换（设置中切换后即时生效并持久化），浅色 / 深色主题即时切换。
- **运行日志**：独立日志页（从「关于」菜单进入），支持级别过滤、关键词搜索、复制与导出，`app.log` 文件持久化与 `panic.log` 崩溃记录。
- **意见反馈**：内置反馈页可提交 GitHub Issues，支持自动脱敏日志并附带在正文中或在浏览器中预填打开（通过「关于」菜单进入）。

## 运行环境与依赖

### 终端用户（直接运行编译好的程序）

- **窗口与运行形态**：纯 GUI 原生窗口（所有构建均不附带弹出终端）；默认窗体尺寸按主显示器可用工作区（不含任务栏）的 88% 自适应计算（上限 1240×760、最小 960×600）并居中，兼容 1366×768 笔记本屏及 1920×1080 在 125%/150% 缩放下的分辨率。

- **操作系统**：Windows 10（1903 或更新版本）/ Windows 11 x64。系统自带 Direct3D 11（虚拟机与远程桌面由系统 WARP 提供渲染支持）以及内置 ICU 组件（`icuuc.dll` 自 Win10 1903 起内置）。
- **随附运行库**：`release-dist` 中随 `kafka-client.exe` 附带 `libssl-3-x64.dll`、`libcrypto-3-x64.dll` 与 `vcruntime140.dll`（微软允许应用本地分发的 VC 运行时）。整个 `release-dist` 目录拷贝即可直接运行，也可自行压缩为 zip 分发。

### 开发构建环境

1. **Rust ≥ 1.100**（edition 2024，本项目在 Rust 1.101.0 验证），MSVC 工具链（`rustup default stable-x86_64-pc-windows-msvc`）。
2. **Visual Studio 2022/2026（含 C++ 桌面开发工作负载）+ Windows SDK**。
3. **CMake**（`rdkafka-sys` 使用 CMake 构建静态 `librdkafka`）。
4. **OpenSSL 开发库（MSVC 版本）**：本项目默认从 `.deps/openssl/Library` 查找（`.cargo/config.toml` 已配置相对路径，且外部同名环境变量优先）。也可自行安装后设置 `OPENSSL_DIR` / `OPENSSL_ROOT_DIR`。

### 命令

```bash
cargo check                 # 快速类型检查
cargo check -p kafka-core   # 仅检查核心库
cargo run                   # 开发模式启动原生窗口
```

Windows 一键 Release 构建并打包到 `release-dist/`：

```powershell
powershell -ExecutionPolicy Bypass -File scripts/build-windows.ps1
```

## 项目结构

```
Cargo.toml                  # Cargo workspace 与根二进制（GPUI 应用），含 GPUI 补丁锁版本
build.rs                    # 嵌入 Windows 应用图标
crates/kafka-core/          # 纯 Rust Kafka 核心库（可独立编译复用）
  src/kafka/                # 连接池、集群概览、Topic/配置、消息拉取与过滤、消费组 Lag、只读运维查询（ACL/节点配置）、消息导出
  src/security/             # Windows DPAPI 加解密
  src/store/                # JSON 持久化连接配置与偏好设置
  src/logging/              # tracing Layer 日志服务（环形缓冲、文件持久化与事件广播）
  src/service.rs            # KafkaCore 统一业务门面（异步接口，阻塞 IO 放入 spawn_blocking）
src/                        # GPUI 原生界面层
  main.rs                   # 启动 tokio 多线程运行时、初始化 GPUI 与窗口
  app.rs                    # KafkaApp 主状态、异步任务桥接、事件泵与整体布局
  ui_helpers.rs             # 通用格式化与卡片组件辅助
  datatable.rs              # 统一数据表格：分页、表头排序、数值比较与列宽布局
  pages/                    # 各页面（概览/连接/Topic/消息导出/消费者组/集群运维/日志/设置/反馈/弹窗）
scripts/build-windows.ps1   # Release 构建并打包 exe、运行库 DLL 与许可文件到 release-dist
third_party_licenses/       # 第三方开源许可证原文
assets/icon.ico             # 应用图标（多尺寸，由 scripts/generate-icon.ps1 生成）
assets/icon.png             # 应用图标 256px PNG
scripts/generate-icon.ps1   # 重新生成应用图标
```

## 数据存储位置

- 默认目录：`%APPDATA%\kafka-client\`（`data.json` 配置、运行期 `app.log` 日志与异常时的 `panic.log`）。
- 首次启动若发现旧数据文件 `%APPDATA%\com.kafka-client.app\data.json` 且新目录尚无 `data.json`，会自动复制迁移，保留原连接配置。
- SASL 密码 DPAPI 密文仅在原 Windows 用户账户下可解密。

## 开源许可证与第三方声明

- 本项目自有代码采用 **MIT License**（见根目录 `LICENSE`）。
- 本项目使用并静态链接了 GPUI（Apache-2.0）、Ely GPUI Components（MIT）、librdkafka（BSD-2-Clause 及其子组件许可）、OpenSSL（Apache-2.0），并使用 Lucide/Feather 图标（ISC / MIT）与内嵌字体 Inter、JetBrains Mono、IBM Plex Sans（SIL OFL 1.1）。
- 完整许可证原文保存在 `third_party_licenses/`，版权归属汇总在 `THIRD_PARTY_NOTICES.md`。打包脚本会将它们一并复制到 `release-dist/` 随程序分发；许可证原文同时内嵌在可执行文件中，可在应用内「关于 → 开源许可声明」随时查看。

## License

MIT（自有代码；第三方组件按各自许可证执行，详见 `THIRD_PARTY_NOTICES.md`）
