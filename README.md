# Kafka Client

纯 Rust + GPUI 原生桌面 Kafka 客户端。界面由 GPUI 在 Windows 上通过 Direct3D 11 原生渲染，界面组件来自 Ely GPUI Components（`ely-core`）。Kafka 协议通信由静态链接的 `librdkafka` 提供，传输加密与 SASL SCRAM 由 OpenSSL 提供支持。



## 功能特性

- **连接管理**：多集群配置保存、切换激活连接、连接测试（节点拓扑预览），支持开启「只读保护」（由后端强制拦截向该集群生产消息、批量导入和新建 Topic，适合连接生产环境）。
  - 支持 `PLAINTEXT`、`SSL`、`SASL_PLAINTEXT`、`SASL_SSL`。
  - 支持 SASL `PLAIN`、`SCRAM-SHA-256`、`SCRAM-SHA-512`（以及通过高级参数扩展 `OAUTHBEARER`）。
  - SSL 自定义 CA 路径、可关闭自签证书校验；支持任意高级 librdkafka 键值参数覆盖。
  - SASL 密码使用 Windows DPAPI 加密后落盘（绑定当前 Windows 用户）。
- **集群概览**：Broker 节点与 Leader 分区分布、业务 Topic 数、分区总数、欠复制（Under-Replicated）与离线分区统计。
- **Topic 全生命周期管理**：
  - 列表搜索、内部 Topic 显隐、分区/Leader/副本/ISR/Offset 范围查看。
  - 创建 Topic（指定分区数、副本因子、可选初始配置项）。
  - Topic 详情页按使用频率分二级 Tab：「消息浏览」（默认页）、「分区与 Offset」、「Topic 配置」（只读查看与过滤）。
  - 消息浏览默认仅展示分区下拉、起始 Offset、条数与拉取按钮；Key/Value 过滤、时间戳定位、正则与事务隔离收在「高级筛选」折叠面板中。
- **消息生产**：Key / Value / 分区 / Headers、JSON 语法高亮与格式化校验、压缩算法选择（none/gzip/snappy/lz4）、批量逐行发送、Base64 二进制发送。
- **消息浏览与实时消费**：
  - 批量拉取支持分区、起止 Offset、条数、Key/Value 过滤（子串或正则）、起始时间戳定位、`read_committed` 事务隔离。
  - 实时消费支持起始位置（最新/最早/指定 Offset）、指定分区或全部分区、独立会话生命周期管理（停止即真正释放消费者，切换集群自动停止旧消费者）、缓冲区上限可配。
  - 非 UTF-8 二进制消息自动保留 Base64（`valueBase64`/`keyBase64`），避免数据损坏。
  - 消息详情支持格式化 JSON 高亮、复制、一键回填到 Producer 重发/转发。
- **消费者组观测**：组列表搜索、组详情二级 Tab（「Offset 与 Lag」默认展示消费进度与分级着色滞后量，「组成员」查看成员信息）；水位并行拉取，支持按 Topic 过滤加速大集群查询。
- **数据导入导出**：JSONL / CSV 导入导出、进度实时展示、支持中途取消、二进制 Base64 字段保留。
- **设置与日志**：
  - 浅/深色主题即时切换、最大消息保留条数配置。
  - **多语言界面**：支持简体中文与 English，通过顶部「关于 → 偏好设置」切换并自动持久化（即时生效）。
  - **增强日志页**：关键操作审计日志（配置值不落日志防泄露）、`app.log` 文件持久化与 `panic.log` 崩溃记录；通过顶部「关于 → 运行日志」进入独立整页视图（菜单项显示未读 Error 计数），支持级别过滤、关键词搜索、统计概览、一键复制与导出文件。
- **意见反馈（GitHub Issues）**：
  - 通过顶部「关于 → 意见反馈」进入反馈页面：支持 Bug / 功能建议 / 咨询分类，目标仓库可编辑（默认 `wanzaixiaoxin/kafka-ui`）。
  - 自动脱敏日志（`password`、`token`、`ghp_`、`github_pat_` 等正则脱敏），可选日志级别与行数。
  - **方式一（无需 Token）**：本地保存完整日志报告 `feedback-logs.log`，并用默认浏览器打开预填标题与正文的 GitHub New Issue 页面（需浏览器登录 GitHub，手动提交后可将本地日志文件拖入附件）。
  - **方式二（应用内 API 直提）**：输入 GitHub Personal Access Token（仅内存使用、绝不落盘）直接调用 GitHub API 创建 Issue，正文以 `<details>` 折叠块附带最多 45,000 字符的日志，成功后自动在浏览器打开新建的 Issue。

## 运行环境与依赖

### 终端用户（直接运行编译好的程序）

- **操作系统**：Windows 10（1903 或更新版本）/ Windows 11 x64。系统自带 Direct3D 11（虚拟机与远程桌面由系统 WARP 提供渲染支持）以及 ICU 组件（`icuuc.dll` 自 Win10 1903 起内置于系统）。
- **随附运行库**：`release-dist` 中随 `kafka-client.exe` 附带 `libssl-3-x64.dll`、`libcrypto-3-x64.dll` 与 `vcruntime140.dll`（微软允许应用本地分发的 VC 运行时）。整个 `release-dist` 目录拷贝即可直接运行，也可自行压缩为 zip 分发。

### 开发构建环境

1. **Rust ≥ 1.100**（edition 2024，本项目在 Rust 1.101.0 验证），MSVC 工具链（`rustup default stable-x86_64-pc-windows-msvc`）。
2. **Visual Studio 2022/2026（含 C++ 桌面开发工作负载）+ Windows SDK**（用于编译 C 代码并提供 MSVC `cl.exe`/`link.exe`）。
3. **CMake**（`rdkafka-sys` 使用 CMake 构建静态 `librdkafka`）。
4. **OpenSSL 开发库（MSVC 版本，含 `include`、`.lib` 与运行时 DLL）**：
   - 本项目默认从 `.deps/openssl/Library` 查找 OpenSSL（已在 `.cargo/config.toml` 配置相对路径环境变量，且外部同名环境变量优先）。
   - 也可自行安装 OpenSSL（例如 `winget install ShiningLight.OpenSSL.Dev`）后设置 `OPENSSL_DIR` / `OPENSSL_ROOT_DIR` 指向其安装根目录（需包含 `include` 与 `lib`）。

### 命令

```bash
# 快速类型检查
cargo check

# 仅检查核心 Kafka 逻辑库
cargo check -p kafka-core

# 开发模式直接启动原生窗口
cargo run
```

Windows 一键 Release 构建并打包到 `release-dist/`：

```powershell
powershell -ExecutionPolicy Bypass -File scripts/build-windows.ps1
```

> 注：首次编译 GPUI 与 librdkafka/OpenSSL C 代码耗时较长，建议在编译期间避免关闭终端。

## 项目结构

```
Cargo.toml                  # Cargo workspace 与根二进制（GPUI 应用），含 GPUI 补丁锁版本
build.rs                    # 嵌入 Windows 应用图标
crates/kafka-core/          # 独立纯 Rust Kafka 核心库（可单独编译复用）
  src/kafka/                # 连接池、集群概览、Topic/配置/删除记录、生产、消费、消费组、导入导出
  src/security/             # Windows DPAPI 加解密（非 Windows 平台为占位实现）
  src/store/                # JSON 持久化连接配置与偏好设置
  src/logging/              # tracing Layer 日志服务（环形缓冲 + 事件广播）
  src/service.rs            # KafkaCore 统一业务门面（异步接口，阻塞 IO 放入 spawn_blocking）
src/                        # GPUI 原生界面层
  main.rs                   # 启动 tokio 多线程运行时、初始化 GPUI 与窗口
  app.rs                    # KafkaApp 主状态、异步任务桥接、事件泵与整体布局
  ui_helpers.rs             # 通用格式化与卡片组件辅助
  pages/                    # 各功能页面（集群概览/连接/Topic/生产/消费/消费者组/导入导出/设置/弹窗）
scripts/build-windows.ps1   # Release 构建并打包 exe + OpenSSL DLL 到 release-dist
assets/icon.ico             # 应用图标
```

## 数据存储位置

- 默认目录：`%APPDATA%\kafka-client\`（`data.json`）。
- 首次启动若发现旧数据文件 `%APPDATA%\com.kafka-client.app\data.json` 且新目录尚无 `data.json`，会自动复制迁移，保留原连接配置。
- 注意：SASL 密码 DPAPI 密文只能在原 Windows 用户账户下解密。

## 开源许可证与第三方声明

- 本项目自有代码采用 **MIT License**（见根目录 `LICENSE`）。
- 本项目使用并静态链接了 **GPUI**（Apache-2.0，Zed Industries）、**Ely GPUI Components**（MIT）、**librdkafka**（BSD-2-Clause，含内置子组件许可）与 **OpenSSL**（Apache-2.0），并使用 Lucide/Feather 图标（ISC / MIT）与内嵌的 Inter、JetBrains Mono、IBM Plex Sans 字体（SIL OFL 1.1）。
- 为遵守上述许可证对二进制分发的要求：
  - 完整许可证文本存放在 `third_party_licenses/` 目录，`THIRD_PARTY_NOTICES.md` 汇总版权归属与许可类型；
  - 打包脚本会自动将 `LICENSE`、`THIRD_PARTY_NOTICES.md` 和 `third_party_licenses/` 复制到 `release-dist/` 随程序一起分发；
  - 所有上述许可证文本也已内嵌在可执行文件中，在应用内点击顶部栏「**关于 → 开源许可声明**」即可查看；
  - 请勿在二次分发时单独剥离这些许可证文件与归属声明。

## License

MIT（自有代码；第三方组件按各自许可证执行，详见 `THIRD_PARTY_NOTICES.md`）
