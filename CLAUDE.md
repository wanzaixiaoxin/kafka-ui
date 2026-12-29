# CLAUDE.md

This file provides guidance to AI coding assistants when working with code in this repository.

## 项目概述

Kafka Client — 纯 Rust + GPUI 原生桌面 Kafka 客户端。

- - UI 框架：`gpui = "=0.3.0"` + `ely-core`（Ely GPUI Components 核心组件包，git rev `7c9193aa...`）。
- GPUI 依赖补丁：根 `Cargo.toml` 的 `[patch.crates-io]` 必须把 `gpui`、`gpui_platform_*`、`gpui_renderer_d3d11` 统一替换为 `ELY-Open-Source/ely-gpui-pre` 的同一 rev（`ade769f7...`）。升级 GPUI 或 `ely-core` 版本时这两处必须同步匹配，否则类型冲突或事件焦点 bug。
- Kafka 核心：独立纯 Rust crate `crates/kafka-core`（`rdkafka 0.37` + `cmake-build` + `ssl` feature；librdkafka 静态链接，SCRAM 随 SSL/OpenSSL 开启，PLAIN 内置）。

## 常用命令

```bash
cargo check                 # 检查整个应用
cargo check -p kafka-core   # 只检查核心库（秒级）
cargo run                   # 启动 GPUI 桌面窗口（需本机 OpenSSL DLL 在 target/debug 下）
powershell -ExecutionPolicy Bypass -File scripts/build-windows.ps1  # Release 构建并打包到 release-dist/
```

工具链要求：Rust >= 1.100（edition 2024），Visual Studio MSVC C++ 工具链，CMake，MSVC 预编译 OpenSSL（`.cargo/config.toml` 默认指向 `.deps/openssl/Library`）。

## 架构与分层

```
GPUI UI（src/，单线程主线程渲染）           kafka-core（crates/kafka-core/）
  KafkaApp（Entity）                          KafkaCore（Arc<KafkaCore>）
    ├─ spawn_bg(cx, core.xxx().await, cb) ──►  pub async fn xxx() -> Result<T, String>
    │   tokio runtime 执行未来，oneshot 回传      ├─ tokio::sync::RwLock<...> 管理 store/连接池/消费者
    └─ CoreEvent broadcast 事件订阅 ◄────────    ├─ 阻塞 rdkafka IO 一律放 tokio::task::spawn_blocking
        实时消息 / 导入导出进度 / 日志 / 连接变更     └─ 事件通过 broadcast::Sender<CoreEvent> 发出
```

### 关键约束

1. **绝不在 GPUI 主线程直接调用阻塞 rdkafka 方法**（如 `fetch_metadata`、`poll`、`committed`）。所有 Kafka 阻塞调用通过 `core` 的异步方法走 `spawn_blocking`。
2. **绝不在 `Render::render` 中调用 `cx.new` 创建 `TextInput` 等实体**。所有输入框实体统一在 `KafkaApp::new` 里创建并作为字段持有；打开弹窗前用 `set_input` 更新内容。
3. **闭包中更新界面状态**：按钮 `on_click` 只拿到 `&mut App`，先 `let v = view.clone()` 避免多个闭包移动同一个 `Entity`，在闭包内 `v.update(cx, |v, cx| { ... })` 获取 `&mut Context<KafkaApp>`。
4. **长耗时 UI 事件批处理**：实时消费消息与 tracing 日志先 push 进 `pending_live` / `pending_logs`，由 150ms 定时器统一合批刷新（避免高吞吐 Topic 把帧率打爆）。
5. **Select 组件约束**：`ely-core` 的 `Select::new` 在 `choices` 为空且未 `.disabled(true)` 时会 panic，务必保证非空选项或禁用。
6. **AlertDialog / ConfirmDialog / Dialog 的关闭**：关闭统一走把 `self.modal = ModalState::None` 并在 `cx` 上 `notify()`，不要依赖多次移动 `Close` 值。

### 核心模块（crates/kafka-core/src/）

| 文件 | 职责 |
|------|------|
| `service.rs` | `KafkaCore` 门面：激活连接管理、Admin/Producer 池获取、全部异步业务方法 |
| `kafka/connection_manager.rs` | `ClientConfig` 构建（SSL/SASL/证书/自定义 properties 覆盖）、Admin/Producer 缓存池 |
| `kafka/cluster_service.rs` | 集群概览（Broker、Leader 分布、欠复制/离线分区统计） |
| `kafka/topic_service.rs` | Topic 列表/详情/水位/新建、`describe_configs` 只读配置查询 |
| `kafka/producer_service.rs` | 消息发送（支持 Base64 二进制 key/value、Headers） |
| `kafka/consumer_service.rs` | 实时消费（每会话独立 StreamConsumer + assign/seek，停止即释放）与批量 `fetch_messages`（过滤/时间戳/事务隔离/Base64 容错） |
| `kafka/group_service.rs` | 组列表/详情（`committed_offsets` 免 assign 查询 + 分批并发水位计算 Lag，只读） |
| `kafka/import_export_service.rs` | JSONL/CSV 导入导出与取消标志 |
| `logging/log_service.rs` | `tracing_subscriber` Layer，把后端日志接入内存环形缓冲和 `CoreEvent::Log` |

### 凭据与数据安全

- 持久化路径：`%APPDATA%\kafka-client\data.json`（首次启动自动从旧 `%APPDATA%\com.kafka-client.app\data.json` 复制迁移）。
- SASL 密码仅在落盘时加密（`ENC1:<base64>`，DPAPI），内存中为明文。
- 数据安全边界：面向开发/测试/运维日常排障，工具对已有资源只做读取与消息浏览；写入仅保留「新建独立 Topic」和「追加生产消息/导入」。连接可设置 `read_only: bool`（UI 表单开关，头部显示「只读保护」徽标），后端 `KafkaCore::ensure_writable` 强制拦截一切写入入口（不能只靠前端按钮禁用）。
- 交互约定：Topic 详情用 `topic_detail_tab`（默认 `messages`）二级 Tab 切换消息/分区/只读配置；组详情用 `group_detail_tab`（默认 `offsets`）；从「关于」菜单进入 Logs/Feedback/Settings 前记录 `return_page`，页面「← 返回」调用 `go_back` 回到来源页。

## 已知边界

- rdkafka 0.37 未封装 ACL 与 Quota 管理接口，故未在 UI 提供原生 ACL 管理（可通过高级参数配置 SASL/SSL 认证）。
- Schema Registry（Avro/Protobuf）与 Kafka Connect 属于外部独立服务，不在核心 Kafka 协议范围内；非 UTF-8 消息以 Base64 保真展示与导出。


## 开源许可合规约束（必须保持）

- 自有代码 MIT（`LICENSE`），第三方组件许可汇总在 `THIRD_PARTY_NOTICES.md`，许可证原文在 `third_party_licenses/`。
- `src/licenses.rs` 通过 `include_str!` 内嵌这些许可证文本并在「开源许可」弹窗（`ModalState::Licenses`）展示。
- `scripts/build-windows.ps1` 会把许可证目录、`THIRD_PARTY_NOTICES.md` 与 `LICENSE` 复制到 `release-dist/`。
- 新增开源依赖（尤其是字体、图标、C/C++ 库或 Apache-2.0 带 NOTICE 的库）时，必须同步更新 `third_party_licenses/`、`THIRD_PARTY_NOTICES.md` 与 `src/licenses.rs`，不可删改原版权声明。
- 运行期日志写入 `%APPDATA%\kafka-clientpp.log`，panic 写入 `panic.log`。


## 多语言 / 日志 / GitHub 反馈模块约定

- **多语言（`src/i18n.rs`）**：使用进程级原子变量保存当前语言（`zh-CN` / `en-US`）。静态标签用 `tr("中文")` 查字典，新页面推荐直接用 `ch("中文", "English")` 行内双语，避免漏配字典。语言持久化在 `AppSettings.language`（serde default `zh-CN`），切换时调用 `i18n::set_language` + 保存设置。
- **日志**：`init_tracing_with_file` 同时注册 `LogLayer`（内存环形缓冲 + UI 广播）和写入 `data_dir/app.log` 的 `fmt` 层。新增业务审计日志直接用 `tracing::info!/warn!/error!`（严禁记录密码、Token、配置敏感值）。「关于 → 运行日志」菜单项显示未读 error 数。
- **反馈（`src/feedback.rs` + `src/pages/feedback.rs`）**：HTTP 调用使用 `ureq 2`（rustls），放在 `spawn_blocking` 中执行；URL 跳转用 `open::that`。GitHub 公开 API 不支持向 Issue 正文上传文件附件，因此设计为「正文 `<details>` 内嵌日志（有长度上限）+ 本地 `feedback-logs.log` 供手动拖拽上传」。Token 绝不写盘。
