# Kafka Client 产品说明文档（GPUI 原生版）

> 文档版本：v2.0（纯 Rust + GPUI 原生实现）  
> 产品名称：Kafka Client  
> 技术形态：纯 Rust 原生桌面应用（GPUI + Direct3D 11 渲染）

---

## 1. 产品定位

Kafka Client 是一款面向开发者、测试与运维人员的桌面 Kafka 客户端工具，聚焦「查消息、发消息、看 Topic、管消费者组、日常集群巡检」场景。

界面层使用 **GPUI**（Zed 同源 GPU 加速 UI 框架，Windows 上基于 Direct3D 11 渲染）与 **Ely GPUI Components（`ely-core`）** 组件库，整体为纯 Rust 原生桌面应用。
业务与协议层为独立 Rust crate **`kafka-core`**，基于 `rdkafka`（静态链接 `librdkafka`）与 OpenSSL 提供完整的 Kafka 协议能力。

---

## 2. 运行环境

| 项 | 说明 |
|---|---|
| 支持系统 | Windows 10（1903 及以上）/ Windows 11 x64（Direct3D 11 渲染，无硬件 GPU 时使用系统 WARP 软件光栅化；依赖系统内置 ICU `icuuc.dll`） |
| 图形渲染 | GPUI 原生窗口 + Direct3D 11 |
| 随附运行库 | `libssl-3-x64.dll`、`libcrypto-3-x64.dll`、`vcruntime140.dll`（与 exe 同目录分发即可，全部通过 PE 导入表核对闭环） |
| 凭据安全 | Windows DPAPI（绑定当前 Windows 用户账户） |
| 默认数据目录 | `%APPDATA%\kafka-client\data.json`（自动兼容迁移旧版 `com.kafka-client.app` 目录） |

---

## 3. 功能矩阵

### 3.1 连接管理

- 新建 / 编辑 / 删除连接配置：名称、Brokers（支持多行或逗号分隔）、Client ID、备注说明。
- 「只读保护」开关：针对生产集群等需要防误写的环境，开启后由后端 `ensure_writable` 强制拒绝生产发送、批量导入和新建 Topic，并在顶部栏显示「只读保护」徽标。
- 安全连接配置：
  - SSL 开关、自定义 CA 证书路径、服务端证书校验开关（支持自签内网证书）。
  - SASL 机制：无 / PLAIN / SCRAM-SHA-256 / SCRAM-SHA-512；用户名密码表单。
  - 安全协议根据 SSL + SASL 组合自动推导为 `PLAINTEXT` / `SSL` / `SASL_PLAINTEXT` / `SASL_SSL`。
  - 高级参数编辑器：任意 `key=value` 键值对透传给 librdkafka（可扩展 Kerberos、OAUTHBEARER、调优参数等）。
- 连接测试：异步测试连通性并以弹窗展示 Broker 节点列表，失败展示明确错误原因。
- 切换激活连接：预热 Admin 与 Producer 并拉取元数据；预热失败则不切换并提示错误；切换成功后自动停止旧的实时消费者并刷新各页面数据。
- 密码安全：SASL 密码仅在写盘时以 DPAPI 加密为 `ENC1:<base64>`，加载时解密。

### 3.2 集群概览（Dashboard）

- 指标卡片：Broker 节点数、业务 Topic 数、分区总数、离线分区数。
- 健康状态：欠复制分区数（ISR 小于副本数）、无 Leader 离线分区数。
- Broker 表格：Broker ID、Host、Port、Leader 分区数量分布。

### 3.3 Topic 管理

- Topic 列表：名称实时过滤（大小写不敏感）、显示/隐藏内部 `__` 前缀 Topic、手动刷新。
- 新建 Topic：指定分区数、副本因子、自定义 Topic 配置键值对（如 `retention.ms`、`cleanup.policy`）。
- Topic 详情页：
  - 分区元数据表：分区 ID、Leader、副本列表、ISR 列表、Earliest Offset、Latest Offset、消息总数。
- Topic 详情页二级 Tab：
  - 「消息浏览」（默认）：进入详情直接展示消息查询条件与结果列表，无需向下滚动翻找；支持分区/起止 Offset/条数/过滤条件查询与导出。
  - 「分区与 Offset」：查看分区 ID、Leader、副本、ISR 与水位范围。
  - 「Topic 配置」：只读查看全部配置项并支持关键字过滤。

### 3.4 消息生产

- 输入方式：Topic 文本输入 + 从已有 Topic 下拉快速填入。
- 消息字段：Key、指定分区、Headers（每行 `key=value`）、Value。
- JSON 辅助：默认启用 JSON 实时语法高亮与格式错误提示；一键格式化 JSON、示例模板、清空。
- 发送模式：
  - 单条模式。
  - 批量模式：按非空行逐条发送并汇总成功/失败条数与示例错误。
  - Base64 二进制模式：Value 以 Base64 解码为原始字节发送。
- 压缩算法：默认 / none / gzip / snappy / lz4。
- 发送结果：实时展示 Topic、Partition、Offset 并保留最近发送历史；发送区提供「去实时消费该 Topic」快捷入口，方便开发测试一键验证刚发出的消息。

### 3.5 消息浏览与实时消费

- 消息浏览（Topic 详情页内）：
  - 条件：分区、起始 Offset、结束 Offset、条数上限、从头开始开关。
  - 过滤：Key 过滤、Value 过滤，支持普通子串匹配或正则表达式匹配。
  - 起始时间戳：支持毫秒时间戳或 `YYYY-MM-DD HH:MM:SS` 本地时间，经 `offsets_for_times` 换算分区起点。
  - 事务隔离：可开启 `read_committed` 仅消费已提交事务消息。
  - 结果按时间戳倒序展示，支持一键导出本次结果为 JSONL。
- 实时消费：
  - 起始位置：最新 / 最早 / 指定 Offset；可指定分区或全部；可填 `group.id` 标识（不自动提交 Offset）。
  - 独立会话消费者：每次启动创建独立的 `StreamConsumer` 并显式 `assign`，点击「停止消费」真正终止消费任务并释放客户端；不再出现停止后后台仍在消费的问题。
  - 缓冲区：新消息插入顶部，超过 `max_messages` 自动淘汰最旧消息；前端以 150ms 批量合帧渲染，避免高吞吐卡顿。
  - 清空显示（不影响消费任务）与导出当前缓冲区为 JSONL。
- 二进制安全：非 UTF-8 消息保留 `valueBase64` / `keyBase64` 字段，JSONL 导出导入往返不丢失原始字节。
- 消息详情弹窗：展示 Topic/分区/Offset/时间戳 Badge、Key、Headers、JSON 高亮 Value；支持一键复制 Value、一键「重发到 Producer」（自动回填 Key/Value/Headers，二进制消息自动切回 Base64 模式无损重发）。

### 3.6 消费者组

- 组列表：Group ID 过滤、刷新；展示 Group ID、状态着色 Tag、成员数、协议，点击「查看详情与 Lag」进入详情。
- 组详情二级 Tab（默认落在「Offset 与 Lag」）：
  - 顶部状态栏常驻显示组状态着色 Tag、协议与活跃成员数。
  - 「Offset 与 Lag」：支持按 Topic 关键词过滤后重查以加速大集群查询；展示 Committed Offset、Log End Offset 与 Lag 着色（0=绿、<100=蓝、<1000=橙、≥1000=红）。
  - 「组成员」：查看成员 Client ID、Member ID 与 Host。

### 3.7 数据导入导出

- 导出：Topic、分区、起止 Offset、最大条数、JSONL/CSV 格式、保存路径（原生文件对话框或手动输入）、进度百分比进度条、取消导出（写文件循环中即时响应取消）。
- 导入：Topic、JSONL/CSV 格式、可选 CSV Key 列映射、文件选择对话框、进度展示（已处理行数、成功数、失败数）、取消导入；导入失败行自动重试 3 次并计入失败统计。

### 3.8 设置、主题与日志

- 主题：浅色 / 深色即时切换并自动持久化。
- 偏好：最大消息保留条数（100~20000）、自动刷新间隔秒数配置（支持保存为 0 关闭）。
- 本地存储信息展示与一键在资源管理器打开数据目录。
- 运行日志页：通过顶部「关于 → 运行日志」进入独立整页视图，自动收集后端 `tracing` 日志（内存环形缓冲 5000 条），支持统计概览、级别过滤、关键词搜索、复制、导出文件与清空，菜单项实时提示未读 Error 计数。

### 3.8 二级菜单与导航交互规范

- **一级菜单（左侧工作区）**：上方核心区域放 5 个高频工作区入口——集群概览（默认首页）、Topic 管理、消息生产、实时消费、消费者组；底部次要区域以小字标题「连接与工具」收纳消息导入导出和连接管理，拉开主次视觉权重。
- **表单渐进披露**：消息生产默认只展示 Topic、Key 与 Value 编辑器，分区/Headers/压缩/批量/Base64 收纳于「高级选项」折叠区；实时消费默认只展示 Topic、起始位置与启停按钮，指定分区与 read_committed 收纳于「高级选项」，消费列表的清空/导出放在消息卡片右上角；新建/编辑连接默认只展示名称、Broker 地址与只读保护开关，SSL/SASL 与 Client ID/备注/自定义参数分别收纳于两个折叠区。
- **「关于」下拉菜单（右上角二级菜单）**：承载非日常核心操作的管理项，按使用频率排序为「运行日志」（带未读 Error 数提示）→「意见反馈」→「偏好设置」，分隔线后为「开源许可声明」和「关于产品」。
- **返回上下文**：从「关于」菜单进入运行日志、意见反馈或偏好设置时会记录来源页 `return_page`，页面右上角的「← 返回」按钮回到原来的页面，而不是强制跳回概览页。
- **详情页二级 Tab**：Topic 详情默认落在「消息浏览」Tab，消费者组详情默认落在「Offset 与 Lag」Tab，减少来回滚动和误触运维按钮的概率。

### 3.9 多语言、日志与意见反馈

- **多语言**：支持简体中文（默认）与 English。在「设置 → 界面语言」或切换选项后全界面即时切换（无需重启），语言偏好持久化到 `data.json` 的 `language` 字段。静态文案通过 i18n 字典映射，新增文案采用中英行内双语辅助函数确保无遗漏回退（未映射时显示原文）。
- **日志补全**：
  - 关键操作（保存/切换/测试连接、Topic 创建/删除/扩分区/配置修改/清理数据、实时消费启停、消费者组删除与 Offset 重置、导入导出启动与取消、反馈提交）均写入结构化 `tracing` 日志；配置修改只记录键名不记录值。
  - 双通道持久化与展示：`data_dir/app.log` 文件追加写入 + 内存 5000 条环形缓冲实时推送 UI；崩溃详情写入 `panic.log`。
  - 独立运行日志页（从「关于 → 运行日志」进入）：支持按级别（全部/Info+/Warn+/仅 Error）与关键词过滤、最新在前展示、一键复制到剪贴板、导出为 `.log` 文件、清空；顶部「关于 → 运行日志」菜单项显示未读 Error 计数，展开面板后清零。
- **意见反馈（GitHub Issues）**：
  - 分类（Bug / Feature / Question）、标题、详细描述、可编辑目标仓库（默认 `wanzaixiaoxin/kafka-ui`）。
  - 日志附加：可开关，支持最低级别与最大行数；正则脱敏密码与 GitHub Token。
  - 方式一（浏览器预填，无需 Token）：本地保存 `feedback-logs.log`，打开 GitHub `issues/new` 预填 URL（URL 过长时自动压缩内嵌日志至安全长度），提示用户拖拽本地日志文件作为附件上传。
  - 方式二（API 直提，需 Token）：通过 `POST /repos/{owner}/{repo}/issues` 直接创建 Issue（带 labels），正文 `<details>` 折叠块内嵌最多 45,000 字符脱敏日志；Token 仅内存使用，成功后自动打开 Issue 网页。
  - 说明：GitHub 公开 REST API 不支持上传文件附件到 Issue 正文，「正文内嵌日志 + 本地日志文件拖拽上传」是目前无需私有网页会话即可用的可靠方案。

---

## 4. 技术架构

```
src/ (GPUI UI 层，主线程)                        crates/kafka-core (纯 Rust 核心库)
  main.rs  启动 tokio multi_thread runtime       service.rs (KafkaCore)
  app.rs   KafkaApp 状态 / 事件泵 / 150ms 合批       ├─ store: RwLock<ConnectionStore> (DPAPI + JSON)
  pages/   各页面 Render 渲染与表单字段实体          ├─ conn_mgr: RwLock<ConnectionManager> (Admin/Producer 池)
    │        │                                     ├─ consumer_svc: RwLock<ConsumerService>
    │ spawn_bg(fut) 通过 tokio spawn + oneshot ───►│  └─ kafka 各 service 模块（spawn_blocking 内调用 rdkafka）
    │◄── Entity::update 回写界面并 notify()         └─ CoreEvent broadcast（实时消息/导入导出进度/日志/连接变更）
```

### 关键设计原则

1. **UI 与 Kafka 协议解耦**：`kafka-core` 是纯 Rust 独立库，可独立编译复用，UI 层通过其异步接口调用。
2. **不阻塞 UI 线程**：所有 `librdkafka` 同步阻塞 API 在 `spawn_blocking` 中执行；实时消费消息通过 tokio 通道消费并由 `CoreEvent` 推给 GPUI。
3. **密码与配置安全**：密码落盘必加密；配置修改合并非默认项防止意外清空；重置 Offset 与删除数据均需二次确认。
4. **原生零外部运行时**：最终分发物仅为 `kafka-client.exe` + 2 个 OpenSSL DLL，无需安装器也可直接运行。

---

## 5. 开源许可与合规设计

- 自有代码采用 MIT 许可，仓库提供 `LICENSE` 文件。
- 针对所集成的第三方组件严格遵循对应许可证的分发条件：
  - **Apache-2.0（GPUI、OpenSSL）**：随包提供许可证副本、保留 Zed Industries 与 OpenSSL Project 版权声明及许可证文本，顶部「关于 → 开源许可声明」弹窗提供许可原文查阅。
  - **MIT（Ely GPUI Components、rdkafka）/ ISC（Lucide）**：随包保留完整版权与许可声明文本。
  - **BSD-2-Clause（librdkafka）**：在随附文档/材料中重现版权与条件声明，同时附带 librdkafka 内置第三方子组件的完整许可清单 `librdkafka-bundled-LICENSES.txt`。
  - **SIL OFL 1.1（Inter、JetBrains Mono、IBM Plex Sans 字体）**：字体未修改、仅内嵌于软件分发，附完整 OFL 文本与版权及保留字体名（Plex）说明。
  - **Feather MIT 子集**：Lucide 图标中源自 Feather 的 MIT 声明一并完整保留。
- 合规载体三重保障：`third_party_licenses/` 文件夹 + 根目录 `THIRD_PARTY_NOTICES.md` 随包分发；许可证文本通过 `include_str!` 编译进二进制；顶部「关于」下拉菜单中的「开源许可声明」项供用户随时查看。
- 可观测性：运行日志持久化到数据目录 `app.log`，崩溃信息写入 `panic.log`。

---

## 6. 已知边界与未包含项

- **ACL / Quota 管理**：`rdkafka 0.37` 的 AdminClient 尚未封装 ACL/Quota 管理 API，因此未提供图形化 ACL 编辑（用户仍可通过 SSL/SASL 连接）。
- **Schema Registry（Avro / Protobuf）**：属于外部独立服务集成，不在核心 Kafka 协议内；非文本消息当前通过 Base64 方式安全展示与传递。
- **Kerberos (GSSAPI)**：rdkafka 的 `sasl`/`gssapi` Cargo feature 绑定 Cyrus SASL（Linux 为主）；Windows 上原生支持 PLAIN、SCRAM-SHA-256/512，其他机制可经高级参数传入尝试（取决于编译的 librdkafka 支持范围）。
- **平台范围**：当前面向 Windows x64；非 Windows 平台的 `security` 模块仍为不加密占位实现，且 DPAPI 不可跨平台。
