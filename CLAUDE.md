# CLAUDE.md

This file provides guidance to AI coding assistants when working with code in this repository.

## 项目概述

Kafka Client — 纯 Rust + GPUI 原生桌面 Kafka 客户端，定位为面向开发、测试与运维的**只读数据浏览与消费观测工具**。

- UI 框架：`gpui = "=0.3.0"` + `ely-core`（Ely GPUI Components 核心包，git rev `7c9193aa...`）。原生窗口基于 Direct3D 11 渲染。
- 根 `Cargo.toml` 的 `[patch.crates-io]` 统一将 `gpui`、`gpui_platform_*`、`gpui_renderer_d3d11` 替换为 `ELY-Open-Source/ely-gpui-pre` 的同一 rev（`ade769f7...`）。升级 GPUI 或 `ely-core` 时二者版本与补丁必须同步。
- Kafka 核心：独立纯 Rust crate `crates/kafka-core`（`rdkafka 0.37` + `cmake-build` + `ssl` feature；librdkafka 静态链接，OpenSSL 提供 SSL 与 SCRAM 加密）。
- 工具通过短时 `BaseConsumer` + `assign` 拉取消息（`enable.auto.commit=false`、`enable.auto.offset.store=false` 且独立临时 group id），保持对集群消费位点零干扰。

## 常用命令

```bash
cargo check                 # 检查整个应用
cargo check -p kafka-core   # 只检查核心库
cargo run                   # 启动 GPUI 桌面窗口（需 OpenSSL DLL 在 target/debug 下）
powershell -ExecutionPolicy Bypass -File scripts/build-windows.ps1  # Release 构建并打包到 release-dist/
```

工具链要求：Rust >= 1.100（edition 2024），Visual Studio MSVC C++ 工具链，CMake，MSVC 预编译 OpenSSL（`.cargo/config.toml` 默认指向 `.deps/openssl/Library`）。

## 架构与分层

```
GPUI UI（src/，主线程渲染）                 kafka-core（crates/kafka-core/）
  KafkaApp（Entity）                          KafkaCore
    ├─ spawn_bg(cx, core.xxx().await, cb) ──►  pub async fn xxx() -> Result<T, String>
    │   tokio runtime 执行，oneshot 回传         ├─ tokio::sync::RwLock 管理 store / conn_mgr / consumer_svc
    └─ CoreEvent broadcast 事件订阅 ◄────────    ├─ 阻塞 rdkafka IO 一律放入 tokio::task::spawn_blocking
        导出进度 / 日志 / 连接变更               └─ 事件通过 broadcast::Sender<CoreEvent> 发出
```

### 关键约束

1. **绝不在 GPUI 主线程直接调用阻塞 rdkafka 方法**：所有 Kafka IO 通过 `core` 异步方法走 `spawn_blocking`。
2. **绝不在 `Render::render` 中创建 `TextInput` 等实体**：所有输入框实体在 `KafkaApp::new` 创建并作为字段持有；打开弹窗前用 `set_input` 更新内容。
3. **闭包所有权**：`on_click` 拿到 `&mut App`，多个闭包先各自 `let v = view.clone()` 再 `v.update(cx, |v, cx| ...)` 获取 `&mut Context<KafkaApp>`。
4. **日志事件批处理**：tracing 日志先 push 进 `pending_logs`，由 150ms 定时器统一合批刷新。
5. **Select 约束**：`ely-core` 的 `Select::new` 在 `choices` 为空且未 `.disabled(true)` 时会 panic，务必保证非空选项（如全部分区选项恒存在）。
6. **弹窗关闭**：统一把 `self.modal = ModalState::None` 并 `cx.notify()`。
7. **统一数据表格**：业务数据表统一用 `src/datatable.rs` 的 `render_paged_table(app, cx, base_id, columns, page_rows, total_items, sort_by, sort_desc, empty_hint)`，排序数据先调 `app.tv_sort(table_id, def_key, def_desc)` 再 `app.page_slice(table_id, items)` 取当前页切片（`table_id` 与 `base_id` 保持一致）。表格状态以 `"{window_token}:{table_id}"` 为键，按集群页签自动隔离。Offset/Lag 等整数列排序必须用 `cmp_num_str`；搜索词或本地筛选变更时调用 `app.tv_reset_page(table_id)` 回到第 1 页。`render_paged_table` 内部已处理单元格 `overflow_hidden` + 省略号裁剪、按 `app.viewport_width` 计算表格精确总宽（避免被长文本 max-content 撑宽挤出操作列）及横向滚动容器；表体**不做内层限高纵向滚动**（直接完整渲染当前页切片交由外层页面滚动，避免半行裁剪、滚动位置残留与嵌套滚动），列表底部保留分页栏；长列表页面（如消息列表）在顶部工具栏用 `render_compact_pager(app, cx, table_id, total_items)` 提供条/页与上下页切换。不要再把 `render_paged_table` 嵌进 `ui_helpers::table_scroll`（后者只接 Ely `Table` 类型）。
8. **原生文件对话框防崩溃约定**：严禁在 GPUI 点击/键盘事件回调中直接调用同步阻塞文件对话框（如 `rfd::FileDialog::save_file()`）——原生模态框的嵌套消息循环会重入 GPUI `AppCell.borrow_mut` 并在 C 回调栈触发 `cannot unwind` 强杀进程。统一使用 `app.prompt_save_path(cx, default_name, callback)`（内部走 GPUI `cx.prompt_for_new_path`，在独立原生线程与独立 COM 单元运行并通过 `spawn_bg` 回传路径）。大文件落盘放在 `tokio::task::spawn_blocking` 里流式写入，不在 UI 线程一次性拼大字符串写文件。
9. **数值与日志防 panic**：用户输入的起始/结束 Offset、条数上限等必须夹取到有效范围（水位 `[low, high]`、条数上限），水位相减与累加用 `saturating_sub`/`saturating_add`；`Instant` 时间差用 `saturating_duration_since`；tracing 文件写入器及其兜底分支绝不使用 `.unwrap()`（日志 panic 会在宏内二次 panic 直接终止进程）。
10. **异步查询防覆盖约定**：所有返回 `spawn_bg` 后写回业务数据的回调，必须先校验「请求序号（如 `td_query_seq`/`td_meta_seq`）+ `window_token`（页签 token）+ 当前页面归属（`Page::TopicDetail(name)` 或 `Page::GroupDetail(gid)`）+ `active_conn_id`」全部匹配，任何一项不符直接忽略，杜绝慢查询/乱序响应覆盖新页面或在别的页签弹出误导性 Toast。`open_topic_detail` 必须先清空 `td_messages`、重置本地与远端过滤条件，再自动调用 `start_message_fetch` 拉取新 Topic 数据；「刷新」按钮只调 `load_topic_meta` + `start_message_fetch` 以保留当前过滤条件。

## 导航与渐进披露约定

- **三级信息架构（严格区分应用级 / 集群会话级 / 集群内部级，禁止跨级混排）**：
  1. **自绘窗口标题栏（`render_titlebar`，高 36px）**：`main.rs` `TitlebarOptions.appears_transparent = true`（Windows `hide_title_bar`），承载与窗口标题、最小化/最大化/关闭同级的**应用全局入口**。从左到右：品牌块（新图标 + `Kafka Client`，`WindowControlArea::Drag`）→ 按钮组（`打开集群` 下拉 `conn_menu_open`、`设置` 直达 `Page::Settings` 并记录 `return_page`、`关于` 下拉 `about_open`、主题切换 `IconButton`；按钮均为 `Ghost` 小尺寸，设置页激活时 `设置` 用 `Subtle`）→ 中间弹性空白拖拽区 `titlebar-drag-space`（`WindowControlArea::Drag`）→ 最右侧原生窗口控制按钮 `─ □ ×`（宽 46px、`h_full`，`WindowControlArea::Min/Max/Close`，走 Windows 原生 `HTMINBUTTON`/`HTMAXBUTTON`/`HTCLOSE`，保留双击最大化与 Win11 吸附布局）。两个下拉互斥开关（开一个时关另一个），`deferred` 浮层 + `.occlude()`。关于菜单顺序：检查更新 → 运行日志（带未读 Error 计数）→ 意见反馈 → 分隔线 → 开源许可声明 → 关于产品（「偏好设置」由标题栏「设置」直接承担，不在关于菜单重复）。
     - **自绘标题栏命中区硬约束**：`WindowControlArea::Drag` **只能放在不含点击按钮的品牌块和独立空白拖拽区上，绝不能放在包含普通 `on_click` 按钮或下拉面板的父容器上**——GPUI 的 window control hitbox 匹配优先命中父级 `Drag`，会把普通按钮变成 `HTCAPTION` 拖拽区导致点击无效、窗口乱移动。按钮、下拉触发器与下拉项必须落在非 Drag 子树内（`HTCLIENT`）。
  2. **集群页签栏（`render_cluster_bar`，高 42px）**：只处理「连哪个集群」——左侧 `cluster-tabs-strip`（集群页签，当前页签边框 + `Subtle` 高亮，右侧独立 `×` 关闭；`overflow_x_scroll` 防溢出）+ 紧跟页签的 `+` 按钮（切换 `conn_menu_open` 打开/切换集群）；右侧仅放当前集群的「只读保护」徽标（按需）与 Broker 地址灰字提示。不在此层放集群内部功能导航。
  3. **左侧栏（`render_sidebar`，宽 168px）**：只放**当前集群内部**页面（原生 `NavItem`，`nav_button`）——核心 3 项（集群概览、Topic 管理、消费者组）+「当前集群工具」组（消息导出、集群运维 `Page::Ops`）。切换侧栏项时清空 `return_page`。全局页（连接管理、设置、日志、反馈）在左侧栏不高亮任何集群项。默认页为 `Page::Dashboard`。`datatable.rs` 表格宽度按 `app.viewport_width - 236.0` 计算以与侧栏 + 内边距对齐。
- **应用图标**：`assets/icon.ico`（16/24/32/48/64/128/256 多尺寸 PNG 帧）与 `assets/icon.png` 由 `scripts/generate-icon.ps1` 生成（Windows PowerShell `System.Drawing` 矢量绘制：深青灰圆角底 + 三条白色/蓝色队列车道向前汇成一支蓝色流向箭头，寓意消息队列并发流与消费方向）。修改图标请改该脚本后重新运行，再执行 `cargo build` 让 `build.rs`（winresource）嵌入 exe。
- **视觉层级与克制约定**：精简的核心是「减少抢注意力的强调色与清晰的信息层级」，而不是删掉边框和控件外观：① 每个页面视图最多一个实心 `Primary` 主操作（消息浏览为「查询消息」，Topic 列表为「新建 Topic」），表格行内入口统一用 `Link`（或 `Secondary`），禁止每行一个实心 Primary 黑按钮；② 二级 Tab 统一用原生 `ely_core::navigation::Tabs`（滑动强调线 + 整轨细底线，自带键盘切换，不要手写 `div` 假 Tab，也不要用实心按钮当 Tab）；③ 低频布尔筛选（从最早、正则、仅已提交事务）用原生 `Switch` 收纳在「高级筛选」折叠面板内，折叠时若有非默认开关开启在按钮旁显示计数 `Badge`，不要用文字胶囊冒充开关；④ 状态/权限/Lag 用原生 `Badge` 柔和语义色（`Tone::Accent` 是实心主色，只用于极少量强调，普通小标签优先 `Neutral`/`Info`/`Success`/`Warning`/`Danger`）；Badge 放进 `datatable` 单元格时用 `ui_helpers::cell_badge`（外层横向 `flex`），否则在 Block 父级里会被拉成通栏色条；⑤ `section_card` 保留 1px `colors.border` 细边框与 `colors.surface` 底色，与 `colors.bg` 画布拉开层级，避免去边框后区块融成一片；⑥ 主题切换用 `IconButton`，带文字的普通工具栏按钮（打开集群、关于、刷新、导出）用 `Secondary` 保持可点击感。
- **二级 Tab**：Topic 详情用 `topic_detail_tab`（默认 `messages`：消息浏览 / `partitions`：分区与 Offset / `configs`：只读配置）；消费者组详情用 `group_detail_tab`（默认 `offsets`：Offset & Lag / `members`：组成员）；集群运维用 `ops_tab`（默认 `brokers` / `acl` / `access`）。
- **折叠面板**：Topic 消息浏览的高级筛选由 `td_adv_filter_open` 控制；连接表单的安全认证与高级选项分别由 `conn_sec_open` 与 `show_conn_advanced` 控制。
- **版本升级（`src/updater.rs`）**：查询 `releases/latest` 用 `ureq`（`native-certs` + `proxy-from-env` feature 必须保留，否则内网/系统证书环境下 rustls 报 `UnknownIssuer`）；下载与解压均在 `spawn_bg`/`spawn_blocking` 非 UI 线程完成，更新替换脚本一律通过 `Command` + `CREATE_NO_WINDOW`（Windows `0x08000000`）隐藏执行，绝不弹 cmd/PowerShell 窗口。`ModalState::Update` 弹窗从 `app.upd_*` 字段读取状态。
- **返回来源**：从「关于」菜单进入 Logs/Feedback/Settings 前记录 `return_page`，「← 返回」调用 `go_back` 回到来源页。

### 核心模块（crates/kafka-core/src/）

| 文件 | 职责 |
|------|------|
| `service.rs` | `KafkaCore` 门面：激活连接与只读保护检查、Admin 池、异步业务方法 |
| `kafka/connection_manager.rs` | `ClientConfig` 构建（SSL/SASL/证书/自定义 properties 覆盖）与 Admin 客户端缓存池 |
| `kafka/cluster_service.rs` | 集群概览（Broker、Leader 分布、欠复制/离线分区统计） |
| `kafka/topic_service.rs` | Topic 列表/详情/水位/新建与 `describe_configs` 只读配置查询 |
| `kafka/consumer_service.rs` | 纯函数式只读日志直读 `fetch_messages`（不带 `group.id`，FFI `rd_kafka_consume_start_queue`/`consume_batch_queue` 按分区数值位点区间读取；禁用 auto commit 与 offset store；不缓存消费客户端、不注册消费组） |
| `kafka/group_service.rs` | 组列表/详情（优先走 `describe_group_admin` 获取 Coordinator 与成员分配、失败回退 `fetch_group_list`；`committed_offsets` 免 assign 查询 + 16 并发水位计算 Lag，只读） |
| `kafka/ops_service.rs` | 只读运维查询：`DescribeCluster` / `DescribeAcls` / `DescribeConsumerGroups` 通过 `admin.inner().native_ptr()` 调 `rdkafka::bindings` C API（自建独立 `rd_kafka_queue_new` 队列用 `rd_kafka_queue_poll` 轮询，所有句柄用 RAII Guard 释放，Filter 与 AclBinding 同类型故用 `rd_kafka_AclBinding_destroy`），及纯函数 `evaluate_access` 权限判定 |
| `kafka/export_service.rs` | JSONL/CSV 消息文件导出与取消标志（支持 Base64 字段） |
| `logging/log_service.rs` | `tracing_subscriber` Layer 接入环形缓冲、事件广播与 `app.log` 文件 |

## 数据安全与凭据约束

- **日志直读约定**：消息浏览与导出共用 `consumer_service::fetch_messages`（每次新建不带 `group.id` 的客户端，用 `rd_kafka_consume_start_queue` 队列直读数值位点区间，结束后 `consume_stop` 并 RAII 释放队列/Topic/消息）。注意：`BaseConsumer::assign()` 在无 `group.id` 时 librdkafka 会报 `Local: Unknown group`，而数值位点的 `consume_start_queue` 不经过组状态机（仅 `OFFSET_STORED` 存储位点才要求 `group.id`），切勿改回 `assign()` 或共享消费者缓存。空拉取时 `start_export` 必须返回 `error` 进度且不调用 `write_export_file`（不生成、不截断文件）。
- **数据安全定位**：面向日常只读排障，对集群消息与消费位点保持只读；除显式「新建 Topic」外不产生集群写操作（运维页的 ACL/节点配置/权限诊断也全部只读，不增删 ACL、不改配置与位点）。`read_only: bool` 连接开关开启时由后端 `ensure_writable` 拦截新建 Topic。
- **持久化路径**：`%APPDATA%\kafka-client\data.json`（首次启动自动从旧 `%APPDATA%\com.kafka-client.app\data.json` 复制迁移）。
- SASL 密码仅在落盘时通过 DPAPI 加密（`ENC1:<base64>`），内存中为明文；反馈日志通过正则脱敏密码与 Token。

## 集群多页签隔离约定（重要）

- **单窗口多页签**：多集群在同一主窗口内以 `ClusterTab` 页签共存（`self.tabs: Vec<ClusterTab>`，`active_tab_idx` 为当前页签），不再按集群开独立窗口。
- **快照保存/恢复**：`ClusterTab` 是纯数据结构体（不含控件实体）。切换页签时 `save_current_tab_snapshot` 把 `KafkaApp` 当前业务字段写回旧页签，再 `restore_active_tab_snapshot` 把目标页签快照写回 `self`（同步 `topic_search` / `group_search` / `ex_topic` 输入框文本与 `window_token = tab.token`）。页面继续直接读 `self.topics` 等原字段。
- **`ws_page` 记忆**：只有工作区页面（Dashboard / Topics / TopicDetail / Groups / GroupDetail / Export）在保存时覆盖 `tab.ws_page`；从全局页（连接管理、设置、日志、反馈）点击某集群页签时恢复该页签原先的工作页面。
- **导出隔离**：`window_token` 始终等于当前页签的 `token`（也作导出任务 `tag`）。`ExportProgress` 事件按 `tag` 找页签：后台页签只更新 `tabs[i].ex_*` 不弹 Toast；已关闭页签的事件忽略；当前页签更新 `self.ex_*` 并同步快照。
- **打开/切换/关闭**：顶部下拉走 `select_or_open_cluster_tab`（已有同连接页签则切回，无则新建）；连接列表「在此页打开」走 `retarget_current_tab`（保留 token 替换当前页签快照并加载新集群 Topic），「新页签打开」走 `open_cluster_tab`（始终新建独立页签，支持同集群对比）。`close_cluster_tab` 在 `idx < active_tab_idx` 时仅减索引；关掉最后一页签时清空状态回 Dashboard。
- **窗口与无终端**：`main.rs` 固定 `#![windows_subsystem = "windows"]`（含 Debug 所有构建均无控制台窗口）；默认窗口尺寸取 `cx.primary_display().visible_bounds().size` 的 88%（上限 1240×760）居中，`window_min_size` 为 960×600。日志统一走 `app.log` 文件与界面日志页。

## 多语言、反馈与开源许可合规

- **多语言（`src/i18n.rs`）**：原子变量保存当前语言（`zh-CN` / `en-US`）。静态标签用 `tr("中文")`，新文案推荐直接用 `ch("中文", "English")` 行内双语。语言持久化在 `AppSettings.language`（serde default `zh-CN`）。
- **反馈（`src/feedback.rs` + `src/pages/feedback.rs`）**：HTTP 调用用 `ureq 2`（rustls，放在 `spawn_blocking` 中执行），URL 跳转用 `open::that`。GitHub 公开 API 不支持正文文件附件，因此采用「正文 `<details>` 内嵌脱敏日志 + 本地日志报告文件供拖拽上传」。Token 仅内存使用绝不落盘。
- **开源许可合规**：
  - 自有代码 MIT（`LICENSE`），第三方组件归属汇总在 `THIRD_PARTY_NOTICES.md`，许可原文在 `third_party_licenses/`（15 份原文）。
  - `src/licenses.rs` 通过 `include_str!` 内嵌许可文本并在「开源许可声明」弹窗（`ModalState::Licenses`）展示。
  - `scripts/build-windows.ps1` 会把 `third_party_licenses/`、`THIRD_PARTY_NOTICES.md`、`LICENSE` 以及运行库 DLL（OpenSSL 两个 DLL 与 `vcruntime140.dll`）复制到 `release-dist/`。
  - 新增开源依赖（尤其字体、图标或 C/C++ 库）时，同步更新上述许可文件，不可删改原始版权声明。随附的 `vcruntime140.dll` 为微软 Visual C++ 运行时组件（非开源），其说明已在 `THIRD_PARTY_NOTICES.md` 第四节注明。
