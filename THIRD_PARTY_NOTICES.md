# Third-Party Notices（第三方开源软件声明）

本项目（Kafka Client）自有代码采用 **MIT License**（见根目录 `LICENSE`）发布。本项目编译链接并分发了以下第三方开源组件，特此保留其版权声明、许可条件与归属说明。

为遵守 MIT、Apache-2.0、BSD-2-Clause、ISC 及 SIL Open Font License 1.1 等许可证对二进制分发的要求：

1. 完整许可证原文保存在源码仓库的 **`third_party_licenses/`** 目录中；
2. 打包脚本 `scripts/build-windows.ps1` 会将 **`third_party_licenses/`**、**`THIRD_PARTY_NOTICES.md`** 和 **`LICENSE`** 一并复制到 `release-dist/` 分发目录（请随程序一起分发，勿单独剥离）；
3. 所有上述许可证原文也已通过 `include_str!` **内嵌进可执行文件**，在应用界面点击顶部栏「**开源许可**」按钮即可随时查阅（即使只复制单个 exe 文件也不会丢失许可证文本）。

---

## 一、界面与渲染组件

### 1. GPUI 及平台渲染子包（`gpui`, `gpui_platform_windows`, `gpui_renderer_d3d11` 等）

- **来源**：Zed Industries / Zed GPUI（经 Ely 维护的 `ely-gpui-pre` 同源补丁分支使用）
- **许可证**：Apache License 2.0
- **版权归属**：Copyright (c) 2022-2025 Zed Industries, Inc.
- **许可文本**：`third_party_licenses/GPUI-Apache-2.0.txt`、`GPUI-Platform-Windows-Apache-2.0.txt`、`GPUI-Renderer-D3D11-Apache-2.0.txt`

### 2. Ely GPUI Components（`ely-core` 组件库）

- **来源**：ELY Open Source（`Ely-GPUI-Components`）
- **许可证**：MIT License
- **版权归属**：Copyright (c) 2026 Ely GPUI Component contributors
- **许可文本**：`third_party_licenses/Ely-Core-MIT.txt`

### 3. 界面图标：Lucide Icons（含部分源自 Feather 的图标）

- **来源**：Ely 组件库内置的 Lucide SVG 图标集
- **许可证**：ISC License（源自 Feather 的图标另包含 MIT License 声明，完整文本已合并保留）
- **版权归属**：Copyright (c) 2026 Lucide Icons and Contributors；Feather 衍生图标 Copyright (c) 2013-present Cole Bemis
- **许可文本**：`third_party_licenses/Lucide-and-Feather-Icons.txt`

### 4. 内嵌字体（由 `ely-core` 的 `fonts` 特性编译进二进制）

| 字体 | 许可证 | 版权归属 | 许可文本文件 |
|---|---|---|---|
| Inter | SIL Open Font License 1.1 | Copyright (c) 2016 The Inter Project Authors (https://github.com/rsms/inter) | `Inter-OFL.txt` |
| JetBrains Mono | SIL Open Font License 1.1 | Copyright 2020 The JetBrains Mono Project Authors (https://github.com/JetBrains/JetBrainsMono) | `JetBrainsMono-OFL.txt` |
| IBM Plex Sans | SIL Open Font License 1.1（Reserved Font Name "Plex"） | Copyright © 2017 IBM Corp. with Reserved Font Name "Plex" | `IBMPlexSans-OFL.txt` |

> SIL OFL 合规说明：上述字体仅作为软件内嵌字体随应用一起分发，不单独作为字体产品出售，也未修改其字体文件。OFL 许可文本与版权声明已完整附带。

---

## 二、Kafka 协议栈与加密库

### 5. rdkafka（Rust 客户端封装 crate）

- **许可证**：MIT License
- **版权归属**：Copyright (c) 2016 Federico Giraud
- **许可文本**：`third_party_licenses/rdkafka-Rust-MIT.txt`

### 6. librdkafka（静态链接的 Kafka C 驱动）

- **许可证**：BSD 2-Clause License
- **版权归属**：
  ```
  Copyright (c) 2012-2022, Magnus Edenhill
                2023, Confluent Inc.
  All rights reserved.
  ```
- **许可文本**：`third_party_licenses/librdkafka-BSD-2-Clause.txt`
- **librdkafka 内置第三方子组件**：`librdkafka` 静态编译时包含 cjson、crc32c、fnv1a、hdrhistogram、lz4、murmur2、nanopb、opentelemetry、pycrc、queue、regexp、snappy、tinycthread、wingetopt 等第三方代码片段。其各自版权声明与许可证文本完整收录于 **`third_party_licenses/librdkafka-bundled-LICENSES.txt`**，并已随本软件分发。

### 7. OpenSSL（SSL/TLS 与 SASL SCRAM 加密后端）

- **版本**：3.4.8（MSVC 构建）
- **许可证**：Apache License 2.0
- **版权归属**：Copyright (c) 1998-2025 The OpenSSL Project Authors. All Rights Reserved.
- **许可文本**：`third_party_licenses/OpenSSL-Apache-2.0.txt`

### 8. zlib（随 librdkafka 静态链接的压缩库）与 libz-sys

- **zlib 许可证**：Zlib License
- **版权归属**：Copyright (C) 1995-2026 Jean-loup Gailly and Mark Adler
- **许可文本**：`third_party_licenses/zlib-LICENSE.txt`
- **Rust 绑定 `libz-sys`**：MIT / Apache-2.0 双许可（MIT 文本见 `third_party_licenses/libz-sys-MIT.txt`，Apache-2.0 文本见 `GPUI-Apache-2.0.txt`）。

---

### 9. 网络与系统调用依赖（反馈功能新增）

- `ureq`（HTTP 客户端，用于 GitHub Issues API）：MIT / Apache-2.0；其底层 TLS 使用 `rustls`（Apache-2.0 / ISC / MIT）与 `ring`（Apache-2.0 AND ISC，含 BoringSSL/OpenSSL 衍生版权归属）；`ring` 的完整许可及第三方归属声明已原样保存在 `third_party_licenses/ring-LICENSE.txt` 中，并内嵌于应用内「开源许可」弹窗。
- `open`（调用系统默认浏览器打开链接）：MIT License。
- `regex`（日志脱敏与内容过滤）：MIT / Apache-2.0。

---

## 三、其他 Rust 传递依赖

通过 Cargo 构建时链接的其他 Rust crates（`tokio`, `serde`, `serde_json`, `chrono`, `csv`, `regex`, `base64`, `uuid`, `tracing`, `tracing-subscriber`, `futures`, `rfd` 等及其传递依赖）采用宽松的 MIT / Apache-2.0 / BSD-2-Clause / BSD-3-Clause / ISC / Zlib / Unicode 等许可证。具体版本清单记录在仓库 `Cargo.lock` 中，各 crate 的许可与版权信息见各自 crates.io 及代码仓库页面。

---

## 四、随包附带的 Microsoft 运行时组件（非开源组件说明）

为保证在未预装 VC++ Redistributable 的 Windows 系统上可直接运行，`release-dist/` 目录会随附 `vcruntime140.dll`。该文件来自 Visual Studio 安装目录下的 `VC/Redist/MSVC/.../x64/Microsoft.VC*.CRT/`（Microsoft Visual C++ 可再发行运行时组件），依据 Microsoft Visual Studio 许可协议的应用本地分发（app-local redistribution）条款随本应用分发。其版权归 Microsoft Corporation 所有，不采用本仓库的 MIT 开源许可证，亦不移除或修改其原始数字签名与版权信息。

Apache Kafka 是 Apache Software Foundation 的商标。本项目为独立第三方客户端工具，与 Apache Software Foundation 无隶属或官方背书关系。
