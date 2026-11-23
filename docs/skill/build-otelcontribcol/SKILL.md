---
name: build-otelcontribcol
description: 按 OpenTelemetry Collector Contrib 官方 OCB 流程编译全组件二进制文件，支持同时构建 Linux x86_64 (amd64) 与 Linux ARM64 (arm64) 静态二进制及产物校验。当用户需要打包、交叉编译或发布 otelcontribcol（x86 / ARM）二进制时使用此 skill。
---

# 编译官方格式 `otelcontribcol` 二进制（x86_64 & ARM64）

本 skill 指导按本仓库官方 `Makefile` + OCB（OpenTelemetry Collector Builder）流程，编译包含当前分支全部本地改动（如 `tailsamplingprocessor` spool 模式、`dorisexporter` 等）的全组件静态二进制文件，覆盖 **Linux x86 (`amd64`)** 与 **Linux ARM (`arm64`)** 双架构。

## 官方打包机制

本仓库编译入口位于根目录 `Makefile` 的 `genotelcontribcol`、`otelcontribcol` 与 `otelcontribcollite` 目标：

1. **注入本地模块替换**：运行 `./internal/buildscripts/ocb-add-replaces.sh otelcontribcol`，基于 `cmd/otelcontribcol/builder-config.yaml` 生成 `cmd/otelcontribcol/builder-config-replaced.yaml`，将仓库内全部本地子模块通过 `replace` 指向当前工作树。
2. **预填校验和**：汇总仓库内所有 `go.sum` 到 `cmd/otelcontribcol/go.sum`。
3. **OCB 生成入口源码**：通过 `go tool go.opentelemetry.io/collector/cmd/builder --skip-compilation` 在 `cmd/otelcontribcol/` 下生成 `main.go`、`components.go`、`go.mod` 等文件。
4. **静态交叉编译**：使用 `GO111MODULE=on CGO_ENABLED=0 go build -trimpath -ldflags="-s -w"` 编译无 CGO 依赖、去除符号表与 DWARF 调试信息的发布版二进制（与正式 release 一致）。

> 所有生成文件（`cmd/otelcontribcol/builder-config-replaced.yaml`、`components.go`、`main.go`、`go.mod`、`go.sum` 及 `bin/`）均已被 `.gitignore` 忽略，不会污染 `git status`。

## 前置检查

执行编译前先核对环境：

```bash
go version                     # 需满足当前仓库 go.mod 的 Go 版本要求
df -h .                        # 建议预留 >= 4 GiB 磁盘空间（双架构产物合计约 800 MiB）
git status -s                  # 确认当前分支与代码状态符合预期
```

## 编译步骤

### 方式一：直接使用内置脚本（推荐，一次生成源码、连续编双架构）

在仓库根目录执行：

```bash
# 默认同时编译 linux/amd64 与 linux/arm64（发布版 -s -w）
./docs/skill/build-otelcontribcol/scripts/build.sh

# 如需同时打 tar.gz 包并生成 SHA256SUMS.txt
./docs/skill/build-otelcontribcol/scripts/build.sh --tar

# 如需保留调试符号（对应 make otelcontribcol）
./docs/skill/build-otelcontribcol/scripts/build.sh --debug

# 自定义目标架构列表（例如增加 macOS ARM64）
./docs/skill/build-otelcontribcol/scripts/build.sh --targets "linux/amd64 linux/arm64 darwin/arm64"
```

### 方式二：手动分步执行官方 Makefile 命令

1. **生成一次 OCB 源码**（只需执行一次，避免双架构重复拉取依赖）：

   ```bash
   make genotelcontribcol
   ```

2. **编译 Linux x86 (`amd64`)**：

   ```bash
   (cd ./cmd/otelcontribcol && \
     GO111MODULE=on CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
     go build -trimpath -ldflags="-s -w" -o ../../bin/otelcontribcol_linux_amd64 .)
   ```

3. **编译 Linux ARM (`arm64`)**：

   ```bash
   (cd ./cmd/otelcontribcol && \
     GO111MODULE=on CGO_ENABLED=0 GOOS=linux GOARCH=arm64 \
     go build -trimpath -ldflags="-s -w" -o ../../bin/otelcontribcol_linux_arm64 .)
   ```

> 也可以直接调用两次官方目标：`make otelcontribcollite GOOS=linux GOARCH=amd64` 与 `make otelcontribcollite GOOS=linux GOARCH=arm64`（每次都会重新执行 `genotelcontribcol`，耗时略长）。

## 产物校验清单

编译完成后必须逐项核对：

```bash
# 1. 检查文件大小与架构（确认静态链接、架构正确）
ls -lh bin/otelcontribcol_linux_amd64 bin/otelcontribcol_linux_arm64
file bin/otelcontribcol_linux_amd64 bin/otelcontribcol_linux_arm64
# 预期：
#   otelcontribcol_linux_amd64: ELF 64-bit LSB executable, x86-64, ..., statically linked, stripped
#   otelcontribcol_linux_arm64: ELF 64-bit LSB executable, ARM aarch64, ..., statically linked, stripped

# 2. 计算 SHA-256 校验和
shasum -a 256 bin/otelcontribcol_linux_amd64 bin/otelcontribcol_linux_arm64

# 3. 核对关键组件已使用本地分支代码编入
grep -E "tailsamplingprocessor|dorisexporter" cmd/otelcontribcol/components.go cmd/otelcontribcol/go.mod

# 4. 确认工作树未被污染
git status -s
```

在对应架构的目标机器上可进一步验证：

```bash
./otelcontribcol_linux_amd64 --version
./otelcontribcol_linux_amd64 components | grep -E "tail_sampling|doris"
```

## 常见问题

- **首次构建下载依赖慢**：可提前配置 `GOPROXY`（如 `export GOPROXY=https://goproxy.cn,direct`）后再运行。
- **需要同时输出压缩发布包**：添加 `--tar` 参数，会在 `bin/` 下生成 `otelcontribcol_<os>_<arch>.tar.gz` 与 `bin/SHA256SUMS.txt`。
- **只需最小组件二进制（非全量 contrib）**：不要修改 `cmd/otelcontribcol/builder-config.yaml`；请另建独立 manifest 配合 `go tool go.opentelemetry.io/collector/cmd/builder` 构建。
