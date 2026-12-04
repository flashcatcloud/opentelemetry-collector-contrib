# Go & Kubernetes 专项推前审查清单

仅当本分支 diff 涉及 Go 后端、K8s 组件、容器运行时或 Helm/DaemonSet 清单时加载此清单。

## 1. 安全边界与凭据流向（Go / K8s）
- **CA 信任域分离**：不得把 API Server CA（`/var/run/secrets/kubernetes.io/serviceaccount/ca.crt`）无条件等同于目标服务（如 kubelet serving cert）的签发 CA；需支持独立 CA 配置，并在单测中覆盖“两套独立 CA 时默认拒绝、显式配置后通过”。
- **HTTP 重定向隔离**：是否禁止或隔离了 HTTP 3xx 重定向，防止 `RoundTripper` 在重定向跳重新附加 `Authorization` 头。
- **K8s RBAC 真实最小权限与防呆**：
  - 不得把宽权限误标为“最小只读权限”（典型陷阱：`nodes/proxy` 的 `get` 同时允许通过 kubelet WebSocket `GET` 执行 `exec`/`attach`/`portForward`；K8s 1.33+ 细粒度授权应默认授予 `nodes/pods` + `nodes/configz` 的 `get`，旧集群回退必须显式 opt-in 并标注风险）。
  - 检查 `rbac.create=true` 且未指定专用 `ServiceAccount` 时是否会静默绑定到命名空间 `default` SA。
- **路径与命名空间逃逸**：跨 namespace 逃逸路径（如 `0::/../..`）是否显式报错拒绝，而不是静默降级或折叠为根路径 `/`。

## 2. 真实生产环境契约 vs Mock 盲区（Go / K8s）
- **TLS 单测盲区**：`httptest.NewTLSServer` 默认证书自带 `127.0.0.1` SAN 且全进程共用同一张证书——若不单独生成 CA 与仅含节点 IP/DNS SAN 的证书，测不出 SAN 不匹配与伪造证书拦截。
- **跨发行版 / 容器运行时兼容**：
  - K8s：标准 kubeadm（自签 vs `serverTLSBootstrap`）/ K3s / 云托管 K8s（EKS/ACK/GKE）；
  - 容器运行时：containerd / Docker（`cri-dockerd`、`/var/run -> /run` 软链、私有 cgroup v2 namespace）；
  - 容器视角：`HOST_MOUNT_PREFIX` 挂载 vs 宿主机 `/sys` 直挂到容器 `/sys`（Docker cgroup v2 下即使直挂 `/sys` 仍处于私有 cgroupns，需用 `os.SameFile("/sys/fs/cgroup", "/proc/1/root/sys/fs/cgroup")` 兼容直挂模式，不能硬编码强制要求 `HOST_MOUNT_PREFIX`）、空本地目录遮蔽、无客户端证书场景。
- **配置与部署清单闭环**：
  - 检查随附默认配置（`*.conf`、`values.yaml` 等）是否仍显式配置旧路径/旧开关，导致按仓库清单直接部署走不到新分支；
  - 若依赖 K8s RBAC（`ServiceAccount` / `ClusterRole` / `ClusterRoleBinding`）、Downward API 环境变量、挂载卷等，核查 DaemonSet YAML 与 Helm Chart 是否提供可执行资源或显式示例。

## 3. Go 并发、资源与多入口同步
- 竞态、goroutine / OS 线程 / FD / context 泄漏、热路径不必要 syscall 或分配；
- 错误处理是否掩盖根因（如端口为 `0` 误打 `:0`）；
- 给共享结构或配置新增字段时，必须 `git grep` 核对所有 `cmd/*` 入口及其独立配置 struct、校验逻辑与环境变量回退是否全部同步。

## 4. Go CI Lint 高频项
- `gofmt` / `goimports` / `gofumpt`；
- `gocritic`（如 `emptyStringTest`：用 `s == ""` 而非 `len(s) == 0`）；
- `gosec`（`G101` 含 `Token`/`Secret` 命名常量若为标准路径需加 `// #nosec G101 -- <reason>`；`G402` 生产与测试代码中的 `&tls.Config{}` 均需显式设置 `MinVersion: tls.VersionTLS12`）。
