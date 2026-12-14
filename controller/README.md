# Cubikin Controller

Cubikin Controller 将 Kubernetes 中的沙盒和预热池声明同步到本机的 `cubikind`。它监听所有命名空间的资源变更，定期检查虚拟机的实际状态，并将调谐结果写回对象的 `status`。

Controller 与守护进程部署在同一台 Linux 主机上，通过 Unix socket 通信。每个集群运行一个 Controller 副本。所有命名空间共享同一台主机的 CPU 和内存预算。

## 资源模型

API 版本为 `cubikin.io/v1alpha1`。两类资源均属于命名空间，完整字段定义见 [CRD](config/crds.yaml)。

| 资源 | 用途 | 可更新字段 | 主要状态字段 |
| --- | --- | --- | --- |
| `Sandbox` | 管理一个沙盒的运行状态 | `spec.desiredState`，默认为 `Running`，可设为 `Paused` | `status.phase`、`status.sandboxID` |
| `SandboxWarmPool` | 维持指定数量的空闲实例 | `spec.replicas`，默认为 1，设为 0 可排空 | `status.phase`、`status.readyReplicas` |

两类资源均须指定 `spec.template`、`spec.cpu` 和 `spec.memoryMiB`。若设置 `spec.snapshot`，模板和资源规格须与该快照一致。以上四个字段在创建后固定，变更时需重建对象。

## 部署

以下命令从仓库根目录执行。需要 Go 1.23+、kubectl 和可访问目标集群的 kubeconfig。先按[快速开始](../README.md#快速开始)准备 BusyBox 模板并启动 `cubikind`。示例中的一个用户实例和一个预热实例合计需要 2 vCPU、1,024 MiB 可用预算。

### 安装资源定义

确认当前上下文指向目标集群，由具备相应权限的用户安装 CRD。

```sh
kubectl config current-context
kubectl apply -f controller/config/crds.yaml
kubectl wait --for=condition=Established \
  crd/sandboxes.cubikin.io crd/sandboxwarmpools.cubikin.io
```

运行 Controller 的身份需要跨命名空间读取和更新上述资源、状态及 finalizer。[RBAC 清单](config/rbac.yaml) 提供 `cubikin-controller` ClusterRole。使用独立身份时，需安装该角色并通过 ClusterRoleBinding 绑定到运行身份。

### 启动控制器

```sh
mkdir -p bin
(cd controller && go build -o ../bin/cubikin-controller .)
./bin/cubikin-controller -sync 5s
```

`-sync` 指定成功调谐后的检查间隔，默认为 10 秒。自定义守护进程地址时，使用 `-socket` 或与守护进程一致的 `CUBIKIN_SOCKET`。

## 管理沙盒

在另一个终端应用[示例清单](config/example.yaml)。待实例进入 `Running` 后，从对象状态获取实例 ID，并在运行 `cubikind` 的主机上执行 Guest 命令。

```sh
kubectl apply -f controller/config/example.yaml
kubectl get sandboxes,sandboxwarmpools
kubectl wait --for=jsonpath='{.status.phase}'=Running sandbox/demo --timeout=120s
id=$(kubectl get sandbox demo -o jsonpath='{.status.sandboxID}')
./bin/cubikin exec "$id" -- /bin/busybox echo ready
```

通过修改期望状态暂停和恢复实例。Controller 会持续维护对象声明的状态，生命周期操作应通过 Kubernetes 提交。

```sh
kubectl patch sandbox demo --type=merge -p '{"spec":{"desiredState":"Paused"}}'
kubectl wait --for=jsonpath='{.status.phase}'=Paused sandbox/demo --timeout=180s
kubectl patch sandbox demo --type=merge -p '{"spec":{"desiredState":"Running"}}'
kubectl wait --for=jsonpath='{.status.phase}'=Running sandbox/demo --timeout=180s
```

删除示例资源时，保持 Controller 和 `cubikind` 在线，直至回收完成。

```sh
kubectl delete -f controller/config/example.yaml
```

## 状态与恢复

Controller 用对象 UID 关联本地资源。创建响应丢失时，重试可找回已分配的实例。同名对象删除后重新创建会获得新的 UID。Controller 在申请资源前写入 `cubikin.io/cleanup` finalizer，确认本地资源已回收后才移除它。

| 现象 | 检查与处理 |
| --- | --- |
| 对象处于 `Pending` | 查看 `status.message`，核对模板、快照、节点预算和 socket。对比 `status.observedGeneration` 与 `metadata.generation`，确认控制器是否已处理最新规格。 |
| 预热池处于 `Scaling` | 比较 `status.readyReplicas` 和 `spec.replicas`，检查空闲预算及 `status.message`。补池完成后状态为 `Ready`。 |
| 守护进程重启或虚拟机退出 | 已提交的暂停点可恢复原实例。失效的运行实例会按规格重新创建，需重新读取 `status.sandboxID`，原有运行时写入可能丢失。 |
| 资源删除未完成 | 检查 Controller 日志和本地服务可用性。清理失败会保留 finalizer，Controller 会重试。 |

## 集成测试

Controller 是独立的 Go 模块。以下脚本通过 envtest 启动临时 kube-apiserver 和 etcd，使用模拟虚拟机和真实临时文件，执行竞态测试与静态检查。测试无需现有集群。

```sh
./scripts/test-controller.sh
```

Linux amd64 首次运行会下载并校验 envtest 1.32.0。可用 `KUBEBUILDER_ASSETS` 指定已有二进制目录。使用真实虚拟机时，先设置 `CUBIKIN_KERNEL`、`CUBIKIN_VMM` 和 `CUBIKIN_KVM_ROOT` 的绝对路径，并预留最多 3 vCPU、1,536 MiB 的虚拟机容量。

```sh
CUBIKIN_CONTROLLER_KVM=1 ./scripts/test-controller.sh
```
