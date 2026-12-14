# Cubikin Controller

Controller 通过本机 Unix socket 将 Kubernetes 的 `Sandbox` 和 `SandboxWarmPool` 同步到一个 `cubikind`。使用单个 Controller 副本，所有命名空间共享节点预算。以下命令均从仓库根目录执行。

## 本地测试

这个独立 Go 模块需要 Go 1.23+。运行 `./scripts/test-controller.sh` 会启动临时 kube-apiserver 和 etcd，执行竞态测试与静态检查。Linux amd64 首次运行会下载并校验 envtest 1.32.0，也可以用 `KUBEBUILDER_ASSETS` 指定已有目录。测试无需连接现有集群。

默认使用模拟 VM 和真实临时文件。设置 `CUBIKIN_CONTROLLER_KVM=1` 并配置 Guest 内核、VMM 和模板路径可启用真实后端，测试最多同时使用三台 512 MiB 的 VM。

## 接入测试集群

先准备 BusyBox 模板，启动至少有 2 vCPU、1024 MiB 预算的守护进程。确认 kubectl 上下文指向测试集群，且运行 Controller 的身份有权管理相关资源。[rbac.yaml](config/rbac.yaml) 提供 ClusterRole，使用独立身份时需要另行绑定。

```sh
kubectl apply -f controller/config/crds.yaml
kubectl wait --for=condition=Established crd/sandboxes.cubikin.io crd/sandboxwarmpools.cubikin.io
(cd controller && go build -o ../bin/cubikin-controller .)
./bin/cubikin-controller -sync 5s
```

另开终端，创建一个实例和一个预热池。删除资源时保持 Controller 与守护进程运行，等待 finalizer 完成清理。

```sh
kubectl apply -f controller/config/example.yaml
kubectl get sandboxes,sandboxwarmpools
kubectl wait --for=jsonpath='{.status.phase}'=Running sandbox/demo --timeout=120s
id=$(kubectl get sandbox demo -o jsonpath='{.status.sandboxID}')
./bin/cubikin exec "$id" -- /bin/busybox echo ready
kubectl patch sandbox demo --type=merge -p '{"spec":{"desiredState":"Paused"}}'
kubectl wait --for=jsonpath='{.status.phase}'=Paused sandbox/demo --timeout=180s
kubectl patch sandbox demo --type=merge -p '{"spec":{"desiredState":"Running"}}'
kubectl wait --for=jsonpath='{.status.phase}'=Running sandbox/demo --timeout=180s
kubectl delete -f controller/config/example.yaml
```

## 调谐与恢复

- 创建后模板、快照、CPU 和内存固定。修改 `desiredState` 以暂停或恢复实例，修改 `replicas` 以调整预热数量。
- Controller 先写入 finalizer，再用对象 UID 申请资源。响应丢失时重试可以找回已有实例，同名重建会使用新的 UID。清理失败时保留 finalizer 并重试。
- 守护进程重启后可以找回已提交的暂停点。此前运行中的实例或意外退出的 VM 会按规格补建，实例 ID 和运行状态会改变。诊断时查看对象的 `status.phase` 与 `status.message`。
