# Cubikin

Cubikin 是一个用 Go 实现的单机 Linux 沙盒，参考了 [CubeSandbox](https://github.com/TencentCloud/CubeSandbox) 的生命周期设计。它通过 Cloud Hypervisor 和 KVM 启动虚拟机，为每个实例准备独立的可写根盘，通过 vsock 在 Guest 中执行命令。

在一台 2 vCPU 的嵌套 KVM 主机上，30 组配对测试中，从请求创建到 Guest 返回首条命令的 P50 从冷启动的 **1,764 ms** 降至快照克隆的 **219 ms**。详见[测试方法、开销与预热池表现](docs/benchmarks.md)。

## 工作方式

- [CLI](cmd/cubikin) 和可选的 [Kubernetes Controller](controller/README.md) 通过 Unix socket 调用常驻服务 [cubikind](cmd/cubikind)。
- [调度器](internal/scheduler) 负责排队、预留资源和补充预热池。[Manager](internal/sandbox) 管理实例状态与预算，协调[文件存储](internal/filestorage)和 [Cloud Hypervisor](internal/cloudhypervisor)。
- [Guest 代理](cmd/cubikin-agent) 执行命令并返回标准输出、标准错误和退出码。取消命令会回收本次任务的进程树。

项目适用于可信环境下的单机实验。多节点放置和 GPU 分配在调度器测试中模拟，实际服务只管理本机 CPU 和内存。

## 无需 KVM 的本地验证

在 Linux 或 WSL 上使用 Go 1.22+、C 编译器、GNU coreutils 和 Python 3。从仓库根目录执行以下命令。重启测试会运行真实的客户端和守护进程，用替身进程模拟 VMM。

```sh
go test -race -count=1 ./...
go vet ./...
mkdir -p bin
go build -o ./bin/ ./cmd/cubikind ./cmd/cubikin
python3 tests/e2e/restart.py
```

Controller 是独立的 Go 1.23+ 模块，使用 `./scripts/test-controller.sh` 另行测试。

## 在 KVM 上运行

准备可读写 `/dev/kvm` 的 x86-64 Linux 主机、Cloud Hypervisor（实测 v55.0）和支持 PVH 启动的 Guest ELF 内核。内核需要内建串口、virtio PCI、virtio-blk 和 ext4 驱动，支持 procfs、PID 命名空间和 virtio-vsock。

先安装静态 BusyBox、e2fsprogs 和 kmod。模板脚本默认读取 `/usr/bin/busybox` 和当前内核的模块。可用 `BUSYBOX` 和 `GUEST_RELEASE` 指定其他路径和已安装的 Guest 内核模块版本，解压 `.ko.zst` 还需要 zstd。

```sh
mkdir -p bin data/templates
go build -o ./bin/ ./cmd/cubikind ./cmd/cubikin
CGO_ENABLED=0 go build -o ./bin/cubikin-agent ./cmd/cubikin-agent
CUBIKIN_AGENT="$PWD/bin/cubikin-agent" ./scripts/make-busybox-rootfs.sh data/templates/busybox.img

export CUBIKIN_KERNEL=/path/to/vmlinux
export CUBIKIN_VMM=/path/to/cloud-hypervisor
export CUBIKIN_KVM_ROOT="$PWD/data"
./bin/cubikind -root "$CUBIKIN_KVM_ROOT" -kernel "$CUBIKIN_KERNEL" -vmm "$CUBIKIN_VMM" -cpu 2 -memory 1024
```

将上面的内核与 VMM 路径换成本机路径。模板只需制作一次。保持服务运行，以同一用户在仓库根目录另开终端。自定义 socket 时，两个终端需设置相同的 `CUBIKIN_SOCKET`。

```sh
id=$(./bin/cubikin create -wait)
./bin/cubikin exec "$id" -- /bin/busybox echo ready
./bin/cubikin snapshot "$id" ready
./bin/cubikin pause "$id"
./bin/cubikin resume "$id"
./bin/cubikin destroy "$id"

branch=$(./bin/cubikin clone -wait ready)
./bin/cubikin exec "$branch" -- /bin/busybox echo restored
./bin/cubikin destroy "$branch"
./bin/cubikin delete-snapshot ready
```

- **暂停与恢复**保留原实例 ID 和预算。守护进程重启后会从同一存储根加载已提交的暂停点和显式快照。需要保留内存状态时，请在停止服务前暂停实例。
- **快照与克隆**允许从同一快照创建多个独立实例。用 `./bin/cubikin list` 和 `./bin/cubikin snapshots` 查看当前状态。
- **排队与预热**默认在容量不足时立即报错，`-wait` 开启 FIFO 排队，Ctrl-C 可取消。用 `./bin/cubikin pool -replicas 1 -idle 5m warm` 预热一台，`./bin/cubikin pools` 查看状态，`./bin/cubikin delete-pool warm` 回收空闲实例。预热实例也占用节点预算。
- **Python 模板**可在 x86-64 Ubuntu 上用 `./scripts/make-python-rootfs.sh data/templates/busybox.img data/templates/python.img ./app` 构建。用 `create -template python` 创建实例后，通过 `exec` 执行 `/usr/bin/python3 /app/main.py`。
