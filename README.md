# Cubikin

Cubikin 是一个用 Go 实现的单机沙盒运行时，基于 **KVM 和 Cloud Hypervisor** 构建。每个沙盒拥有独立的 Linux 虚拟机和可写根盘。用户可以通过命令行执行任务、保存运行状态、从快照克隆新实例，也可以通过 Kubernetes 声明实例和预热池的期望状态。

[快速开始](#快速开始) · [实例管理](#实例管理) · [Kubernetes 集成](controller/README.md) · [性能基准](docs/benchmarks.md)

## 架构

```mermaid
flowchart LR
    subgraph D["cubikind"]
        API["HTTP API"] --> S["调度器"]
        S --> M["生命周期管理器"]
        API --> M
    end
    subgraph VM["Linux Guest"]
        A["cubikin-agent"] --> P["任务进程"]
    end
    CLI["cubikin CLI"] -->|Unix socket| API
    K["Kubernetes Controller"] -->|Unix socket| API
    M --> FS["根盘与快照存储"]
    M --> V["Cloud Hypervisor / KVM"]
    V -->|启动与恢复| VM
    M <-->|vsock| A
```

`cubikind` 持有本机的 CPU 和内存预算。创建请求优先匹配预热实例，未命中时按可用资源启动新虚拟机。客户端退出后，实例仍由守护进程管理。Guest 内的 `cubikin-agent` 负责启动命令、收集输出和回收任务进程。

Cubikin 适用于单机、受信任的使用环境。所有客户端共享节点预算和本地资源。多节点放置和 GPU 分配仅用于调度模拟。

## 快速开始

### 环境要求

| 组件 | 要求 |
| --- | --- |
| 宿主机 | x86-64 Linux，运行用户可读写 `/dev/kvm` |
| 虚拟化 | Cloud Hypervisor，已验证版本为 v55.0 |
| Guest 内核 | 支持 PVH 启动的 ELF 内核，内建串口、virtio PCI、virtio-blk 和 ext4 驱动，支持 procfs、PID 命名空间及 virtio-vsock |
| 构建工具 | Go 1.22+、GNU coreutils、静态 BusyBox、e2fsprogs、kmod |

### 构建程序与根盘模板

在仓库根目录执行。模板脚本默认使用 `/usr/bin/busybox` 和宿主机当前内核的模块。如果 Guest 内核版本不同，请先安装匹配的模块并设置 `GUEST_RELEASE`。可通过 `BUSYBOX` 指定静态二进制路径。解压 `.ko.zst` 模块还需要 zstd。

```sh
mkdir -p bin data/templates
go build -o ./bin/ ./cmd/cubikind ./cmd/cubikin
CGO_ENABLED=0 go build -o ./bin/cubikin-agent ./cmd/cubikin-agent
CUBIKIN_AGENT="$PWD/bin/cubikin-agent" \
  ./scripts/make-busybox-rootfs.sh data/templates/busybox.img
```

模板只需创建一次。每个新实例使用独立的工作盘，对实例的写入不会改变模板。

### 启动守护进程

将内核和 VMM 路径替换为本机路径。以下配置提供 2 vCPU 和 1,024 MiB 的节点预算，可同时容纳两个默认规格的实例。

```sh
export CUBIKIN_KERNEL=/path/to/vmlinux
export CUBIKIN_VMM=/path/to/cloud-hypervisor
export CUBIKIN_KVM_ROOT="$PWD/data"

./bin/cubikind -root "$CUBIKIN_KVM_ROOT" \
  -kernel "$CUBIKIN_KERNEL" -vmm "$CUBIKIN_VMM" \
  -cpu 2 -memory 1024
```

默认连接地址为 `$XDG_RUNTIME_DIR/cubikin/daemon.sock`。未设置 `XDG_RUNTIME_DIR` 时使用 `$HOME/.cubikin/daemon.sock`。如需自定义地址，在服务端和客户端设置相同的 `CUBIKIN_SOCKET`。

### 执行第一条命令

保持守护进程运行，以同一用户在仓库根目录另开终端。以下示例创建一个 1 vCPU、512 MiB 的实例，在 Guest 中输出 `hello from Cubikin`，随后销毁实例。

```sh
id=$(./bin/cubikin create)
./bin/cubikin exec "$id" -- /bin/busybox echo "hello from Cubikin"
./bin/cubikin list
./bin/cubikin destroy "$id"
```

`exec` 将 `--` 后的程序和参数传给 Guest。命令结束后，客户端返回退出码并分别写出标准输出和标准错误，每路最多 64 KiB。按 Ctrl-C 可取消任务并回收其进程树，沙盒仍可继续使用。

## 实例管理

### 暂停、恢复与克隆

| 操作 | 实例身份 | 状态与资源 |
| --- | --- | --- |
| `pause` / `resume` | 保留原 ID | 保存内存和磁盘状态，暂停期间保留预算 |
| `snapshot` / `clone` | 每次克隆分配新 ID | 从同一快照创建独立实例，每个克隆单独占用预算 |
| `destroy` | 移除实例 | 回收工作盘和预算，显式快照可继续使用 |

以下示例在快照创建后修改源实例。恢复后的源实例输出 `after`，从快照创建的实例输出 `before`。

```sh
id=$(./bin/cubikin create)
./bin/cubikin exec "$id" -- /bin/sh -c 'echo before > /state'
./bin/cubikin snapshot "$id" base
./bin/cubikin exec "$id" -- /bin/sh -c 'echo after > /state'
./bin/cubikin pause "$id"
./bin/cubikin resume "$id"
./bin/cubikin exec "$id" -- /bin/busybox cat /state

clone=$(./bin/cubikin clone base)
./bin/cubikin exec "$clone" -- /bin/busybox cat /state
./bin/cubikin destroy "$clone"
./bin/cubikin destroy "$id"
./bin/cubikin delete-snapshot base
```

停止守护进程前，请先暂停需要保留运行状态的实例。使用同一存储目录重启时，服务会加载已提交的暂停点和显式快照。运行中实例的内存状态会随服务退出而丢失。

### 排队与预热

默认情况下，容量不足时创建请求立即失败。`create -wait` 和 `clone -wait` 支持 FIFO 排队，排队与启动共用 60 秒期限。按 Ctrl-C 可退出队列。

```sh
./bin/cubikin pool -replicas 1 -idle 5m warm
./bin/cubikin pools
```

当 `READY/TARGET` 显示 `1/1` 时，相同规格的请求可以直接取得预热实例。每个实例只交付一次，空闲实例也占用预算。删除池会回收空闲实例，已交付的实例仍由使用者管理。

```sh
id=$(./bin/cubikin create -wait)
./bin/cubikin delete-pool warm
./bin/cubikin destroy "$id"
```

### 运行 Python 脚本

在 x86-64 Ubuntu 上，[Python 模板脚本](scripts/make-python-rootfs.sh) 将系统 Python 3、标准库、动态库和应用目录写入新根盘。假设应用入口为本地的 `app/main.py`，可按以下方式执行。

```sh
./scripts/make-python-rootfs.sh data/templates/busybox.img data/templates/python.img ./app
id=$(./bin/cubikin create -template python)
./bin/cubikin exec "$id" -- /usr/bin/python3 /app/main.py
./bin/cubikin destroy "$id"
```

## 测试

Linux 或 WSL 上安装 Go、C 编译器、GNU coreutils 和 Python 3 后，可在无 KVM 环境运行以下检查。重启测试使用替身进程模拟 VMM。

```sh
go test -race -count=1 ./...
go vet ./...
mkdir -p bin
go build -o ./bin/ ./cmd/cubikind ./cmd/cubikin
python3 tests/e2e/restart.py
```

真实虚拟机的验证流程见[性能基准](docs/benchmarks.md)。[Kubernetes Controller](controller/README.md) 使用独立的 Go 模块和测试环境。

## Acknowledgements

Cubikin 的架构设计与部分实现思路参考了 [TencentCloud/CubeSandbox](https://github.com/TencentCloud/CubeSandbox)，包括沙盒生命周期管理、虚拟机运行时抽象、快照与恢复机制。

Cubikin 聚焦于单机虚拟化沙盒的核心机制，并围绕启动性能、资源调度、预热池及 Kubernetes 集成开展实现与实验。
