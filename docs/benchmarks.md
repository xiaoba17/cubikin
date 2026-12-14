# 启动与交付性能

2026-12-14 在一台 2 vCPU 的 GCP 嵌套 KVM 主机上测量。宿主机使用 Linux 7.0.0-1021-gcp、ext4、Cloud Hypervisor v55.0 和 Go 1.27.5，测试程序关闭 cgo。每台 VM 使用 1 vCPU、512 MiB 内存和独立的 64 MiB BusyBox 根盘。两条路径都全量复制根盘，保留宿主机页缓存。

## 单实例启动

[配对测试](../internal/cloudhypervisor/compare_test.go)串行运行，每对交换冷启动与克隆的先后顺序。跳过 3 对预热样本，统计后续 30 对。从调用 Manager 计时到 Guest 成功返回 `/bin/busybox echo ready`。每轮另行检查内存标记、磁盘隔离和销毁后的预算。表内单位为毫秒。

| 路径 | 根盘准备均值 | 等待就绪均值 | 首条命令均值 | 全程均值 | 全程 P50 | 全程 P95 |
|---|---:|---:|---:|---:|---:|---:|
| 冷启动 | 6.23 | 1,769.03 | 6.44 | 1,782.17 | 1,763.51 | 2,263.82 |
| 快照克隆 | 6.43 | 208.75 | 5.06 | 220.93 | 219.20 | 222.36 |

克隆的全程 P50 降低 **87.6%**。平均节省的 1,561 ms 中，约 1,560 ms 来自等待就绪阶段。首轮冷启动的 Guest 在内核启动约 1.2 秒后才执行 init。克隆跳过了引导，等待时间包含内存和设备恢复以及 vsock 探测。

捕获就绪快照耗时 281 ms，逻辑大小 576 MiB，实际占用约 519 MiB。从零创建种子实例、写入标记、捕获快照并销毁种子共耗时 2,074 ms。按本轮平均耗时差计算，串行克隆两次可摊平这笔时间成本。

## 突发请求

[突发测试](../internal/cloudhypervisor/burst_test.go)固定总预算为 2 vCPU 和 1,024 MiB。每种策略执行 15 批，每批同时提交 8 个请求，交付后持有 100 ms 再销毁。480 个请求全部成功。交付延迟包括排队时间，计时到首条命令返回，统计包含未命中请求。

| 策略 | 命中 / 请求 | 交付 P50 (ms) | 交付 P95 (ms) | 成功请求/秒 | 空闲 VMM 平均合计 RSS (MiB) |
|---|---:|---:|---:|---:|---:|
| 冷启动 | 0 / 120 | 9,102.9 | 14,267.4 | 0.56 | 0 |
| 克隆 | 0 / 120 | 1,009.1 | 1,671.0 | 4.51 | 0 |
| 克隆 + 预热 1 台 | 15 / 120 | 732.9 | 1,406.5 | 5.30 | 518.2 |
| 克隆 + 预热 2 台 | 30 / 120 | 685.2 | 1,354.8 | 5.47 | 1,036.4 |

命中预热池时交付 P50 约 11 ms。把预热数量从 1 台提高到 2 台，每批多一个请求可以直接命中，整体 P95 再下降 3.7%，空闲 RSS 增加约 518 MiB。两台空闲 VM 会占满调度预算。

P50 取中位数，P95 取最近秩。吞吐统计包含持有与销毁，排除批前补池，仅反映这组突发负载。RSS 是批前各 VMM 的 VmRSS 之和，可能重复计算共享页。

## 复跑

按 [README](../README.md) 准备带代理的 BusyBox 模板，设置 `CUBIKIN_KERNEL`、`CUBIKIN_VMM`、`CUBIKIN_KVM_ROOT`。在空闲主机的仓库根目录执行以下脚本，需要 Bash、Python 3 和 debugfs。

```sh
./scripts/verify-kvm.sh
```

脚本复制模板到独立目录，先验证生命周期与守护进程，再运行启动、排队和突发测试。它会在 `kvm-results-*` 下保存主机信息、日志、CSV 和汇总。设置 `CUBIKIN_CONTROLLER_KVM=1` 可追加 [Controller 测试](../controller/README.md)。

没有 KVM 时，可用相同采样器检查统计流程。以下命令生成模拟数据，仅用于功能验证。

```sh
out=$(mktemp -d)
CUBIKIN_SIM_COMPARE_CSV="$out/comparison.csv" CUBIKIN_SIM_CSV="$out/burst.csv" \
  go test -count=1 -run '^TestSimulated(Comparison|Burst)$' ./internal/cloudhypervisor
python3 scripts/compare-startup.py "$out/comparison.csv"
python3 scripts/report-burst.py "$out/burst.csv"
```
