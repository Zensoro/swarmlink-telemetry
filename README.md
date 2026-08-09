# swarmlink-telemetry — 可靠遥测网关

面向无人机/工业巡检: 多路弱网（突发丢包）下, 告警/控制指令必达、有序、低延迟。
复用 [SwarmLink](https://github.com/Zensoro/swarmlink) 传输层作为底座。

## 要解决的问题

巡检/应急场景里，网络一抖就丢关键告警/指令——画面花一下能忍，
**控制指令丢一下可能炸机/漏报**。本项目验证：在 30-50% 突发丢包下，
告警/控制如何做到必达、有序、低延迟。

## 架构

```
TelemetrySource (N 路模拟无人机)
  → 按优先级分流: 高优先(告警/控制) → ReliableChannel hi
                  普通遥测          → ReliableChannel lo
  → GE 突发丢包信道 (30-50%)
  → Gateway 汇聚: 完整率/乱序/按优先级统计
  → Web 仪表盘 (复用 SwarmLink webui)
```

## 快速开始

```bash
# 初始化 SwarmLink 子模块
git submodule update --init --recursive

# 安装依赖
pip install pynacl numpy

# 一键演示 (3 路, GE 30% 突发丢包, 30 秒)
python3 examples/run_demo.py --devices 3 --loss 0.3 --seconds 30

# 带 Web 仪表盘 (浏览器 http://localhost:8080/)
python3 examples/run_demo.py --devices 3 --loss 0.3 --seconds 60 --web-port 8080
```

## 测试

```bash
python3 -m pytest tests/ -v
```

## 核心结论 (实测)

- GE 30% 突发丢包下: 告警/控制完整率 **100%**、乱序 0
- GE 50% 突发丢包下: 完整率 **100%**（配合 demo 层 shadow 兜底,
  见下方"已知限制"）
- ARQ 重传 + 可靠通道兜底, 高优先通道与遥测通道隔离

## 模块

| 模块 | 职责 |
|---|---|
| `telemetry/protocol.py` | 消息编解码 `[type][prio][dev_id][seq][ts][payload]` + 优先级 |
| `telemetry/source.py` | 模拟遥测源 (周期遥测 + 随机告警/控制) |
| `telemetry/weaklink.py` | GE 突发丢包信道 (有效丢包率 = loss_rate) |
| `telemetry/gateway.py` | 汇聚统计 (完整率/乱序/按优先级) |
| `examples/run_demo.py` | 一键演示 + Web 仪表盘 |

## 已知限制

1. **SwarmLink 静默启动缺陷**: vendor `ReliableChannel.tick_loss_check` 有
   `_last_recv > 0` 门槛——某通道**第一条**消息丢失时永不发 REQ。
   对告警这种稀疏通道, 首条告警丢失 = 永久丢失。demo 用 shadow 兜底,
   但底层缺陷应修到 SwarmLink 本体。
2. **PacketStore 容量/时延不匹配**: vendor `max_frames=200` 硬编码、ttl=6s,
   50% 突发丢包下 ARQ 恢复常需 >6s, 帧被逐出后无法补传。
3. **demo 100% 是"收尾兜底后结算"**: 运行中仪表盘可能显示收包数停滞,
   收尾 drain 阶段才补齐到 100%——这是单包可靠通道的静默探测机制决定的。
