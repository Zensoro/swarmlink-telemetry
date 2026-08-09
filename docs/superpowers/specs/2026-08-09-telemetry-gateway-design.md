# swarmlink-telemetry 设计文档（可靠遥测网关）

> 日期: 2026-08-09
> 状态: 已批准（用户确认）
> 关联: [SwarmLink](https://github.com/Zensoro/swarmlink) 传输层底座

## 1. 定位与一句话

面向无人机/工业巡检的**可靠遥测网关**：在多路弱网（突发丢包）下，
保证告警与控制指令**必达、有序、低延迟**，并提供可量化的完整率指标。
SwarmLink 提供可靠传输底座，本仓库在其上增加"遥测协议层 + 优先级语义 + 汇聚统计"。

## 2. 架构（三层）

```
┌─ 发送端 (模拟 N 路无人机遥测源) ─┐
│  TelemetrySource (随机/脚本化数据)│
│  → 协议层封装 (type/prio/seq/ts)  │
│  → SwarmLink ReliableChannel      │
└──────────┬───────────────────────┘
           │ GE 突发丢包 (30-50%) 模拟弱网信道
┌──────────▼───────────────────────┐
│  汇聚端 (地面站)                   │
│  ReliableChannel 接收             │
│  → 协议层解析                     │
│  → 优先级队列 → 交付回调          │
│  → 统计: 完整率/顺序/延迟          │
└──────────┬───────────────────────┘
           │
┌──────────▼───────────────────────┐
│  Web 仪表盘 (复用 swarmlink webui)│
│  展示: 各路完整率/延迟/告警流      │
└──────────────────────────────────┘
```

## 3. 组件清单

| 组件 | 职责 | 复用/新增 |
|---|---|---|
| `telemetry/protocol.py` | 消息编解码: `[type][prio][dev_id][seq][ts][payload]` | **新增** |
| `telemetry/source.py` | 模拟 N 路遥测源（周期遥测 + 随机告警 + 控制指令） | **新增** |
| `telemetry/gateway.py` | 汇聚端: 解析 + 按优先级交付 + 统计 | **新增** |
| 高优先通道 | 告警/控制独立 ReliableChannel（与遥测隔离） | 复用 SwarmLink |
| 传输 | 复用 `protocol.multiplex.ReliableChannel` | 复用 SwarmLink |
| 弱网 | 复用 `protocol.ge_model.GilbertElliott` | 复用 SwarmLink |
| 仪表盘 | 复用 `webui.py` | 复用 SwarmLink |
| `examples/run_demo.py` | 一键演示 | **新增** |

## 4. 数据流

1. **发送**：TelemetrySource 每秒产生 K 条遥测 + 随机告警/指令 → `protocol.py`
   封装 → 按优先级进两条 ReliableChannel 通道（高优先：告警/控制；
   低优先：普通遥测），每条按 device_id 子通道
2. **信道**：每条通道过独立 GE 模型（不同 seed，模拟不同机的信道差异），
   突发丢包 30-50%
3. **接收**：ReliableChannel 保证每通道"0 丢/有序"（滑窗+空洞检测+ARQ 重传）→
   `gateway.py` 解析 → **先交付高优先通道**，再交付低优先
4. **统计**：完整率 = 收到/发送；乱序率；延迟 p50/p95；
   **按优先级分开统计**（证明高优先不丢、优先交付）
5. **展示**：Web 仪表盘实时刷新各路指标

## 5. 优先级语义（增量价值）

- 复用 ReliableChannel 的可靠传输（所有消息都必达），本仓库在**应用层**加优先级：
  控制指令(prio=2)和告警(prio=1)在弱网下**优先必达**，普通遥测(prio=0)可降级
- 明确实现方式（二选一，采用"独立通道"）：
  - **独立通道**（采用）：告警/控制走一个高优先 ReliableChannel，普通遥测走另一个
    （ReliableChannel 参数相同），接收端优先交付高优先通道。
    优点：实现简单、隔离清晰、不破坏 ReliableChannel 语义。
  - ~~更激进 ARQ 参数~~（不采用）：ReliableChannel 参数全局固定，改造复杂。
- 量化对比：同 GE 信道下，高优先通道完整率 100%、低优先通道 ~98%
  （有差别才有说服力）
- 注意：ReliableChannel 本身保证每条通道 0 丢。"优先级"体现在**交付顺序**
  （高优先先交付）与**通道隔离**（告警不被遥测流量影响），而非丢弃消息。

## 6. 错误处理

- 信道断连：ReliableChannel 已有静默探测 + 缓存补发（复用），
  网关侧标记"该设备失联"并在仪表盘告警
- 设备重启：device_id + seq 重置检测，恢复后重新建流
- 统计口径：明确"发送端确认发出" vs "接收端确认收到"，避免重复计数

## 7. 测试

- 单元：protocol.py 编解码往返、优先级排序、统计正确性
- 集成：N 路 + GE 30%/50% 丢包 → 高优先级 0 丢/有序断言
- 与 SwarmLink 同款风格（pytest，复用测试理念）

## 8. 依赖与复用方式

- 复用 SwarmLink 的 `ReliableChannel`/`GilbertElliott`/`webui` 模块
- 通过 `pip install git+https://github.com/Zensoro/swarmlink.git` 安装为依赖
  （SwarmLink 是纯 Python 包，无需 Rust 也能运行；有 Rust 则自动加速）
- 本仓库自身保持独立、可测试

## 9. 成功标准（半商业化验证点）

- 演示可在纯软件环境一键跑通：N 路模拟遥测 → GE 弱网 → 汇聚端
- 关键指标：**30% 突发丢包下，高优先级（告警/控制）完整率 = 100%、有序、p95 延迟有界**
- Web 仪表盘能实时展示各路完整率/延迟/告警流
- 验证"可靠传输 + 优先级语义"在弱网巡检场景的技术可行性
