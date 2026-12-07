# 信用归还与重置积压收尾验证（20261208）

本轮针对两个真实缺陷收尾，未新增协议字段、未改变线格式、未引入超时掩盖。

## 1. 中止流后的信用归还竞态

### 现象

接收侧在 `handlePkt` 中对每个受控包执行 `releaseReceive`，达到批量阈值后经 `returnCredit`
排队 WindowUpdate，再由单写者 `writeCredits` 发出。流被 `Abort` 时虽然会
`delete(dm.credits, dg)`，但这只清理已排队条目：一个已经完成 `releaseReceive`、
尚未执行 `returnCredit` 的数据包，会在 reset 入队之后重新为该流排队并发出
WindowUpdate，即向已关闭的流归还信用。

### 修复（`multiplexer/flow.go`、`multiplexer/dialogue_mgr.go`）

- `dialogueMgr` 新增仅由 `creditMu` 保护的 `terminated map[*dialogue]struct{}`。
- `queueReset` 在同一把锁内标记 terminated 并删除待发信用，终止状态与消费路径互斥。
- `returnCredit` 入队前检查 terminated，命中即丢弃，任何后续消费都不再产生 WindowUpdate。
- `writeCredits` 对批处理期间发现已关闭（ctx 已取消）的流同样标记 terminated，
  覆盖非 abort 的正常关闭/强制关闭路径，并在每次实际写出后复核关闭状态。
- `DialogueOffline` 在 `handlePkt` FINI 阶段移除 terminated 条目，map 不随流数量增长。

## 2. 已具备的保证（本轮以测试固化）

- 批量归还阈值 `FlowWindowBytes/4`（4 MiB）严格小于 `窗口 - 最大合法包`（16 MiB - 10 MiB），
  零头永远不足以卡住下一个合法大包；无定时器、无尾包触发依赖。
- 重置积压达到高水位 256 暂停新流握手，降到低水位 128 时 `close(resetPressure)`
  唤醒全部等待方；`waitResetDrain` 同时监听调用方 ctx 与 `flowCtx.Done()`，
  连接关闭立即返回 `ErrOperationOnClosedMultiplexer`，不把正常关闭误判为协议违规。
- 强制关闭经 `flowCancel` 终止信用写者与全部对话工作 goroutine，无 goroutine 泄漏。

## 3. 验证

本地自造对端（`net.Pipe` + 真实 `conn.ClientConn/ServerConn` 能力协商）：

- `TestE2ELargePacketsNeverDeadlock`：连续 4 个最大合法载荷（10 MiB 级）单向传输，
  接收方逐个消费，发送方不卡死；随后反向传输确认窗口恢复。
- `TestE2ENoCreditUpdateAfterAbort`：10 轮数据洪泛与 Abort 并发，线上抓包断言
  reset 之后不再出现该流的任何 WindowUpdate，且 reset 必定到达。
- `TestAbortRacesCreditReturnNoUpdateAfterReset`：确定性交错（先排队信用、再 abort、
  再归还）单元复现原缺陷，修复后只允许 abort 前的一条更新上线。
- `TestClosedDialogueCreditReturnsAreSuppressed`：非 abort 关闭路径同样抑制迟到归还。
- `TestE2EResetPressureWakesAllWaiters`：296 条流批量 abort 触发暂停，8 个并发
  OpenDialogueContext 全部在回落后恢复，其后新建流仍成功。
- `TestE2EForceCloseReleasesPressureWaiters`：暂停期间强制关闭，8 个等待方立即返回
  关闭错误，信用写者退出，goroutine 栈快照断言无 multiplexer goroutine 残留。

执行：`go test ./multiplexer/ -race -count=3` 通过；`go vet ./...` 通过；
全包串行回归通过（Windows 并行跑全包会触发系统套接字缓冲耗尽，与代码无关）。
