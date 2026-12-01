# Page TTI (Time To Idle)

Worker 的 paged L2 缓存可以按最后访问时间回收。TTI（Time To Idle）表示连续未访问的时长，
成功访问会重新计时；不同于从写入时刻计算固定存活期的 TTL（Time To Live）。配置默认关闭；TTI 是本地缓存策略，
不会删除源对象，不涉及 write-back staging、WAL 或跨 Worker 副本元数据。

## 使用方式

```toml
l2_page_size_bytes = 1048576
page_tti_hours = 24
page_access_checkpoint_interval_minutes = 1
page_gc_interval_minutes = 10
file_cleanup_interval_hours = 1
# 以下批量限制仅用于水位淘汰，不限制 TTI GC 或 file_cleanup。
page_gc_scan_batch_size = 65536
page_gc_delete_batch_size = 1024
page_gc_io_concurrency = 4
```

24 小时仅为示例。环境变量为上述字段加 `TALON_WORKER_` 前缀并转为大写，
例如 `TALON_WORKER_PAGE_TTI_HOURS=24`。环境变量覆盖 TOML。运行时可通过动态配置覆盖 TTI。
完整默认值见[配置参考](../reference/configuration.md)。

#580 新增的 TOML 名 `page_ttl_ms` 和环境变量 `TALON_WORKER_PAGE_TTL_MS`
现统一改为 `page_tti_hours` 和 `TALON_WORKER_PAGE_TTI_HOURS`，不保留旧名别名。
如果已经使用 #580 的配置，升级时需同步改名并将毫秒值换算为小时；旧 TOML 字段会报未知字段错误，
旧环境变量不再读取（未设置新名时沿用 TOML 或默认值 `0`）。过期语义和默认关闭行为不变。

缓存维护时间配置统一使用分钟或小时，旧名不保留别名；TOML 字段和环境变量均需同步迁移。
旧 TOML 字段会报未知字段错误，旧环境变量不再读取。

| 旧配置名 | 新配置名 | 新默认值 |
| --- | --- | --- |
| `page_tti_ms` | `page_tti_hours` | `0`（关闭） |
| `page_access_checkpoint_interval_ms` | `page_access_checkpoint_interval_minutes` | `1` |
| `page_gc_interval_ms` | `page_gc_interval_minutes` | `10` |
| `file_cleanup_interval_ms` | `file_cleanup_interval_hours` | `1` |
| `async_eviction_check_interval_secs` | `async_eviction_check_interval_minutes` | `1` |

新配置只接受整数，迁移时需按目标单位重新选择数值，例如 `86400000` 毫秒改为 `24` 小时。
GC 和文件清理改为每次完整扫描后分别等待 10 分钟、1 小时；不要直接沿用原先批次调度的数值。
环境变量仍为 `TALON_WORKER_` 加新字段名的大写形式。请求超时、心跳和速率配置不受影响。

Rust 字段已改名为 `WorkerConfig::page_tti_hours`、`WorkerConfigPatch::page_tti_hours`
和 `PageGcConfig::tti_ms`，调用方需同步更新。
监控指标 `talon_worker_page_ttl_seconds` 改为 `talon_worker_page_tti_seconds`，
回收计数器的 `reason="ttl"` 改为 `reason="tti"`；自定义查询、面板和告警需同步更新。
仓库内的告警规则已使用新名，混合版本部署期间自定义规则需兼顾两种名字。

`page_tti_hours=0` 关闭按空闲时间回收。启用 paged L2 后，Worker 仍记录并保存访问时间，
供运行时开启 TTI 使用。页级 TTI 的 checkpoint 周期不能超过 TTI；其他周期、批量和并发配置必须为正数。
`capacity_bytes=0` 只关闭容量淘汰，不关闭 TTI。

## 访问与回收语义

只有 `now - last_access > TTI` 才能因 TTI 回收，等于 TTI 时保留。
L1 命中、L2 成功读取、sendfile 成功获取覆盖范围的 FD 和新 page 成功提交会更新时间。
多 page 读取只更新涉及的 page；HEAD/stat、注册、心跳、扫描和 checkpoint 不续期。

超过 TTI 但未被 GC 认领的 page 仍可命中并续期。GC 认领后不能再获取新的缓存读取资源，
普通读取走已有 miss/回源路径，cache-only 读取保持原有 cache miss 语义。
公共客户端和 wire protocol 不变。

进程内时间从启动时的 Unix 时间锚点加单调时钟经过时长得到，避免运行中的时钟回拨。
重启时使用当前 Unix 时间恢复年龄，停机时间计入 TTI。记录缺失、损坏或位于未来时，
page 是可回收候选，实际访问仍可在认领前续期。跨重启时钟异常可能导致提前回收。

TTI GC 每轮完整扫描内存中的 page 元数据，并处理本轮所有回收候选。单次调度最多
检查 4096 个条目、保留 64 个候选，随后交还任务槽并立即续扫；批量配置不截断整轮。
扫描在 blocking pool 执行，不读取 page 数据文件，实际删除仍受
I/O 并发和删除速率限制，并在删除前重新校验访问和读者状态。
后台任务名为 `tti_gc`（原 `page_gc`）。除 TTI 过期回收外，它还重试容量/旧版本淘汰失败的 page 删除，并清理空目录，因此关闭 TTI 不会停掉整个任务。TTI 关闭后仅查询删除重试和空目录待办索引；健康状态不遍历 resident pages。现有 `page_gc_*` 配置和共享回收指标名称保持不变。

首次启动即可扫描；一轮扫描及删除尝试完成后，再等待 `page_gc_interval_minutes`，默认 10 分钟。失败的删除留到下一轮重试。并发新加入或已越过游标位置的 page 可以留到下一轮。

TTI 是异步回收条件，不是物理空间释放期限。扫描间隔、删除限速、失败重试及在途 FD
都会影响空间释放延迟。容量淘汰可以在 TTI 到期前回收 page。

## 模块与并发协议

| 模块 | 职责 |
| --- | --- |
| `page_lifecycle` | 分片 block registry、稳定 page handle、原子读取保护与时间、可恢复扫描游标 |
| `page_access_store` / `page_access_shard` | 旧 block 元数据恢复、分片快照与 access journal、cache root 独占锁 |
| `page_cleanup` | 物理目录游标扫描、崩溃临时文件和无 page 目录的限量清理 |
| `page_gc` | 配置、mutation 所有权、指标 |
| `background`、`runtime/background` | 统一后台调度、共享资源预算、GC/checkpoint/清理/eviction 注册与退出 |
| `runtime/page_maintenance` | 配置恢复、`gc_once`、checkpoint 和统一 page 删除协议 |
| `runtime` | L1/L2/sendfile/cache-only 接入，提交事务及容量/旧版本淘汰 |
| `eviction` | 非破坏性候选选择、成功 unlink 后记账、RAII 容量 pin |
| `paged_store` / `index` / `memory_store` | 文件删除、FD 失效及成功后的 residency 更新 |
| Worker `main` / `uring_serve` | 启动恢复、后台任务、SIGINT/SIGTERM 及 ring 停止 |

page 状态是 `Resident -> Evicting -> Absent`；unlink 失败恢复 `Resident`，保留记账并重试。
候选携带 page handle 和选择序号。读取计数、删除认领、成功访问标记及失败重试原因
共用一个原子状态字；认领以 CAS 同时检查读取计数和访问标记，再复查 TTI。
读取先获得 guard 时 GC 跳过；GC 先认领时后续读取 miss。成功访问使旧候选失效，
即使时间戳仍处于同一毫秒。再次选择候选递增选择序号，不会让更早的候选重新有效。
扫描选择也用 CAS 确认状态未变，避免恢复已被并发访问取消的删除重试。
删除后旧 handle 永久关闭；重新提交同一 page 会创建新 handle。

同一 block 的提交、删除和空目录清理共用 mutation gate。
不同 block 独立执行；后端 fetch 在 gate 外。每次只获取一个 block gate，
内存状态锁不跨 I/O 或 await。容量和旧版本 page 淘汰复用 TTI 的删除协议。
磁盘残留清理按物理目录摘要协调，不要求能解析 `block.meta`。固定 256 个目录锁分片
由提交和删除以共享模式持有，再获取 block gate；清理以独占模式持有。
不同 block 的正常 mutation 可以并行，清理会短暂阻塞同一分片的 mutation。
容量候选在删除前复查策略句柄、pin 和当前容量压力；page 还通过上述认领协议
检查成功访问标记和读取保护，whole-block 保留现有策略检查。
候选被保护或删除失败时，从其他缓存单元补选；每轮最多尝试开始时的缓存单元数量，
同一单元本轮只尝试一次，避免持续失败或并发提交让容量治理无限循环。

删除顺序为认领、FD cache 失效、unlink、L1/bitmap/LRU/时间条目更新、空目录清理。
unlink 成功或 NotFound 才扣除驻留字节；失败保留重试状态，重试前再次检查新访问。
空目录清理失败会由后续扫描重试。元数据扫描使用稳定 block 槽位和有序 page key，
每批检查工作受预算限制，不一次复制全局 page 列表。
扫描达到删除预算时也停止并保留游标，不丢弃尚未尝试的候选，避免失败重试长期阻塞后续 page。

读取 guard 保持到 bytes 或 FD 已安全取得；之后无需让慢客户端阻塞 TTI。
已打开的 FD 可以在 unlink 后完成读取，最后一个 FD 关闭后内核才释放文件占用。
提交和删除由独立的 Worker 任务持有，调用者取消不会在 blocking I/O 仍执行时释放 gate。
提交后的容量及旧版本清理也由 Worker 任务持有，在释放 block gate 后继续完成。

当完整 block admission 与已有同版本 paged 缓存相遇时，补齐 paged 内容而不切换物理形态，
避免与 page GC/在途读取产生两套 residency 记账。

## 访问时间文件

Namespace Worker 的 page 驻留状态现由 [paged catalog](paged-catalog.md) 恢复，
不再写 `block.meta`，也不读取旧 `access.meta`。以下旧文件兼容规则仅适用于
独立的旧格式 store；新 Worker 不支持旧 paged 缓存迁移。访问时间使用分片快照加增量 access journal；普通 whole-block store 的淘汰语义不变。

```text
paged/
  ab/                         # BlockId 哈希的前两个十六进制字符，最多 256 个分组
    access.shard              # 本分组的访问时间基线快照
    access.log                # 固定文件，追加后续访问时间增量
    ab0123456789abcd.pages/
      0.page
      1.page
```

分片快照使用 `TLNSHR03`，日志使用 `TLNPAL02`。文件头记录 generation 和 page size。
每个 frame 最多 64 KiB，带长度和 XXH3-64 校验和。frame 中按块地址组织
`(u32 page, u64 last_access_ms)`。catalog store 使用持久化的 DiskId，独立 store 使用
目录哈希。快照按 frame 流式写入，最后以空 frame 封存。日志中每个完整 frame 可独立重放，
包含已知时间的稀疏更新、单页墓碑或整块墓碑。未编码且未删除的 page 保留此前的时间。

恢复先验证快照，再顺序应用同一 generation 的日志。快照损坏时丢弃该快照的时间；
日志损坏或尾帧中断时保留已验证的前缀，安排周期快照修复。未来时间使对应 page
的旧值失效，后续有效更新可以覆盖它。恢复按 catalog 提供的驻留状态应用时间，
忽略已淘汰的地址和 page。历史记录被有效墓碑或后续更新覆盖时，按最终的驻留 page
状态决定是否需要重写。缺少有效时间的 page 可由 TTI 回收。
独立 store 在分片快照缺失时仍可读取旧 `access.meta`。namespace Worker 不读取该旧文件。

访问只修改内存。索引的现有 page 策略条目同时持有稳定 page handle，L1/L2/sendfile
命中在同一次索引查询中取得读取保护，不再查询生命周期 registry 或 block 内的 page 表。
命中不获取 block 状态锁，不更新 block revision；revision 只跟踪提交和删除等结构变化。
单页命中不为 guard 分配数组；每个 guard 仍有一次 page Arc 克隆/释放，以及原子 pin/unpin。
成功访问标记、重试取消与 unpin 合并为一次 CAS。L2 字节读取保留 guard 到 L1 admission 完成。

每次成功读取取单调锚定时间。单次 sendfile 范围共用一个时间值。
时间戳只向前推进；同一毫秒或晚完成的较早读取跳过时间戳和 dirty 写入。
时间戳推进时更新 page 的原子 dirty 标记，首次变脏时登记到分片摘要。
后台通过[统一调度器](async-eviction.md)轮转 256 个分片，每批处理一个分片；
批次完成后等待配置周期的 1/256（最小 1 ms）。同一 Worker 同时只有一个 checkpoint，
写入使用共享 `background_io_max_mb_per_sec` 预算，默认 8 MB/s（十进制）。
实际全轮耗时可能因磁盘、数据规模和调度超过配置周期。

增量 checkpoint 按 dirty 摘要定位 block。采样可能遍历所选 block 的所有驻留 page，
写入只编码有变化的已知时间和删除记录。每个 frame 文件同步后才确认采样值，并发推进的
时间和后续删除继续保留。先同步页或块的删除记录，再写同地址回填的时间。墓碑积压
超限及格式修复留给周期快照。快照或增量采样均在磁盘 I/O 前释放索引锁。

首次保存构建新基线。日志达到 `max(1 MiB, ceil(基线大小 / 2))` 后，
下一次有待保存工作的周期 checkpoint 重建基线。
快照写入临时文件，封存并同步后原子替换，随后同步目录并发布同 generation 的空日志。
重启时若看到已替换的快照和旧日志，先同步快照目录，再替换旧日志并同步目录。
发布失败或采样后发生新的积压溢出时，保留分片重试标记。一般删除只影响其块地址，
采样到回填时间时，同一页更早的删除记录随快照发布一并确认。采样后发生的删除仍待保存。
块地址重用时，快照先清除该地址先前采样的记录，再写入新驻留页的时间。调用者取消后，
Worker 继续持有在途发布的所有权。显式调用 `checkpoint_access_times` 遇到已有 checkpoint
在运行时会返回空报告。

保存周期不是误差上限。失败或积压会增加未保存窗口；一次丢失的访问就可能让
恢复的时间比实际时间老很多。允许这类提前回收，后续访问重新回源。
不存在异常重启后给所有 page 延长一个 TTI 的行为。

## 崩溃残留兜底

启动时，paged cache 按磁盘 hash shard 并行恢复，逐块写入索引，不再保留全缓存的
`StoredBlock` 中间列表。恢复线程数最多为 16，与 CPU 数解耦；这限制了
并发磁盘扫描与打开的目录数量。启动仍等待索引、分配空间记账、LRU 和访问时间恢复，
不会通过提前报告就绪来绕过缓存一致性检查。

日志 `cache index restored`、`cache runtime restored` 和
`worker cache recovery complete` 分别记录索引恢复、内存运行时恢复和总缓存恢复耗时。
这些时间不包括此前的身份和后端初始化，也不等同于 Coordinator 已确认 Worker 就绪。

手工性能验证可运行以下忽略测试（release 模式；测试目录和构建缓存必须在数据盘）：

```sh
TALON_RECOVERY_BENCH_BLOCKS=100000 cargo test --locked --release -p talon-worker \
  --lib benchmark_cache_startup -- --ignored --nocapture
```

设置 `TALON_RECOVERY_BENCH_PHASE=startup` 可只测完整恢复，避免之前的索引测试预热缓存。
默认测试构造一页一个 block 的稀疏文件，比较串行恢复和 1/2/4/8/16 个扫描线程，
然后分别测量完整缓存运行时恢复与被移出启动路径的清理。它不清空操作系统缓存，
因此不能替代目标节点上的冷启动验收。以 60 秒为目标时，应从进程启动计时到
Worker 实际 Ready 并成功读取已有缓存，并覆盖异常退出恢复、真实缓存规模和资源限制。

正式 `access.shard` 通过原子替换更新，不保留历史版本。异常退出留下的临时文件，
以及最后一个 page 删除后尚未清理的目录，由独立磁盘扫描回收：

- 启动持有 cache root 独占锁，恢复有效缓存的索引、空间记账和访问时间后接收请求。
  崩溃残留清理交给立即启动的后台任务，不再让第二次全量磁盘扫描阻塞启动。
  清理不依赖 residency 索引，因此无 page、缺少或损坏 `block.meta` 的目录仍可被发现。
- 后台每次完整扫描一圈，不受扫描/删除批量上限限制；完成后按独立的
  `file_cleanup_interval_hours` 等待，默认 1 小时。仍共享后台任务并发、
  I/O 并发和删除速率预算，删除失败留到下一轮重试。
  `page_gc_interval_minutes` 不影响文件清理；原先依赖 `page_gc_interval_ms` 调整文件清理频率的部署需改用
  `file_cleanup_interval_hours`。即使关闭 TTI 或切回 whole-block 读取模式，也继续扫描已有的 `paged/` 目录。
- 分片目录中的 `access.shard.tmp.*` 使用独立 checkpoint gate 清理；在途写入、未知文件和符号链接保留。正式快照即使为空也保留，避免恢复时重新启用旧 block 文件。
- 删除已识别的旧 `access.meta.tmp.*`，以及符合现有命名格式的 `block.meta.tmp.<pid>.<seq>`
  和 `<page>.page.tmp.<pid>.<seq>`。清理与在途提交/checkpoint 互斥，不按文件年龄猜测。
- 删除目录前重新检查：只允许剩余 `access.meta`、`block.meta` 两个普通文件或空目录。
  每次确认至多检查三个目录项，逐文件删除后使用非递归 `remove_dir`；存在 page、未知文件
  或符号链接时保留目录。目录读取错误不当作空目录。常规枚举预算外有这项常数开销。
- 扫描最多保留三级目录迭代器，不积累全局文件列表或无限重试队列。失败后推进其他目录，
  下一轮从磁盘重新发现；重启也能恢复清理。删除目录及元数据前重新检查是否已有新的 page。

这保证文件系统恢复可操作且后台持续运行后，已识别残留能够最终清理；永久 I/O 错误
或未知文件需要按告警排查。清理过程不改变有效 page 的访问时间或 TTI。

## 重启、failover、升级

- cache root 持有进程级独占锁。部署仍必须隔离旧版本实例，因为旧版不识别此锁。
- 启动先扫描 page、恢复访问时间和记账，再启动服务及后台任务。过期数据限速清理，
  不等待清空才接收请求。临时访问文件不作为有效 checkpoint；上述残留扫描会在启动时
  尝试一整轮，失败的路径留给后台重试。
- 正常退出停止后台调度并等待在途 mutation。各 namespace 共享 1 秒的访问时间保存窗口，
  paged store 共享 16 MiB 追加预算。提交的文件头和 frame 均消耗预算，写入失败也计入。
  关停只追加已有有效基线的稀疏变更和墓碑，锁有争用或需要重建快照的分片留待周期保存。
  已提交的 I/O 可以在窗口结束后完成。重启从最近的有效快照和日志前缀恢复。
- 同磁盘重启/failback 保留已保存年龄，incarnation、注册和 placement 变化不续期。
- 新磁盘/其他 Worker 使用自己的缓存状态，miss 按现有路径回源；没有访问时间广播。
- Coordinator 断连或后端暂不可用不暂停 TTI。后端不可用时，失去的缓存无法保证立即回填。
- 开启 TTI 后，没有有效访问记录的旧 page 可进入回收。
- 升级时读取 `TLNSHR02` 的快照及同 generation 的 `TLNPAL01` 日志，也读取无日志的
  `TLNSHR01` 快照。恢复只应用到现有驻留 page，由周期 checkpoint 改写为紧凑格式。
- 紧凑格式发布后回滚到旧版，旧版仍可按 catalog 恢复缓存，但会丢失紧凑格式中的访问
  时间。启用 TTI 时这些 page 可能提前回收。回滚前应将这一影响纳入发布计划。
- 当前服务使用首个 cache dir，本功能不新增多磁盘调度。

<a id="diagnostics"></a>
## 监控与排障

所有新指标以 `talon_worker_page_` 开头，无 object/page 标签。

- `gc_scanned_total`：检查过的 page 数；`gc_batch_seconds`：单次调度片耗时；
  `gc_scan_seconds`：最近完整扫描各调度片的累计活动时间，含删除等待，不含片间调度排队。
- `tti_seconds`：配置的空闲过期时长；`0` 表示关闭按空闲时间回收。
- `gc_reclaimed_total`、`gc_reclaimed_bytes_total`：成功回收；`reason=tti|capacity|superseded|backend_deleted|ownership`；`ownership` 来自stale GC 中的[归属清理任务](ownership-gc.md)。
- `gc_delete_errors_total`、`gc_pending_retries`：删除故障和最近完整扫描看到的重试量。
- `access_dirty_blocks`：待保存的访问时间涉及的 block 数。
- `access_pending_deletions`、`access_pending_rebuild_shards`：待保存的页或块删除记录数，
  以及待重建基线的分片数。`access_oldest_dirty_seconds` 覆盖访问时间、删除和重建。
- `access_checkpoint_bytes_total`、`access_checkpoint_errors_total`、
  `access_checkpoint_timestamp_seconds`：保存流量、失败和最近一次持久化快照或日志帧的时间。
- `access_recovery_missing_total`、`access_recovery_corrupt_total`、
  `access_recovery_future_total`：恢复异常。
- `cleanup_scanned_total`、`cleanup_removed_total`、`cleanup_errors_total`：磁盘残留枚举、
  删除和错误计数。删除计数包含临时文件、孤儿 metadata 文件及空目录。
- `cleanup_pending`：最近完整扫描遇到清理错误的路径数量，属于扫描观察值。
- `cleanup_scan_seconds`、`cleanup_scan_timestamp_seconds`：完整磁盘扫描耗时及最近完成时间。

残留清理持续失败或 15 分钟未完成一轮扫描时告警，持续时间均为 5 分钟。
大容量缓存可能需要调整扫描预算或告警阈值；未知文件保留，需要人工确认后处理。

checkpoint 年龄超过三个周期、扫描一轮超过 TTI 的 10%、删除持续失败或重试增长时告警。
这些是后台遍历观测值，并非每次访问同步维护的精确全局快照。

保存故障先检查目录权限、磁盘空间、I/O 延迟及 fsync 错误；它不停止活进程的内存 TTI，
但会增加重启后的回源量。删除故障检查权限/文件系统错误，不把逻辑回收计数当作物理空闲空间。
比较文件系统用量与 resident bytes 时，需要考虑未关闭的 FD、元数据文件和 whole-block 缓存。

## 验证

可注入时钟测试覆盖边界、续期、丢失 checkpoint 的重启、cache-only、读取保护、
请求取消、删除失败重试、sendfile FD 生命周期、限量删除和并发 page 提交。
现有 Tokio/io_uring 数据面回归测试也必须通过。

```sh
cargo test -p talon-core -p talon-worker --lib --bins
cargo clippy -p talon-core -p talon-worker --all-targets -- -D warnings
cargo fmt --all --check
just check-config-docs
cargo test -p talon-worker --lib page_tti_metadata_scale -- --ignored --nocapture
```

规模测试覆盖 10 万/100 万 page 的元数据访问、分批扫描和真实 checkpoint 文件写入。
它不生成对应数量的 page 数据文件，也不代表包含源存储、网络和数据页 I/O 的端到端性能。
生产上线仍需在实际 page size、磁盘、并发和热点分布下确认读 p99、回源压力与物理回收速度。
