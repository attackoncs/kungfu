# 功夫量化的低延迟设计

功夫量化把本机行情、策略和柜台进程之间的数据交换放在共享的二进制日志上。C++ 核心中，长拳（`longfist`）定义消息格式，易筋经（`yijinjing`）负责日志读写和进程间通信，咏春（`wingchun`）把事件分派给策略和柜台。系统开放了 C++ 和 Python 策略接口，实际响应时间还取决于回调里的计算。本文基于当前仓库源码和 Linux 接口文档，未运行延迟基准。README 提到的纳秒是时间戳精度，微秒级响应是对系统内部响应的描述，柜台和网络延迟需要另计。 [项目架构](../README.md#intro-简介)

以 XTP 行情触发下单为例，行情适配器用 `open_data<Quote>()` 在日志页里填充行情。策略引擎读到 `Quote` 后调用 `on_quote()`。策略决定下单后，`LiveContext::insert_order()` 通过对应交易账户的 writer 在日志页里填充 `OrderInput`，交易进程消费该事件并交给订单服务。 [行情适配器](../extensions/xtp/src/cpp/marketdata_xtp.cpp#L186) · [策略回调](../framework/core/src/libkungfu/wingchun/strategy/runner.cpp#L105-L125) · [实盘下单](../framework/core/src/libkungfu/wingchun/strategy/live.cpp#L246-L290) · [交易进程](../framework/core/src/libkungfu/wingchun/broker/tradervendor.cpp#L106-L119)

## 1. 用共享映射日志传输行情和订单

### 日志如何读写

在 Linux 上，写入方和读取方用 `mmap(MAP_SHARED)` 映射同一个日志文件。每个进程有自己的虚拟地址，底层共享文件页。日志按页存放，页内按帧顺序追加，写满时通过 `PageEnd` 切换到下一页。帧头保存长度、消息类型、来源、目的地和时间等元信息，正文紧跟帧头。 [映射实现](../framework/core/src/libkungfu/yijinjing/util/mmap.cpp#L56-L95) · [帧头定义](../framework/core/src/include/kungfu/longfist/types.h#L56-L80) · [日志推进](../framework/core/src/libkungfu/yijinjing/journal/journal.cpp#L47-L56) · [mmap(2)](https://man7.org/linux/man-pages/man2/mmap.2.html)

对固定大小的消息，`open_data<T>()` 返回映射区里的引用，调用方可以直接填字段，读取方也能按类型读取映射区里的正文。这省掉了一次从临时消息对象到日志的复制，也避免了把正文经 socket 发送给每个订阅者。已有消息对象走 `write(T)` 时仍会复制，变长类型也有序列化路径。写入器用互斥锁保护同一个 writer 实例内的写入过程，因此这两段原地写入的例子只说明特定路径减少了复制。 [类型化读写](../framework/core/src/include/kungfu/yijinjing/journal/journal.h#L238-L270) · [事件正文访问](../framework/core/src/include/kungfu/common.h#L435-L450) · [帧写入与提交](../framework/core/src/libkungfu/yijinjing/journal/writer.cpp#L52-L92)

### 为什么正文没有全部走进程间 socket

项目已经使用 Nanomsg/NNG 的 `ipc://` 通道。常规模式下，writer 提交帧后发一条内容为 `{}` 的轻量通知，master 可以把通知转发给客户端，正文仍留在日志页中。IPC 通道也能传带内容的控制消息。低延迟模式下，`notify()` 会跳过这种逐帧通知。源码展示了这种分工，下面的取舍是根据实现推导的，仓库文档未给出当时做决定的对照实测。 [IPC 地址构造](../framework/core/src/libkungfu/yijinjing/util/nanomsg.cpp#L103-L118) · [通知发送](../framework/core/src/libkungfu/yijinjing/io/io.cpp#L47-L58) · [master 转发](../framework/core/src/libkungfu/yijinjing/practice/master.cpp#L90) · [控制消息分发](../framework/core/src/libkungfu/yijinjing/practice/hero.cpp#L427-L445)

| 比较项 | 映射日志传正文 | UNIX 域 socket 传正文 |
| --- | --- | --- |
| 数据传递 | 写入一次，多进程用各自的游标读取同一份文件页 | 常规收发经过内核 socket 缓冲，多订阅者通常需要逐连接发送或转发 |
| 阻塞与积压 | 数据可以留在日志里让慢消费者追赶，仍要管理读者落后、磁盘容量和日志保留期 | 可直接用可读事件唤醒，发送缓冲区满时需要选择阻塞、重试或应用级丢弃策略 |
| 历史回放 | 文件支持按时间重新定位和读取，也要单独定义持久化边界 | socket 队列服务于在线传输，历史回放需要额外归档 |
| 适用场景 | 高频、一写多读，以及实盘与回放要复用同一数据源 | 低频控制消息、点对点通信，或更重视内核消息边界与连接管理的场景 |

UNIX 域 socket 是高效的本机 IPC。若消息不需要长期留存且主要是点对点，`SOCK_SEQPACKET` 可以保留消息边界，值得作为实验基线。公平比较时要提供相同的归档能力和交付语义，例如把 socket 方案的归档成本一起计入，再分别测试一个和多个订阅者。 [unix(7)](https://man7.org/linux/man-pages/man7/unix.7.html)

### mmap 会在哪些地方出错

| 风险 | 当前代码与需要核实的边界 |
| --- | --- |
| 映射失败、文件被截断 | 代码检查打开文件、扩展文件和映射是否成功。映射建立后，访问底层文件 EOF 之外的整页仍可能触发 `SIGBUS`。只读映射上的写入可能触发 `SIGSEGV`。运行中的日志应避免原地截断，映射前还可用 `fstat` 验证大小。 |
| 文件有逻辑长度，实际磁盘空间不足 | 当前 Unix 路径通过定位到文件末尾再写 1 字节扩展长度。这种方式可以留下稀疏区，不能证明整页已预留磁盘空间。支持的文件系统上可考虑在非热路径提前分配空间，并测试磁盘写满时的行为。 |
| 缺页和写回抖动 | 建立映射后，首次触碰页面仍可能缺页，后台写回也可能影响尾延迟。当前代码只有在非 `lazy` 且 `madvise(MADV_RANDOM)` 失败时才尝试 `mlock`，因此不能假定所有日志页都已锁进内存。 |
| 半写帧与跨进程可见性 | 读侧用正的 `length` 和 `msg_type` 判断有数据，两字段是 `volatile`。写侧的 `close_frame()` 在设置长度之后还会填写帧 ID、触发帧 ID 和页尾位置。读写双方没有在这条路径上展示明确配对的 release/acquire 提交字段。 |
| 页生命周期和坏帧 | 映射区里的引用依赖页仍有效。下单路径专门保留了当前页的 `page_ptr`，用于在提交后继续访问订单对象。普通加载分支会检查页版本、页头长度和配置页大小，恢复或读取损坏日志时还需验证帧长度、偏移和页边界。 |

其中最值得优先审查的是**帧发布顺序**。`volatile` 不提供跨进程的原子提交或内存顺序保证，writer 的进程内互斥锁也没有与读取进程形成同步。如果要加固，可以把提交序号放在满足对齐要求的共享位置，先写完正文及所有元信息，最后做 release 发布，读方 acquire 确认后再读帧。具体原子实现需要确认目标平台支持进程共享，并检查打包帧头的对齐、日志格式兼容和崩溃恢复行为。这是源码审查发现的验证点，尚无实测复现结果。 [帧可读条件](../framework/core/src/include/kungfu/yijinjing/journal/frame.h#L12-L23) · [发布顺序](../framework/core/src/libkungfu/yijinjing/journal/writer.cpp#L75-L91) · [页检查](../framework/core/src/libkungfu/yijinjing/journal/page.cpp#L41-L99) · [下单时持有页](../framework/core/src/libkungfu/wingchun/strategy/live.cpp#L267-L289) · [GCC 对 volatile 的说明](https://gcc.gnu.org/onlinedocs/gcc/Volatiles.html)

还要分别定义**何时可读**和**何时耐久**。其他进程能通过 `MAP_SHARED` 读到数据时，数据可能还在内核页缓存中。`close_frame()` 不逐帧做同步刷盘，仓库另外提供了 `page::flush()`，Linux 实现用 `msync(MS_SYNC)` 等待该区间写回。需要断电恢复保证时，应明确刷盘确认点、可接受的数据损失窗口和重启时识别尾部残帧的方式。 [映射、扩展与刷盘实现](../framework/core/src/libkungfu/yijinjing/util/mmap.cpp#L56-L109) · [页刷新入口](../framework/core/src/libkungfu/yijinjing/journal/page.cpp#L25-L30) · [mmap(2)](https://man7.org/linux/man-pages/man2/mmap.2.html) · [msync(2)](https://man7.org/linux/man-pages/man2/msync.2.html) · [fallocate(2)](https://man7.org/linux/man-pages/man2/fallocate.2.html)

## 2. 用轮询减少唤醒等待，用后台线程降低换页开销

### 当前事件循环

常规实盘客户端可阻塞等待 IPC 通知，醒来后会连续处理多个已经可读的帧。源码为 NNG 接收配置了 100 ms 超时，这是最长一次接收等待的配置值，有通知时可以提前返回。对于实盘中满足 `lazy && low_latency` 的进程，事件循环跳过阻塞通知路径，直接反复检查日志有没有新帧。低延迟 master 的 observer 则使用非阻塞接收。持续轮询降低了休眠后的调度等待，也会提高空闲时的 CPU 占用，尤其需要留意和行情、策略或交易进程争用核的情况。 [事件循环](../framework/core/src/libkungfu/yijinjing/practice/hero.cpp#L411-L477) · [接收标志和超时](../framework/core/src/libkungfu/yijinjing/io/io.cpp#L96-L146) · [超时定义](../framework/core/src/include/kungfu/yijinjing/io.h#L16-L20)

换页是另一项开销。满足条件时资源管理线程收到信号后调用 `preload_next_page()` 和 `release_page()`。若下一页已存在且满足预加载条件，后台线程可提前建立映射，读写线程换页时优先采用匹配的预加载页。预加载失败或来不及完成时，仍走正常的加载路径。这里提前做的是映射操作，首次访问时的实际缺页成本需要单独测。 [资源管理线程](../framework/core/src/libkungfu/yijinjing/practice/resource_manager.cpp#L13-L37) · [换页和预加载](../framework/core/src/libkungfu/yijinjing/journal/journal.cpp#L70-L114)

### 能否用 io_uring 少轮询

可以把 `io_uring` 用于**等待通知**。它可以等待文件描述符的就绪事件，但共享区里某个帧头字段从 0 变成非 0 不会自然产生完成事件。普通文件的可读状态也无法表达“有一条新的日志记录”。因此应先设计一个能被内核等待的通知源，例如 `eventfd`，再决定用哪个事件循环监听。 [poll(2)](https://man7.org/linux/man-pages/man2/poll.2.html) · [eventfd(2)](https://man7.org/linux/man-pages/man2/eventfd.2.html) · [io_uring poll 接口](https://man7.org/linux/man-pages/man3/io_uring_prep_poll_add.3.html)

| 方案 | 收益和实现代价 |
| --- | --- |
| 保留 NNG 通知 | 能用现有跨平台 IPC 做阻塞等待。若空通知频率是瓶颈，可以试验通知合并，并用共享游标验证消费者醒来后的进度。 |
| `eventfd + epoll` | 生产者发布数据后增加计数，消费者被唤醒后批量追到最新游标。一个消费者需要等待多个通知源时可用 `epoll`。分别启动的进程需要明确怎样共享描述符，例如启动时继承或经 UNIX 域 socket 传递。多个订阅者各自需要独立唤醒语义，一个共用的计数器被读空后不能充当可靠广播。 |
| `eventfd + io_uring` | 可用 `IORING_OP_POLL_ADD` 等待就绪，支持时可用 multishot poll 复用注册。若同一事件循环还要处理大量 socket I/O 或异步文件写入，提交和完成队列便于合并处理。只等少量通知源时，需以实测判断新增复杂度是否带来收益，并保留环境不支持时的路径。 |
| 短轮询后休眠 | 先短时间尝试消费，仍为空时进入阻塞等待。可以用已有通知源，也可以评估基于共享序号的跨进程 `futex`。轮询窗口应根据空闲、突发与持续高负载三种工况调节。 |

通知合并的关键是**避免丢唤醒**。消费者准备休眠时，需要登记等待状态并再次检查提交序号。生产者先提交数据，再按约定唤醒等待者。醒来后以共享日志的提交进度为准批量读取，通知计数不承担逐帧交付语义。无论用 `epoll` 还是 `io_uring`，睡眠后的调度开销仍要计入尾延迟。`IORING_SETUP_SQPOLL` 是内核线程轮询 I/O 提交队列，与检查应用日志的新帧是两件事。 [epoll_ctl(2)](https://man7.org/linux/man-pages/man2/epoll_ctl.2.html) · [unix(7)](https://man7.org/linux/man-pages/man7/unix.7.html) · [futex(2)](https://man7.org/linux/man-pages/man2/futex.2.html) · [io_uring(7)](https://man7.org/linux/man-pages/man7/io_uring.7.html) · [io_uring_setup(2)](https://man7.org/linux/man-pages/man2/io_uring_setup.2.html)

## 3. 增量合并多路日志并复用历史读取

每路日志有独立游标。读取器只把各路当前可读的帧纳入堆，消费后推进对应的那一路。同一优先级比较帧的 `gen_time`，优先级不同则高优先级先处理。例如两路同优先级日志的帧时间分别为 `10、30` 和 `20、40`，它只比较当前的 `10`、`20`，选出 `10` 后再让第一路的 `30` 参与比较。这样可以边读边合并，无需加载完整历史数据。 [读取循环](../framework/core/src/libkungfu/yijinjing/journal/reader.cpp#L59-L125) · [堆比较规则](../framework/core/src/libkungfu/yijinjing/journal/reader.cpp#L184-L190)

堆中有 `k` 路候选时，取堆顶为 `O(1)`，插入和弹出通常为 `O(log k)`。当前实现还会扫描等待数据的日志缓冲区，寻找新变为可读的流。若一次扫描涉及 `m` 路，其中 `r` 路变为可读，该轮还有 `O(m)` 的检查和 `r` 次入堆。订阅了大量稀疏数据源时，这部分开销值得单独测。实盘合并只比较当下可见的候选帧，尚未到达的事件不会参与排序。严格全局时序或可重复的同时间戳排序需要额外定义迟到窗口和并列规则。 [无数据流扫描及入堆](../framework/core/src/libkungfu/yijinjing/journal/reader.cpp#L94-L117)

历史读取会先枚举相关文件页，再从后往前检查页头和首帧时间，找到候选页后顺序推进到目标时间。这减少了逐条扫描整个历史日志的工作，页定位在当前实现中仍可能检查多页。若长期历史回放的随机跳转成为瓶颈，可以评估维护稀疏的页时间索引。回测引擎还使用撮合器和报告回调处理重放事件，因此可复用的是底层事件格式和读取方式，交易结果仍受回测撮合模型影响。 [页定位](../framework/core/src/libkungfu/yijinjing/journal/page.cpp#L131-L149) · [页内定位](../framework/core/src/libkungfu/yijinjing/journal/journal.cpp#L58-L68) · [回测事件处理](../framework/core/src/libkungfu/wingchun/strategy/backtest.cpp#L60-L84)

## 如何验证实际收益

- **先比较本机传输。** 保持消息大小、订阅者数量、回放和持久化要求一致，对照现有 NNG 通知模式、现有轮询模式、UNIX 域 socket 传正文，以及共享日志配 `eventfd + epoll`。若同时有较多异步 I/O，再把 `io_uring` 加入对照组。
- **按负载和路径分开计时。** 覆盖长空闲后的首条消息、突发行情、持续高负载、换页和冷启动。记录提交到读取、行情回调到订单提交、订单提交到交易进程读取各段的 P50、P99 和 P99.9，以及吞吐、CPU 占用、缺页、上下文切换和积压。帧头已有 `gen_time`、`trigger_time` 和事件关联 ID，可用于加测量点。柜台或网络回报单独计时。 [帧头字段](../framework/core/src/include/kungfu/longfist/types.h#L56-L80)
- **并行验证正确性。** 检查读者追赶、多个订阅者同时唤醒、写入进程被中止后恢复、磁盘空间不足、换页、版本不匹配，以及共享帧发布顺序在不同目标架构上的表现。测延迟时记录丢失、重复和乱序事件，否则更低的延迟可能只是处理了更少的数据。

如果目标是降低空闲 CPU，最小的实验是沿用现有日志，对照 NNG 通知和 `eventfd + epoll`，再评估短轮询能否改善首帧尾延迟。如果目标是降低消息写坏或崩溃后的数据损失，优先验证共享帧的提交协议、页生命周期和刷盘确认点。这两类目标可以分别验证。
