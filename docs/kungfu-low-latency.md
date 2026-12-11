# 功夫量化的低延迟设计

功夫量化把本机行情、策略和柜台进程之间的数据交换放在共享的二进制日志上。C++ 核心中，长拳（`longfist`）定义消息格式，易筋经（`yijinjing`）负责日志读写和进程间通信，咏春（`wingchun`）把事件分派给策略和柜台。系统开放了 C++ 和 Python 策略接口，实际响应时间还取决于回调里的计算。本文基于当前仓库源码和 Linux 接口文档，未运行延迟基准。README 提到的纳秒是时间戳精度，微秒级响应是对系统内部响应的描述，柜台和网络延迟需要另计。 [项目架构](../README.md#intro-简介)

以 XTP 行情触发下单为例，行情适配器用 `open_data<Quote>()` 在日志页里填充行情。策略引擎读到 `Quote` 后调用 `on_quote()`。策略决定下单后，`LiveContext::insert_order()` 通过对应交易账户的 writer 在日志页里填充 `OrderInput`，交易进程消费该事件并交给订单服务。 [行情适配器](../extensions/xtp/src/cpp/marketdata_xtp.cpp#L186) · [策略回调](../framework/core/src/libkungfu/wingchun/strategy/runner.cpp#L105-L125) · [实盘下单](../framework/core/src/libkungfu/wingchun/strategy/live.cpp#L246-L290) · [交易进程](../framework/core/src/libkungfu/wingchun/broker/tradervendor.cpp#L106-L119)

| 你在调试时看到的现象 | 先看哪一层 |
| --- | --- |
| `Quote::tag` 是 `401`，为什么能直接取到 `last_price`？ | Longfist 决定消息类型、字段布局和二进制读写方式。 |
| 另一个进程什么时候看得到这条行情，停机后还能不能读？ | Yijinjing 管理共享映射、帧提交、通知、游标和日志文件。 |
| 日志里有行情，为什么策略没进 `on_quote()`？ | Wingchun 检查行情源、标的订阅、消息类型和策略启动状态。 |

## 1. Longfist 如何把行情变成可直接读取的字节

### 一份定义同时描述 C++ 类型和消息元数据

从 `Quote` 的定义读起。`Quote::tag == 401` 是写到帧头里的消息编号，`PK(instrument_id, exchange_id)` 声明业务主键，`PERPETUAL()` 表示这份消息定义没有指定供通用代码查询的时间戳字段。`Quote` 仍有自己的 `data_time`，日志帧也另有 `gen_time`。`OrderInput` 的编号是 `201`，业务主键是 `order_id`，声明的时间字段是正文里的 `insert_time`。路由看帧头的 `source/dest`，类型分发看 `msg_type`，业务状态查找才用业务主键。 [Quote](../framework/core/src/include/kungfu/longfist/types.h#L636-L675) · [OrderInput](../framework/core/src/include/kungfu/longfist/types.h#L234-L260) · [帧头](../framework/core/src/include/kungfu/longfist/types.h#L56-L80)

展开 `KF_DEFINE_PACK_TYPE`，里面是 `KF_DEFINE_DATA_TYPE` 加平台相关的对齐修饰。`KF_DEFINE_DATA_TYPE` 定义继承 `data<Quote>` 的结构体，生成 `tag`、`type_name`、`primary_keys`、`timestamp_key` 等静态成员。`data<Quote>` 这种把派生类作为基类模板参数的写法叫 **CRTP**，让公共代码可以按具体消息类型访问元数据。`BOOST_HANA_DEFINE_STRUCT` 既声明普通 C++ 成员，也生成可由 `hana::accessors<T>()` 枚举的字段名和访问器。以此为基础，`data<T>` 可以实现通用的 JSON 转换和主键哈希，Python 绑定也能遍历 `AllDataTypes` 注册类型。读取定长行情的某个字段时，C++ 仍使用普通成员访问。 [定义宏](../framework/core/src/include/kungfu/common.h#L45-L103) · [公共数据操作](../framework/core/src/include/kungfu/common.h#L321-L371) · [Python 类型注册](../framework/core/src/bindings/python/binding/py-longfist-types.cpp#L72-L104) · [Boost.Hana Struct](https://www.boost.org/doc/libs/latest/libs/hana/doc/html/group__group-_struct.html)

### 编译期如何选定长或 JSON 路径

`size_fixed_v<T>` 在编译期判定。对于有正文的消息，Hana 取出所有成员类型，逐一检查是否为算术类型、枚举或项目内的 `kungfu::array`，再对结果做逻辑与。`kungfu::array<T, N>` 内部直接存 `T value[N]`。例如 `Quote::bid_price` 的 10 个 `double` 就在 `Quote` 的内存中连续排列，合约代码也直接存在结构体的定长字符数组里。`std::string` 和 `std::vector` 虽然各自有固定的 `sizeof`，这个大小只描述容器对象，长字符串或动态数组的实际内容还可能位于进程自己的堆上。用相同布局读取内联字段不需要追踪写进程的指针。 [定长判定与内联数组](../framework/core/src/include/kungfu/common.h#L134-L180) · [编译期定长判定](../framework/core/src/include/kungfu/common.h#L219-L244) · [十档字段](../framework/core/src/include/kungfu/longfist/types.h#L671-L675)

| 路径 | 写端实际做的事 | 读端实际做的事 |
| --- | --- | --- |
| `open_data<Quote>()` + `close_data()` | 按 `sizeof(Quote)` 预留映射区，返回 `Quote&`，适配器直接填字段 | `event->data<Quote>()` 以 `const Quote&` 借用同一份正文 |
| `write(trigger_time, quote)` | 已有 `Quote` 对象，按 `sizeof(Quote)` 用 `memcpy` 复制到日志 | 仍可按 `const Quote&` 读取 |
| `write(trigger_time, synthetic_data)` | `SyntheticData` 含字符串，经 `to_string()` 生成 JSON，再复制到日志 | `data<SyntheticData>()` 用帧正文构造对象，解析 JSON 并恢复字段 |
| `mark(trigger_time, RequestStart::tag)` | 只写帧头，正文长度为零 | 消费者判断帧头的数字类型，执行相应控制动作 |

`std::enable_if_t` 让编译器只保留符合 `T` 的重载，定长行情进入读写函数时就已经选好了路径。XTP 行情回调仍需把 SDK 的结构转换为功夫的 `Quote`，其中包括复制字段和十档数据。省下的是中间 `Quote` 到日志的整份复制、JSON 编解码，以及给每个读者各发一份正文的开销。读者仍会访问内存，多个进程仍会各自执行过滤和业务处理。 [类型化 writer](../framework/core/src/include/kungfu/yijinjing/journal/journal.h#L238-L270) · [固定正文复制](../framework/core/src/include/kungfu/yijinjing/journal/frame.h#L66-L70) · [类型化 reader](../framework/core/src/include/kungfu/common.h#L436-L450) · [SyntheticData](../framework/core/src/include/kungfu/longfist/types.h#L844-L852) · [XTP 字段转换](../extensions/xtp/src/cpp/type_convert.h#L201)

### 为什么这份原生布局需要兼容约定

- **字段偏移由编译器排布。** `sizeof(T)` 包括字段之间和尾部的填充。宏在当前 Unix 分支使用 `aligned(8)`，Windows 分支使用 `pack(push, 8)`，所以应按目标编译器和架构实测 `sizeof`、`alignof` 和成员偏移。定长绕过逐字段编码的收益，建立在写端和读端使用兼容的字段顺序、类型宽度、字节序和对齐规则之上。修改 `Quote` 的字段顺序、数组大小或类型时，旧日志也受影响。普通加载路径检查日志页版本、页头长度和页大小，单条 `data<T>()` 直接转换正文地址。 [平台修饰](../framework/core/src/include/kungfu/common.h#L45-L74) · [页校验](../framework/core/src/libkungfu/yijinjing/journal/page.cpp#L60-L97) · [结构体布局课程](https://web.stanford.edu/class/archive/cs/cs107/cs107.1258/lectures/13/Lecture13.pdf#page=92)
- **定长是仓库的类型分类。** 代码走的是映射字节上的 `reinterpret_cast`，`size_fixed_v<T>` 检查成员形态，本身不检查 `std::is_trivially_copyable_v<T>`，也不负责建立 C++ 对象的生命周期。扩展这种消息时，最好分别核对内联布局、对象生命周期和所用平台的映射约定。用 `const auto& quote = event->data<Quote>()` 可以延续借用语义，用 `auto quote = ...` 则会复制一份对象。 [定长判定](../framework/core/src/include/kungfu/common.h#L219-L244) · [正文访问](../framework/core/src/include/kungfu/common.h#L436-L450) · [C++ 对象生命周期](https://en.cppreference.com/cpp/language/lifetime)

## 2. Yijinjing 如何共享日志并同步进程

### 日志如何读写

在 Linux 上，写入方和读取方用 `mmap(MAP_SHARED)` 映射同一个日志文件。每个进程有自己的虚拟地址，底层共享文件页。日志按页存放，页内按帧顺序追加，写满时通过 `PageEnd` 切换到下一页。帧头保存长度、消息类型、来源、目的地和时间等元信息，正文紧跟帧头。 [映射实现](../framework/core/src/libkungfu/yijinjing/util/mmap.cpp#L56-L95) · [帧头定义](../framework/core/src/include/kungfu/longfist/types.h#L56-L80) · [日志推进](../framework/core/src/libkungfu/yijinjing/journal/journal.cpp#L47-L56) · [mmap(2)](https://man7.org/linux/man-pages/man2/mmap.2.html)

一个 `journal` 用 `(source location, dest_id)` 标识，reader 的键还包含源 `locator` 的 UID，以区分不同的存储位置。源位置决定目录，`dest_id` 和页号出现在文件名 `<dest_id 的八位十六进制>.<page_id>.journal` 中。`PUBLIC = 0` 表示某个源的公共流，所以不同 MD 进程可以各写一份 `00000000.*.journal`。下单用的 `dest_id` 则是 TD 账户的位置 ID。日志里的一个「页」是一个文件映射区域，通常跨越许多操作系统内存页。 [日志键定义](../framework/core/src/include/kungfu/yijinjing/journal/journal.h#L30-L46) · [公共目的地](../framework/core/src/include/kungfu/yijinjing/common.h#L116-L123) · [页文件名](../framework/core/src/libkungfu/yijinjing/journal/page.cpp#L126-L129)

```text
文件内偏移 0
  [page_header][frame_header A][正文 A][填充][frame_header B][空位……]
                ↑                              ↑
             读者可在此                     writer 当前可写的位置

正文地址   = 当前帧地址 + header_length
下一帧地址 = 当前帧地址 + length
```

`page_header` 记录版本、页长、帧头长度、状态和末帧偏移。`frame_header` 记录该帧的总长、头长、类型、来源、目的地、时间和关联 ID。地址基数只在各自进程内有效，`last_frame_position` 存相对偏移，所以各进程可以用自己的基地址定位。`writer` 将正文占用向上补齐到 `sizeof(uintptr_t)` 的整数倍，例如在 64 位平台上 13 字节占用 16 字节。填充计入帧长度，所以读方用 `length` 跳到下一帧。 [两种头部](../framework/core/src/include/kungfu/longfist/types.h#L56-L90) · [长度对齐](../framework/core/src/libkungfu/yijinjing/journal/writer.cpp#L11-L16) · [正文及游标计算](../framework/core/src/include/kungfu/yijinjing/journal/frame.h#L16-L43) · [页内偏移](../framework/core/src/include/kungfu/yijinjing/journal/page.h#L37-L51)

### 用一条 Quote 理解写端和读端如何推进

1. **预留。** `open_frame()` 对同一个 writer 实例用 `try_lock()` 争用互斥锁，拿到锁后检查剩余空间，并写 `msg_type`、`source`、`initial_source`、`dest`、`trigger_time` 等帧头字段。若空间不足，writer 先切到已打开或新加载的下一页，再在旧页写 `PageEnd`。这样 reader 遇到 `PageEnd` 时已有下一页可尝试映射。 [预留流程](../framework/core/src/libkungfu/yijinjing/journal/writer.cpp#L52-L73) · [换页顺序](../framework/core/src/libkungfu/yijinjing/journal/journal.cpp#L158-L175)
2. **填写与提交。** XTP `from_xtp()` 将最新价、时间、十档等直接写进映射区的 `Quote&`。`close_frame()` 先清零下一帧头，写本帧 `gen_time` 和 `length`，再填帧 ID、触发帧 ID 和页内末帧偏移，移动 writer 游标，释放锁并尝试通知。这里称「提交」是指代码的 `close_data()` 动作，严格的发布顺序和持久化条件见下文。 [XTP 写入](../extensions/xtp/src/cpp/marketdata_xtp.cpp#L180-L189) · [提交实现](../framework/core/src/libkungfu/yijinjing/journal/writer.cpp#L75-L92)
3. **读者推进。** `frame::has_data()` 检查当前位置的 `length > 0 && msg_type > 0`。有帧时，reader 用本进程的基地址和帧头偏移取正文。消费完普通帧按 `length` 前进，遇到 `PageEnd` 换页。每个策略进程都有自己的进度，快的策略可以继续读，慢的策略从自己的游标追赶。writer 在这条追加路径上不等每个读者确认，能追多远取决于相应日志是否还保留。 [可读条件和地址计算](../framework/core/src/include/kungfu/yijinjing/journal/frame.h#L13-L43) · [游标推进](../framework/core/src/libkungfu/yijinjing/journal/journal.cpp#L47-L56) · [读者加入](../framework/core/src/libkungfu/yijinjing/journal/reader.cpp#L13-L25)

每路日志预先创建一个 `frame` 包装对象，推进时改的是它内部的帧头指针。持有 `event_ptr` 只会延长包装对象的生命周期，下一次推进仍可把这个对象指向后续帧。借用的 `Quote&` 则依赖旧页继续映射。C++ 回调若要把行情交给另一个线程或稍后使用，应在回调中复制所需字段，或复制整份正文到自己的对象。 [包装对象初始化](../framework/core/src/libkungfu/yijinjing/journal/journal.cpp#L10-L14) · [指针推进及复制](../framework/core/src/include/kungfu/yijinjing/journal/frame.h#L73-L83) · [独立帧副本](../framework/core/src/include/kungfu/yijinjing/journal/frame.h#L114-L123)

### master 如何把写入端和读取端接起来

实盘客户端启动时，`apprentice::checkin()` 用 NNG 发送带有位置 ID、进程 ID 等信息的 `Register`。注册后，建流通过 master 的控制日志协调。以策略 A 要向交易进程 B 下单为例，A 发 `RequestWriteTo(B)`。master 检查 A 在线，准备并加入它自己要观察的 `(A, B)` 日志，给 A 发命令打开对应 writer。若 B 在线且 master 已有给它发命令的 writer，就同时让 B 加入 `(A, B)`。master 注册 `Channel{A, B}` 并在公共流公布。以后 A 提交 `OrderInput`，B 通过自己的 reader 读那份映射。master 可以独立观察和缓存相应事件，A 到 B 的正文无需经 master 拷贝转发。 [客户端注册](../framework/core/src/libkungfu/yijinjing/practice/apprentice.cpp#L284-L316) · [master 建流和发布 Channel](../framework/core/src/libkungfu/yijinjing/practice/master.cpp#L318-L341) · [客户端接收读写命令](../framework/core/src/libkungfu/yijinjing/practice/apprentice.cpp#L219-L243)

两种订阅请求可以对照着看。`RequestReadFrom` 让 master 协调源进程为请求方打开定向 writer，并让请求方按 `from_time` 加入该流。`RequestReadFromPublic` 则面向源进程的 `dest_id = 0` 公共流，多名读者可各自映射它。`reader::join()` 对首次加入的日志执行 `seek_to_time(from_time)`，页内跳过 `gen_time <= from_time` 的已存在帧，因此起读时间和订阅建立时机也会影响策略看到哪些行情。 [定向和公共订阅](../framework/core/src/libkungfu/yijinjing/practice/master.cpp#L343-L369) · [读者加入](../framework/core/src/libkungfu/yijinjing/journal/reader.cpp#L13-L25) · [起读时间边界](../framework/core/src/libkungfu/yijinjing/journal/journal.cpp#L58-L68)

### 为什么正文没有全部走进程间 socket

项目已经使用 Nanomsg/NNG 的 `ipc://` 通道。常规模式下，writer 提交帧后发一条内容为 `{}` 的轻量通知，master 可以把通知转发给客户端，正文仍留在日志页中。IPC 通道也能传带内容的控制消息。低延迟模式下，`notify()` 会跳过这种逐帧通知。源码展示了这种分工，下面的取舍是根据实现推导的，仓库文档未给出当时做决定的对照实测。 [IPC 地址构造](../framework/core/src/libkungfu/yijinjing/util/nanomsg.cpp#L103-L118) · [通知发送](../framework/core/src/libkungfu/yijinjing/io/io.cpp#L47-L58) · [master 转发](../framework/core/src/libkungfu/yijinjing/practice/master.cpp#L90) · [控制消息分发](../framework/core/src/libkungfu/yijinjing/practice/hero.cpp#L427-L445)

| 比较项 | 映射日志传正文 | UNIX 域 socket 传正文 |
| --- | --- | --- |
| 数据传递 | 写入一次，多进程用各自的游标读取同一份文件页 | 常规收发经过内核 socket 缓冲，多订阅者通常需要逐连接发送或转发 |
| 阻塞与积压 | 数据可以留在日志里让慢消费者追赶，仍要管理读者落后、磁盘容量和日志保留期 | 可直接用可读事件唤醒，发送缓冲区满时需要选择阻塞、重试或应用级丢弃策略 |
| 历史回放 | 文件支持按时间重新定位和读取，也要单独定义持久化边界 | socket 队列服务于在线传输，历史回放需要额外归档 |
| 适用场景 | 高频、一写多读，以及实盘与回放要复用同一数据源 | 低频控制消息、点对点通信，或更重视内核消息边界与连接管理的场景 |

UNIX 域 socket 是高效的本机 IPC。若消息不需要长期留存且主要是点对点，`SOCK_SEQPACKET` 可以保留消息边界，值得作为实验基线。公平比较时要提供相同的归档能力和交付语义，例如把 socket 方案的归档成本一起计入，再分别测试一个和多个订阅者。 [unix(7)](https://man7.org/linux/man-pages/man7/unix.7.html)

### 同步分别要解决哪些问题

| 问题 | 当前机制与保证边界 |
| --- | --- |
| 两个写入线程怎样避免同时覆盖同一帧？ | 普通 `open_frame()` 到 `close_frame()` 持有 `writer_mtx_`，保护的是同一个 writer 实例。设计上由对应的源进程拥有某条日志的写入端。独立 writer 实例或其他进程打开同一文件时，这个互斥锁不共用。 |
| 已写的字节怎样被另一进程看到？ | Linux 通过 `MAP_SHARED` 让进程映射同一文件页。读者当前用帧头长度和类型作为可读约定，完整帧的发布顺序需要额外审查。 |
| 没有新数据时读者怎样等待？ | 常规模式等待 NNG 通知或超时，然后检查游标。实盘低延迟客户端轮询共享帧头。同进程的后台换页线程另用 `bus` 的互斥锁、`ready_` 标志和条件变量。 |
| 读到的数据何时落盘？ | 日志页可被对方读取时，数据可能仍在操作系统的页缓存里。同步刷盘通过 `page::flush()` 走单独路径。 |

这几种同步能同时发生。例如写进程解锁后，另一个写线程可以继续写下一帧，读进程也可能正轮询前一帧，内核稍后才把脏页写回磁盘。写线程互斥、进程间发布、唤醒和刷盘分别有自己的条件。 [writer 锁与通知](../framework/core/src/libkungfu/yijinjing/journal/writer.cpp#L52-L92) · [进程内条件变量](../framework/core/src/libkungfu/yijinjing/journal/bus.cpp#L7-L26) · [mmap(2)](https://man7.org/linux/man-pages/man2/mmap.2.html) · [msync(2)](https://man7.org/linux/man-pages/man2/msync.2.html)

### mmap 会在哪些地方出错

| 风险 | 当前代码与需要核实的边界 |
| --- | --- |
| 映射失败、文件被截断 | 代码检查打开文件、扩展文件和映射是否成功。映射建立后，访问底层文件 EOF 之外的整页仍可能触发 `SIGBUS`。只读映射上的写入可能触发 `SIGSEGV`。运行中的日志应避免原地截断，映射前还可用 `fstat` 验证大小。 |
| 文件有逻辑长度，实际磁盘空间不足 | 当前 Unix 路径通过定位到文件末尾再写 1 字节扩展长度。这种方式可以留下稀疏区，不能证明整页已预留磁盘空间。支持的文件系统上可考虑在非热路径提前分配空间，并测试磁盘写满时的行为。 |
| 缺页和写回抖动 | 建立映射后，首次触碰页面仍可能缺页，后台写回也可能影响尾延迟。当前代码只有在非 `lazy` 且 `madvise(MADV_RANDOM)` 失败时才尝试 `mlock`，因此不能假定所有日志页都已锁进内存。 |
| 半写帧与跨进程可见性 | 读侧用正的 `length` 和 `msg_type` 判断有数据，两字段是 `volatile`。写侧的 `close_frame()` 在设置长度之后还会填写帧 ID、触发帧 ID 和页尾位置。读写双方没有在这条路径上展示明确配对的 release/acquire 提交字段。 |
| 页生命周期和坏帧 | 映射区里的引用依赖页仍有效。下单路径在 `open_data()` 前拿了一个 `page_ptr`，若 `open_data()` 本身触发换页，拿到的可能是上一页，排查临界情况时要核对这个顺序。普通加载分支会检查页版本、页头长度和配置页大小，恢复或读取损坏日志时还需验证帧长度、偏移和页边界。 |

其中最值得优先审查的是**帧发布顺序**。`volatile` 不提供跨进程的原子提交或内存顺序保证，writer 的进程内互斥锁也没有与读取进程形成同步。如果要加固，可以把提交序号放在满足对齐要求的共享位置，先写完正文及所有元信息，最后做 release 发布，读方 acquire 确认后再读帧。具体原子实现需要确认目标平台支持进程共享，并检查打包帧头的对齐、日志格式兼容和崩溃恢复行为。这是源码审查发现的验证点，尚无实测复现结果。 [帧可读条件](../framework/core/src/include/kungfu/yijinjing/journal/frame.h#L12-L23) · [发布顺序](../framework/core/src/libkungfu/yijinjing/journal/writer.cpp#L75-L91) · [页检查](../framework/core/src/libkungfu/yijinjing/journal/page.cpp#L41-L99) · [下单时持有页](../framework/core/src/libkungfu/wingchun/strategy/live.cpp#L267-L289) · [GCC 对 volatile 的说明](https://gcc.gnu.org/onlinedocs/gcc/Volatiles.html)

具体想象一个轮询 reader。它看到 `msg_type = 401` 和 `length > 0` 就会把该帧当作行情，接下来还可能读取 `frame_uid` 给关联订单做追踪。而在 writer 的源码顺序里，`length` 赋值早于 `frame_uid` 赋值。即使假设两个 CPU 都按这里的源码顺序观察写入，也可以在两次写之间读到正的长度和旧的 ID。若使用可靠的发布协议，写者先填完整帧，再 release 写提交字段，读者 acquire 读到该次提交值后才访问其他字段。CPU 缓存一致性解决的是各核对共享内存的观察，发布协议解决的是多字段何时能作为一条完整记录消费。 [writer 的字段顺序](../framework/core/src/libkungfu/yijinjing/journal/writer.cpp#L75-L91) · [读者记录触发帧](../framework/core/src/libkungfu/yijinjing/practice/hero.cpp#L448-L466) · [release/acquire 语义](https://en.cppreference.com/cpp/atomic/memory_order)

还要分别定义**何时可读**和**何时耐久**。其他进程能通过 `MAP_SHARED` 读到数据时，数据可能还在内核页缓存中。`close_frame()` 不逐帧做同步刷盘，仓库另外提供了 `page::flush()`，Linux 实现用 `msync(MS_SYNC)` 等待该区间写回。需要断电恢复保证时，应明确刷盘确认点、可接受的数据损失窗口和重启时识别尾部残帧的方式。 [映射、扩展与刷盘实现](../framework/core/src/libkungfu/yijinjing/util/mmap.cpp#L56-L109) · [页刷新入口](../framework/core/src/libkungfu/yijinjing/journal/page.cpp#L25-L30) · [mmap(2)](https://man7.org/linux/man-pages/man2/mmap.2.html) · [msync(2)](https://man7.org/linux/man-pages/man2/msync.2.html) · [fallocate(2)](https://man7.org/linux/man-pages/man2/fallocate.2.html)

### 轮询、通知和后台换页

常规实盘客户端可阻塞等待 IPC 通知，醒来后会连续处理多个已经可读的帧。源码为 NNG 接收配置了 100 ms 超时，这是最长一次接收等待的配置值，有通知时可以提前返回。对于实盘中满足 `lazy && low_latency` 的进程，事件循环跳过阻塞通知路径，直接反复检查日志有没有新帧。低延迟 master 的 observer 则使用非阻塞接收。持续轮询降低了休眠后的调度等待，也会提高空闲时的 CPU 占用，尤其需要留意和行情、策略或交易进程争用核的情况。 [事件循环](../framework/core/src/libkungfu/yijinjing/practice/hero.cpp#L411-L477) · [接收标志和超时](../framework/core/src/libkungfu/yijinjing/io/io.cpp#L96-L146) · [超时定义](../framework/core/src/include/kungfu/yijinjing/io.h#L16-L20)

换页是另一项开销。低延迟路径用 `load_page_mtx_` 协调加载和预加载，`bus` 可以叫醒资源管理线程去预加载和释放旧页。对于已经存在且满足预加载条件的下一页，读写线程换页时优先采用页号匹配的映射，否则走正常加载。低延迟 master 读日志时还可尝试提前创建下一页。这里提前做的是文件页准备和映射，首次触碰正文时的缺页成本需要单独测。 [资源管理线程](../framework/core/src/libkungfu/yijinjing/practice/resource_manager.cpp#L13-L37) · [换页、预加载与预创建](../framework/core/src/libkungfu/yijinjing/journal/journal.cpp#L70-L128)

### 能否用 io_uring 少轮询

可以把 `io_uring` 用于**等待通知**。它可以等待文件描述符的就绪事件，但共享区里某个帧头字段从 0 变成非 0 不会自然产生完成事件。普通文件的可读状态也无法表达“有一条新的日志记录”。因此应先设计一个能被内核等待的通知源，例如 `eventfd`，再决定用哪个事件循环监听。 [poll(2)](https://man7.org/linux/man-pages/man2/poll.2.html) · [eventfd(2)](https://man7.org/linux/man-pages/man2/eventfd.2.html) · [io_uring poll 接口](https://man7.org/linux/man-pages/man3/io_uring_prep_poll_add.3.html)

| 方案 | 收益和实现代价 |
| --- | --- |
| 保留 NNG 通知 | 能用现有跨平台 IPC 做阻塞等待。若空通知频率是瓶颈，可以试验通知合并，并用共享游标验证消费者醒来后的进度。 |
| `eventfd + epoll` | 生产者发布数据后增加计数，消费者被唤醒后批量追到最新游标。一个消费者需要等待多个通知源时可用 `epoll`。分别启动的进程需要明确怎样共享描述符，例如启动时继承或经 UNIX 域 socket 传递。多个订阅者各自需要独立唤醒语义，一个共用的计数器被读空后不能充当可靠广播。 |
| `eventfd + io_uring` | 可用 `IORING_OP_POLL_ADD` 等待就绪，支持时可用 multishot poll 复用注册。若同一事件循环还要处理大量 socket I/O 或异步文件写入，提交和完成队列便于合并处理。只等少量通知源时，需以实测判断新增复杂度是否带来收益，并保留环境不支持时的路径。 |
| 短轮询后休眠 | 先短时间尝试消费，仍为空时进入阻塞等待。可以用已有通知源，也可以评估基于共享序号的跨进程 `futex`。轮询窗口应根据空闲、突发与持续高负载三种工况调节。 |

通知合并的关键是**避免丢唤醒**。消费者准备休眠时，需要登记等待状态并再次检查提交序号。生产者先提交数据，再按约定唤醒等待者。醒来后以共享日志的提交进度为准批量读取，通知计数不承担逐帧交付语义。无论用 `epoll` 还是 `io_uring`，睡眠后的调度开销仍要计入尾延迟。`IORING_SETUP_SQPOLL` 是内核线程轮询 I/O 提交队列，与检查应用日志的新帧是两件事。 [epoll_ctl(2)](https://man7.org/linux/man-pages/man2/epoll_ctl.2.html) · [unix(7)](https://man7.org/linux/man-pages/man7/unix.7.html) · [futex(2)](https://man7.org/linux/man-pages/man2/futex.2.html) · [io_uring(7)](https://man7.org/linux/man-pages/man7/io_uring.7.html) · [io_uring_setup(2)](https://man7.org/linux/man-pages/man2/io_uring_setup.2.html)

### 增量合并多路日志并复用历史读取

每路日志有独立游标。读取器只把各路当前可读的帧纳入堆，消费后推进对应的那一路。同一优先级比较帧的 `gen_time`，优先级不同则高优先级先处理。例如两路同优先级日志的帧时间分别为 `10、30` 和 `20、40`，它只比较当前的 `10`、`20`，选出 `10` 后再让第一路的 `30` 参与比较。这样可以边读边合并，无需加载完整历史数据。 [读取循环](../framework/core/src/libkungfu/yijinjing/journal/reader.cpp#L59-L125) · [堆比较规则](../framework/core/src/libkungfu/yijinjing/journal/reader.cpp#L184-L190)

堆中有 `k` 路候选时，取堆顶为 `O(1)`，插入和弹出通常为 `O(log k)`。当前实现还会扫描等待数据的日志缓冲区，寻找新变为可读的流。若一次扫描涉及 `m` 路，其中 `r` 路变为可读，该轮还有 `O(m)` 的检查和 `r` 次入堆。订阅了大量稀疏数据源时，这部分开销值得单独测。实盘合并只比较当下可见的候选帧，尚未到达的事件不会参与排序。严格全局时序或可重复的同时间戳排序需要额外定义迟到窗口和并列规则。 [无数据流扫描及入堆](../framework/core/src/libkungfu/yijinjing/journal/reader.cpp#L94-L117)

历史读取会先枚举相关文件页，再从后往前检查页头和首帧时间，找到候选页后顺序推进到目标时间。这减少了逐条扫描整个历史日志的工作，页定位在当前实现中仍可能检查多页。若长期历史回放的随机跳转成为瓶颈，可以评估维护稀疏的页时间索引。回测引擎还使用撮合器和报告回调处理重放事件，因此可复用的是底层事件格式和读取方式，交易结果仍受回测撮合模型影响。 [页定位](../framework/core/src/libkungfu/yijinjing/journal/page.cpp#L131-L149) · [页内定位](../framework/core/src/libkungfu/yijinjing/journal/journal.cpp#L58-L68) · [回测事件处理](../framework/core/src/libkungfu/wingchun/strategy/backtest.cpp#L60-L84)

## 3. Wingchun 如何把日志事件分发给策略和柜台

### 第一层按日志源选流，第二层按标的和事件类型筛选

实盘策略调用 `context.subscribe(source, instrument_ids, exchange)` 后，`LiveContext::subscribe()` 找到要接入的 MD `location`，把标的注册到 `broker::Client`。连接时，`Client` 为符合条件的 MD 请求策略到 MD 的写流和 MD 的公共读流。普通订阅的 `InstrumentKey` 经写流交给 `MarketDataVendor`，后者把待订阅标的收集起来，定时尝试批量提交给适配器。XTP 快照仍写到 MD 的公共日志，同一条 `Quote` 可以被订阅该源的不同策略映射。逐笔还可通过 `Band` 建立额外日志流。例如 XTP 的 `Entrust` 和 `Transaction` 可分别写入各自的 band，有独立游标和页，接入同一 reader 后仍按多路日志规则合并。 [策略订阅](../framework/core/src/libkungfu/wingchun/strategy/live.cpp#L151-L167) · [接入 MD 和 Band](../framework/core/src/libkungfu/wingchun/broker/client.cpp#L182-L229) · [发送标的](../framework/core/src/libkungfu/wingchun/broker/client.cpp#L135-L149) · [行情订阅批量处理](../framework/core/src/libkungfu/wingchun/broker/marketdata.cpp#L31-L63) · [XTP 逐笔写入](../extensions/xtp/src/cpp/marketdata_xtp.cpp#L191-L227)

例如同一个 XTP MD 公共流里同时有 600000 和 600519，策略 A 只订阅了 600000。A 的 reader 仍须经过该流里的两条帧。`Runner::is_reactable()` 按 `msg_type` 查 `map_is_own_event`，把 `Quote` 交给 `is_own_event<Quote>()`。普通订阅分支按交易所和合约代码算出 32 位标的键，并查 `unordered_map`。自定义订阅分支还可以按来源、行情种类、交易所和合约类型判断。600519 在本例中被过滤，reader 仍继续走过这一帧。这节约了后续策略处理，实际成本仍包括日志读取、标的哈希和容器查找。由于普通订阅用 32 位哈希值作键，这里的平均查找复杂度和键碰撞的正确性是两个问题。 [Runner 入口过滤](../framework/core/src/libkungfu/wingchun/strategy/runner.cpp#L205-L218) · [按类型选归属检查](../framework/core/src/include/kungfu/wingchun/broker/client.h#L359-L436) · [标的查找](../framework/core/src/libkungfu/wingchun/broker/client.cpp#L100-L121) · [标的键](../framework/core/src/include/kungfu/wingchun/common.h#L602-L604)

### 第三层在同一个事件循环中调用业务回调

1. `hero::setup()` 创建 `observable<event_ptr>`，通过项目的 `holdon()` 接到 RxCpp `subject`，让多个订阅共享一个上游。可以把 observable 理解为事件的来源，把 subject 理解为进程内把当次事件传给多个订阅者的对象。订阅链里的 `is(Quote::tag)` 生成检查 `event::msg_type()` 的过滤器，`$$(...)` 把之后的 lambda 注册为订阅。 [事件源创建](../framework/core/src/libkungfu/yijinjing/practice/hero.cpp#L74-L100) · [类型过滤](../framework/core/src/include/kungfu/yijinjing/common.h#L234-L262) · [holdon 与订阅宏](../framework/core/src/include/kungfu/yijinjing/common.h#L308-L358) · [RxCpp subject](https://reactivex.io/RxCpp/classrxcpp_1_1subjects_1_1subject.html)
2. `hero::drain()` 选出当前帧，先用 `bus` 记住触发帧，再检查 `is_reactable(frame)`，通过才调用 `sb.on_next(frame)`。`Runner::on_start()` 中的 `Quote` 订阅匹配后，取 `event->data<Quote>()`、来源位置和目的地，传给 `invoke(&Strategy::on_quote, ...)`。在默认 `ResumePolicy::Now` 下，行情回调还要等 `context_->is_started()` 和 `has_post_started_`。订单和成交订阅在 `post_start()` 安装。 [主循环](../framework/core/src/libkungfu/yijinjing/practice/hero.cpp#L448-L468) · [行情回调和启动门槛](../framework/core/src/libkungfu/wingchun/strategy/runner.cpp#L105-L147) · [回报回调](../framework/core/src/libkungfu/wingchun/strategy/runner.cpp#L158-L180)
3. `Runner::invoke()` 逐个遍历 `strategies_`，通过成员函数指针调用每份策略的回调。这条 `Quote` 路径在当前事件循环中同步派发，`sb.on_next()` 返回后才继续 `on_frame()` 和 `reader_->next()`。订单簿组件也可以订阅同一个事件源。因此同一个 Runner 里，较慢的回调会占住后面的回调和下一帧的处理时间。不同策略进程的独立游标允许它们以不同速度处理同一公共日志。 [Runner 调用循环](../framework/core/src/include/kungfu/wingchun/strategy/runner.h#L96-L114) · [账本订阅](../framework/core/src/libkungfu/wingchun/book/bookkeeper.cpp#L45-L67) · [主循环推进顺序](../framework/core/src/libkungfu/yijinjing/practice/hero.cpp#L455-L468)

这条 C++ 热路径复用帧包装与定长正文，先过滤，再传引用并直接调用回调，省去了给每个本地订阅者重新构造消息或排入单独队列的工作。每条通过入口检查的事件仍会访问已安装的订阅及其过滤器，命中后再遍历策略列表，因此实际成本会随订阅和策略数量变化。`map_is_own_event` 本身是 `std::map<int32_t, std::function<...>>`，查询是树查找，后面的 `is(tag)` 则分布在各订阅链中。扩展消息还存在复制路径，例如 `Runner::is_reactable()` 构造 `std::vector<uint8_t>` 再调用 `on_custom_data`。Python 策略经 pybind11 的 `PYBIND11_OVERLOAD` 进入解释器，有类型转换、获取 GIL 等额外工作。具体比例要按策略、消息类型和绑定路径实测。 [归属检查表](../framework/core/src/include/kungfu/wingchun/broker/client.h#L426-L436) · [自定义事件](../framework/core/src/libkungfu/wingchun/strategy/runner.cpp#L205-L218) · [Python 行情绑定](../framework/core/src/bindings/python/binding/py-wingchun-strategy.cpp#L46-L51) · [Python 回调代理](../framework/core/src/python/kungfu/wingchun/strategy.py#L51-L66) · [pybind11 的 GIL 说明](https://pybind11.readthedocs.io/en/stable/advanced/misc.html#global-interpreter-lock-gil)

### 从行情回调到发单和回报

| 环节 | 代码做什么 |
| --- | --- |
| 策略 → TD | `LiveContext::insert_order()` 确认策略已启动、账户就绪、标的类型受支持。它按账户位置 ID 取 writer，在映射区原地填 `OrderInput`，用该 writer 的 `current_frame_uid()` 生成订单 ID，`close_data()` 后按配置更新本地账本。 |
| TD → XTP | `TraderVendor` 在 `RequestStart` 后消费 `OrderInput`。`OrderService` 检查已配置的风控来源，也处理批量和大宗订单分支。普通分支调用 `TraderXTP::insert_order()`，转换出 SDK 的 `XTPOrderInsertInfo`，调用 `api_->InsertOrder()` 并维护两套订单 ID 的对应关系。 |
| XTP → TD → 策略 | XTP SDK 的订单和成交回调先把 SDK 结构复制进 `get_thread_writer()` 的自定义帧，随后由交易服务处理原始回报，再按原订单所属目的地写 `Order`、`Trade`。策略从 TD 对应日志消费后触发 `on_order()` 或 `on_trade()`。 |

`gen_time` 记录帧的生成时间，`trigger_time` 由写方传入，语义随调用点而变。XTP 快照的写入示例传了 `0`，`OrderInput` 则传策略的 `now()`。在行情事件分发前，`hero::drain()` 将当前帧设置到 `bus`，`close_frame()` 读取该触发 ID，所以正常的 `on_quote()` 内发单可以用订单帧的 `trigger_frame_uid` 关联行情帧。`OrderInput::order_id` 则可用于把订单和成交连起来。好几处都有 `to_string()` 的调试日志，测量时要记录实际日志级别。 [实盘下单](../framework/core/src/libkungfu/wingchun/strategy/live.cpp#L246-L290) · [交易进程入口](../framework/core/src/libkungfu/wingchun/broker/tradervendor.cpp#L113-L116) · [订单服务](../framework/core/src/libkungfu/wingchun/broker/order.cpp#L17-L38) · [调用 XTP SDK](../extensions/xtp/src/cpp/trader_xtp.cpp#L63-L97) · [接收订单回报](../extensions/xtp/src/cpp/trader_xtp.cpp#L162-L210) · [接收成交并写回](../extensions/xtp/src/cpp/trader_xtp.cpp#L247-L302) · [触发帧关联](../framework/core/src/libkungfu/yijinjing/journal/writer.cpp#L75-L88)

这里还发生了一次进程内跨线程交接。`get_thread_writer()` 首次创建 writer 时，以当时的线程 ID 为日志目的地，并发 `RequestReadFromOthers` 请 master 让本进程的 reader 加入这条流。随后 TD 的事件循环读到自定义帧，`BrokerVendor::is_reactable()` 调用适配器的 `on_custom_event()`，XTP 再按类型分到订单或成交处理。这让直接进入 SDK 回调的代码主要负责把回报放进日志，交易事件循环继续处理订单映射和对策略的回报。 [线程 writer 的创建和订阅](../framework/core/src/libkungfu/yijinjing/practice/apprentice.cpp#L340-L358) · [BrokerVendor 自定义事件](../framework/core/src/libkungfu/wingchun/broker/broker.cpp#L40-L46) · [XTP 回报类型分派](../extensions/xtp/src/cpp/trader_xtp.cpp#L745-L751)

### 交易里的「同步」还包括资产和持仓

这里的状态同步有自己的业务边界。实盘策略启动时，`LiveContext::prepare()` 等已登记连接就绪，并向 Ledger 请求资产、持仓等状态。收到来自 Ledger、`holder_uid` 对应本策略的 `PositionEnd` 后，才完成这段准备并设置 `started_`。因此日志读取正常、`Quote` 也符合订阅时，启动阶段的行情回调仍可能被门槛挡住。 [实盘启动准备](../framework/core/src/libkungfu/wingchun/strategy/live.cpp#L42-L117) · [行情启动门槛](../framework/core/src/libkungfu/wingchun/strategy/runner.cpp#L105-L115)

运行中的 `Bookkeeper` 还按 `event->dest() == location::SYNC` 区分资产、持仓和结束标记的处理。以持仓为例，它先把 `Position` 写进副本，收到 `PositionEnd` 再比较新旧持仓数量等字段，发现变化就通知监听器、将持仓同步到正式账本，最后清除这次的副本。`PositionEnd` 告诉业务层一批持仓何时收齐，帧头的可读检查告诉传输层单帧何时可以尝试消费。 [SYNC 分支](../framework/core/src/include/kungfu/wingchun/book/bookkeeper.h#L134-L149) · [账本的订阅](../framework/core/src/libkungfu/wingchun/book/bookkeeper.cpp#L45-L58) · [持仓副本与比较](../framework/core/src/libkungfu/wingchun/book/bookkeeper.cpp#L287-L337)

## 4. 怎样系统学习这些底层知识

可以按下面顺序学。每学一部分就回到同一条 `Quote` 路径验证一个问题，最后再看多路合并、回放和尾延迟。练习可以用本地临时文件、模拟行情或已有回放数据完成。

| 顺序 | 学什么、去哪里学 | 动手练习和读源码入口 |
| --- | --- | --- |
| 1. C/C++ 内存布局 | 学指针、引用、数组、`sizeof`、对齐、结构体填充、字节序，再学对象生命周期。用 *Computer Systems: A Programmer’s Perspective* 第 2 章、第 3 章的结构体与对齐、第 6 章的存储层次作主线。 [Stanford CS107 资源](https://web.stanford.edu/class/cs107/resources/) · [结构体布局与对齐讲义](https://www.andrew.cmu.edu/course/14-513-f18/lectures/08-machine-data.pdf#page=36) · [C++ 对象生命周期](https://en.cppreference.com/cpp/language/lifetime) | 用普通结构体 `struct Sample { char flag; double price; char symbol[16]; };` 打印 `sizeof`、`alignof` 和 `offsetof`，改变字段顺序观察填充。再对照 `Quote`，解释为什么 `symbol[16]` 可以把字符留在对象内部，以及 `const auto&` 与 `auto` 的差别。 [Quote 定义](../framework/core/src/include/kungfu/longfist/types.h#L636-L675) |
| 2. C++ 模板和静态类型分派 | 学模板实例化、类型萃取、`constexpr`、`if constexpr`、`enable_if`，再看 CRTP 和 Hana 的字段描述。 [Boost.Hana Struct](https://www.boost.org/doc/libs/latest/libs/hana/doc/html/group__group-_struct.html) · [std::enable_if](https://en.cppreference.com/cpp/types/enable_if) | 用两个小结构体分别包含 `char[N]` 和 `std::string`，用 `static_assert` 检查自写的类型分类，再为定长和文本各写一个 `write` 重载。在仓库验证为什么 `Quote` 命中 `open_data<T>()`，`SyntheticData` 走 JSON。 [size_fixed](../framework/core/src/include/kungfu/common.h#L219-L244) · [写入重载](../framework/core/src/include/kungfu/yijinjing/journal/journal.h#L245-L270) |
| 3. Linux 虚拟内存和文件 | 读免费教材 *Operating Systems: Three Easy Pieces* 的 Address Spaces、Paging、File System Implementation 和 Crash Consistency，再读 `mmap`、`msync` 手册。区分虚拟地址、文件偏移、缺页、页缓存和磁盘写回。 [OSTEP 章节](https://pages.cs.wisc.edu/~remzi/OSTEP/) · [mmap(2)](https://man7.org/linux/man-pages/man2/mmap.2.html) · [msync(2)](https://man7.org/linux/man-pages/man2/msync.2.html) | 先在一个进程把同一个临时文件映射两次，打印两个基地址。在第一份映射写入固定偏移，从第二份读。再改成两个进程，用 `pipe` 通知读端一次。用 `MAP_PRIVATE` 重做写端以观察差异。 [仓库 Linux 映射](../framework/core/src/libkungfu/yijinjing/util/mmap.cpp#L56-L109) |
| 4. 并发和进程间等待 | 接着读 OSTEP 的 Locks、Condition Variables，再看 C++ 原子内存序和 Linux IPC，理解竞争、读写发布、睡眠唤醒和调度。 [OSTEP 章节](https://pages.cs.wisc.edu/~remzi/OSTEP/) · [memory_order](https://en.cppreference.com/cpp/atomic/memory_order) · [futex(2)](https://man7.org/linux/man-pages/man2/futex.2.html) · [eventfd(2)](https://man7.org/linux/man-pages/man2/eventfd.2.html) | 先在**同一进程**用两个线程完成一条消息的 release/acquire 交接，并加序号和正文校验。画出先发布后唤醒的顺序，再回看 writer 的 `length` 和 `frame_uid` 写入顺序。尝试跨进程版前，核对目标平台的进程共享同步方式。 [帧发布顺序](../framework/core/src/libkungfu/yijinjing/journal/writer.cpp#L75-L92) · [换页线程等待](../framework/core/src/libkungfu/yijinjing/journal/bus.cpp#L12-L26) |
| 5. 数据结构和事件驱动 | 学哈希表、二叉堆、生产者与消费者、回调、观察者和同步分发。先掌握 `std::unordered_map` / `std::priority_queue`，再读 RxCpp 的 subject 和 filter。 [std::unordered_map](https://en.cppreference.com/cpp/container/unordered_map) · [std::priority_queue](https://en.cppreference.com/cpp/container/priority_queue) · [RxCpp subject](https://reactivex.io/RxCpp/classrxcpp_1_1subjects_1_1subject.html) | 用三路有序数据维护每路一个游标，用堆合并。再给两名回调消费者注册相同事件，让第一个故意暂停，观察第二个回调和下一帧何时开始。对照 `reader::sort()` 与 `Runner::invoke()`。 [读者候选堆](../framework/core/src/libkungfu/yijinjing/journal/reader.cpp#L94-L125) · [回调遍历](../framework/core/src/include/kungfu/wingchun/strategy/runner.h#L96-L114) |
| 6. 性能分析 | 读 Brendan Gregg 的 *Systems Performance* 的 Methodologies、CPU、Memory 和 File Systems 相关章节。学会同时看延迟、吞吐、CPU、缺页、调度和积压。 [Systems Performance](https://www.brendangregg.com/systems-performance-2nd-edition-book.html) · [perf stat 手册](https://man7.org/linux/man-pages/man1/perf-stat.1.html) | 用仓库的 C++ 和 Python 示例定位 `on_quote()`，再用相同回放输入做空回调和一段固定计算的对照实验。按下一节的时间点统计各段延迟，同时用 `perf stat` 看 `cycles`、`instructions`、`context-switches` 和 `page-faults`。 [C++ 策略示例](../examples/strategy-cpp-101/src/cpp/strategy.cpp#L31) · [Python 策略示例](../examples/strategy-python-101/src/python/KungfuStrategy101Python/__init__.py#L28) |

刚开始读仓库时，可以只跟五个断点。先看 `MarketDataXTP::OnDepthMarketData` 怎样填正文，再看 `writer::close_frame` 怎样设长度和 ID，然后在对应策略进程看 `hero::drain` 和 `Runner::is_reactable` 有无选中该帧，最后观察 `Runner::invoke` 的策略回调。每站记下 `msg_type`、`source`、`dest`、`frame_uid`。跟到下单时再记 `OrderInput::order_id` 和 `trigger_frame_uid`。断点用来确认调用关系，延迟应在没有断点的运行中测量。 [XTP 写入](../extensions/xtp/src/cpp/marketdata_xtp.cpp#L180-L189) · [帧提交](../framework/core/src/libkungfu/yijinjing/journal/writer.cpp#L75-L92) · [主循环](../framework/core/src/libkungfu/yijinjing/practice/hero.cpp#L448-L468) · [策略入口](../framework/core/src/libkungfu/wingchun/strategy/runner.cpp#L205-L218) · [策略调用](../framework/core/src/include/kungfu/wingchun/strategy/runner.h#L105-L114)

## 5. 如何验证实际收益

- **先比较本机传输。** 保持消息大小、订阅者数量、回放和持久化要求一致，对照现有 NNG 通知模式、现有轮询模式、UNIX 域 socket 传正文，以及共享日志配 `eventfd + epoll`。若同时有较多异步 I/O，再把 `io_uring` 加入对照组。
- **按负载和路径分开计时。** 覆盖长空闲后的首条消息、突发行情、持续高负载、换页和冷启动。记录提交到读取、行情回调到订单提交、订单提交到交易进程读取各段的 P50、P99 和 P99.9，以及吞吐、CPU 占用、缺页、上下文切换和积压。推荐时间点依次放在 MD 收到 SDK 行情、行情帧提交、策略拿到帧、策略进入回调、订单帧提交、TD 拿到帧、进入 SDK。用帧 ID 与订单 ID 关联样本。做跨进程的延迟差值时，先验证取时基准。本仓库 Linux 的 `now_in_nano()` 使用实时钟基准加单调钟增量，`Quote::data_time` 来自外部行情，`trigger_time` 由各调用点赋值。柜台或网络回报单独计时。 [帧头字段](../framework/core/src/include/kungfu/longfist/types.h#L56-L80) · [Linux 取时实现](../framework/core/src/libkungfu/yijinjing/util/time.cpp#L15-L44) · [XTP 行情时间转换](../extensions/xtp/src/cpp/type_convert.h#L201)
- **并行验证正确性。** 检查读者追赶、多个订阅者同时唤醒、写入进程被中止后恢复、磁盘空间不足、换页、版本不匹配，以及共享帧发布顺序在不同目标架构上的表现。测延迟时记录丢失、重复和乱序事件，否则更低的延迟可能只是处理了更少的数据。

如果目标是降低空闲 CPU，最小的实验是沿用现有日志，对照 NNG 通知和 `eventfd + epoll`，再评估短轮询能否改善首帧尾延迟。如果目标是降低消息写坏或崩溃后的数据损失，优先验证共享帧的提交协议、页生命周期和刷盘确认点。这两类目标可以分别验证。
