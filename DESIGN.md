# Store 实现契约

本文定义 Store 的职责、公共行为与失败语义。直接存储、远程 adapter 和缓存 adapter
遵守同一契约；具体实现的内部布局与协议映射由各自的 DESIGN 定义。

## 职责与能力

Store 拥有对象持久化、资源身份、服务端元数据、查询和资源生命周期。业务校验、默认值、
业务状态转换与授权由业务模块拥有，不能依赖通用 Store hook 覆盖所有业务入口。
OwnerReferences 由 Store 保存，依赖遍历与级联删除由外部 garbage collector 拥有。
业务编号及其分配也由业务模块或独立分配器拥有，不改变 Store ID 的含义。
`Sequence` 是根包中的独立分配接口，不增加 Store CRUD 的职责或能力声明。调用方通过
稳定 namespace 划分序列；同一序列的分配必须原子完成，返回唯一递增的正整数，允许空洞。
namespace 作为不透明字符串标识分配空间，不解析层级，也不从 Store Scope 自动派生。
内存实现的序列属于实例生命周期；持久化实现的序列属于调用方指定的存储空间。
序列实现与对象存储实现位于对应 backend 包中，可以独立构造和选择。

`Queue` 是根包中独立的入队与消费接口，其操作选项与处理函数由根包拥有，实现放在对应
backend 包中并独立构造。Queue 不属于对象 CRUD 的必选能力，也不复用 controller 的
对象协调工作队列；两者分别拥有任务消费与对象重新协调的语义。
Queue 按消息 ID 去重：待消费消息允许替换内容与执行时间，处理中及已完成的 ID 忽略
重复入队。延迟表示最早可执行时间，不保证精确唤醒或 FIFO；并发限制属于单次 Consume。
处理失败必须保留消息、停止本次消费并返回错误；重启消费由调用方决定，不内置重试策略。
正常退出须等待本次处理结束并完成确认或释放；成功完成的 ID 保留至队列存储生命周期结束。
Queue 不承诺进程崩溃后的领取恢复或 exactly-once；需要租约与重试策略的执行由 task 拥有。

核心可以依赖 `common/errors` 复用领域错误；对象元数据 `meta` 与查询表达式 `selector`
由本项目独立维护。HTTP 参数、状态码和业务分页响应由协议 adapter 拥有，不进入核心契约。

CRUD、Count、精确 Scope、服务端元数据、普通写入与 status 的隔离，以及 id 升降序排序
属于基础契约。finalizer、版本条件写入、分页、Offset、分页快照、Watch、TTL、DryRun、
批量操作等行为可以具有不同的后端支持程度；支持的行为必须满足这里规定的语义。

`Capabilities()` 只描述影响调用方工作方式的三个方向：Watch、Finalizers 与
OptimisticLock。声明分别承诺快照到实时事件的连续观察、延迟删除生命周期与原子版本
条件写入。事务通过可选的 `TransactionStore` 接口表达。

查询、分页、投影、TTL、DryRun 和批量请求的支持范围由 backend 定义，不逐项暴露发现
开关。操作入口按自身约束检查，不支持的功能或组合必须在产生副作用前返回 Unsupported，
不能忽略选项、弱化条件或返回看似成功的部分查询结果。调用方可以直接请求所需行为，
无需先查询能力表；能力概览也不替代具体请求校验。

所有资源必须先在 Schema 中注册。`Schema()` 返回独立快照，调用方修改该快照不能影响
Store；`Scope()` 派生对象提供相同定义的独立快照。Schema 是本地契约，REST adapter
的构造方也须显式提供，不能通过远程响应猜测资源定义。

Schema 注册只验证资源定义，不因某个 backend 缺少可选操作能力而失败。普通非唯一索引
是可选优化声明，backend 可以不建立，查询成本不由 Store 统一保证。唯一约束是资源
必须满足的不变量：backend 绑定 Schema、构造 Store 时必须确认能够执行声明的唯一约束，
无法保证时构造失败，不能等到写入时忽略约束。

Index 默认追加资源的 ScopeKeys，使唯一约束限定在资源作用域内。显式 Global 索引仅使用
声明的字段，在该资源的所有 Scope 间执行约束；对象的完整 Scope 读写隔离保持不变。

## 对象、身份与 Scope

对象采用扁平结构：公共元数据、顶层业务字段以及资源可选的顶层 status。
Name 和 Description 是可修改的展示元数据，不承担唯一身份；APIVersion 仅透传，
Store 不据此转换对象或选择路由。

对象通过 Resource、完整有序 Scope 与 ID 定位。ID 的唯一范围由 backend 明确声明：
可以允许不同 Scope 复用 ID，也可以要求同一资源内跨所有 Scope 唯一；违反唯一范围返回
AlreadyExists。更严格的 ID 唯一性不改变 Scope 隔离，所有读写仍须匹配请求的完整 Scope。UID 区分
同一身份位置上的不同对象生命周期。Create 的空 ID 生成 UUID，显式非空 ID 原样保留，
不增加额外格式要求。ID、UID、Resource、Scopes 与 CreationTimestamp 在创建后不可改写。
创建时 UID、ResourceVersion、Generation、CreationTimestamp、Resource、Scopes 和
DeletionTimestamp 由 Store 决定，调用方预填值不能覆盖服务端值。身份或唯一约束冲突
返回 AlreadyExists。

资源名来自已注册的 `ResourceSchema.ResourceName`；为空时由对象类型名按统一复数规则推导
默认名称，未注册的类型也使用默认名称。`Unstructured` 和 `ObjectList` 使用自身的 resource
字段。

Scope 是可变深度的有序路径，资源类型是字面值，可以含点号，也可以在不同位置重复；
顺序和每一级名称均参与身份判定。普通 Get、List、Count 和写操作精确匹配完整当前
Scope，根 Scope 不代表所有后代。`IncludeSubScopes` 显式包含当前 Scope 及其后代，
只有支持该能力的 backend 才能执行。Scope 派生不能修改原 Store 的路径。

Backend 可以只支持可无损表示的 Scope 子集，超出范围的请求返回 Unsupported。
列投影或其他派生字段不能抹去路径顺序、重复层级或深度。返回对象必须保留完整持久化
Scope，子 Scope 查询和字段投影也不例外。根 Scope 的空数组、null 与省略形式等价。

## ResourceVersion、Generation 与 Status

ResourceVersion 是并发控制版本，也是 Watch 的流位置，类型是不透明字符串：调用方只能相等
比较或原样保存回传，不能解析、排序或做算术。成功创建后它的值非空。持久化内容实际改变时
必须推进版本；
能够准确判断未发生变化时应保持版本，但允许 backend 在无变化的成功写入中推进版本。
调用方不能把版本变化当作业务内容变化的证明，也不能假设每次成功调用都会改变版本。
无变化优化必须在前置条件验证之后，不能把过期条件请求变成成功。

### ResourceVersion 的取值语义

ResourceVersion 只有三种取值形态，含义随操作不同；实现必须按下表执行，不能把三种形态合并。

| 值 | Get / List | Watch | 写前置条件 |
|---|---|---|---|
| 空字符串 | Most Recent：从权威后端读取当前值 | 从当前流末尾开始；显式请求 initial Watch 时先发送完整快照 | 未指定版本条件 |
| `"0"` | Any：允许从缓存或任意版本读取 | 从当前流末尾开始 | 精确匹配 `"0"`；内置后端生成的对象版本从正数开始，因此返回 Conflict |
| 其他非空值 | Not older than：结果不得早于该版本 | Start at Exact：只发送严格晚于该版本的事件 | 精确匹配该版本 |

补充约束：

- Watch 的空值语义不隐式发送快照；快照由 `WithSendInitialEvents()` 显式请求。k8s 的
  unset watch 自带合成 Added 事件，这里刻意拆成两个独立能力。
- Watch 的非空位点严格取该版本之后。位置无法识别或历史已过期返回 ResourceExpired。
- List 不使用 `resourceVersionMatch`。分页快照由 Continue 绑定同一次查询保证，非空
  ResourceVersion 与 Limit 同时出现时不要求 Exact；HTTP 层收到 `resourceVersionMatch`
  必须拒绝，不能静默忽略。
- `Preconditions.ResourceVersion` 使用字符串值类型，空字符串表示无版本条件。
- HTTP 的空 query 值（`?resourceVersion=`）等同于未提供。

Generation 从 1 开始，递增规则由各 backend 自行定义。公共元数据与顶层 status 的变化不推进
Generation；业务字段实际改变时加一。生命周期合并与字段比较必须保留 JSON 数值完整精度；
等价数值表示不构成变化，字符串与数值不相互转换。

Status 是否存在由资源类型决定，对没有 status 的资源执行 Status 写入返回 Unsupported。
Create 可以初始化 status；普通 Update、Patch 和 PatchBatch 保留存储中的 status。
`Status().Update` 与 `Status().Patch` 只能改变顶层 status 和 ResourceVersion，不能修改
其他元数据、业务字段或 Generation，并遵守同样的版本与前置条件规则。

## 前置条件与原子写入

`Preconditions` 的 UID 和 ResourceVersion 字段均可选：nil UID 或空 ResourceVersion
表示未指定；非 nil 的空 UID 仍要求精确匹配。UID 防止同 ID 重建后的新对象被旧请求误操作；
ResourceVersion 限定调用方接受的对象版本。`WithPreconditions` 只覆盖自身非空字段，不清除
先前条件。

Update 对象的 ResourceVersion 为空表示无版本条件，非空表示条件写入。Patch 不把传入对象
上的版本隐式视为前置条件；Merge Patch 的顶层 resourceVersion 非空时构成版本条件，
省略或空值表示无该条件。JSON Patch 可以用 `test /resourceVersion` 表达条件，test 失败
是补丁校验错误，后续操作不得执行。单对象 Patch、Status Patch、Get 和 Delete 均可显式
提供 `WithPreconditions`。Delete 对象上的 UID、ResourceVersion 不产生隐式条件，
`WithUID` 和 `WithResourceVersion` 设置 Delete 的相应前置条件。

版本条件写入是可选能力；不支持时，Update、Patch、Status 或 Delete 携带的版本条件都必须
在副作用前返回 Unsupported，包括补丁内的版本条件。不能把读取后无条件写入当作原子条件写入。
UID 条件、selector 和其他已支持条件也不能静默丢弃。

Get 在同一对象快照上判断 selector 与精确前置条件：对象不存在或 selector 不匹配返回
NotFound，已选中对象的前置条件不匹配返回 Conflict。单对象写入目标不存在返回 NotFound；
对象存在但版本、UID 或 selector 条件不匹配返回 Conflict。
JSON Patch test 失败仍属于补丁校验错误。条件之间按 AND 组合，字段投影不能绕过条件。

Create 通过输入对象返回生成的身份和初始元数据。Update、Patch、Status 写入及 Delete 只
承诺操作结果，不保证刷新输入对象；调用方不能依赖输入对象获得完整持久化结果或最新版本。
需要读取时显式调用 Get，该读取属于独立快照。adapter 和辅助函数不隐式补充回读。

Patch 的类型和字段范围由 backend 明确限定；支持的请求须完整遵守对应补丁语义。无法准确
执行时返回 Unsupported，不近似合并，也不以隐藏的逐对象读取模拟未声明的能力。

字段 patch 的 operations 按数组顺序应用，因此后一个操作可以看到前一个操作的结果。
Path 是点分隔的 JSON 字段路径，与 ResourceSchema 中的 field path 使用同一语法。字段
是否可写由 backend 决定；不支持的路径必须拒绝整个 patch，不能产生部分效果。字段操作、
前置条件、ResourceVersion 推进和 Generation 变更必须在同一次后端写入中完成，不能先读
当前值再无条件写回。`inc` 是相对操作，不要求调用方读取当前值。

单对象条件判断、补丁应用、元数据维护和生命周期结果必须原子完成。条件失败不能改变对象、
推进版本或产生 Watch 事件。实现可以采用原子语句、事务或内部 CAS；调用方固定的前置条件
与一次写入使用的内部 CAS 版本是不同概念。内部 CAS 失败后，只有重新读取并重新判断原始
条件、重新计算写入结果，才能继续尝试；重试受请求 Context 控制。

## 删除、批量操作与 TTL

支持 finalizer 的 backend 对 Delete 使用统一生命周期：没有 finalizer 时物理删除；
存在 finalizer 时设置一次不可变的 DeletionTimestamp，对象继续可读。终止期间 finalizer
只能减少，不能新增，DeletionTimestamp 不能清除或重写。Update 或 Patch 移除最后一个
finalizer 时必须完成物理删除。不能支持该生命周期的 backend 必须拒绝需要 finalizer 的请求。

业务通过在删除前添加自己拥有的保留 finalizer 实现标记删除，并负责决定何时移除。
Store 不解释业务 finalizer 名称，也不提供另一套删除标记或恢复流程。Get、List 和 Count
默认包含仍然存在的终止对象；需要排除时由调用方显式提供条件。

删除传播默认 Background。首次进入删除流程时，Foreground 和 Orphan 分别通过
`foregroundDeletion` 和 `orphan` finalizer 表达外部 GC 的工作。Store 只管理这些标记，
不遍历 OwnerReferences 或递归删除对象；传播请求也不能绕过终止后禁止新增 finalizer 的规则。

DeleteBatch 按 requirements 选择对象，不提供每个对象的 UID 或版本前置条件。
DeleteBatch 和 PatchBatch 中每个对象都遵守单对象的身份、条件、status、版本、Generation、
唯一约束与生命周期规则。批量匹配零个对象时成功且无副作用。批量操作不承诺整体原子性，
返回错误时可能已有对象完成操作；需要全有或全无时使用 backend 支持的显式事务。

TTL 是可选能力，仅用于没有 finalizer 的对象。不能为带 finalizer 的对象设置 TTL，
也不能为仍受 TTL 控制的对象添加 finalizer；约束覆盖创建、更新、补丁和批量入口。
Backend 可以使用原生 TTL 到期机制，不由 Store 引入过期控制器来执行 finalizer 清理。

支持 DryRun 时，Create、Update、Patch、Delete、Batch 和 Status 写入均须完成正常校验
并返回模拟结果，但不能持久化、产生 Watch 事件、创建 TTL 或修改索引。

## 查询、分页与统计

List 与 Count 使用相同的 Scope、LabelRequirements、FieldRequirements、Search 和
SearchFields 匹配语义。Search 是大小写不敏感的子串匹配，默认搜索 id 与 name；显式
SearchFields 覆盖默认字段，多字段按 OR 匹配。条件必须在排序、分页和统计之前执行。
Count 返回全部匹配对象的精确数量，不涉及排序、分页或字段投影。

排序字段、方向及其与分页和索引的组合由 backend 决定支持范围，不统一要求声明索引或
复合排序同方向。支持的排序必须遵守字段值语义：数值按数值比较并保留精度，字符串按字典序；
缺失字段与 null 等价，升序在有值字段前，降序在后。主字段相等时比较下一个排序字段，
不能通过把数值转成字符串改变次序。无显式 Sort 的非分页查询不承诺结果顺序。

支持字段投影时，Fields 可以选择字段或嵌套路径，未选择的业务字段省略；公共元数据与完整
Scope 始终保留。无法无损执行某个过滤、排序或投影请求时返回 Unsupported。

List 用 Limit、Continue 与 Offset 表达分页：

- Limit 为正数时表示本批返回数量上限；零值不限制数量，不隐式选择默认批量。
- Continue 是 backend 生成的不透明字符串。请求为空时开始查询，非空时继续对应遍历。
- Offset 只为新查询指定跳过的匹配对象数。非空 Continue 与非零 Offset 同时出现返回 BadRequest。
- 分页与 Offset 是独立的可选能力。不支持分页时拒绝正数 Limit 或非空 Continue，不能仅截断
  结果；不支持 Offset 时拒绝非零 Offset。
- 响应 Continue 为空表示遍历结束。遍历尚未结束时必须返回续传 token，调用方不能仅凭
  本批对象数少于 Limit 判断结束。

Token 绑定资源、完整查询 Scope、是否包含后代、过滤条件与排序。调用方原样传回 token，
查询上下文变化后须开始新查询；不匹配的上下文或格式无效的 token 返回 BadRequest。
已过期或无法恢复的位置返回 ResourceExpired，不能静默从头开始。Token 格式及其内部的
offset、排序位置或原生游标由 backend 拥有，不构成调用方协议，也不替代每次请求的授权。

Backend 必须为分页维持确定的遍历顺序。未指定业务排序时可选择内部顺序；显式排序值相同时，
须用能区分查询范围内每个对象的位置继续遍历。跨 Scope 查询不能仅靠可能重复的 ID 定位。
普通分页不保证并发修改期间仍然不重不漏。

跨批次固定快照通过显式的可选请求表达，不支持时返回 Unsupported。快照请求的新鲜度要求
在建立快照时满足，随后所有批次读取该快照；过期后明确失败，不能切换到更新的数据视图。
使用 token 或 keyset 本身不代表具有快照保证。

ObjectList 承载对象、Resource、Scopes、ResourceVersion 与 Continue。List 不执行总数
统计；需要总数的调用方显式调用 Count，并在业务或协议响应中组装。独立的 List 和 Count
不自动共享快照，分页快照也不自动为另一次 Count 提供一致性。page、size 与请求 Limit 的
回显、默认分页策略和页码换算均由协议或业务模块拥有。

## Options 与 selector

Schema 注册时直接校验字段路径，包含首尾空白的路径视为非法，不自动修正。

操作选项使用开放的 variadic option interface。标准 option 是实现
`ApplyToXxx(*XxxOptions)` 的具体值，不使用捕获闭包；最终的 XxxOptions 不同时充当
option。标量按声明顺序覆盖，requirements 按顺序追加。`ApplyXxxOptions` 是统一展开入口，
不执行查询或根据 backend 能力改写意图，操作入口负责其拥有的验证。

同一语义跨多个操作时复用一个具体 option 类型与 `WithXxx` 入口，并实现各自的 ApplyToXxx。
因此 Scope 范围、selector、Search 和 SearchFields 在适用的 List、Count 等操作间共享
语义。公开请求到这些 option 的转换由协议 adapter 拥有。

Labels 和 Annotations 必须无损保存，包括含 `.`, `/` 或 `$` 的键。声明 `LabelSelector` 的实现必须直接按 Requirement 的键匹配，不能因底层数据库路径语法或 Kubernetes label parser 改变键的含义。Annotations 不自动成为 label selector。

本项目 [`selector`](./selector/DESIGN.md) 包（`xiaoshiai.cn/store/selector`）定义递归的布尔选择条件。
`store.Requirements = selector.Requirements` 是 Store API 和各 backend
直接使用的集合类型别名；selector 是表达式语义的唯一 owner。顶层 Requirements 按
AND 组合，其中每个 Requirement 可以是常量、组合节点或一个键上的叶子条件：

```go
type Requirement struct {
    Operator     Operator
    Key          string
    Values       []any
    Requirements Requirements
}
```

有效字段形状如下：

| Operator | Key | Values | Requirements |
| --- | --- | --- | --- |
| `None`, `All` | empty | empty | empty |
| `And`, `Or` | empty | empty | zero or more children |
| `Not` | empty | empty | exactly one child |
| `Exists`, `DoesNotExist` | non-empty | empty | empty |
| single-value comparisons and `Like` | non-empty | exactly one value | empty |
| `In`, `NotIn`, `Contains` | non-empty | zero or more values | empty |
| `MapSubsetOf` | non-empty | one string map | empty |

零值 Requirement 是 `None`，不匹配任何对象。空的顶层 `Requirements` 和空的
`And` 匹配全部对象，空的 `Or` 不匹配任何对象。`Not` 对完整的唯一子表达式取反。
缺失键只满足 `DoesNotExist`、`NotEquals`、非空 `NotIn` 和 `MapSubsetOf`。
组合操作在叶子结果上继续求值。集合操作符允许空 Values，空集合条件不匹配对象。

每个 Store 操作在读取或修改数据前验证 Label 和 Field Requirements。无效字段
形状和未知 Operator 返回 BadRequest。adapter 无法无损执行某个有效操作符或组合
时，必须在产生部分结果或效果前返回 Unsupported。Requirements 必须在排序、分页、
Count 和修改前执行；Watch 使用同一个表达式分别判断旧对象和新对象，再生成成员关系
转换事件。

Label 和 Field 查询中具体字段、叶子操作符与布尔组合的支持范围由 backend 定义，
不通过 Capabilities 枚举。只支持较窄外部 selector 协议的 adapter
只能执行可无损表示的表达式，其余合法请求返回 Unsupported，不能弱化条件。
Label Requirements 和 Field Requirements 是两个最后用 AND 连接的表达式；一个组合
节点不能混合 label 键和 field 键。

Requirement 的规范文本编码由 `selector` 拥有，并扩展 Kubernetes selector 的可读语法。
顶层逗号仍表示 AND；组合节点使用 `&&`、`||`、`!(...)` 和括号；常量写作
`all()` 与 `none()`。叶子沿用 `key=value`、`key in (a,b)`、`!key` 等 selector
形式，并增加 Store 已有的比较和包含操作符。`Requirements.String` 生成规范文本，
`ParseRequirements` 解析同一语法；常用的平铺 Kubernetes label selector 保持相同
写法。

值默认使用 selector 风格的裸文本。包含语法分隔符或空白的字符串使用双引号和 Go
字符串转义；字符串 `"null"` 也加引号，以区别 nil 的 `null` 字面量。除 nil 外，协议
解析出的 operand 都是字符串，与 Kubernetes selector 一致；Requirement 求值层负责
与字段中的布尔值、数值和时间比较，因此 Go 数值宽度独立于协议。标量值支持 nil、
字符串、布尔值、整数、有限浮点数和时间。`MapSubsetOf` 接受一个字符串映射。
其他值在 Store 或协议执行前验证失败。HTTP adapter 统一传输 selector 文本。

## Watch 与缓存

Watch、initial Watch 与历史续传分别表达不同的可选能力。普通 Watch 成功返回时订阅必须
已经生效；事件有序且不能静默丢失。有界事件通道采用背压，取消 Context 或幂等 Stop 后
Events 最终关闭；运行期失败发送 terminal error event 后关闭通道。

Delete 事件携带删除前的完整对象。Update 分别判断旧、新对象是否匹配 ID、Scope 和
Label/Field selector：不匹配到匹配产生 Create，均匹配产生 Update，匹配到不匹配产生
Delete，均不匹配则不发送事件。设置 DeletionTimestamp 后仍存在的对象依此规则产生事件，
不能仅因收到 Delete 请求就把它当作已经物理删除。

支持 initial Watch 时，`WithSendInitialEvents()` 在首个 Bookmark 前建立完整状态，
Bookmark 后连续提供变更。调用方先把事件应用到暂存状态，首个 Bookmark 表示该状态已经
构成权威快照，此时原子发布；空快照也发送 Bookmark。快照与实时事件衔接不能留空档，
Bookmark 不能仅表示一次普通 List 已结束。

缓存构建要求 initial Watch 能力，不能用无连续性保证的普通 List 加 Watch 拼接。
首个 Bookmark 前连接中断时丢弃暂存状态，重建成功后才发布新状态。

`WatchEvent.ResourceVersion` 是可选的全局 checkpoint，与对象 ResourceVersion 不同，
取值语义见“ResourceVersion 的取值语义”。支持恢复位置的 backend 发送非空 checkpoint，
并接受 `WithResourceVersion(R)` 请求其后的事件；没有历史续传能力、位置无法识别或历史
已过期时返回 ResourceExpired，调用方重新建立 initial Watch。对象版本的最大值不能被当作
全局 Watch 位置。

缓存和索引视图是权威 Store 的派生读模型，写入始终委托权威 Store，不形成第二个写入源。
默认 Get/List 从权威 Store 读取；缓存只能服务显式允许缓存的读取，不能改变调用方要求的
新鲜度。读取 ResourceVersion 与精确 Preconditions 独立，三种取值语义见“ResourceVersion
的取值语义”。对象版本、集合读取版本与 Watch checkpoint 不能
互相推导；无法执行所请求保证时明确失败。

inmemory.CacheStore 通过显式 WaitSync 等待同步；etcdcache 在缓存读取时等待同步。等待由
调用 Context 控制，结束时返回其错误。读取来源由请求契约决定，未就绪时保持该来源，
并按具体缓存接口的同步契约返回错误或等待。

## 契约验证

`store/storetest` 应验证基础契约、声明支持能力的正向行为，以及不支持能力的明确拒绝。
测试 fixture 独立声明预期能力与具体请求的支持范围，后者不扩展生产 Capabilities。
不能根据被测实现的声明或本次请求结果决定跳过测试；不支持的请求也必须验证明确拒绝。

版本前置条件与无变化写入、所有写路径的 Generation/Status/生命周期、TTL 与 finalizer
互斥、Scope 精确性、分页结束与 token 失效、显式快照、List/Count 谓词一致、唯一约束及
Watch 连续性均属于公共契约的测试范围。后端特有的编码、事务和索引机制由后端测试验证；
真实后端的运行与环境要求由 [TESTING.md](./TESTING.md) 拥有。

## 缓存

对象查询缓存由 `inmemory.CacheStore` 拥有，接收支持 initial Watch 的权威 Store，并显式注册
需要同步的资源。每个资源同步全部 Scope；根实例接收未附加 Scope 的 Store，派生 Scope
共享同步任务和对象集合。读取按请求的 Scope 过滤；未注册资源的显式缓存读取返回 Unsupported。

`inmemory` 按资源建立独立的对象集合，每个集合拥有对象、索引与锁。
CacheStore 管理同步状态。
对象身份在集合内由完整 Scope 和 ID 确定。Memory Store 在集合写锁内执行元数据、CAS、
唯一约束与删除生命周期；缓存保存 Watch 已确认的对象事实，保留来源的版本和元数据。

集合保存独立的带类型对象。字段访问遵循模型的 JSON 字段路径与省略规则，过滤、排序
和索引共用字段访问与比较语义。时间按瞬间、数值按精确值比较；查询结果复制给调用方。
每个索引拥有字段提取、键比较、唯一性检查和条目增删；更新从旧、新对象提取索引键。
对象记录只保存对象自身，索引条目由相应索引保存。所有约束检查通过后，在同一集合
写锁内提交对象和全部索引；快照替换先构建完整集合再原子发布。

本地查询复用 Store 的 selector、排序和续传合同。Memory Store 与 CacheStore 使用
同一套 Schema 索引及查询执行机制。每个索引按声明字段顺序保存有类型的复合键，
以完整对象身份区分相同字段值。字符串按字典序、数值按精确值、时间按瞬间排序；
缺失与 null 使用相同的空值键。唯一约束使用同一套键语义，Watch 应用只维护索引。

索引支持包含或排除端点的上下界及正反向扫描。查询使用合取条件中的等值前缀和
随后一列的范围收窄扫描；IN 可用包含全部候选值的区间，间隙继续过滤。Scope 和能
无歧义映射到字段路径的标签条件也可参与边界选择。OR、NOT 及其他未生成边界的条件
保留完整求值。索引维护各列实际值类型的计数，使动态对象与类型变化使用安全的查询计划。

查询操作数转换必须保持 selector 语义。字符串数字、布尔文本或时间文本参与宽松比较时，
若与字段索引顺序不兼容，保留过滤而不缩窄该列；混合类型字段也使用保守扫描。
数组与对象整体编码用于键维护和唯一约束，元素匹配由完整条件执行。

查询选择优先比较能约束的连续列数，再比较排序兼容性及等值前缀长度。只有索引顺序
覆盖请求排序时，才按索引顺序返回；混合方向或不兼容类型仍显式排序。完整 Scope、字段、标签与 Search 匹配
先于 Offset、Limit 和分页前瞻；兼容顺序下累计足够匹配对象即可停止扫描。Count 使用
相同匹配过程统计全部结果。无可用索引时扫描本资源的 Scope 范围。索引只改变查询成本。

CacheStore 按资源发布完整集合；首次 Bookmark 前资源不可用，空集合也能完成同步。
调用方启动 Run 后显式调用 WaitSync，等待所有所选资源当前均已同步，再开始使用缓存。
inmemory 保留最近 1024 次变更用于续传，位点早于该窗口时返回 ResourceExpired。
Watch 中断使对应资源失效，重新建立 initial Watch 后发布新集合。初始化和重建期间，
显式缓存读取立即返回 ServiceUnavailable；调用方需要等待恢复时再次调用 WaitSync。
WaitSync 响应调用 Context 取消及缓存关闭；成功仅表示返回时已就绪，后续断线仍可失效。
collection 负责普通并发读写，CacheStore 拥有 Watch 生命周期、发布状态与等待同步。
对象缓存选择完整重建；Reflector 的历史续传仍可供其他观察者使用。

CacheStore 只保存每个对象的最新状态，不保留历史版本；它另外按资源记录一个已应用的
Watch 水位。读取按以下规则选择来源：

- 空 ResourceVersion 委托权威 Store。异步 Watch 可能落后，"必须最新"只能由权威回答。
- "0" 使用本地缓存。该请求没有下界，缓存中的任意已提交状态都满足。
- 其他值仅在缓存水位已证明不早于该版本时使用缓存，否则委托权威 Store。权威当前值
  必然满足下界，因此不需要返回 Unsupported；证明不了时绝不使用缓存。

水位只在初始 Bookmark 和每个携带 checkpoint 的事件之后推进，重建期间清空。非数值或
不可比较的 checkpoint（例如来源没有全局位置）无法证明下界，一律委托。本地查询不合成
集合读取版本。Count、对外 Watch、全部写入及 Status 委托权威 Store。写入成功只表示
权威提交，缓存通过 Watch 异步更新。

构造仅建立本地状态，Run 启动注册资源的同步并运行到 Context 结束或不可恢复错误。
WaitSync 是唯一的同步等待入口。Close 幂等停止并等待自身任务，
唤醒 WaitSync 调用；借用的权威 Store 由创建方释放。每个进程独立运行缓存同步。

缓存接口与回源封装由根包拥有，内存实现位于 inmemory。缓存是可淘汰的派生数据；业务拥有 key、loader 和失效策略。LoadingCache 回源成功后即返回业务值，缓存写入失败仅记录日志。只缓存成功加载的结果，同 key 并发加载共享结果与错误。内存 LRU 在读取时检查过期，无后台协程；窗口计数和预算在过期前保留有效状态，操作时清理过期数据。

## 资源释放

资源创建方可使用可选的 `ClosableStore`（`Close() error`）释放自建连接，Close 幂等。Scope 派生句柄共享资源，完成操作并停止 Watch 后关闭根实例。Etcd 借用客户端及 SQL 借用连接由原创建方关闭；MongoDB 关闭自身客户端，REST 释放自身 transport 的空闲连接。etcdcache 关闭本地缓存并释放自建客户端，返回关闭错误。构造失败释放已创建的资源。
