# Selector 设计契约

## 所有权

`xiaoshiai.cn/store/selector` 是本项目递归布尔选择表达式的唯一 owner。它拥有 `Operator`、`Requirement`、
`Requirements`、结构校验、规范文本解析与格式化，以及共享的键值比较语义。

对象和字段映射、Store options、数据库编译、能力声明、协议参数及错误映射
属于各自调用模块。依赖方向统一指向 selector：

```text
store ───┐
backend ─┼──> selector
rest ────┘
```

## 表达式

顶层 `Requirements` 是隐式 AND。零值 `Requirement` 是 `None`；空 `Requirements`
和空 `And` 为真，空 `Or` 为假，`Not` 只接受一个子条件。常量和组合节点不能携带
Key 或 Values，叶子节点不能携带子 Requirements。

单值比较要求一个 operand。`In`、`NotIn` 和 `Contains` 不对 Values 数量施加下限，
空 Values 是合法结构并匹配零个对象。调用方需要显式恒真或恒假条件时使用 `All` 或
`None`，不从 operand 数量推断另一种操作符。

`MapSubsetOf` 接受一个字符串映射。字段内每个键和值都须在操作数中存在且完全相同。
缺失或 null 字段视为空映射，其他非映射值不匹配。空操作数只匹配空映射。
规范文本使用 `match subsetof (consumer,u-1,target,vm-1)`，括号内按键排序并依次写入键和值。

值支持 nil、字符串、布尔值、整数、有限浮点数、`time.Time` 和共享的
`meta.Time`。原生时间包装按瞬间比较，自定义标量通过其 JSON codec 映射为比较值；
codec 返回 null 时按 nil 处理。文本协议中的非 nil operand 保持字符串；求值时数字、布尔值和时间
可以与对应的文本表示比较。缺失键只满足 `DoesNotExist`、`NotEquals`、非空 `NotIn` 和
`MapSubsetOf`。

## 文本与 adapter

`Requirements.String` 生成 `ParseRequirements` 可解析的规范文本。顶层逗号表示
AND；组合节点使用 `&&`、`||`、`!(...)` 和括号；常量使用 `all()` 与 `none()`。
包含分隔符或空白的字符串使用双引号及 Go 字符串转义，未加引号的 `null` 表示 nil。

外部 selector、对象模型和数据库都是 adapter seam。adapter 可以把表达式编译到
自己的查询表示，但必须完整保留结构和语义；无法表达时返回其所属模块定义的错误。

存储索引拥有键表示与顺序。查询优化必须保持 selector 的比较语义；无法把某个条件
无损转换为索引边界时，保留该条件的完整求值。
