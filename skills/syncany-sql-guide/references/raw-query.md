# Raw Query：内嵌数据库原生查询

Raw Query 用于在 Syncany-SQL 的 `FROM` 中直接写数据库原生查询。Syncany-SQL 把 raw 块注册为数据源上的**虚拟视图**，再把整个块替换为 `数据源.名称`，编译外层查询。块内使用目标数据库的语法，外层使用 [Syncany-SQL 语法](sql-language.md)。它不需要在服务端创建 `VIEW`，也不是执行任意数据库命令的入口。

## 准备数据源并运行 SQL 文件

在运行目录的 `config.yaml` 中定义连接，或复用已有数据源。按实际部署替换地址和库名，配置认证信息，并安装相应驱动依赖（MySQL 用 PyMySQL，MongoDB 用 PyMongo）。详见[配置与数据源](configuration-and-sources.md)。

```yaml
databases:
  - name: mysql_sales
    driver: mysql
    host: 127.0.0.1
    port: 3306
    user: report_user
    db: sales
  - name: mongo_chat
    driver: mongo
    host: 127.0.0.1
    port: 27017
    db: chat
```

把下面任一查询保存为 `report.sql`，从能找到配置的工作目录运行 `syncany-sql report.sql`。也可将 SQL 文本传给 Python 的 `ScriptEngine.execute()`。多行 raw 块优先用文件或 API，不要依赖交互终端判断块内的分号是否表示语句结束。

## MySQL：把原生 SELECT 的结果当作一张表

假设真实库表 `sales.orders` 有 `customer_id` 和 `amount` 两列。先在 MySQL 汇总，再在外层筛选汇总结果：

```sql
SELECT r.customer_id, r.total
FROM /* raw(mysql_sales.customer_totals) */ (
    SELECT customer_id, SUM(amount) AS total
    FROM sales.orders
    GROUP BY customer_id
) /* endraw */ AS r
WHERE r.total >= 100;
```

- `mysql_sales` 是 `databases[].name`；`customer_totals` 是自定义的虚拟表名；`r` 是外层 SQL 的别名。块内的 `sales.orders` 才是数据库中的真实库表名。
- 驱动把块内 SQL 包成派生表。块内只写一条能作派生表的原生 `SELECT`，不写分号、DDL 或多条语句。下推的外层过滤作用在派生表结果上，本例筛的是 `total`，而不是原表的 `amount`。

## MongoDB：对真实集合执行聚合管道

假设 `chat.messages` 集合的文档有 `msg_type` 和 `msg_text`：

```sql
SELECT m.msg_text
FROM /* raw(mongo_chat.messages)
[
    {"$project": {"_id": 0, "msg_type": 1, "msg_text": 1}}
]
endraw */ AS m
WHERE m.msg_type = 'text';
```

- `mongo_chat` 是数据源名，`messages` **必须是实际集合名**。驱动在配置的 `chat` 库中对 `messages` 调用 `aggregate()`。
- 整个块写在一对 `/* … */` 中，不加 SQL 形式的外层括号。块内是 pipeline 数组，不写 `db.messages.aggregate(...)`、`find(...)` 或 Mongo shell 命令。
- 驱动把可下推的外层过滤放进用户管道**之前**的 `$match`。要过滤 `$group`、`$project` 等新生成的字段，请在生成字段的阶段之后显式写 `$match`。要求位于第一阶段的原生操作也可能与驱动插入的 `$match` 冲突。
- `syncany==0.2.30` 在没有可下推条件时可能生成 `{"$match":{"$and":{}}}`，但 MongoDB 要求 `$and` 的值是数组。遇到这种错误，检查实际发送的管道和驱动版本；如果有语义等价的源集合筛选条件，可像上例一样放入外层 `WHERE`。

该版本用 Python `eval()` 处理内联 MongoDB 管道，只运行可信脚本，不拼接不可信输入。`${…}` 也会在提取 raw 块之前做文本替换，不是数据库参数绑定。

## MySQL：把外层条件的值绑定到内层查询

用 `#{字段__算子:默认值}` 把外层下推过滤的值传给原生查询：

```sql
SELECT r.customer_id, r.amount
FROM /* raw(mysql_sales.large_orders) */ (
    SELECT customer_id, amount
    FROM sales.orders
    WHERE amount >= #{amount__gte:100}
) /* endraw */ AS r
WHERE r.amount >= 200;
```

Syncany-SQL 将占位符转成 `%s`，记录字段 `amount`、算子 `>=` 和默认值 `100`。当同字段、同算子的外层条件下推到 MySQL 驱动时，驱动把 `200` 绑定到内层，并从**驱动生成的**外层过滤中移除这个条件。去掉示例的外层 `WHERE` 后，内层绑定默认值 `100`。

| 算子 | 与外层条件匹配 |
| --- | --- |
| 省略或 `eq` | `=`，例如 `#{status:"paid"}` |
| `neq` | `!=` |
| `gt`、`gte` | `>`、`>=` |
| `lt`、`lte` | `<`、`<=` |
| `in` | `IN`，块内的表达式仍需符合目标驱动语法 |

给字符串默认值用 JSON 双引号，不要给整个占位符再套 SQL 引号。可以省略 `:默认值`，但 MySQL 未匹配外层条件时会使用空字符串，通常建议显式提供默认值。参数不是跨驱动统一绑定：SQLite 和 Oracle 会转换占位符；`0.2.30` 的 PostgreSQL、InfluxDB 存在参数匹配时标识符引号不一致的问题；MongoDB 和 Elasticsearch 使用字符串插值，不能假定它们与 MySQL 一样匹配或使用默认值。换驱动时先验证不带参数的查询，再检查参数。

## 按驱动选择 raw 块写法

下表按 `syncany==0.2.30` 的内置适配器整理，服务端语法还取决于数据库版本。

| 驱动 | 块内语法 | `raw(数据源.名称)` 的第二段 |
| --- | --- | --- |
| `mysql`、`postgresql`、`sqlite`、`sqlserver`、`oracle`、`clickhouse` | 带括号的 SQL 形式，写该库支持的派生表查询 | 自定义虚拟表名 |
| `influxdb` | 带括号的子查询形式，写 InfluxQL，不是 Flux | 自定义虚拟表名 |
| `mongo` | 不带括号，写聚合管道数组 | 实际集合名 |
| `elasticsearch` | 不带括号，写 JSON 搜索请求体，不是 Elasticsearch SQL | 实际索引名 |
| `http` | `virtual_views` 配置 REST 端点，不支持这套内联查询 | 不适用 |
| 内存、文本行、CSV、JSON、Excel、Redis、Beanstalk | 未实现这套内联 Raw Query | 不适用 |

例如，已有 `es_search` 数据源和 `orders` 索引时：

```sql
SELECT *
FROM /* raw(es_search.orders)
{"query": {"term": {"status": "paid"}}}
endraw */ AS e
LIMIT 10;
```

驱动把原生 `query` 与外层下推的过滤合并。下推的排序或分页也可能覆盖请求体中相应的设置。

## 在同一会话复用虚拟视图

内联 raw 块会注册虚拟视图，同一会话后续可直接 `FROM mysql_sales.customer_totals`。MongoDB 和 Elasticsearch 也使用原来的名称，例如注册后 `FROM mongo_chat.messages` 会应用已注册的管道，不再是普通查询。新进程不会继承这次注册。也可在数据源配置项下定义 `virtual_views`，或用 `SET` 显式注册；下面用三个单引号包住多行查询文本：

```sql
SET @config.databases.mysql_sales.virtual_views.customer_totals = '''
SELECT customer_id, SUM(amount) AS total
FROM sales.orders
GROUP BY customer_id
''';

SELECT customer_id, total FROM mysql_sales.customer_totals;
```

## 常见问题

| 症状 | 先检查什么 |
| --- | --- |
| `raw sql name error`，或 raw 块没有识别 | 把块写在 `FROM` 后，使用小写 `raw` 和 `endraw`。`raw()` 内必须恰好是 `数据源.名称` 两段，不要在块内嵌套 `/* … */` 注释。 |
| SQL 文件被提前拆成两条语句 | 删除 SQL 型 raw 块内的分号，只保留外层语句末尾的分号。 |
| 找不到表、集合或索引 | 确认第一段是已配置的数据源名，再检查 SQL 块内的真实库表，或 MongoDB/Elasticsearch 的第二段。 |
| MongoDB 提示 `$and` 类型错误或阶段位置错误 | 检查驱动插入管道头部的 `$match`，不要只在 Mongo shell 验证原始数组。 |
| `#{…}` 没拿到外层条件的值 | 检查字段、算子、是否能下推和驱动版本，必要时比较服务端收到的查询与参数。 |
| `SET` 后找不到虚拟视图 | 使用上面的 `@config.databases.…` 路径并给查询值加引号，不要改用 `@virtual_views.<数据源>.<名称>`。 |
