<p align="right"><a href="README.md">English</a> | <b>中文</b></p>

# 04-06 UDF：在 Flink SQL 里用自己写的函数

[⬆ 返回首页](../../README_CN.md) | [04. Manipulating & Enriching](../README_CN.md)

**场景**：客户数据发给下游系统之前，账号和手机号要遮盖，只保留最后几位。没有现成的内置函数正好做这件事，所以用 Java 写一个。

```
me06.customer ─► mask_account(acct_no, 4)、mask_account(mobile, 3) ─► me.me06_customer_masked（MongoDB，主键 customer_id）
```

参考教程：[UDFs in Confluent Cloud](https://developer.confluent.io/confluent-tutorials/vscode-udfs/)。那个教程部署到 Confluent Cloud；这里在本地 Flink 集群上实现同样的思路。

## 文件说明

| 文件 | 作用 |
|---|---|
| [udf/src/com/example/udf/MaskAccount.java](udf/src/com/example/udf/MaskAccount.java) | UDF 本身 |
| [udf/Dockerfile](udf/Dockerfile) | 把 UDF 编译成 `udf/target/mask-udf.jar`，本机不需要装 Java 或 Maven |
| [job.sql](job.sql) | 加载 jar、注册函数并使用 |
| [data/customer.txt](data/customer.txt) | 测试消息，发送到 Kafka topic `me06.customer` |

## UDF 代码

```java
public class MaskAccount extends ScalarFunction {
    public String eval(String value, Integer visible) { ... }
}
```

- **标量（scalar）** UDF 继承 `ScalarFunction`：每行输入一个值，输出一个值。
- Flink 调用名为 **`eval`** 的 public 方法。它的参数和返回值类型就是 SQL 里的函数签名：`mask_account(STRING, INT) → STRING`。
- 输入是 NULL 时返回 NULL；值的长度不超过要保留的位数时，原样返回。

## 关键 SQL（完整见 [job.sql](job.sql)）

```sql
ADD JAR '/examples/04. Manipulating & Enriching/06-udf/udf/target/mask-udf.jar';
CREATE TEMPORARY FUNCTION mask_account AS 'com.example.udf.MaskAccount';
...
mask_account(acct_no, 4) AS acct_no_masked,
mask_account(mobile, 3)  AS mobile_masked
```

- `ADD JAR`：让 SQL client 能找到这个类，提交作业时 jar 会一起发送到集群。
- `CREATE TEMPORARY FUNCTION 函数名 AS '类名'`：在当前会话里注册这个函数。
- 注册之后，用法和内置函数一样。

## 运行（PowerShell，在 examples 目录执行）

**1. 编译 UDF jar**（只需一次；第一次会下载 `eclipse-temurin:11-jdk` 镜像）

```powershell
docker build --output "type=local,dest=04. Manipulating & Enriching/06-udf/udf/target" "04. Manipulating & Enriching/06-udf/udf"
```

生成 `04. Manipulating & Enriching/06-udf/udf/target/mask-udf.jar`。编译时依赖 `flink-sql-examples/flink` 镜像里的 jar，所以要先执行过 `docker compose up -d --build`。

**2. 发测试数据**

```powershell
docker exec kcat kcat -b broker:9092 -t me06.customer -P -l "/examples/04. Manipulating & Enriching/06-udf/data/customer.txt"
```

**3. 提交作业**

```powershell
docker compose run --rm sql-client bin/sql-client.sh -f "/examples/04. Manipulating & Enriching/06-udf/job.sql"
```

**4. 看结果**

```powershell
'db.getSiblingDB("me").me06_customer_masked.find().sort({_id:1}).forEach(x => print(x._id+"  "+x.name+"  acct="+x.acct_no_masked+"  mobile="+x.mobile_masked))' | docker exec -i mongo mongosh --quiet
```

**5. 停止作业**：Flink UI → `me06-udf` → Cancel Job

## 运行结果

```
C1001  Tan Ah Kow  acct=******4567  mobile=********567
C1002  Siti Aminah  acct=******6543  mobile=********432
C1003  Raj Kumar  acct=AB  mobile=null
```

- C1003 的账号 `AB` 不足 4 位，所以原样保留；它的手机号是 NULL，所以结果也是 NULL。

## 自己试试

- 把遮盖字符改成 `X`，重新编译 jar（第 1 步），Cancel 作业后重新提交。
- 再加一个 `eval(String value)` 方法，默认保留 4 位，这样 `mask_account(acct_no)` 也能用。
