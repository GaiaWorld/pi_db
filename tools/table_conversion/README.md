# pi_db 有序表转换工具

使用 `pi_db 0.20` 和 `redb 5`，读写 **v3 格式**的 B 树表。已有 v2 格式的
`table.dat` 请先用 [redb_upgrade](../redb_upgrade/README.md) 升级。只需要将 v2
升级到 v3 时，直接使用该升级工具即可。

## 使用步骤

1. 停服并退出占用数据库的进程，备份完整数据库和根 WAL。三个命令都会启动数据库，
   包括 `test`，可能重放 WAL 或恢复文件。
2. 从仓库根目录进入工具目录并构建。

```sh
cd tools/table_conversion
cargo build --release --locked
```

3. 源路径填写包含 `.tables_meta` 的 **pi_db 根目录**。建议每次选择新的目标目录。
   已有目标库中的同名键可能被覆盖，额外记录不会自动删除。转换按批提交，失败时已提交的批次会保留。

### Windows PowerShell

```powershell
$tool = ".\target\release\pi_db_table_conversion.exe"
& $tool test D:\data\logdb
& $tool logfile2btreefile D:\data\logdb D:\data\btreedb --batch 10000
& $tool test D:\data\btreedb
& $tool btreefile2logfile D:\data\btreedb D:\data\logdb-restored
```

### Linux

```bash
tool=./target/release/pi_db_table_conversion
"$tool" test /data/logdb
"$tool" logfile2btreefile /data/logdb /data/btreedb --batch 10000
"$tool" test /data/btreedb
"$tool" btreefile2logfile /data/btreedb /data/logdb-restored
```

## test 的退出条件

`test` 沿用旧版的双运行时和事务监听器，不执行转换命令的格式预检。请先确认 B 树文件已升级到 v3。
表统计以 `tab_name:表名, size:记录数` 输出。主线程等待监听器收到事件并满足原有事务计数条件。
没有事务事件时，即使表已打印完毕也会继续等待，空库可能没有输出。可用 Ctrl+C 结束进程。
表统计输出不代表后台数据已全部落盘。

## 转换范围和完成条件

- `test` 列出非空持久化表和记录数。转换命令按相同规则选表，保留表名、键值类型和数据。
  `logfile2btreefile` 将选中的表写为 `BtreeOrdTab`，`btreefile2logfile` 写为 `LogOrdTab`。
  混合库也按此规则处理，不按源表引擎过滤。
- `-b` 或 `--batch` 指定每个写事务最多写入的记录数，默认 10000，最小为 1。
- 表写完后，工具等待根 WAL 确认，再逐表核对源库和目标库的记录数。小表可能需要等待约
  60 秒的定时落盘。待确认数连续 5 分钟没有减少时，工具报错退出。
- 退出码为 0 表示命令成功。转换时的记录数核对无法证明每条键值的二进制内容完全一致。

## 转换后如何打开 B 树表

优先用 `test` 或正常的 `pi_db` 启动流程打开。后台任务可能持有表文件直到进程退出，
此时直接调用 redb 的 `ReadOnlyDatabase::open` 可能返回 `RepairAborted`。
转换命令预检遇到这个错误时，会交给 `pi_db` 读写打开并执行恢复。单独使用 redb 读取文件时，
先确认没有其他进程占用，再用 `Database::open` 正常打开并关闭文件，之后重试只读打开。

## 测试

在本目录执行。测试自动创建临时数据库，第二条命令会实际执行双向转换并重新打开数据库校验键值。

```sh
cargo test --release --locked
cargo test --release --locked --test roundtrip -- --ignored --nocapture
```
