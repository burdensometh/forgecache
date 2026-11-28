# ForgeCache 持久格式

store 是本机文件系统目录。元数据采用 Go `encoding/json` 的结构体编码，字段按声明顺序，UTF-8，无额外空白或末尾换行。读取端反序列化、重新编码并比对字节，再校验业务字段与地址。目录或对象记录的字段演进需要显式版本合同。

| 对象 | 地址材料 | store 位置 |
| --- | --- | --- |
| Blob | 文件原始字节的 SHA-256 | `blobs/HH/REST` |
| Tree | SHA-256 of `forgecache/tree/v1 + NUL + canonical JSON` | `trees/HH/REST` |
| Manifest | SHA-256 of `forgecache/outputs/v1 + NUL + canonical JSON` | `manifests/HH/REST` |
| Action v1 | SHA-256 of `forgecache/action/v1 + NUL + canonical bound action JSON` | `actions/HH/REST` |
| Action v2 | SHA-256 of `forgecache/action/v2 + NUL + canonical bound action JSON` | `actions2/HH/REST` |
| RefLease | 可读的 v1 记录，ID 作为路径 | `leases/ID` |

摘要用小写十六进制。`HH` 为前两个字符。`format` 描述布局及摘要算法。没有标记的存量 v1 store 首次打开时写入标记。带标记的 store 必须匹配该标记所定义的布局。

## 两代动作索引

动作身份有两个明确标识的算法代次。v1 与 v2 键哈希同一份规范 bound action JSON，仅域分隔符不同，因此每个动作恰有一个 v1 键和一个确定的等价 v2 键。对象寻址（blob、tree、manifest）不变，两代索引引用同一份内容。

- v1 索引记录 `version` 为 1，保存在 `actions/`，键按 `forgecache/action/v1` 计算。本工具对 v1 记录只读：不重写、不删除（回收策略除外）、不以它为格式重写历史字节。旧工具只认 `format` 标记与 `actions/` 目录，可继续只读其原有索引。
- v2 索引记录 `version` 为 2，保存在 `actions2/`，键按 `forgecache/action/v2` 计算。新执行与采纳只发布 v2 记录。
- `format2` 标记标识 v2 索引代次：`{"version":2,"action_address":"forgecache/action/v2","action_index":"actions2","sharding":"hex-prefix-2"}`。缺失时首次打开写入；存在时必须逐字节匹配。`format` 标记保持 v1 布局原样，旧工具打开 store 不受影响。

## 内容记录

- 输入树的 `version` 后跟 `files`。每个条目依次包含 `path`、`blob`、`size`，按路径字节序排序。相同前缀的父目录由文件路径推导。
- 规范动作的字段顺序为 `version`、`toolchain`、`tree`、`command`、`work_dir`、`env`、`timeout_ms`、`outputs`、`dependencies`。argv 保留原顺序，环境按名称排序，声明按路径排序，依赖按 ID 排序。默认工作目录为 `.`，默认超时为 30000 毫秒。输入声明的目录名和动作自身 ID 属于该次计划。树摘要和直接依赖的 ID、清单摘要进入身份。
- 产物清单包含 `version`、`declarations`、`entries`。声明和条目按路径排序。条目的 `path`、`kind` 后跟按需编码的 `blob`、`size`、`executable`。目录条目允许为空并保留其路径。零长度文件通过 blob 地址和文件种类明确识别。
- 动作索引包含 `version`、`key`、`action`、`manifest`、`created_ns`、`stdout`、`stderr`。索引只写入已确认成功及完成采集的动作。两路日志分别保存前 65536 个字节和截断标志，内容在 JSON 中以 Base64 表示。
- 租约包含 `version`、`id`、`kind`、`created_ns`、按需出现的 `expires_ns`、`roots`。根按 `kind:digest` 排序并去重。运行租约通过独立 guard 文件的 flock 判断持有方生存期，持久租约以绝对纳秒时间判定有效期。

## 发布和回收顺序

对象先写临时文件，刷新文件数据后原子改名，再刷新父目录。动作索引在产物清单及文件、输入树和依赖清单的引用闭包都可验证后发布。失败或中止可能留下未引用的对象和暂存文件，随后由回收清理。索引查询校验记录身份、清单声明和引用字节。缺失或可修复损坏作为失效候选重新执行。

store 级 flock 协调索引、对象、租约与回收。短前缀动作锁合并同一键的并发进程执行，同时允许不同锁分区并行；v2 键的前缀决定锁文件。读取者可以并行进行摘要验证。先在共享锁下验闭包，再在排他锁下重新核对索引并绑定运行租约。租约必须持续到依赖和最终产物物化完成。

回收先建立完整计划，从有效租约与两代保留动作标记根，移除已淘汰动作索引，再回收失去引用的对象。容量与年龄策略按代分别应用。发现无法解释的有效租约时停止应用。删除前探针可以在可记录的提交边界中断。下次收集从当前索引和租约重新扫描，已有提交保持生效。审计遇到无法解码的所有者时将未知条目报告为无法归属。

## v1 到 v2 的迁移

迁移把验证通过的 v1 记录升级为等价 v2 记录，可由 `migrate` 命令批量执行，也在动作查询时按需发生（回执 `lookup` 为 `adopted`）。

- 升级前深校验 v1 记录：记录身份、键与动作一致、清单声明匹配、引用闭包字节完整。不满足的记录绝不升级为命中，保持原样留待检查或回收。
- v2 记录由 v1 记录派生：动作、产物清单、时间戳与日志原样携带，`version` 改为 2，键改为 v2 键。同一 v1 记录重复迁移产生逐字节相同的 v2 记录，因此部分迁移后重启可继续，重跑收敛而不产生指向不同产物的双版本索引。
- v2 索引已存在有效记录时以 v2 为准，迁移不重写它；v2 记录损坏时以验证过的 v1 内容收敛修复。
- 每条记录的采纳在独立写事务中提交，并与同键执行共用动作锁。中断保留已完成的采纳，重扫跳过已迁移记录。
- 迁移不修改 v1 记录字节。旧工具继续按 v1 布局读取其原有索引；新旧工具不应并发对同一 store 执行回收。
