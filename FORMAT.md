# ForgeCache v1 持久格式

store 是本机文件系统目录。元数据采用 Go `encoding/json` 的结构体编码，字段按声明顺序，UTF-8，无额外空白或末尾换行。读取端反序列化、重新编码并比对字节，再校验业务字段与地址。目录或对象记录的字段演进需要显式版本合同。

| 对象 | 地址材料 | store 位置 |
| --- | --- | --- |
| Blob | 文件原始字节的 SHA-256 | `blobs/HH/REST` |
| Tree | SHA-256 of `forgecache/tree/v1 + NUL + canonical JSON` | `trees/HH/REST` |
| Manifest | SHA-256 of `forgecache/outputs/v1 + NUL + canonical JSON` | `manifests/HH/REST` |
| Log | 日志原始字节的 SHA-256 | `logs/HH/REST` |
| Action | SHA-256 of `forgecache/action/v1 + NUL + canonical bound action JSON` | `actions/HH/REST` |
| RefLease | 可读的 v1 记录，ID 作为路径 | `leases/ID` |

摘要用小写十六进制。`HH` 为前两个字符。`format` 描述布局及摘要算法。没有标记的存量 v1 store 首次打开时写入标记。带标记的 store 必须匹配该标记所定义的布局。

## 内容记录

- 输入树的 `version` 后跟 `files`。每个条目依次包含 `path`、`blob`、`size`，按路径字节序排序。相同前缀的父目录由文件路径推导。
- 规范动作的字段顺序为 `version`、`toolchain`、`tree`、`command`、`work_dir`、`env`、`timeout_ms`、`outputs`、`dependencies`。argv 保留原顺序，环境按名称排序，声明按路径排序，依赖按 ID 排序。默认工作目录为 `.`，默认超时为 30000 毫秒。输入声明的目录名和动作自身 ID 属于该次计划。树摘要和直接依赖的 ID、清单摘要进入身份。
- 产物清单包含 `version`、`declarations`、`entries`。声明和条目按路径排序。条目的 `path`、`kind` 后跟按需编码的 `blob`、`size`、`executable`。目录条目允许为空并保留其路径。零长度文件通过 blob 地址和文件种类明确识别。
- 动作索引包含 `version`、`key`、`action`、`manifest`、`created_ns`、`stdout`、`stderr`。索引只写入已确认成功及完成采集的动作。两路日志分别保存前 65536 个字节和截断标志。`version` 为 2 时，`stdout` 与 `stderr` 依次包含 `digest`、`size`、`truncated`，引用独立的 Log 对象。`version` 为 1 的存量索引把日志内容以 Base64 内嵌于 `bytes` 字段；读取端继续支持，两种布局的命中返回相同的日志字节与截断含义。
- Log 对象保存一路捕获日志的原始字节，按内容寻址并独立校验。空日志同样是独立对象，可被多条索引共享。
- 租约包含 `version`、`id`、`kind`、`created_ns`、按需出现的 `expires_ns`、`roots`。根按 `kind:digest` 排序并去重。运行租约通过独立 guard 文件的 flock 判断持有方生存期，持久租约以绝对纳秒时间判定有效期。

## 发布和回收顺序

对象先写临时文件，刷新文件数据后原子改名，再刷新父目录。v2 动作索引的日志对象先于索引写入；日志对象缺件或写入失败时不得发布索引。动作索引在产物清单及文件、输入树、依赖清单和日志对象的引用闭包都可验证后发布。失败或中止可能留下未引用的对象和暂存文件，随后由回收清理。索引查询校验记录身份、清单声明和引用字节。缺失或可修复损坏作为失效候选重新执行。

store 级 flock 协调索引、对象、租约与回收。短前缀动作锁合并同一键的并发进程执行，同时允许不同锁分区并行。读取者可以并行进行摘要验证。先在共享锁下验闭包，再在排他锁下重新核对索引并绑定运行租约。租约必须持续到依赖和最终产物物化完成。

回收先建立完整计划，从有效租约与保留动作标记根，移除已淘汰动作索引，再回收失去引用的对象。存活 v2 索引与租约引用的日志对象同为回收根；失去全部引用的日志对象按同一策略回收。发现无法解释的有效租约时停止应用。删除前探针可以在可记录的提交边界中断。下次收集从当前索引和租约重新扫描，已有提交保持生效。审计遇到无法解码的所有者时将未知条目报告为无法归属。
