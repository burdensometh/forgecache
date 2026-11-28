# ForgeCache

ForgeCache 是面向 CI 的本地构建节点。它从显式输入目录快照生成规范动作键，按依赖图执行可信 Linux 命令，验证并保存声明的产物。第二次提交相同动作时，节点验证内容引用并物化结果。运行回执分别计数缓存命中和实际启动的子进程。

## 构建与演示

需要 Linux、Go 1.24 或更新版本，以及演示用的 `/bin/sh` 和 `/usr/bin/cc`。核心 Go 模块仅使用标准库。示例应在受控 Linux 容器中运行。

```sh
mkdir -p bin
go build -o bin/forgecache ./cmd/forgecache
go test ./...
sh scripts/demo.sh demo-work
```

演示编译一个 C 程序，下一动作从声明的依赖目录中读取该程序并打包。脚本先跑冷缓存，再跑热缓存，比较产物字节、执行位和空输出目录，最后回收缓存并复跑验证。工作目录中的 `cold.json`、`warm.json`、`collection.json` 和 `rebuilt.json` 保留完整回执。预期子进程次数依次是 2、0、2。

```sh
go test -race ./...
go test ./runner -run '^$' -bench . -benchmem -benchtime=300ms -count=3
```

热点基准覆盖 32 动作一批的冷执行、16 个动作复用 128 文件的公共树、并行深校验缓存读取，以及 160 条动作索引的保留扫描。基准在临时 store 内运行并断言动作数量、缓存命中或保留统计。

## 命令与配置

`forgecache -config FILE COMMAND` 的配置示例在 [examples/forgecache.json](examples/forgecache.json)。配置中的 store 和 scratch 相对配置文件所在目录解析。省略配置时使用当前目录下的 `.forgecache/store` 和 `.forgecache/scratch`。路径之间需要互相独立。所有命令写出 JSON，故障说明写入 stderr，参数错误返回 2，操作失败返回 1。

| 命令 | 操作 |
| --- | --- |
| `run -plan P -source S -out D` | 执行动作图，成功时将每个产物集合发布到 `D/ACTION_ID` |
| `snapshot -source S -input PATH -pin ID` | 导入输入树，按需在同一写事务中保留 |
| `bind -plan P -id ID -tree HASH` | 显示已记录输入下的规范动作与 v2、v1 动作键，可重复传 `-dependency ID=HASH` |
| `inspect -action HASH -deep` | 检查动作闭包与内容摘要，也可用 `-tree` 或 `-manifest` |
| `restore -action HASH -out D` | 从已缓存动作恢复产物，也可恢复指定树或清单 |
| `migrate -dry-run` 和 `migrate` | 预览或执行 v1 动作索引到 v2 代次的升级 |
| `pin -id ID -ttl 24h tree:HASH` | 为树或清单建立到期的持久保留 |
| `unpin -id ID` 和 `leases` | 释放持久保留，或查看运行与持久租约 |
| `collect -dry-run` 和 `collect` | 预览或应用保留策略，报告移除对象和已应用的步骤 |
| `audit -deep -refs` | 核对索引、租约和对象，按需列出每个对象的已观察所有者 |
| `config` | 显示解析后的配置 |

`run` 可省略 `-out`，只执行或复用动作并存储回执中的内容标识。传入 `-out` 时，其父目录必须存在，目标目录必须尚未创建。完整计划成功后，工具先将结果写入同一父目录下的临时目录，再一次性发布。已成功的独立动作可以在某条分支失败后保留缓存记录。失败动作的后继标为 `blocked`，整个计划的交付保持未发布。

保留策略的 `max_actions` 取 -1 时保留所有通过其他条件的动作，取 0 时允许淘汰所有动作索引。`max_age` 取 `0s` 时关闭年龄淘汰，`orphan_grace` 取 `0s` 时允许立即回收失去引用的对象。运行租约、未过期持久保留和幸存动作的所有对象闭包共同作为回收根。持久 pin 保留对象引用。索引是否保留由动作保留策略决定，容量与年龄策略对两代动作索引分别应用。

## 动作与执行边界

计划示例见 [examples/fixture/plan.json](examples/fixture/plan.json)。每个动作指定唯一 ID、输入子目录、非空 argv 和输出声明。输入为 `.` 时选定 source 根。argv 的首项为绝对可执行路径，执行器直接传递 argv。可信计划可显式指定 shell。依赖结果位于相对当前工作目录的 `$FORGECACHE_DEPS/<ACTION_ID>`。输出声明统一以工作区根为基准。空输出声明可写作 `[]`。

动作键绑定 toolchain、输入树、argv、工作目录、显式环境、超时、输出声明以及依赖 ID 和产物清单。调用者负责为外部工具链与镜像环境选用完整、稳定且可追溯的 toolchain 值。环境从固定 PATH、区域设置、时区、隔离 HOME/TMPDIR 和显式变量构造。为了可复现，工具和脚本应避免将临时绝对路径、随机值或未声明外部状态写入产物。

## v2 动作键与迁移

动作身份有两个明确标识的算法代次：v1（`forgecache/action/v1`）与当前 v2（`forgecache/action/v2`）。两者哈希同一份规范动作 JSON，动作语义完全等价，每个动作恰有一个确定的等价 v2 键。本工具执行与命中使用 v2 索引（`actions2/`，由 `format2` 标记标识），回执的 `key` 为 v2 键。

从 v1 store 升级是平滑的：查询动作时若 v2 索引未命中，工具深校验等价的 v1 记录，验证通过则采纳其产物（回执 `lookup` 为 `adopted`），并派生发布引用同一产物清单的 v2 记录；`migrate` 命令可对存量 v1 索引批量执行同样的升级。坏记录绝不升级为命中——它们保持原样，由审计报告、回收淘汰。每条记录的采纳独立提交，部分迁移后重启可继续；重跑迁移收敛，不会生成指向不同产物的双版本索引。v1 记录字节从不改写，旧工具继续只读其原有索引（`format` 标记与 `actions/` 目录保持 v1 布局）。新旧工具可交错读写同一 store，但回收应由本工具执行，因为旧工具的回收看不到 v2 索引的引用。

输入目录由调用方在捕获期间保持静止。v1 输入快照保存普通文件字节与相对路径，隐式创建父目录，签出以 `0644` 表示输入文件。产物清单保存普通文件与显式目录，包括空目录及文件的逻辑执行位。特殊文件、符号链接、越界路径和重叠输出声明会导致错误。

工作区隔离使用独立临时目录、根目录句柄和新的 Linux 进程组。ForgeCache 的输入和产物处理限制到选定目录，可信子进程使用当前容器账号的访问权限。容器隔离、网络和资源控制由 CI 运行环境配置。受信命令需保持在所属进程组内并在完成前结束写入。超时和取消会终止进程组，执行器等待子进程和同组写入者退出后再读取产物。一个正常运行结束后，其临时工作区被清理。

## 目录和记录

| 模块 | 入口与契约 |
| --- | --- |
| `spec/` | `Plan.Graph` 校验 DAG，`Bind` 和 `BoundAction.KeyV1`/`KeyV2` 定义两代动作身份 |
| `inputs/` | `Capture` 与 `Checkout` 管理显式文件树，`Tree.Encode` 与 `DecodeV1` 固定格式 |
| `runner/` | `Engine.Run`、`schedule`、`LinuxProcess.Run` 生成进程与动作回执 |
| `outputs/` | `Collect` 校验产物，`Materialize` 按清单重建字节与执行位 |
| `cache/` | `Store.View`、`Store.Update`、`Tx.PublishV2`、`Tx.CheckResult` 管理 CAS 与两代索引，`Store.MigrateActions` 升级 v1 记录 |
| `retention/` | `Manager.Begin`、`Manager.Pin`、`Manager.Collect`、`Manager.AuditWith` 管理保活和对账 |

[FORMAT.md](FORMAT.md) 描述磁盘格式和发布顺序。[testdata/v1](testdata/v1) 提供从原生执行链得到的存量 store 样本。原生测试使用样本副本验证历史读、v1 采纳的零子进程命中、v2 索引逐字节重建及 store 标记合同。执行器可注入时钟和进程实现，在树签出、进程退出、产物入库、索引发布边界提供错误探针。回收器提供删除前探针，迁移提供采纳前探针，用来中断实际逐项提交并验证重启后的安全重扫。
