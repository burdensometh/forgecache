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
| `run -plan P -source S -checkpoint NAME` | 在命名检查点下执行或续跑计划，身份变化时拒绝续接 |
| `snapshot -source S -input PATH -pin ID` | 导入输入树，按需在同一写事务中保留 |
| `bind -plan P -id ID -tree HASH` | 显示已记录输入下的规范动作与动作键，可重复传 `-dependency ID=HASH` |
| `inspect -action HASH -deep` | 检查动作闭包与内容摘要，也可用 `-tree` 或 `-manifest` |
| `restore -action HASH -out D` | 从已缓存动作恢复产物，也可恢复指定树或清单 |
| `pin -id ID -ttl 24h tree:HASH` | 为树或清单建立到期的持久保留 |
| `unpin -id ID` 和 `leases` | 释放持久保留，或查看运行与持久租约 |
| `checkpoints` 和 `checkpoint-clear -name NAME` | 查看命名检查点的逐动作进度，或遗忘某个检查点而保留缓存动作 |
| `collect -dry-run` 和 `collect` | 预览或应用保留策略，报告移除对象和已应用的步骤 |
| `audit -deep -refs` | 核对索引、租约和对象，按需列出每个对象的已观察所有者 |
| `config` | 显示解析后的配置 |

`run` 可省略 `-out`，只执行或复用动作并存储回执中的内容标识。传入 `-out` 时，其父目录必须存在，目标目录必须尚未创建。完整计划成功后，工具先将结果写入同一父目录下的临时目录，再一次性发布。已成功的独立动作可以在某条分支失败后保留缓存记录。失败动作的后继标为 `blocked`，整个计划的交付保持未发布。

### 命名检查点与跨进程续跑

`-checkpoint NAME` 把计划绑定到 store 内一个可跨进程续跑的命名进度记录 `checkpoints/NAME`。首次运行创建检查点并记录计划身份与每个输入子目录捕获到的树摘要；再次以同名运行即续跑。续跑时先核对身份：计划身份由 toolchain 与规范化的动作图算出，与计划文件路径或动作数组顺序无关；输入身份是本次捕获到的每棵树。只要计划图或任一输入树与记录不符，运行在任何子进程启动前以检查点身份不符错误明确拒绝，并提示用 `-reset-checkpoint` 显式丢弃旧记录后重来。

续跑不会为已有成功产物的动作启动进程：只有当记录的产物清单仍可深度校验、且其动作键可由检查点自身记录的依赖清单重新绑定得到一致结果时，才直接复用；否则该动作及其受影响后继按普通缺失产物分支重跑。失败动作的后继标为 `blocked`，补齐环境后再次续跑即可只补失败与缺失产物的分支。每个动作的终态在得到时立即原子写回检查点，因此崩溃或重复续跑都会留下同一条可对账的进度：同名并发运行在同一检查点锁下串行，重复续跑不会改变磁盘上的进度字节。只有整个计划的所有动作成功后，`-out` 交付目录才会一次性出现；中断或部分失败不发布。`-reset-checkpoint` 需与 `-checkpoint` 同时使用。

检查点捕获的输入树与已完成产物清单作为回收根，`collect` 不会在续跑之间回收它们；`checkpoints` 列出每个检查点的动作状态，`checkpoint-clear` 删除检查点（缓存动作保留，随后可被正常回收）。

保留策略的 `max_actions` 取 -1 时保留所有通过其他条件的动作，取 0 时允许淘汰所有动作索引。`max_age` 取 `0s` 时关闭年龄淘汰，`orphan_grace` 取 `0s` 时允许立即回收失去引用的对象。运行租约、未过期持久保留和幸存动作的所有对象闭包共同作为回收根。持久 pin 保留对象引用。索引是否保留由动作保留策略决定。

## 动作与执行边界

计划示例见 [examples/fixture/plan.json](examples/fixture/plan.json)。每个动作指定唯一 ID、输入子目录、非空 argv 和输出声明。输入为 `.` 时选定 source 根。argv 的首项为绝对可执行路径，执行器直接传递 argv。可信计划可显式指定 shell。依赖结果位于相对当前工作目录的 `$FORGECACHE_DEPS/<ACTION_ID>`。输出声明统一以工作区根为基准。空输出声明可写作 `[]`。

动作键绑定 toolchain、输入树、argv、工作目录、显式环境、超时、输出声明以及依赖 ID 和产物清单。调用者负责为外部工具链与镜像环境选用完整、稳定且可追溯的 toolchain 值。环境从固定 PATH、区域设置、时区、隔离 HOME/TMPDIR 和显式变量构造。为了可复现，工具和脚本应避免将临时绝对路径、随机值或未声明外部状态写入产物。

输入目录由调用方在捕获期间保持静止。v1 输入快照保存普通文件字节与相对路径，隐式创建父目录，签出以 `0644` 表示输入文件。产物清单保存普通文件与显式目录，包括空目录及文件的逻辑执行位。特殊文件、符号链接、越界路径和重叠输出声明会导致错误。

工作区隔离使用独立临时目录、根目录句柄和新的 Linux 进程组。ForgeCache 的输入和产物处理限制到选定目录，可信子进程使用当前容器账号的访问权限。容器隔离、网络和资源控制由 CI 运行环境配置。受信命令需保持在所属进程组内并在完成前结束写入。超时和取消会终止进程组，执行器等待子进程和同组写入者退出后再读取产物。一个正常运行结束后，其临时工作区被清理。

## 目录和记录

| 模块 | 入口与契约 |
| --- | --- |
| `spec/` | `Plan.Graph` 校验 DAG，`Bind` 和 `BoundAction.Key` 定义 v1 动作身份 |
| `inputs/` | `Capture` 与 `Checkout` 管理显式文件树，`Tree.Encode` 与 `DecodeV1` 固定格式 |
| `runner/` | `Engine.Run`、`schedule`、`LinuxProcess.Run` 生成进程与动作回执 |
| `outputs/` | `Collect` 校验产物，`Materialize` 按清单重建字节与执行位 |
| `cache/` | `Store.View`、`Store.Update`、`Tx.Publish`、`Tx.CheckResult` 管理 CAS 和索引 |
| `retention/` | `Manager.Begin`、`Manager.Pin`、`Manager.Collect`、`Manager.AuditWith` 管理保活和对账 |

[FORMAT.md](FORMAT.md) 描述磁盘格式和发布顺序。[testdata/v1](testdata/v1) 提供从原生执行链得到的存量 store 样本。原生测试使用样本副本验证历史读、零子进程命中、重建及逐字节索引写回。执行器可注入时钟和进程实现，在树签出、进程退出、产物入库、索引发布边界提供错误探针。回收器提供删除前探针，用来中断实际逐项提交并验证重启后的安全重扫。
