# v1 存量样本

`source/note.txt` 是可信夹具。存量 store 由 `runner.TestWriteV1Fixture` 在 Linux 上执行一次实际打包动作产生，随后把索引记录转换为历史 v1 代次。夹具将输入文本转为大写，生成带执行位的脚本和空目录，并用固定时钟保存输入树、输出清单、v1 动作索引与持久 pin。

```sh
FORGECACHE_WRITE_V1_DIR=/tmp/forgecache-v1 go test ./runner -run '^TestWriteV1Fixture$'
go test ./runner -run '^TestV1LegacyFixtureReadWrite$'
```

`expected.json` 保存原生产路径产生的三个地址和生成时间。普通测试把样本复制到临时 store，并使用同一个真实引擎证明：历史 v1 记录可读且字节不被改写，等价动作经深校验后采纳为零子进程命中（`lookup` 为 `adopted`），派生的 v2 索引引用同一产物清单且重跑逐字节一致，两个 store 标记分别保持 v1 布局与标识 v2 代次。样本中的锁文件为生成时的 store 结构，运行方可从 `expected.json` 取地址，按 [磁盘契约](../../FORMAT.md) 独立核验记录。
