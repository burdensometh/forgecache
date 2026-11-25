# v1 存量样本

`source/note.txt` 是可信夹具。存量 store 由 `runner.TestWriteV1Fixture` 在 Linux 上执行一次实际打包动作产生。夹具将输入文本转为大写，生成带执行位的脚本和空目录，并用固定时钟保存输入树、输出清单、动作索引与持久 pin。

```sh
FORGECACHE_WRITE_V1_DIR=/tmp/forgecache-v1 go test ./runner -run '^TestWriteV1Fixture$'
go test ./runner -run '^TestV1LegacyFixtureReadWrite$'
```

`expected.json` 保存原生产路径产生的三个地址和生成时间。普通测试把样本复制到临时 store，并使用同一个真实引擎证明缓存读取和动作索引逐字节重写。样本中的锁文件为生成时的 store 结构，运行方可从 `expected.json` 取地址，按 [磁盘契约](../../FORMAT.md) 独立核验记录。
