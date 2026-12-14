// qdis-bind-rdb 仅用于离线升级停写并完成重写的旧版备份副本。
package main

import (
	"flag"
	"fmt"
	"os"

	"qlite-redis/internal/persistence"
)

func main() {
	snapshot := flag.String("rdb", "", "已核验的旧版 v3 完整快照副本")
	journal := flag.String("aof", "", "停写并重写后的空 AOF 副本")
	output := flag.String("out", "", "新的输出目录，必须尚不存在")
	flag.Parse()
	if *snapshot == "" || *journal == "" || *output == "" || flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	if err := persistence.BindLegacyBaseline(*snapshot, *journal, *output); err != nil {
		fmt.Fprintf(os.Stderr, "快照转换失败，禁止使用输出目录。%v\n", err)
		os.Exit(1)
	}
	fmt.Println("已生成并校验 dump.rdb 和 appendonly.aof，请先在隔离环境核对数据。")
}
