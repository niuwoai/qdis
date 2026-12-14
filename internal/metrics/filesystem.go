package metrics

import (
	"math"
	"os"
	"path/filepath"
)

// StoragePaths 仅用于采集，响应不暴露主机路径。同一挂载点的多组数值不能相加。
type StoragePaths struct {
	RDB, AOF, DiskKV string
}

type Filesystems struct {
	RDB    Filesystem `json:"rdb"`
	AOF    Filesystem `json:"aof"`
	DiskKV Filesystem `json:"disk_kv"`
}

// Filesystem 使用非特权用户可用的块数。部分文件系统不提供 inode 统计。
type Filesystem struct {
	Known        bool   `json:"known"`
	TotalBytes   uint64 `json:"total_bytes"`
	FreeBytes    uint64 `json:"free_bytes"`
	InodesKnown  bool   `json:"inodes_known"`
	TotalInodes  uint64 `json:"total_inodes"`
	FreeInodes   uint64 `json:"free_inodes"`
	FromAncestor bool   `json:"from_ancestor"`
}

// 文件可能还未生成，Pebble 目录也在第一次写入时才创建。只在路径不存在时
// 向上寻找已存在的目录。对已有文件直接 statfs，保留软链接和文件挂载的语义。
func filesystem(path string) Filesystem {
	if path == "" {
		return Filesystem{}
	}
	candidate := path
	for {
		_, err := os.Lstat(candidate)
		if err == nil {
			fs := statFilesystem(candidate)
			fs.FromAncestor = candidate != path && (fs.Known || fs.InodesKnown)
			return fs
		}
		parent := filepath.Dir(candidate)
		if !os.IsNotExist(err) || parent == candidate {
			return Filesystem{}
		}
		candidate = parent
	}
}

func filesystemStats(blockSize, blocks, available, files, free uint64) Filesystem {
	var fs Filesystem
	if blockSize > 0 && blocks > 0 && blocks <= math.MaxUint64/blockSize && available <= blocks {
		fs.Known = true
		fs.TotalBytes = blocks * blockSize
		fs.FreeBytes = available * blockSize
	}
	if files > 0 && files != math.MaxUint64 && free <= files {
		fs.InodesKnown = true
		fs.TotalInodes = files
		fs.FreeInodes = free
	}
	return fs
}
