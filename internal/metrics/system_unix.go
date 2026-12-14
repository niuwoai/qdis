//go:build linux || darwin

package metrics

import (
	"runtime"
	"syscall"
)

func statFilesystem(path string) Filesystem {
	var stat syscall.Statfs_t
	if err := syscall.Statfs(path, &stat); err != nil || stat.Bsize <= 0 {
		return Filesystem{}
	}
	return filesystemStats(uint64(stat.Bsize), stat.Blocks, stat.Bavail, stat.Files, stat.Ffree)
}

func peakRSS() (uint64, bool) {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil || usage.Maxrss <= 0 {
		return 0, false
	}
	// getrusage 在 Linux 返回 KiB，Darwin 返回字节。
	peak := uint64(usage.Maxrss)
	if runtime.GOOS == "linux" {
		peak *= 1024
	}
	return peak, true
}
