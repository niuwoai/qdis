//go:build darwin && !cgo

package metrics

import (
	"context"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

// 无 cgo 时只查询本进程。Darwin ps 的 rss 列单位为 KiB。
func currentRSS() (uint64, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	data, err := exec.CommandContext(ctx, "/bin/ps", "-o", "rss=", "-p", strconv.Itoa(os.Getpid())).Output()
	if err != nil {
		return 0, false
	}
	kb, err := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64)
	if err != nil || kb == 0 {
		return 0, false
	}
	return kb * 1024, true
}
