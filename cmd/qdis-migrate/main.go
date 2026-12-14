// qdis-migrate 在停写窗口将本地 Redis 7 或 QDis 的单个逻辑库导入 QDis。
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
)

const (
	defaultQPS = 100
	maxQPS     = 10000
	maxDB      = 15
	usage      = `qdis-migrate -from redis7|qdis -source 回环IP:端口 -report-dir 新目录
  [-source-user 用户或租户] [-source-db 0] [-target 回环IP:端口 -target-user 租户 -target-db 0]
  [-mode check|verify|apply] [-ack-limits] [-qps 100]
默认只预检；verify 只读；apply 需要停写并确认 HLL/脚本限制。认证仅使用
QDIS_MIGRATE_SOURCE_PASSWORD 和 QDIS_MIGRATE_TARGET_PASSWORD 环境变量。`
)

type options struct {
	src, dst        endpoint
	kind, mode, dir string
	ack             bool
	qps             int
}

func parse(args []string) (options, error) {
	var o options
	fs := flag.NewFlagSet("qdis-migrate", flag.ContinueOnError)
	fs.SetOutput(io.Discard) // 标准 flag 报错会复述用户输入。
	fs.StringVar(&o.kind, "from", "", "")
	fs.StringVar(&o.mode, "mode", "check", "")
	fs.StringVar(&o.dir, "report-dir", "", "")
	fs.IntVar(&o.qps, "qps", defaultQPS, "")
	fs.BoolVar(&o.ack, "ack-limits", false, "")
	fs.StringVar(&o.src.addr, "source", "", "")
	fs.StringVar(&o.src.user, "source-user", "", "")
	fs.IntVar(&o.src.db, "source-db", 0, "")
	fs.StringVar(&o.dst.addr, "target", "", "")
	fs.StringVar(&o.dst.user, "target-user", "", "")
	fs.IntVar(&o.dst.db, "target-db", 0, "")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if fs.NArg() != 0 || o.dir == "" || !local(o.src.addr) || o.qps < 1 || o.qps > maxQPS ||
		(o.kind != "redis7" && o.kind != "qdis") || o.src.db < 0 || o.dst.db < 0 || o.dst.db > maxDB ||
		(o.kind == "qdis" && (o.src.user == "" || o.src.db > maxDB)) ||
		(o.mode != "check" && o.mode != "verify" && o.mode != "apply") || (o.mode == "apply" && !o.ack) {
		return o, issue("invalid_arguments")
	}
	if o.dst.addr != "" {
		if !local(o.dst.addr) || o.dst.user == "" || (o.src.addr == o.dst.addr && o.src.db == o.dst.db && o.src.user == o.dst.user) {
			return o, issue("invalid_target")
		}
	} else if o.mode != "check" || o.dst.user != "" || o.dst.db != 0 {
		return o, issue("target_required")
	}
	return o, nil
}

func (o options) execute(r *report) error {
	o.src.password = os.Getenv("QDIS_MIGRATE_SOURCE_PASSWORD")
	if o.src.password == "" && (o.src.user != "" || o.kind == "qdis") {
		return issue("source_password_required")
	}
	if o.src.user == "" {
		o.src.user = "default"
	}
	if o.dst.addr != "" {
		o.dst.password = os.Getenv("QDIS_MIGRATE_TARGET_PASSWORD")
		if o.dst.password == "" {
			return issue("target_password_required")
		}
	}
	call, closeSource, err := connect(o.src, "source", o.qps)
	if err != nil {
		return err
	}
	defer closeSource()
	fieldTTL, err := identify(call, o.kind, false)
	if err != nil {
		return err
	}
	var dst command
	if o.dst.addr != "" {
		var closeTarget func() error
		dst, closeTarget, err = connect(o.dst, "target", o.qps)
		if err != nil {
			return err
		}
		defer closeTarget()
		if _, err := identify(dst, "qdis", true); err != nil {
			return err
		}
	}
	return migrate(source{call: call, kind: o.kind, fieldTTL: fieldTTL}, dst, r)
}

type report struct {
	Mode     string         `json:"mode"`
	From     string         `json:"from"`
	Target   bool           `json:"with_target"`
	Status   string         `json:"status"`
	Scanned  int            `json:"scanned"`
	Types    map[string]int `json:"types"`
	Binary   int            `json:"binary_candidates"`
	TTL      int            `json:"keys_with_ttl"`
	Groups   int            `json:"groups"`
	Pending  int64          `json:"pending"`
	HLL      int            `json:"hll_candidates"`
	Matched  int            `json:"already_matching"`
	Missing  int            `json:"initially_missing"`
	Written  int            `json:"restore_acknowledged"`
	Verified int            `json:"verified"`
	Issues   map[string]int `json:"issues"`
	Review   []string       `json:"manual_review"`
}

func newReport(o options) *report {
	return &report{
		Mode: o.mode, From: o.kind, Target: o.dst.addr != "", Status: "failed",
		Types: make(map[string]int), Issues: make(map[string]int),
		Review: []string{
			"二进制候选按非 UTF-8、NUL、CR、LF 识别；全部内容按原始字节传输，阻断项可能未完整检查。",
			"HLL 仅按魔数筛查，需核实 PF* 调用。Redis HLL 格式不兼容，应从原始事件重建。",
			"键扫描不能识别 Lua、EVALSHA、SCRIPT 和 FUNCTION 依赖。请另行核对、部署并验证脚本。",
			"Redis 消费组和 PEL 无法无损导入；QDis 仅接受原生 DUMP v2。校验仅覆盖本次源库键。",
		},
	}
}

func (r *report) observe(s snapshot) {
	if s.typ != "" {
		r.Types[s.typ]++
	}
	if s.Binary {
		r.Binary++
	}
	if s.expiry > 0 {
		r.TTL++
	}
	if s.HLL {
		r.HLL++
	}
	r.Groups += s.Groups
	r.Pending += s.Pending
}

func counts(b *bytes.Buffer, title string, m map[string]int) {
	fmt.Fprintf(b, "\n## %s\n\n", title)
	var keys []string
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if len(keys) == 0 {
		fmt.Fprintln(b, "无")
	}
	for _, k := range keys {
		fmt.Fprintf(b, "- %s：%d\n", k, m[k])
	}
}

func (r *report) markdown() []byte {
	var b bytes.Buffer
	fmt.Fprintf(&b, "# QDis 迁移检查\n\n来源 %s，模式 %s，检查目标 %t，结果 **%s**。\n\n", r.From, r.Mode, r.Target, r.Status)
	fmt.Fprintf(&b, "扫描 %d；二进制候选 %d；TTL %d；消费组 %d；PEL %d；HLL 候选 %d。\n\n", r.Scanned, r.Binary, r.TTL, r.Groups, r.Pending, r.HLL)
	fmt.Fprintf(&b, "已有且一致 %d；预检缺少 %d；RESTORE 成功应答 %d；校验通过 %d。\n", r.Matched, r.Missing, r.Written, r.Verified)
	counts(&b, "源类型", r.Types)
	counts(&b, "阻断或错误", r.Issues)
	fmt.Fprintln(&b, "\n## 人工确认")
	for _, item := range r.Review {
		fmt.Fprintln(&b, "\n-", item)
	}
	return b.Bytes()
}

func run(args []string, out io.Writer) int {
	o, err := parse(args)
	if err != nil {
		fmt.Fprintln(out, usage)
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	// 在连接前独占创建报告，绝不截断已有文件或跟随已有同名链接。
	if err := os.Mkdir(o.dir, 0700); err != nil {
		fmt.Fprintln(out, "报告目录必须是可新建的目录。")
		return 2
	}
	open := func(name string) (*os.File, error) {
		return os.OpenFile(filepath.Join(o.dir, name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	}
	js, err := open("report.json")
	if err != nil {
		fmt.Fprintln(out, "无法新建 JSON 报告。")
		return 2
	}
	md, err := open("report.md")
	if err != nil {
		js.Close()
		fmt.Fprintln(out, "无法新建 Markdown 报告。")
		return 2
	}
	r := newReport(o)
	if err := o.execute(r); err != nil {
		r.Issues[code(err)]++
	}
	enc := json.NewEncoder(js)
	enc.SetIndent("", "  ")
	jsonErr := enc.Encode(r)
	_, mdErr := md.Write(r.markdown())
	if err := errors.Join(jsonErr, mdErr, js.Close(), md.Close()); err != nil {
		fmt.Fprintln(out, "报告写入失败；目标可能已有部分写入，请重新校验。")
		return 1
	}
	fmt.Fprintf(out, "%s：扫描 %d，写入应答 %d，校验通过 %d。\n", r.Status, r.Scanned, r.Written, r.Verified)
	if len(r.Issues) != 0 {
		return 1
	}
	return 0
}

func main() { os.Exit(run(os.Args[1:], os.Stderr)) }
