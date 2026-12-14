package main

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"hash/crc64"
	"math"
	"sort"
	"strconv"
	"unicode/utf8"
)

// Redis 7 的 DUMP 不能交给 QDis。这里只实现 internal/redis/cmd_dump.go 的
// v2 写入子集，每个键由一次不带 REPLACE 的 RESTORE 原子安装（含绝对 TTL）。
// 字段顺序、空值、省略规则、集合排序都要与服务端 DUMP 一致，才能逐字节回读。
const (
	dumpVersion = 2
	footerBytes = 10
	maxDump     = maxBytes - 64 // 预留回读 bulk 的头尾
)

var crcTable = crc64.MakeTable(crc64.ECMA)

type payload struct {
	Type   string            `json:"t"`
	String []byte            `json:"s,omitempty"`
	List   [][]byte          `json:"l,omitempty"`
	Set    [][]byte          `json:"e,omitempty"`
	Hash   map[string][]byte `json:"h,omitempty"`
	Scores map[string]uint64 `json:"b,omitempty"`
	Stream *stream           `json:"x,omitempty"`
}

type stream struct {
	Entries []entry `json:"n"`
	Last    string  `json:"i,omitempty"`
	Deleted string  `json:"d,omitempty"`
	Added   uint64  `json:"a,omitempty"`
	// 仅供检查原生 v2；含组的载荷不经解码重组，保留全部投递状态。
	Groups []struct {
		Name      []byte `json:"n"`
		Consumers []struct {
			Name []byte `json:"n"`
		} `json:"c"`
		Pending []struct{} `json:"p"`
	} `json:"g,omitempty"`
}

type entry struct {
	ID     string   `json:"i"`
	Fields [][]byte `json:"f"`
}

func (p payload) encode() (string, error) {
	data, err := json.Marshal(p)
	if err != nil {
		return "", issue("conversion_failed")
	}
	if len(data)+footerBytes > maxDump {
		return "", tooLarge
	}
	data = binary.LittleEndian.AppendUint16(data, dumpVersion)
	data = binary.LittleEndian.AppendUint64(data, crc64.Checksum(data, crcTable))
	return string(data), nil
}

func native(call command, key, typ string) (payload, string, error) {
	var p payload
	v, err := call("DUMP", key)
	if err != nil {
		return p, "", err
	}
	data := []byte(v.text)
	if len(data) > maxDump {
		return p, "", tooLarge
	}
	n := len(data) - footerBytes
	if v.kind != '$' || n <= 0 || binary.LittleEndian.Uint16(data[n:]) != dumpVersion ||
		binary.LittleEndian.Uint64(data[n+2:]) != crc64.Checksum(data[:n+2], crcTable) ||
		json.Unmarshal(data[:n], &p) != nil || p.Type != typ || (p.Stream != nil) != (typ == "stream") {
		return p, "", issue("invalid_qdis_dump_v2")
	}
	return p, v.text, nil
}

type checks struct {
	Binary  bool
	HLL     bool
	Groups  int
	Pending int64
}

func (c *checks) checkBytes(b []byte) {
	c.Binary = c.Binary || !utf8.Valid(b) || bytes.ContainsAny(b, "\x00\r\n")
}

func (c *checks) inspect(p payload, source string) error {
	if p.Type == "string" {
		c.checkBytes(p.String)
		if bytes.HasPrefix(p.String, []byte("HYLL")) {
			c.HLL = true
			return issue("redis_hll_or_magic_collision")
		}
		if bytes.HasPrefix(p.String, []byte("QLITEHLL")) {
			c.HLL = true
			if source != "qdis" || len(p.String) != (1<<14)+8 {
				return issue("unconfirmed_hll_format")
			}
		}
	}
	for _, values := range [][][]byte{p.List, p.Set} {
		for _, b := range values {
			c.checkBytes(b)
		}
	}
	for k, value := range p.Hash {
		field, err := base64.StdEncoding.DecodeString(k)
		if err != nil {
			return badReply
		}
		c.checkBytes(field)
		c.checkBytes(value)
	}
	for k := range p.Scores {
		member, err := base64.StdEncoding.DecodeString(k)
		if err != nil {
			return badReply
		}
		c.checkBytes(member)
	}
	if st := p.Stream; st != nil {
		for _, item := range st.Entries {
			for _, b := range item.Fields {
				c.checkBytes(b)
			}
		}
		for _, g := range st.Groups {
			c.checkBytes(g.Name)
			for _, consumer := range g.Consumers {
				c.checkBytes(consumer.Name)
			}
			c.Groups++
			c.Pending += int64(len(g.Pending))
		}
	}
	return nil
}

func members(v reply) ([][]byte, error) {
	if v.kind != '*' || len(v.list) == 0 {
		return nil, badReply
	}
	values := make([][]byte, len(v.list))
	for i, item := range v.list {
		if item.kind != '$' {
			return nil, badReply
		}
		values[i] = []byte(item.text)
	}
	return values, nil
}

func checkFieldTTL(call command, key string, pairs [][]byte) error {
	args := []string{"HPEXPIRETIME", key, "FIELDS", strconv.Itoa(len(pairs) / 2)}
	for i := 0; i < len(pairs); i += 2 {
		args = append(args, string(pairs[i]))
	}
	v, err := call(args...)
	if err != nil {
		return err
	}
	if v.kind != '*' || len(v.list) != len(pairs)/2 {
		return badReply
	}
	for _, ttl := range v.list {
		if ttl.kind != ':' || ttl.num != -1 {
			return issue("hash_field_ttl")
		}
	}
	return nil
}

func redisValue(call command, key, typ string, fieldTTL bool, c *checks) (payload, error) {
	p := payload{Type: typ}
	var err error
	var v reply
	switch typ {
	case "string":
		v, err = call("GET", key)
		if err == nil && v.kind != '$' {
			return p, badReply
		}
		p.String = []byte(v.text)
		return p, err
	case "stream":
		p.Stream, err = redisStream(call, key, c)
		return p, err
	case "list":
		v, err = call("LRANGE", key, "0", "-1")
	case "set":
		v, err = call("SMEMBERS", key)
	case "hash":
		v, err = call("HGETALL", key)
	case "zset":
		v, err = call("ZRANGE", key, "0", "-1", "WITHSCORES")
	default:
		return p, issue("unsupported_type")
	}
	if err != nil {
		return p, err
	}
	values, err := members(v)
	if err != nil {
		return p, err
	}
	if (typ == "hash" || typ == "zset") && len(values)%2 != 0 {
		return p, badReply
	}
	switch typ {
	case "list":
		p.List = values
	case "set":
		sort.Slice(values, func(i, j int) bool { return bytes.Compare(values[i], values[j]) < 0 })
		p.Set = values
	case "hash":
		p.Hash = make(map[string][]byte, len(values)/2)
		for i := 0; i < len(values); i += 2 {
			p.Hash[base64.StdEncoding.EncodeToString(values[i])] = values[i+1]
		}
		if len(p.Hash) != len(values)/2 {
			return p, badReply
		}
		if fieldTTL {
			err = checkFieldTTL(call, key, values)
		}
	case "zset":
		p.Scores = make(map[string]uint64, len(values)/2)
		for i := 0; i < len(values); i += 2 {
			score, parseErr := strconv.ParseFloat(string(values[i+1]), 64)
			if parseErr != nil || math.IsNaN(score) {
				return p, issue("invalid_score")
			}
			p.Scores[base64.StdEncoding.EncodeToString(values[i])] = math.Float64bits(score)
		}
		if len(p.Scores) != len(values)/2 {
			return p, badReply
		}
	}
	return p, err
}

func redisStream(call command, key string, c *checks) (*stream, error) {
	v, err := call("XINFO", "STREAM", key)
	if err != nil {
		return nil, err
	}
	info, err := v.fields()
	if err != nil || info["groups"].kind != ':' || info["entries-added"].kind != ':' || info["entries-added"].num < 0 ||
		info["length"].kind != ':' || info["last-generated-id"].kind != '$' || info["max-deleted-entry-id"].kind != '$' {
		return nil, badReply
	}
	groups, err := call("XINFO", "GROUPS", key)
	if err != nil {
		return nil, err
	}
	if groups.kind != '*' || int64(len(groups.list)) != info["groups"].num {
		return nil, badReply
	}
	for _, group := range groups.list {
		g, err := group.fields()
		if err != nil || g["pending"].kind != ':' || g["pending"].num < 0 || g["name"].kind != '$' {
			return nil, badReply
		}
		c.Groups++
		c.Pending += g["pending"].num
		c.checkBytes([]byte(g["name"].text))
	}
	if c.Groups > 0 {
		return nil, issue("redis_stream_groups")
	}
	rows, err := call("XRANGE", key, "-", "+")
	if err != nil {
		return nil, err
	}
	if rows.kind != '*' || int64(len(rows.list)) != info["length"].num {
		return nil, badReply
	}
	st := &stream{
		Entries: make([]entry, len(rows.list)), Last: info["last-generated-id"].text,
		Deleted: info["max-deleted-entry-id"].text, Added: uint64(info["entries-added"].num),
	}
	for i, row := range rows.list {
		if row.kind != '*' || len(row.list) != 2 || row.list[0].kind != '$' {
			return nil, badReply
		}
		fields, err := members(row.list[1])
		if err != nil || len(fields)%2 != 0 {
			return nil, badReply
		}
		st.Entries[i] = entry{ID: row.list[0].text, Fields: fields}
	}
	return st, nil
}
