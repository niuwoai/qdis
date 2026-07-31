package redis

import (
	"encoding/binary"
	"encoding/json"
	"hash/crc64"
	"strconv"
	"time"

	"github.com/tidwall/redcon"
)

// DUMP / RESTORE。
//
// 载荷布局照搬 Redis 的外形：`值序列化 | 2 字节版本号 | 8 字节 CRC64`。
// 客户端拿到的是一个不透明的二进制串，会原样传回来，中间可能做完整性校验，
// 所以尾部结构必须在。
//
// **但值本身的序列化是 qlite 私有的，与真实 Redis 不互通**：Redis 那部分是
// RDB 的值编码（listpack / ziplist / intset 等一整套），要兼容就得把整个 RDB
// 值编码实现一遍，而我们的内部结构本来就不同。因此 qlite 的 DUMP 结果不能
// RESTORE 进真 Redis，反之亦然。同实例、同集群内的搬迁不受影响。
// 这条限制写进了 README。

const (
	// dumpVersion 是载荷格式版本。改变值的序列化方式时必须递增，
	// 否则旧载荷会被当成新格式解析出乱七八糟的结果。
	dumpVersion = 1
	// dumpFooterLen 是版本号加校验和的长度
	dumpFooterLen = 2 + 8
)

var dumpCRCTable = crc64.MakeTable(crc64.ECMA)

// dumpPayload 是被序列化的值。
//
// 用 JSON 而不是自定义二进制：DUMP 不在热路径上，可读性与可演进性比几百
// 字节的体积更重要——出问题时能直接把载荷打出来看。
type dumpPayload struct {
	Type   string             `json:"t"`
	Str    string             `json:"s,omitempty"`
	List   []string           `json:"l,omitempty"`
	Set    []string           `json:"e,omitempty"`
	Hash   map[string]string  `json:"h,omitempty"`
	ZSet   map[string]float64 `json:"z,omitempty"`
	Stream *dumpStream        `json:"x,omitempty"`
}

type dumpStream struct {
	Entries      []dumpStreamEntry `json:"n"`
	LastID       string            `json:"i,omitempty"`
	MaxDeletedID string            `json:"d,omitempty"`
	EntriesAdded uint64            `json:"a,omitempty"`
}

type dumpStreamEntry struct {
	ID     string   `json:"i"`
	Fields []string `json:"f"`
}

// buildDumpPayload 把一个 entry 转成可序列化的形态。
func buildDumpPayload(db *RedisDB, key string, e *entry) (dumpPayload, bool) {
	p := dumpPayload{Type: e.valueType().String()}
	switch e.valueType() {
	case TypeString:
		p.Str, _ = db.stringVal(key)
	case TypeList:
		p.List = e.obj.(*List).ToSlice()
	case TypeSet:
		m := e.obj.(map[string]struct{})
		p.Set = make([]string, 0, len(m))
		for member := range m {
			p.Set = append(p.Set, member)
		}
	case TypeHash:
		src := e.obj.(map[string]string)
		p.Hash = make(map[string]string, len(src))
		for k, v := range src {
			p.Hash[k] = v
		}
	case TypeZSet:
		p.ZSet = e.obj.(*SortedSet).ToMap()
	case TypeStream:
		st := e.obj.(*Stream)
		ds := &dumpStream{
			LastID:       st.LastID.String(),
			MaxDeletedID: st.MaxDeletedID.String(),
			EntriesAdded: st.EntriesAdded,
			Entries:      make([]dumpStreamEntry, 0, len(st.Entries)),
		}
		for _, se := range st.Entries {
			ds.Entries = append(ds.Entries, dumpStreamEntry{
				ID:     se.ID.String(),
				Fields: append([]string(nil), se.Fields...),
			})
		}
		// 消费组不进 DUMP：Redis 的 DUMP 同样只带数据不带组状态，
		// RESTORE 出来的流是一条全新的流，没有任何消费进度
		p.Stream = ds
	default:
		return p, false
	}
	return p, true
}

// encodeDump 拼出完整载荷（含版本号与校验和）。
func encodeDump(p dumpPayload) ([]byte, error) {
	body, err := json.Marshal(p)
	if err != nil {
		return nil, err
	}
	out := make([]byte, 0, len(body)+dumpFooterLen)
	out = append(out, body...)
	out = binary.LittleEndian.AppendUint16(out, dumpVersion)
	out = binary.LittleEndian.AppendUint64(out, crc64.Checksum(out, dumpCRCTable))
	return out, nil
}

// decodeDump 校验并解析载荷。
func decodeDump(raw string) (dumpPayload, bool) {
	var p dumpPayload
	if len(raw) < dumpFooterLen {
		return p, false
	}
	data := []byte(raw)
	bodyAndVer := data[:len(data)-8]
	want := binary.LittleEndian.Uint64(data[len(data)-8:])
	if crc64.Checksum(bodyAndVer, dumpCRCTable) != want {
		return p, false
	}
	ver := binary.LittleEndian.Uint16(bodyAndVer[len(bodyAndVer)-2:])
	if ver != dumpVersion {
		return p, false
	}
	if err := json.Unmarshal(bodyAndVer[:len(bodyAndVer)-2], &p); err != nil {
		return p, false
	}
	return p, true
}

// cmdDump 处理 DUMP key
func (s *Server) cmdDump(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError(errWrongArgs("DUMP"))
		return
	}
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()

	if db.keyExpiredNowUnsafe(args[0]) {
		conn.WriteNull()
		return
	}
	e, ok := db.entries[args[0]]
	if !ok {
		conn.WriteNull()
		return
	}
	p, ok := buildDumpPayload(db, args[0], e)
	if !ok {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	out, err := encodeDump(p)
	if err != nil {
		conn.WriteError("ERR failed to serialize value: " + err.Error())
		return
	}
	conn.WriteBulk(out)
}

// cmdRestore 处理
// RESTORE key ttl payload [REPLACE] [ABSTTL] [IDLETIME n] [FREQ n]
func (s *Server) cmdRestore(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 3 {
		conn.WriteError(errWrongArgs("RESTORE"))
		return
	}
	key := args[0]
	ttlMs, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil || ttlMs < 0 {
		conn.WriteError("ERR Invalid TTL value, must be >= 0")
		return
	}

	replace, absTTL := false, false
	for i := 3; i < len(args); i++ {
		switch {
		case equalsIgnoreCase(args[i], "REPLACE"):
			replace = true
		case equalsIgnoreCase(args[i], "ABSTTL"):
			absTTL = true
		case equalsIgnoreCase(args[i], "IDLETIME"), equalsIgnoreCase(args[i], "FREQ"):
			// 语法上接受但没有效果：我们既不做 LFU，LRU 时钟也只在
			// LRU 策略下维护，硬塞一个访问时间进去只会让 OBJECT IDLETIME
			// 给出无意义的数字
			if i+1 >= len(args) {
				conn.WriteError(errMsgSyntax)
				return
			}
			if _, e := strconv.ParseInt(args[i+1], 10, 64); e != nil {
				conn.WriteError(errMsgNotInteger)
				return
			}
			i++
		default:
			conn.WriteError(errMsgSyntax)
			return
		}
	}

	p, ok := decodeDump(args[2])
	if !ok {
		conn.WriteError("ERR DUMP payload version or checksum are wrong")
		return
	}

	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db.expireIfNeededUnsafe(key)
	if _, exists := db.entries[key]; exists {
		if !replace {
			conn.WriteError("BUSYKEY Target key name already exists.")
			return
		}
		db.deleteKeyUnsafe(key)
	}

	obj, errMsg := restoreValue(p)
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}
	if !tenant.hasRoomUnsafe(tenant.EstimateMemory(key, obj)) {
		conn.WriteError(errMsgMemoryLimit)
		return
	}

	typ := parseValueType(p.Type)
	if typ == TypeString {
		db.setStringEntryUnsafe(key, p.Str)
	} else {
		db.setKeyTypeUnsafe(key, typ).obj = obj
		tenant.usedBytes += tenant.EstimateMemory(key, obj) - keyBaseSize(key)
	}

	if ttlMs > 0 {
		at := time.Now().Add(time.Duration(ttlMs) * time.Millisecond)
		if absTTL {
			at = time.UnixMilli(ttlMs)
		}
		db.setTTLUnsafe(key, at)
	}
	conn.WriteString("OK")
}

// restoreValue 把载荷还原成内部容器。
func restoreValue(p dumpPayload) (any, string) {
	switch parseValueType(p.Type) {
	case TypeString:
		return p.Str, ""
	case TypeList:
		l := NewList()
		l.PushBack(p.List...)
		return l, ""
	case TypeSet:
		m := make(map[string]struct{}, len(p.Set))
		for _, member := range p.Set {
			m[member] = struct{}{}
		}
		return m, ""
	case TypeHash:
		m := make(map[string]string, len(p.Hash))
		for k, v := range p.Hash {
			m[k] = v
		}
		return m, ""
	case TypeZSet:
		z := NewSortedSet()
		for member, score := range p.ZSet {
			z.Add(member, score)
		}
		return z, ""
	case TypeStream:
		if p.Stream == nil {
			return nil, "ERR Bad data format"
		}
		st := &Stream{
			Entries:      make([]StreamEntry, 0, len(p.Stream.Entries)),
			EntriesAdded: p.Stream.EntriesAdded,
		}
		for _, e := range p.Stream.Entries {
			id, valid := ParseStreamID(e.ID)
			if !valid {
				return nil, "ERR Bad data format"
			}
			st.Entries = append(st.Entries, StreamEntry{ID: id, Fields: append([]string(nil), e.Fields...)})
		}
		st.LastID, _ = ParseStreamID(p.Stream.LastID)
		st.MaxDeletedID, _ = ParseStreamID(p.Stream.MaxDeletedID)
		return st, ""
	}
	return nil, "ERR Bad data format"
}
