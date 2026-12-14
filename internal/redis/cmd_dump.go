package redis

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"hash/crc64"
	"math"
	"sort"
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
	dumpLegacyVersion = 1
	dumpVersion       = 2
	errMsgDumpFormat  = "ERR Bad data format"
	// dumpFooterLen 是版本号加校验和的长度
	dumpFooterLen = 2 + 8
)

var dumpCRCTable = crc64.MakeTable(crc64.ECMA)

// dumpPayload 在内存中保存原始字节串。v1 为普通 JSON，v2 为所有用户字节串
// （包括 map 的键）使用 Base64，并用 IEEE 754 位模式无损保存浮点分值。
type dumpPayload struct {
	Type   string             `json:"t"`
	Str    string             `json:"s,omitempty"`
	List   []string           `json:"l,omitempty"`
	Set    []string           `json:"e,omitempty"`
	Hash   map[string]string  `json:"h,omitempty"`
	ZSet   map[string]float64 `json:"z,omitempty"`
	Scores map[string]uint64  `json:"b,omitempty"`
	Stream *dumpStream        `json:"x,omitempty"`
}

type dumpStream struct {
	Entries      []dumpStreamEntry `json:"n"`
	LastID       string            `json:"i,omitempty"`
	MaxDeletedID string            `json:"d,omitempty"`
	EntriesAdded uint64            `json:"a,omitempty"`
	Groups       []dumpGroup       `json:"g,omitempty"`
}

// 组名、消费者名由 encoding/json 对 []byte 自动做 Base64 编解码。
// 每条 PEL 只存一次，恢复时按归属重建消费者的反向索引。
type dumpGroup struct {
	Name             []byte         `json:"n"`
	LastDelivered    string         `json:"l"`
	EntriesRead      int64          `json:"r"`
	EntriesReadValid bool           `json:"v"`
	Consumers        []dumpConsumer `json:"c"`
	Pending          []dumpPending  `json:"p"`
}

type dumpConsumer struct {
	Name       []byte `json:"n"`
	SeenTime   int64  `json:"s"`
	ActiveTime int64  `json:"a"`
}

type dumpPending struct {
	ID            string `json:"i"`
	Consumer      []byte `json:"c"`
	DeliveryTime  int64  `json:"t"`
	DeliveryCount int64  `json:"d"`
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
		var ok bool
		p.Str, ok = db.stringVal(key)
		if !ok {
			return p, false
		}
	case TypeList:
		p.List = e.obj.(*List).ToSlice()
	case TypeSet:
		m := e.setIndex().dict
		p.Set = make([]string, 0, len(m))
		for member := range m {
			p.Set = append(p.Set, member)
		}
		sort.Strings(p.Set)
	case TypeHash:
		p.Hash = e.hashIndex().dict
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
				Fields: se.Fields,
			})
		}
		for _, name := range st.SortedGroupNames() {
			g := st.Groups[name]
			group := dumpGroup{
				Name: []byte(name), LastDelivered: g.LastDelivered.String(),
				EntriesRead: g.EntriesRead, EntriesReadValid: g.EntriesReadValid,
			}
			for _, consumerName := range g.SortedConsumerNames() {
				c := g.Consumers[consumerName]
				group.Consumers = append(group.Consumers, dumpConsumer{
					Name: []byte(consumerName), SeenTime: c.SeenTime, ActiveTime: c.ActiveTime,
				})
			}
			for _, pending := range g.SortedPending() {
				group.Pending = append(group.Pending, dumpPending{
					ID: pending.ID.String(), Consumer: []byte(pending.Consumer),
					DeliveryTime: pending.DeliveryTime, DeliveryCount: pending.DeliveryCount,
				})
			}
			ds.Groups = append(ds.Groups, group)
		}
		p.Stream = ds
	default:
		return p, false
	}
	return p, true
}

// 编解码共用同一份用户字段清单，不修改可能仍与原对象共享的容器。
func (p dumpPayload) mapBytes(convert func(string) string) dumpPayload {
	mapSlice := func(values []string) []string {
		out := make([]string, len(values))
		for i, value := range values {
			out[i] = convert(value)
		}
		return out
	}
	p.Str = convert(p.Str)
	p.List, p.Set = mapSlice(p.List), mapSlice(p.Set)
	if p.Hash != nil {
		hash := make(map[string]string, len(p.Hash))
		for field, value := range p.Hash {
			hash[convert(field)] = convert(value)
		}
		p.Hash = hash
	}
	if p.Stream != nil {
		stream := *p.Stream
		stream.Entries = make([]dumpStreamEntry, len(p.Stream.Entries))
		for i, e := range p.Stream.Entries {
			stream.Entries[i] = dumpStreamEntry{ID: e.ID, Fields: mapSlice(e.Fields)}
		}
		p.Stream = &stream
	}
	return p
}

// encodeDump 拼出完整载荷（含版本号与校验和）。
func encodeDump(p dumpPayload) ([]byte, error) {
	encode := func(s string) string { return base64.StdEncoding.EncodeToString(exactBytes(s)) }
	p = p.mapBytes(encode)
	if p.ZSet != nil {
		p.Scores = make(map[string]uint64, len(p.ZSet))
		for member, score := range p.ZSet {
			p.Scores[encode(member)] = math.Float64bits(score)
		}
		p.ZSet = nil
	}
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
	if ver != dumpVersion && ver != dumpLegacyVersion {
		return p, false
	}
	if err := json.Unmarshal(bodyAndVer[:len(bodyAndVer)-2], &p); err != nil {
		return p, false
	}
	if ver == dumpLegacyVersion {
		return p, p.Scores == nil && (p.Stream == nil || p.Stream.Groups == nil)
	}
	if p.ZSet != nil {
		return p, false
	}
	valid := true
	encoding := base64.StdEncoding.Strict()
	decode := func(s string) string {
		b, err := encoding.DecodeString(s)
		if err != nil || encoding.EncodedLen(len(b)) != len(s) {
			valid = false
		}
		return string(b)
	}
	p = p.mapBytes(decode)
	if p.Scores != nil {
		p.ZSet = make(map[string]float64, len(p.Scores))
		for member, bits := range p.Scores {
			p.ZSet[decode(member)] = math.Float64frombits(bits)
		}
		p.Scores = nil
	}
	return p, valid
}

// cmdDump 处理 DUMP key
func (s *Server) cmdDump(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError(errWrongArgs("DUMP"))
		return
	}
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	if db.tenant.writeStorageError(conn) {
		return
	}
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
		if db.tenant.writeStorageError(conn) {
			return
		}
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

	replace, absTTL, hasMetadata := false, false, false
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
			if hasMetadata || i+1 >= len(args) {
				conn.WriteError(errMsgSyntax)
				return
			}
			hasMetadata = true
			n, e := strconv.ParseInt(args[i+1], 10, 64)
			if e != nil || n < 0 || (equalsIgnoreCase(args[i], "FREQ") && n > math.MaxUint8) {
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

	// 在局部对象中完成类型、字段和消费组关联校验，失败时不碰目标与淘汰队列。
	obj, errMsg := restoreValue(p)
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}
	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	if tenant.writeStorageError(conn) {
		return
	}
	if !replace && db.entries[key] != nil && !db.keyExpiredNowUnsafe(key) {
		conn.WriteError("BUSYKEY Target key name already exists.")
		return
	}
	var expireAt int64
	if ttlMs > 0 {
		if !absTTL {
			expireAt = tenant.commandTime().Truncate(time.Millisecond).UnixNano()
		}
		if ttlMs > (math.MaxInt64-expireAt)/int64(time.Millisecond) {
			conn.WriteError("ERR Invalid TTL value, out of range")
			return
		}
		expireAt += ttlMs * int64(time.Millisecond)
	}
	if db.replaceValueUnsafe(conn, key, parseValueType(p.Type), obj, expireAt, nil) {
		recordEffect(conn, "RESTORE", []string{key, strconv.FormatInt(expireAt/int64(time.Millisecond), 10), args[2], "REPLACE", "ABSTTL"})
		conn.WriteString("OK")
	}
}

// restoreValue 把载荷还原成内部容器。
func restoreValue(p dumpPayload) (any, string) {
	typ := parseValueType(p.Type)
	if (typ != TypeString && p.Str != "") ||
		(typ == TypeList) != (len(p.List) != 0) ||
		(typ == TypeSet) != (len(p.Set) != 0) ||
		(typ == TypeHash) != (len(p.Hash) != 0) ||
		(typ == TypeZSet) != (len(p.ZSet) != 0) ||
		(typ == TypeStream) != (p.Stream != nil) {
		return nil, errMsgDumpFormat
	}
	switch typ {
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
		if len(m) != len(p.Set) {
			return nil, errMsgDumpFormat
		}
		return m, ""
	case TypeHash:
		return p.Hash, ""
	case TypeZSet:
		z := NewSortedSet()
		for member, score := range p.ZSet {
			if math.IsNaN(score) {
				return nil, errMsgDumpFormat
			}
			z.Add(member, score)
		}
		return z, ""
	case TypeStream:
		return restoreDumpStream(p.Stream)
	}
	return nil, errMsgDumpFormat
}

func restoreDumpStream(src *dumpStream) (*Stream, string) {
	last, lastOK := ParseStreamID(src.LastID)
	deleted, deletedOK := ParseStreamID(src.MaxDeletedID)
	if !lastOK || !deletedOK || last.Less(deleted) {
		return nil, errMsgDumpFormat
	}
	st := &Stream{
		Entries: make([]StreamEntry, 0, len(src.Entries)),
		LastID:  last, MaxDeletedID: deleted, EntriesAdded: src.EntriesAdded,
	}
	var prev StreamID
	for _, e := range src.Entries {
		id, valid := ParseStreamID(e.ID)
		if !valid || !prev.Less(id) || last.Less(id) || len(e.Fields) == 0 || len(e.Fields)%2 != 0 {
			return nil, errMsgDumpFormat
		}
		st.Entries = append(st.Entries, StreamEntry{ID: id, Fields: e.Fields})
		prev = id
	}
	if len(src.Groups) != 0 {
		st.Groups = make(map[string]*StreamGroup, len(src.Groups))
	}
	for _, group := range src.Groups {
		name := string(group.Name)
		cursor, valid := ParseStreamID(group.LastDelivered)
		if !valid || st.Groups[name] != nil {
			return nil, errMsgDumpFormat
		}
		g := &StreamGroup{
			Name: name, LastDelivered: cursor,
			EntriesRead: group.EntriesRead, EntriesReadValid: group.EntriesReadValid,
			Pending:   make(map[StreamID]*StreamPending, len(group.Pending)),
			Consumers: make(map[string]*StreamConsumer, len(group.Consumers)),
		}
		for _, consumer := range group.Consumers {
			owner := string(consumer.Name)
			if g.Consumers[owner] != nil {
				return nil, errMsgDumpFormat
			}
			g.Consumers[owner] = &StreamConsumer{
				Name: owner, SeenTime: consumer.SeenTime, ActiveTime: consumer.ActiveTime,
				Pending: make(map[StreamID]struct{}),
			}
		}
		// XDEL/裁剪后仍可有待确认记录，不要求条目仍在流中。
		for _, p := range group.Pending {
			id, valid := ParseStreamID(p.ID)
			c := g.Consumers[string(p.Consumer)]
			if !valid || id.IsZero() || c == nil || g.Pending[id] != nil || p.DeliveryCount < 0 {
				return nil, errMsgDumpFormat
			}
			g.Pending[id] = &StreamPending{
				ID: id, Consumer: c.Name, DeliveryTime: p.DeliveryTime, DeliveryCount: p.DeliveryCount,
			}
			c.Pending[id] = struct{}{}
		}
		st.Groups[name] = g
	}
	return st, ""
}
