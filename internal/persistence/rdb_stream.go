package persistence

import (
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strconv"
	"time"
	"unicode/utf8"

	"qlite-redis/internal/redis"
)

const (
	jsonStringChunkBytes = 32 * 1024

	persistenceTypeString = "string"
	persistenceTypeHash   = "hash"
	persistenceTypeList   = "list"
	persistenceTypeSet    = "set"
	persistenceTypeZSet   = "zset"
	persistenceTypeStream = "stream"
)

var jsonASCIIEscape = func() [utf8.RuneSelf]string {
	var escapes [utf8.RuneSelf]string
	escapes['"'] = `\"`
	escapes['\\'] = `\\`
	escapes['\b'] = `\b`
	escapes['\f'] = `\f`
	escapes['\n'] = `\n`
	escapes['\r'] = `\r`
	escapes['\t'] = `\t`
	const hex = "0123456789abcdef"
	for value := byte(0); value < 0x20; value++ {
		if escapes[value] != "" {
			continue
		}
		encoded := [6]byte{'\\', 'u', '0', '0', hex[value>>4], hex[value&0x0f]}
		escapes[value] = string(encoded[:])
	}
	escapes['<'] = `\u003c`
	escapes['>'] = `\u003e`
	escapes['&'] = `\u0026`
	return escapes
}()

// tenantWriteSnapshot 与 RDBFormat 的 JSON 形态相同，但字符串值保留为
// entry.buf 的只读视图。后续的流式编码直接消费这些切片，不会再复制一份
// 大字符串 keyspace。
type tenantWriteSnapshot struct {
	instanceID       string
	password         string
	memoryLimitBytes int64
	qpsLimit         int
	tpsLimit         int
	maxmemoryPolicy  string
	storageMode      string
	databases        map[int]dbWriteSnapshot
}

type dbWriteSnapshot struct {
	stringKeys    map[string][]byte
	hashKeys      map[string]map[string]string
	listKeys      map[string][]string
	setKeys       map[string][]string
	sortedsetKeys map[string]map[string]float64
	streamKeys    map[string]StreamData
	ttl           map[string]int64
	expireAt      map[string]int64
}

func newDBWriteSnapshot() dbWriteSnapshot {
	return dbWriteSnapshot{
		stringKeys:    make(map[string][]byte),
		hashKeys:      make(map[string]map[string]string),
		listKeys:      make(map[string][]string),
		setKeys:       make(map[string][]string),
		sortedsetKeys: make(map[string]map[string]float64),
		streamKeys:    make(map[string]StreamData),
		ttl:           make(map[string]int64),
		expireAt:      make(map[string]int64),
	}
}

func (d dbWriteSnapshot) empty() bool {
	return len(d.stringKeys) == 0 &&
		len(d.hashKeys) == 0 &&
		len(d.listKeys) == 0 &&
		len(d.setKeys) == 0 &&
		len(d.sortedsetKeys) == 0 &&
		len(d.streamKeys) == 0
}

// collectTenantWriteSnapshot 在一个租户读锁内取得一致视图。可变集合会深拷贝，
// 大字符串仅保留不可变 buffer 视图，避免 2GB 数据再复制 2GB。
func (r *RDB) collectTenantWriteSnapshot(instanceID string) *tenantWriteSnapshot {
	return r.collectTenantWriteSnapshotWithBarrier(instanceID, nil)
}

// collectTenantWriteSnapshotWithBarrier 在采集前于该租户的 AOF 屏障内回调
// onBarrier。屏障必须覆盖整个采集过程：只盖住回调的话，「执行命令 + 追加
// AOF」的命令对可能在回调之后、租户读锁之前完成——效果进了快照，条目又被
// 分流，重放就会双重应用。onBarrier 为 nil 时不加屏障，行为与原函数一致。
func (r *RDB) collectTenantWriteSnapshotWithBarrier(instanceID string, onBarrier func(instanceID string)) *tenantWriteSnapshot {
	tenant, err := r.manager.GetTenant(instanceID)
	if err != nil {
		return nil
	}
	if onBarrier == nil {
		return collectLockedTenantSnapshot(tenant, instanceID)
	}
	var snapshot *tenantWriteSnapshot
	tenant.WithAOFBarrier(func() {
		onBarrier(instanceID)
		snapshot = collectLockedTenantSnapshot(tenant, instanceID)
	})
	return snapshot
}

func collectLockedTenantSnapshot(tenant *redis.TenantStore, instanceID string) *tenantWriteSnapshot {
	tenant.RLock()
	defer tenant.RUnlock()

	snapshot := &tenantWriteSnapshot{
		instanceID:       instanceID,
		password:         tenant.Password,
		memoryLimitBytes: tenant.MemoryLimitUnsafe(),
		qpsLimit:         tenant.QPSLimitUnsafe(),
		tpsLimit:         tenant.TPSLimitUnsafe(),
		maxmemoryPolicy:  tenant.EvictionPolicy().String(),
		storageMode:      string(tenant.StorageMode()),
		databases:        make(map[int]dbWriteSnapshot),
	}
	nowNano := time.Now().UnixNano()

	for dbIndex := 0; dbIndex < redis.NumDBs; dbIndex++ {
		dbData := newDBWriteSnapshot()
		db := tenant.GetDBForPersistence(dbIndex)
		db.VisitForPersistence(func(item redis.PersistenceEntry) {
			// 惰性过期的 key 可能尚未被后台回收。若只省略 TTL 而仍保存值，
			// Load 后它会复活成永久 key；快照必须直接跳过整个条目。
			if item.ExpireAtUnixNano != 0 && item.ExpireAtUnixNano <= nowNano {
				return
			}
			switch item.Type {
			case persistenceTypeString:
				dbData.stringKeys[item.Key] = item.StringBytes
			case persistenceTypeHash:
				value := make(map[string]string, len(item.Hash))
				for field, fieldValue := range item.Hash {
					value[field] = fieldValue
				}
				dbData.hashKeys[item.Key] = value
			case persistenceTypeList:
				dbData.listKeys[item.Key] = item.List.ToSlice()
			case persistenceTypeSet:
				members := make([]string, 0, len(item.Set))
				for member := range item.Set {
					members = append(members, member)
				}
				sort.Strings(members)
				dbData.setKeys[item.Key] = members
			case persistenceTypeZSet:
				dbData.sortedsetKeys[item.Key] = item.ZSet.ToMap()
			case persistenceTypeStream:
				dbData.streamKeys[item.Key] = streamToData(item.Stream)
			default:
				return
			}

			if item.ExpireAtUnixNano > nowNano {
				dbData.expireAt[item.Key] = item.ExpireAtUnixNano
				remaining := item.ExpireAtUnixNano - nowNano
				seconds := remaining / int64(time.Second)
				if remaining%int64(time.Second) != 0 {
					seconds++
				}
				if seconds <= 0 {
					seconds = 1
				}
				dbData.ttl[item.Key] = seconds
			}
		})
		if !dbData.empty() {
			snapshot.databases[dbIndex] = dbData
		}
	}
	return snapshot
}

// writeLegacyJSONSnapshot 保留 v1 JSON 编码器，供兼容性测试与旧格式迁移使用。
//
// 正常 Dump 从 v2 起写二进制记录流，见 rdb_binary.go。旧编码器仍按固定
// 大小分块转义，避免迁移工具重新生成 v1 文件时物化整份 JSON。
func (r *RDB) writeLegacyJSONSnapshot(out io.Writer) error {
	writer := &snapshotJSONWriter{out: out}
	writer.raw("{\n  \"version\": 1,\n  \"dumped_at\": ")
	writer.value(time.Now())
	writer.raw(",\n  \"tenants\": {")

	tenantIDs := r.manager.ListTenants()
	sort.Strings(tenantIDs)
	wroteTenant := false
	for _, instanceID := range tenantIDs {
		snapshot := r.collectTenantWriteSnapshot(instanceID)
		if snapshot == nil {
			continue
		}
		if wroteTenant {
			writer.raw(",")
		}
		writer.raw("\n    ")
		writer.quoted(snapshot.instanceID)
		writer.raw(": ")
		writer.tenant(snapshot, 4)
		wroteTenant = true
	}
	if wroteTenant {
		writer.raw("\n  ")
	}
	writer.raw("}\n}")
	if writer.err != nil {
		return fmt.Errorf("failed to encode RDB: %w", writer.err)
	}
	return nil
}

type snapshotJSONWriter struct {
	out io.Writer
	err error
}

func (w *snapshotJSONWriter) raw(value string) {
	if w.err != nil {
		return
	}
	_, w.err = io.WriteString(w.out, value)
}

func (w *snapshotJSONWriter) indent(spaces int) {
	for range spaces {
		w.raw(" ")
	}
}

func (w *snapshotJSONWriter) quoted(value string) {
	if w.err == nil {
		w.err = writeJSONStringChunks(w.out, value)
	}
}

func (w *snapshotJSONWriter) quotedBytes(value []byte) {
	if w.err == nil {
		w.err = writeJSONByteStringChunks(w.out, value)
	}
}

func (w *snapshotJSONWriter) value(value any) {
	if w.err != nil {
		return
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		w.err = err
		return
	}
	_, w.err = w.out.Write(encoded)
}

func (w *snapshotJSONWriter) tenant(snapshot *tenantWriteSnapshot, indent int) {
	w.raw("{\n")
	w.indent(indent + 2)
	w.raw("\"password\": ")
	w.quoted(snapshot.password)
	w.raw(",\n")
	w.indent(indent + 2)
	w.raw("\"memory_limit_bytes\": ")
	w.value(snapshot.memoryLimitBytes)
	w.raw(",\n")
	w.indent(indent + 2)
	w.raw("\"qps_limit\": ")
	w.value(snapshot.qpsLimit)
	w.raw(",\n")
	w.indent(indent + 2)
	w.raw("\"tps_limit\": ")
	w.value(snapshot.tpsLimit)
	if snapshot.maxmemoryPolicy != "" {
		w.raw(",\n")
		w.indent(indent + 2)
		w.raw("\"maxmemory_policy\": ")
		w.quoted(snapshot.maxmemoryPolicy)
	}
	if len(snapshot.databases) > 0 {
		w.raw(",\n")
		w.indent(indent + 2)
		w.raw("\"databases\": {")
		indexes := make([]int, 0, len(snapshot.databases))
		for index := range snapshot.databases {
			indexes = append(indexes, index)
		}
		sort.Ints(indexes)
		for position, index := range indexes {
			if position > 0 {
				w.raw(",")
			}
			w.raw("\n")
			w.indent(indent + 4)
			w.quoted(strconv.Itoa(index))
			w.raw(": ")
			w.database(snapshot.databases[index], indent+4)
		}
		w.raw("\n")
		w.indent(indent + 2)
		w.raw("}")
	}
	w.raw("\n")
	w.indent(indent)
	w.raw("}")
}

func (w *snapshotJSONWriter) database(data dbWriteSnapshot, indent int) {
	w.raw("{\n")
	w.indent(indent + 2)
	w.raw("\"stringKeys\": ")
	w.stringBytesMap(data.stringKeys, indent+2)
	w.raw(",\n")
	w.indent(indent + 2)
	w.raw("\"hashKeys\": ")
	w.hashMap(data.hashKeys, indent+2)
	w.raw(",\n")
	w.indent(indent + 2)
	w.raw("\"listKeys\": ")
	w.stringListMap(data.listKeys, indent+2)
	w.raw(",\n")
	w.indent(indent + 2)
	w.raw("\"setKeys\": ")
	w.stringListMap(data.setKeys, indent+2)
	w.raw(",\n")
	w.indent(indent + 2)
	w.raw("\"sortedsetKeys\": ")
	w.sortedSetMap(data.sortedsetKeys, indent+2)
	if len(data.streamKeys) > 0 {
		w.raw(",\n")
		w.indent(indent + 2)
		w.raw("\"streamKeys\": ")
		w.streamMap(data.streamKeys, indent+2)
	}
	w.raw(",\n")
	w.indent(indent + 2)
	w.raw("\"ttl\": ")
	w.int64Map(data.ttl, indent+2)
	w.raw("\n")
	w.indent(indent)
	w.raw("}")
}

func sortedMapKeys[V any](values map[string]V) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func (w *snapshotJSONWriter) mapObject(keys []string, indent int, writeValue func(string)) {
	if len(keys) == 0 {
		w.raw("{}")
		return
	}
	w.raw("{")
	for position, key := range keys {
		if position > 0 {
			w.raw(",")
		}
		w.raw("\n")
		w.indent(indent + 2)
		w.quoted(key)
		w.raw(": ")
		writeValue(key)
	}
	w.raw("\n")
	w.indent(indent)
	w.raw("}")
}

func (w *snapshotJSONWriter) stringBytesMap(values map[string][]byte, indent int) {
	w.mapObject(sortedMapKeys(values), indent, func(key string) {
		w.quotedBytes(values[key])
	})
}

func (w *snapshotJSONWriter) hashMap(values map[string]map[string]string, indent int) {
	w.mapObject(sortedMapKeys(values), indent, func(key string) {
		fields := values[key]
		w.mapObject(sortedMapKeys(fields), indent+2, func(field string) {
			w.quoted(fields[field])
		})
	})
}

func (w *snapshotJSONWriter) stringListMap(values map[string][]string, indent int) {
	w.mapObject(sortedMapKeys(values), indent, func(key string) {
		w.stringArray(values[key], indent+2)
	})
}

func (w *snapshotJSONWriter) sortedSetMap(values map[string]map[string]float64, indent int) {
	w.mapObject(sortedMapKeys(values), indent, func(key string) {
		members := values[key]
		w.mapObject(sortedMapKeys(members), indent+2, func(member string) {
			w.value(members[member])
		})
	})
}

func (w *snapshotJSONWriter) int64Map(values map[string]int64, indent int) {
	w.mapObject(sortedMapKeys(values), indent, func(key string) {
		w.value(values[key])
	})
}

func (w *snapshotJSONWriter) stringArray(values []string, indent int) {
	if len(values) == 0 {
		w.raw("[]")
		return
	}
	w.raw("[")
	for position, value := range values {
		if position > 0 {
			w.raw(",")
		}
		w.raw("\n")
		w.indent(indent + 2)
		w.quoted(value)
	}
	w.raw("\n")
	w.indent(indent)
	w.raw("]")
}

func (w *snapshotJSONWriter) streamMap(values map[string]StreamData, indent int) {
	w.mapObject(sortedMapKeys(values), indent, func(key string) {
		w.stream(values[key], indent+2)
	})
}

func (w *snapshotJSONWriter) stream(stream StreamData, indent int) {
	w.raw("{\n")
	w.indent(indent + 2)
	w.raw("\"entries\": ")
	w.streamEntries(stream.Entries, indent+2)
	if stream.LastID != "" {
		w.raw(",\n")
		w.indent(indent + 2)
		w.raw("\"lastId\": ")
		w.quoted(stream.LastID)
	}
	if stream.MaxDeletedID != "" {
		w.raw(",\n")
		w.indent(indent + 2)
		w.raw("\"maxDeletedId\": ")
		w.quoted(stream.MaxDeletedID)
	}
	if stream.EntriesAdded != 0 {
		w.raw(",\n")
		w.indent(indent + 2)
		w.raw("\"entriesAdded\": ")
		w.value(stream.EntriesAdded)
	}
	if len(stream.Groups) > 0 {
		w.raw(",\n")
		w.indent(indent + 2)
		w.raw("\"groups\": ")
		w.streamGroups(stream.Groups, indent+2)
	}
	w.raw("\n")
	w.indent(indent)
	w.raw("}")
}

func (w *snapshotJSONWriter) streamEntries(entries []StreamEntryData, indent int) {
	if len(entries) == 0 {
		w.raw("[]")
		return
	}
	w.raw("[")
	for position, entry := range entries {
		if position > 0 {
			w.raw(",")
		}
		w.raw("\n")
		w.indent(indent + 2)
		w.raw("{\n")
		w.indent(indent + 4)
		w.raw("\"id\": ")
		w.quoted(entry.ID)
		w.raw(",\n")
		w.indent(indent + 4)
		w.raw("\"fields\": ")
		w.stringArray(entry.Fields, indent+4)
		w.raw("\n")
		w.indent(indent + 2)
		w.raw("}")
	}
	w.raw("\n")
	w.indent(indent)
	w.raw("]")
}

func (w *snapshotJSONWriter) streamGroups(groups []StreamGroupData, indent int) {
	if len(groups) == 0 {
		w.raw("[]")
		return
	}
	w.raw("[")
	for position, group := range groups {
		if position > 0 {
			w.raw(",")
		}
		w.raw("\n")
		w.indent(indent + 2)
		w.streamGroup(group, indent+2)
	}
	w.raw("\n")
	w.indent(indent)
	w.raw("]")
}

func (w *snapshotJSONWriter) streamGroup(group StreamGroupData, indent int) {
	w.raw("{\n")
	w.indent(indent + 2)
	w.raw("\"name\": ")
	w.quoted(group.Name)
	w.raw(",\n")
	w.indent(indent + 2)
	w.raw("\"lastDelivered\": ")
	w.quoted(group.LastDelivered)
	w.raw(",\n")
	w.indent(indent + 2)
	w.raw("\"entriesRead\": ")
	w.value(group.EntriesRead)
	if group.EntriesReadValid {
		w.raw(",\n")
		w.indent(indent + 2)
		w.raw("\"entriesReadValid\": true")
	}
	if len(group.Pending) > 0 {
		w.raw(",\n")
		w.indent(indent + 2)
		w.raw("\"pending\": ")
		w.streamPending(group.Pending, indent+2)
	}
	if len(group.Consumers) > 0 {
		w.raw(",\n")
		w.indent(indent + 2)
		w.raw("\"consumers\": ")
		w.streamConsumers(group.Consumers, indent+2)
	}
	w.raw("\n")
	w.indent(indent)
	w.raw("}")
}

func (w *snapshotJSONWriter) streamPending(entries []StreamPendingData, indent int) {
	w.raw("[")
	for position, entry := range entries {
		if position > 0 {
			w.raw(",")
		}
		w.raw("\n")
		w.indent(indent + 2)
		w.raw("{\n")
		w.indent(indent + 4)
		w.raw("\"id\": ")
		w.quoted(entry.ID)
		w.raw(",\n")
		w.indent(indent + 4)
		w.raw("\"consumer\": ")
		w.quoted(entry.Consumer)
		w.raw(",\n")
		w.indent(indent + 4)
		w.raw("\"deliveryTime\": ")
		w.value(entry.DeliveryTime)
		w.raw(",\n")
		w.indent(indent + 4)
		w.raw("\"deliveryCount\": ")
		w.value(entry.DeliveryCount)
		w.raw("\n")
		w.indent(indent + 2)
		w.raw("}")
	}
	w.raw("\n")
	w.indent(indent)
	w.raw("]")
}

func (w *snapshotJSONWriter) streamConsumers(entries []StreamConsumerData, indent int) {
	w.raw("[")
	for position, entry := range entries {
		if position > 0 {
			w.raw(",")
		}
		w.raw("\n")
		w.indent(indent + 2)
		w.raw("{\n")
		w.indent(indent + 4)
		w.raw("\"name\": ")
		w.quoted(entry.Name)
		w.raw(",\n")
		w.indent(indent + 4)
		w.raw("\"seenTime\": ")
		w.value(entry.SeenTime)
		w.raw(",\n")
		w.indent(indent + 4)
		w.raw("\"activeTime\": ")
		w.value(entry.ActiveTime)
		w.raw("\n")
		w.indent(indent + 2)
		w.raw("}")
	}
	w.raw("\n")
	w.indent(indent)
	w.raw("]")
}

// writeJSONStringChunks 与 encoding/json 的默认字符串编码保持一致，但按
// 固定小块直接转义到输出，不为每个 value 生成临时 JSON buffer。块边界若落在
// UTF-8 continuation byte 上会向后延伸，避免把一个合法 rune 拆成两个替换符。
func writeJSONStringChunks(out io.Writer, value string) error {
	if _, err := io.WriteString(out, "\""); err != nil {
		return err
	}
	for start := 0; start < len(value); {
		end := start + jsonStringChunkBytes
		if end > len(value) {
			end = len(value)
		}
		for end < len(value) && value[end]&0xc0 == 0x80 {
			end++
		}
		if err := writeEscapedString(out, value[start:end]); err != nil {
			return err
		}
		start = end
	}
	_, err := io.WriteString(out, "\"")
	return err
}

func writeJSONByteStringChunks(out io.Writer, value []byte) error {
	if _, err := io.WriteString(out, "\""); err != nil {
		return err
	}
	for start := 0; start < len(value); {
		end := start + jsonStringChunkBytes
		if end > len(value) {
			end = len(value)
		}
		for end < len(value) && value[end]&0xc0 == 0x80 {
			end++
		}
		if err := writeEscapedBytes(out, value[start:end]); err != nil {
			return err
		}
		start = end
	}
	_, err := io.WriteString(out, "\"")
	return err
}

func writeEscapedString(out io.Writer, value string) error {
	start := 0
	for index := 0; index < len(value); {
		current := value[index]
		if current < utf8.RuneSelf {
			escape := jsonASCIIEscape[current]
			if escape == "" {
				index++
				continue
			}
			if err := writeStringSpan(out, value, start, index); err != nil {
				return err
			}
			if _, err := io.WriteString(out, escape); err != nil {
				return err
			}
			index++
			start = index
			continue
		}

		r, size := utf8.DecodeRuneInString(value[index:])
		if r == utf8.RuneError && size == 1 {
			if err := writeStringSpan(out, value, start, index); err != nil {
				return err
			}
			if _, err := io.WriteString(out, `\ufffd`); err != nil {
				return err
			}
			index++
			start = index
			continue
		}
		if r == '\u2028' || r == '\u2029' {
			if err := writeStringSpan(out, value, start, index); err != nil {
				return err
			}
			escape := `\u2028`
			if r == '\u2029' {
				escape = `\u2029`
			}
			if _, err := io.WriteString(out, escape); err != nil {
				return err
			}
			index += size
			start = index
			continue
		}
		index += size
	}
	return writeStringSpan(out, value, start, len(value))
}

func writeEscapedBytes(out io.Writer, value []byte) error {
	start := 0
	for index := 0; index < len(value); {
		current := value[index]
		if current < utf8.RuneSelf {
			escape := jsonASCIIEscape[current]
			if escape == "" {
				index++
				continue
			}
			if err := writeByteSpan(out, value, start, index); err != nil {
				return err
			}
			if _, err := io.WriteString(out, escape); err != nil {
				return err
			}
			index++
			start = index
			continue
		}

		r, size := utf8.DecodeRune(value[index:])
		if r == utf8.RuneError && size == 1 {
			if err := writeByteSpan(out, value, start, index); err != nil {
				return err
			}
			if _, err := io.WriteString(out, `\ufffd`); err != nil {
				return err
			}
			index++
			start = index
			continue
		}
		if r == '\u2028' || r == '\u2029' {
			if err := writeByteSpan(out, value, start, index); err != nil {
				return err
			}
			escape := `\u2028`
			if r == '\u2029' {
				escape = `\u2029`
			}
			if _, err := io.WriteString(out, escape); err != nil {
				return err
			}
			index += size
			start = index
			continue
		}
		index += size
	}
	return writeByteSpan(out, value, start, len(value))
}

func writeStringSpan(out io.Writer, value string, start, end int) error {
	if start == end {
		return nil
	}
	_, err := io.WriteString(out, value[start:end])
	return err
}

func writeByteSpan(out io.Writer, value []byte, start, end int) error {
	if start == end {
		return nil
	}
	_, err := out.Write(value[start:end])
	return err
}
