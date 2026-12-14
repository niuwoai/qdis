package redis

import "slices"

// indexedMap 保留原来的字典供点查和持久化，另存一份只引用成员名的紧凑顺序表。
// 两者归同一个值所有，MOVE/RENAME 随值转移，删除、覆盖或清库后一起释放。
// 字典只供读，修改必须经过 put/remove。调用者持有租户锁。
type indexedMap[V any] struct {
	dict      map[string]V
	names     []string
	positions map[string]int
}

// 小集合直接在固定上限内定位删除项，避免为几个字段再分配一张 map。
const (
	linearScanIndexLimit = 16
	scanIndexShrinkRatio = 4
)

// 仅在写入整个集合时建索引，包括 COPY、RESTORE、STORE 和快照加载。
func indexMap[V any](dict map[string]V) *indexedMap[V] {
	m := &indexedMap[V]{dict: dict, names: make([]string, 0, len(dict))}
	for name := range dict {
		m.names = append(m.names, name)
	}
	m.rebuildPositions()
	return m
}

func (m *indexedMap[V]) rebuildPositions() {
	m.positions = nil
	if len(m.names) > linearScanIndexLimit {
		m.positions = make(map[string]int, len(m.names))
		for i, name := range m.names {
			m.positions[name] = i
		}
	}
}

// position 仅查询已确认存在的成员。
func (m *indexedMap[V]) position(name string) int {
	if m.positions != nil {
		return m.positions[name]
	}
	return slices.Index(m.names, name)
}

func (m *indexedMap[V]) put(name string, value V) {
	if _, found := m.dict[name]; found {
		// Go map 更新可能替换键的 backing，复用索引中的名字以免常驻两份长字段。
		m.dict[m.names[m.position(name)]] = value
		return
	}
	m.insert(name, value)
}

func (m *indexedMap[V]) insert(name string, value V) {
	m.dict[name] = value
	m.names = append(m.names, name)
	if m.positions != nil {
		m.positions[name] = len(m.names) - 1
	} else if len(m.names) > linearScanIndexLimit {
		m.rebuildPositions()
	}
}

// remove 仅用于已确认存在的成员。与 db.order 相同，尾部填洞只能让存活项
// 向低下标移动，这是倒序游标能够覆盖所有持续存在成员的前提。
func (m *indexedMap[V]) remove(name string) {
	pos := m.position(name)
	delete(m.positions, name)
	delete(m.dict, name)
	last := len(m.names) - 1
	if pos != last {
		moved := m.names[last]
		m.names[pos] = moved
		if m.positions != nil {
			m.positions[moved] = pos
		}
	}
	m.names[last] = ""
	m.names = m.names[:last]
	// 缩容保序，保留增长余量，避免在阈值附近增删时反复重建。
	if last == 0 {
		m.names, m.positions = nil, nil
	} else if cap(m.names) > linearScanIndexLimit && last <= cap(m.names)/scanIndexShrinkRatio {
		m.names = slices.Clone(m.names)
		m.rebuildPositions()
	}
}

// 整值替换也可能保留一部分成员（例如 SUNIONSTORE s s other）。按原顺序
// 把交集移到前缀，后面才是新增成员。只在覆盖写路径执行，不为扫描分配副本。
func (m *indexedMap[V]) keepOrder(old *indexedMap[V]) {
	next := 0
	for _, name := range old.names {
		if _, ok := m.dict[name]; !ok {
			continue
		}
		pos := m.position(name)
		if pos != next {
			m.names[pos], m.names[next] = m.names[next], m.names[pos]
			if m.positions != nil {
				m.positions[m.names[pos]] = pos
				m.positions[m.names[next]] = next
			}
		}
		next++
	}
}

func (e *entry) keepScanOrder(old *entry) {
	if old == nil || old.valueType() != e.valueType() {
		return
	}
	switch e.valueType() {
	case TypeHash:
		e.hashIndex().keepOrder(old.hashIndex())
	case TypeSet:
		e.setIndex().keepOrder(old.setIndex())
	case TypeZSet:
		e.obj.(*SortedSet).keepOrder(&old.obj.(*SortedSet).indexedMap)
	}
}

type hashIndex = indexedMap[string]
type setIndex = indexedMap[struct{}]

func (e *entry) hashIndex() *hashIndex { return e.obj.(*hashIndex) }
func (e *entry) setIndex() *setIndex   { return e.obj.(*setIndex) }

// 调用方已经检查类型和配额。已有字段改值时保留原来的扫描位置。
func (db *RedisDB) putHashFieldUnsafe(key, field, value string) {
	if e := db.entries[key]; e != nil {
		e.hashIndex().put(field, value)
		return
	}
	db.setKeyTypeUnsafe(key, TypeHash).setObject(map[string]string{field: value})
}

// 外部传入的 map 仍是原有格式。在所有权移交给 entry 时创建独立索引。
func (e *entry) setObject(value any) {
	switch v := value.(type) {
	case map[string]string:
		e.obj = indexMap(v)
	case map[string]struct{}:
		e.obj = indexMap(v)
	default:
		e.obj = value
	}
}
