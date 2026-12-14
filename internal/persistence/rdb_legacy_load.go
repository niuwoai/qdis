package persistence

import (
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"time"
	"unsafe"

	"qlite-redis/internal/redis"
)

const (
	legacyDefaultMemoryLimit = 64 << 20
	legacyDefaultQPSLimit    = 500
	legacyDefaultTPSLimit    = 100
)

// decodeLegacyJSONRDB 兼容 v1 JSON 快照，并用 Decoder.Token 逐层、逐 key
// 恢复。不能直接 Decoder.Decode(&RDBFormat{})：Decoder 在 Decode 一个顶层
// JSON value 前会先把整棵对象读进内部 buffer，2GB 快照仍会多占近 2GB。
//
// v1 的字符串已经受 JSON UTF-8 规则约束，无法还原历史上被替换的无效字节；
// 但这条兼容路径不会再额外复制整份文件或整张按类型分表。成功 Dump 成 v2
// 后，后续读写都走原始字节安全的二进制记录流。
func decodeLegacyJSONRDB(in io.Reader, manager *redis.TenantManager) (decodedRDB, error) {
	decoder := json.NewDecoder(in)
	if err := expectJSONDelimiter(decoder, '{', "RDB root"); err != nil {
		return decodedRDB{}, err
	}

	result := decodedRDB{version: 1}
	seenTenants := make(map[string]struct{})
	for decoder.More() {
		field, err := nextJSONField(decoder)
		if err != nil {
			return decodedRDB{}, err
		}
		switch field {
		case "version":
			if err := decoder.Decode(&result.version); err != nil {
				return decodedRDB{}, fmt.Errorf("legacy RDB version: %w", err)
			}
		case "tenants":
			tenants, err := decodeLegacyTenants(decoder, seenTenants, manager)
			if err != nil {
				return decodedRDB{}, err
			}
			result.tenants = append(result.tenants, tenants...)
		default:
			if err := skipJSONValue(decoder); err != nil {
				return decodedRDB{}, fmt.Errorf("legacy RDB field %q: %w", field, err)
			}
		}
	}
	if err := expectJSONDelimiter(decoder, '}', "RDB root"); err != nil {
		return decodedRDB{}, err
	}
	if token, err := decoder.Token(); err == nil {
		return decodedRDB{}, fmt.Errorf("legacy JSON RDB contains trailing token %v", token)
	} else if err != io.EOF {
		return decodedRDB{}, fmt.Errorf("legacy JSON RDB trailing data: %w", err)
	}
	return result, nil
}

func decodeLegacyTenants(
	decoder *json.Decoder,
	seen map[string]struct{},
	manager *redis.TenantManager,
) ([]*redis.TenantStore, error) {
	present, err := beginJSONObject(decoder, "tenants")
	if err != nil || !present {
		return nil, err
	}
	var tenants []*redis.TenantStore
	for decoder.More() {
		instanceID, err := nextJSONField(decoder)
		if err != nil {
			return nil, err
		}
		if _, duplicate := seen[instanceID]; duplicate {
			return nil, fmt.Errorf("legacy RDB repeats tenant %q", instanceID)
		}
		seen[instanceID] = struct{}{}
		tenant, err := decodeLegacyTenant(decoder, instanceID, manager)
		if err != nil {
			return nil, fmt.Errorf("legacy tenant %q: %w", instanceID, err)
		}
		tenants = append(tenants, tenant)
	}
	if err := expectJSONDelimiter(decoder, '}', "tenants"); err != nil {
		return nil, err
	}
	return tenants, nil
}

func decodeLegacyTenant(decoder *json.Decoder, instanceID string, manager *redis.TenantManager) (*redis.TenantStore, error) {
	present, err := beginJSONObject(decoder, "tenant")
	if err != nil {
		return nil, err
	}
	if !present {
		return nil, fmt.Errorf("tenant data is null")
	}

	tenant := manager.NewTenantForPersistence(
		instanceID,
		"",
		legacyDefaultMemoryLimit,
		legacyDefaultQPSLimit,
		legacyDefaultTPSLimit,
	)
	legacyDBInitialized := false
	hasDatabases := false
	for decoder.More() {
		field, err := nextJSONField(decoder)
		if err != nil {
			return nil, err
		}
		switch field {
		case "password":
			var password string
			if err := decoder.Decode(&password); err != nil {
				return nil, err
			}
			tenant.Password = password
		case "memory_limit_bytes":
			var limit int64
			if err := decoder.Decode(&limit); err != nil {
				return nil, err
			}
			if limit <= 0 {
				limit = legacyDefaultMemoryLimit
			}
			tenant.SetMemoryLimit(limit)
		case "qps_limit":
			var limit int
			if err := decoder.Decode(&limit); err != nil {
				return nil, err
			}
			if limit <= 0 {
				limit = legacyDefaultQPSLimit
			}
			tenant.SetQPSLimit(limit)
		case "tps_limit":
			var limit int
			if err := decoder.Decode(&limit); err != nil {
				return nil, err
			}
			if limit <= 0 {
				limit = legacyDefaultTPSLimit
			}
			tenant.SetTPSLimit(limit)
		case "maxmemory_policy":
			var policyName string
			if err := decoder.Decode(&policyName); err != nil {
				return nil, err
			}
			if policy, ok := redis.ParseEvictionPolicy(policyName); ok {
				tenant.SetEvictionPolicy(policy)
			}
		case "databases":
			count, err := decodeLegacyDatabases(decoder, tenant, legacyDBInitialized)
			if err != nil {
				return nil, err
			}
			if count > 0 {
				hasDatabases = true
			}
		case "stringKeys", "hashKeys", "listKeys", "setKeys", "sortedsetKeys", "ttl":
			if hasDatabases {
				if err := skipJSONValue(decoder); err != nil {
					return nil, err
				}
				continue
			}
			db := tenant.GetDBForPersistence(0)
			tenant.Lock()
			if !legacyDBInitialized {
				if err := db.ResetForPersistence(0); err != nil {
					tenant.Unlock()
					return nil, fmt.Errorf("initialize legacy database: %w", err)
				}
				legacyDBInitialized = true
			}
			err := decodeLegacyDBField(decoder, db, field, time.Now())
			tenant.Unlock()
			if err != nil {
				return nil, err
			}
		default:
			if err := skipJSONValue(decoder); err != nil {
				return nil, err
			}
		}
	}
	if err := expectJSONDelimiter(decoder, '}', "tenant"); err != nil {
		return nil, err
	}
	return tenant, nil
}

// decodeLegacyDatabases 返回实际出现的 DB 数。旧格式可能带一个空的
// databases:{} 并同时使用 tenant 顶层的 db0 字段；此时仍按旧字段恢复。
func decodeLegacyDatabases(
	decoder *json.Decoder,
	tenant *redis.TenantStore,
	discardLegacyDB bool,
) (int, error) {
	present, err := beginJSONObject(decoder, "databases")
	if err != nil || !present {
		return 0, err
	}
	databaseCount := 0
	if decoder.More() && discardLegacyDB {
		tenant.Flush()
	}
	seen := make(map[int]struct{})
	for decoder.More() {
		rawIndex, err := nextJSONField(decoder)
		if err != nil {
			return 0, err
		}
		databaseIndex, err := strconv.Atoi(rawIndex)
		if err != nil || databaseIndex < 0 || databaseIndex >= redis.NumDBs {
			if err := skipJSONValue(decoder); err != nil {
				return 0, err
			}
			continue
		}
		if _, duplicate := seen[databaseIndex]; duplicate {
			return 0, fmt.Errorf("duplicate database %d", databaseIndex)
		}
		seen[databaseIndex] = struct{}{}
		tenant.Lock()
		err = decodeLegacyDatabase(
			decoder,
			tenant.GetDBForPersistence(databaseIndex),
			time.Now(),
		)
		tenant.Unlock()
		if err != nil {
			return 0, fmt.Errorf("database %d: %w", databaseIndex, err)
		}
		databaseCount++
	}
	if err := expectJSONDelimiter(decoder, '}', "databases"); err != nil {
		return 0, err
	}
	return databaseCount, nil
}

func decodeLegacyDatabase(
	decoder *json.Decoder,
	db *redis.RedisDB,
	loadNow time.Time,
) error {
	present, err := beginJSONObject(decoder, "database")
	if err != nil {
		return err
	}
	if !present {
		return nil
	}
	if err := db.ResetForPersistence(0); err != nil {
		return fmt.Errorf("initialize legacy database: %w", err)
	}
	for decoder.More() {
		field, err := nextJSONField(decoder)
		if err != nil {
			return err
		}
		if err := decodeLegacyDBField(decoder, db, field, loadNow); err != nil {
			return fmt.Errorf("%s: %w", field, err)
		}
	}
	return expectJSONDelimiter(decoder, '}', "database")
}

func decodeLegacyDBField(
	decoder *json.Decoder,
	db *redis.RedisDB,
	field string,
	loadNow time.Time,
) error {
	switch field {
	case "stringKeys":
		return decodeLegacyStringKeys(decoder, db)
	case "hashKeys":
		return decodeLegacyHashKeys(decoder, db)
	case "listKeys":
		return decodeLegacyListKeys(decoder, db)
	case "setKeys":
		return decodeLegacySetKeys(decoder, db)
	case "sortedsetKeys":
		return decodeLegacySortedSetKeys(decoder, db)
	case "streamKeys":
		return decodeLegacyStreamKeys(decoder, db)
	case "ttl":
		return decodeLegacyTTL(decoder, db, loadNow)
	default:
		return skipJSONValue(decoder)
	}
}

func decodeLegacyStringKeys(decoder *json.Decoder, db *redis.RedisDB) error {
	present, err := beginJSONObject(decoder, "string keys")
	if err != nil || !present {
		return err
	}
	for decoder.More() {
		key, err := nextJSONField(decoder)
		if err != nil {
			return err
		}
		var value string
		if err := decoder.Decode(&value); err != nil {
			return err
		}
		if !db.LoadEntryForPersistence(redis.PersistenceEntry{
			Key:         key,
			Type:        persistenceTypeString,
			StringBytes: borrowedStringBytes(value),
		}) {
			return fmt.Errorf("duplicate or invalid string key %q", key)
		}
	}
	return expectJSONDelimiter(decoder, '}', "string keys")
}

func decodeLegacyHashKeys(decoder *json.Decoder, db *redis.RedisDB) error {
	present, err := beginJSONObject(decoder, "hash keys")
	if err != nil || !present {
		return err
	}
	for decoder.More() {
		key, err := nextJSONField(decoder)
		if err != nil {
			return err
		}
		values, err := decodeLegacyStringMap(decoder, "hash")
		if err != nil {
			return err
		}
		if !db.LoadEntryForPersistence(redis.PersistenceEntry{
			Key:  key,
			Type: persistenceTypeHash,
			Hash: values,
		}) {
			return fmt.Errorf("duplicate or invalid hash key %q", key)
		}
	}
	return expectJSONDelimiter(decoder, '}', "hash keys")
}

func decodeLegacyListKeys(decoder *json.Decoder, db *redis.RedisDB) error {
	present, err := beginJSONObject(decoder, "list keys")
	if err != nil || !present {
		return err
	}
	for decoder.More() {
		key, err := nextJSONField(decoder)
		if err != nil {
			return err
		}
		list, err := decodeLegacyStringList(decoder, "list")
		if err != nil {
			return err
		}
		if !db.LoadEntryForPersistence(redis.PersistenceEntry{
			Key:  key,
			Type: persistenceTypeList,
			List: list,
		}) {
			return fmt.Errorf("duplicate or invalid list key %q", key)
		}
	}
	return expectJSONDelimiter(decoder, '}', "list keys")
}

func decodeLegacySetKeys(decoder *json.Decoder, db *redis.RedisDB) error {
	present, err := beginJSONObject(decoder, "set keys")
	if err != nil || !present {
		return err
	}
	for decoder.More() {
		key, err := nextJSONField(decoder)
		if err != nil {
			return err
		}
		members, err := decodeLegacyStringSet(decoder)
		if err != nil {
			return err
		}
		if !db.LoadEntryForPersistence(redis.PersistenceEntry{
			Key:  key,
			Type: persistenceTypeSet,
			Set:  members,
		}) {
			return fmt.Errorf("duplicate or invalid set key %q", key)
		}
	}
	return expectJSONDelimiter(decoder, '}', "set keys")
}

func decodeLegacySortedSetKeys(decoder *json.Decoder, db *redis.RedisDB) error {
	present, err := beginJSONObject(decoder, "sorted-set keys")
	if err != nil || !present {
		return err
	}
	for decoder.More() {
		key, err := nextJSONField(decoder)
		if err != nil {
			return err
		}
		sortedSet, err := decodeLegacySortedSet(decoder)
		if err != nil {
			return err
		}
		if !db.LoadEntryForPersistence(redis.PersistenceEntry{
			Key:  key,
			Type: persistenceTypeZSet,
			ZSet: sortedSet,
		}) {
			return fmt.Errorf("duplicate or invalid sorted-set key %q", key)
		}
	}
	return expectJSONDelimiter(decoder, '}', "sorted-set keys")
}

func decodeLegacyStreamKeys(decoder *json.Decoder, db *redis.RedisDB) error {
	present, err := beginJSONObject(decoder, "stream keys")
	if err != nil || !present {
		return err
	}
	for decoder.More() {
		key, err := nextJSONField(decoder)
		if err != nil {
			return err
		}
		var streamData StreamData
		if err := decoder.Decode(&streamData); err != nil {
			return err
		}
		if !db.LoadEntryForPersistence(redis.PersistenceEntry{
			Key:    key,
			Type:   persistenceTypeStream,
			Stream: streamFromData(streamData),
		}) {
			return fmt.Errorf("duplicate or invalid stream key %q", key)
		}
	}
	return expectJSONDelimiter(decoder, '}', "stream keys")
}

func decodeLegacyTTL(
	decoder *json.Decoder,
	db *redis.RedisDB,
	loadNow time.Time,
) error {
	present, err := beginJSONObject(decoder, "TTL")
	if err != nil || !present {
		return err
	}
	for decoder.More() {
		key, err := nextJSONField(decoder)
		if err != nil {
			return err
		}
		var seconds int64
		if err := decoder.Decode(&seconds); err != nil {
			return err
		}
		if seconds <= 0 || seconds > int64((1<<63-1)/int64(time.Second)) {
			continue
		}
		// SetTTL 的旧行为同样只处理已经存在的 key；格式生成器把 ttl 放在
		// 各值表之后，因此正常快照无需暂存整张 TTL map。
		db.SetTTLForPersistence(
			key,
			loadNow.Add(time.Duration(seconds)*time.Second).UnixNano(),
		)
	}
	return expectJSONDelimiter(decoder, '}', "TTL")
}

func decodeLegacyStringMap(
	decoder *json.Decoder,
	label string,
) (map[string]string, error) {
	present, err := beginJSONObject(decoder, label)
	if err != nil {
		return nil, err
	}
	if !present {
		return map[string]string{}, nil
	}
	values := make(map[string]string)
	for decoder.More() {
		key, err := nextJSONField(decoder)
		if err != nil {
			return nil, err
		}
		var value string
		if err := decoder.Decode(&value); err != nil {
			return nil, err
		}
		values[key] = value
	}
	if err := expectJSONDelimiter(decoder, '}', label); err != nil {
		return nil, err
	}
	return values, nil
}

func decodeLegacyStringList(
	decoder *json.Decoder,
	label string,
) (*redis.List, error) {
	present, err := beginJSONArray(decoder, label)
	if err != nil {
		return nil, err
	}
	list := redis.NewList()
	if !present {
		return list, nil
	}
	for decoder.More() {
		var value string
		if err := decoder.Decode(&value); err != nil {
			return nil, err
		}
		list.PushBack(value)
	}
	if err := expectJSONDelimiter(decoder, ']', label); err != nil {
		return nil, err
	}
	return list, nil
}

func decodeLegacyStringSet(decoder *json.Decoder) (map[string]struct{}, error) {
	present, err := beginJSONArray(decoder, "set")
	if err != nil {
		return nil, err
	}
	values := make(map[string]struct{})
	if !present {
		return values, nil
	}
	for decoder.More() {
		var value string
		if err := decoder.Decode(&value); err != nil {
			return nil, err
		}
		values[value] = struct{}{}
	}
	if err := expectJSONDelimiter(decoder, ']', "set"); err != nil {
		return nil, err
	}
	return values, nil
}

func decodeLegacySortedSet(decoder *json.Decoder) (*redis.SortedSet, error) {
	present, err := beginJSONObject(decoder, "sorted set")
	if err != nil {
		return nil, err
	}
	values := redis.NewSortedSet()
	if !present {
		return values, nil
	}
	for decoder.More() {
		member, err := nextJSONField(decoder)
		if err != nil {
			return nil, err
		}
		var score float64
		if err := decoder.Decode(&score); err != nil {
			return nil, err
		}
		values.Add(member, score)
	}
	if err := expectJSONDelimiter(decoder, '}', "sorted set"); err != nil {
		return nil, err
	}
	return values, nil
}

func beginJSONObject(decoder *json.Decoder, label string) (bool, error) {
	token, err := decoder.Token()
	if err != nil {
		return false, fmt.Errorf("%s: %w", label, err)
	}
	if token == nil {
		return false, nil
	}
	delimiter, ok := token.(json.Delim)
	if !ok || delimiter != '{' {
		return false, fmt.Errorf("%s: got %v, want object", label, token)
	}
	return true, nil
}

func beginJSONArray(decoder *json.Decoder, label string) (bool, error) {
	token, err := decoder.Token()
	if err != nil {
		return false, fmt.Errorf("%s: %w", label, err)
	}
	if token == nil {
		return false, nil
	}
	delimiter, ok := token.(json.Delim)
	if !ok || delimiter != '[' {
		return false, fmt.Errorf("%s: got %v, want array", label, token)
	}
	return true, nil
}

func expectJSONDelimiter(decoder *json.Decoder, want json.Delim, label string) error {
	token, err := decoder.Token()
	if err != nil {
		return fmt.Errorf("%s: %w", label, err)
	}
	delimiter, ok := token.(json.Delim)
	if !ok || delimiter != want {
		return fmt.Errorf("%s: got %v, want %q", label, token, want)
	}
	return nil
}

func nextJSONField(decoder *json.Decoder) (string, error) {
	token, err := decoder.Token()
	if err != nil {
		return "", err
	}
	field, ok := token.(string)
	if !ok {
		return "", fmt.Errorf("JSON object key is %T, want string", token)
	}
	return field, nil
}

// skipJSONValue 丢弃未知字段但不把它 Decode 到 interface{}，避免一个未来
// 扩展字段很大时破坏流式加载的内存上界。
func skipJSONValue(decoder *json.Decoder) error {
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	delimiter, isContainer := token.(json.Delim)
	if !isContainer {
		return nil
	}
	var closing json.Delim
	switch delimiter {
	case '{':
		closing = '}'
	case '[':
		closing = ']'
	default:
		return fmt.Errorf("unexpected closing delimiter %q", delimiter)
	}
	for decoder.More() {
		if delimiter == '{' {
			if _, err := nextJSONField(decoder); err != nil {
				return err
			}
		}
		if err := skipJSONValue(decoder); err != nil {
			return err
		}
	}
	return expectJSONDelimiter(decoder, closing, "skipped JSON value")
}

func borrowedStringBytes(value string) []byte {
	if len(value) == 0 {
		return nil
	}
	return unsafe.Slice(unsafe.StringData(value), len(value))
}

func persistenceLimits(memoryLimit int64, qpsLimit, tpsLimit int) (int64, int, int) {
	if memoryLimit <= 0 {
		memoryLimit = legacyDefaultMemoryLimit
	}
	if qpsLimit <= 0 {
		qpsLimit = legacyDefaultQPSLimit
	}
	if tpsLimit <= 0 {
		tpsLimit = legacyDefaultTPSLimit
	}
	return memoryLimit, qpsLimit, tpsLimit
}
