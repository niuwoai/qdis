package persistence

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"hash/crc64"
	"io"
	"math"
	"os"
	"time"
	"unsafe"

	"qlite-redis/internal/redis"
)

const (
	rdbChecksumBytes       = 8
	rdbReaderBufferBytes   = 256 * 1024
	maxCollectionAllocHint = 1 << 20
)

type decodedRDB struct {
	version int
	bound   bool
	tenants []*redis.TenantStore
}

func decodeRDBFile(path string, manager *redis.TenantManager, keepExpired bool) (decodedRDB, bool, error) {
	file, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return decodedRDB{}, false, nil
		}
		return decodedRDB{}, false, fmt.Errorf("failed to open RDB: %w", err)
	}
	defer file.Close()

	stat, err := file.Stat()
	if err != nil {
		return decodedRDB{}, true, fmt.Errorf("failed to stat RDB: %w", err)
	}
	buffered := bufio.NewReaderSize(file, rdbReaderBufferBytes)
	prefix, _ := buffered.Peek(len(rdbBinaryMagic))
	if len(prefix) == len(rdbBinaryMagic) && bytes.Equal(prefix, rdbBinaryMagic[:]) {
		decoded, decodeErr := decodeBinaryRDB(buffered, stat.Size(), manager, keepExpired)
		if decodeErr != nil {
			return decodedRDB{}, true, fmt.Errorf("failed to decode RDB v%d: %w", rdbBinaryVersion, decodeErr)
		}
		return decoded, true, nil
	}

	decoded, decodeErr := decodeLegacyJSONRDB(buffered, manager)
	if decodeErr != nil {
		return decodedRDB{}, true, fmt.Errorf("failed to decode legacy JSON RDB: %w", decodeErr)
	}
	return decoded, true, nil
}

func decodeBinaryRDB(in *bufio.Reader, fileSize int64, manager *redis.TenantManager, keepExpired bool) (_ decodedRDB, err error) {
	if fileSize < int64(len(rdbBinaryMagic)+2+2+8+1+rdbChecksumBytes) {
		return decodedRDB{}, io.ErrUnexpectedEOF
	}
	reader := &binarySnapshotReader{
		in:        in,
		checksum:  crc64.New(rdbChecksumTable),
		remaining: fileSize,
		manager:   manager,
	}

	magic, err := reader.bodyBytes(len(rdbBinaryMagic))
	if err != nil {
		return decodedRDB{}, err
	}
	if !bytes.Equal(magic, rdbBinaryMagic[:]) {
		return decodedRDB{}, errors.New("invalid RDB magic")
	}
	version, err := reader.uint16()
	if err != nil {
		return decodedRDB{}, err
	}
	if version != 2 && version != rdbBinaryVersion {
		return decodedRDB{}, fmt.Errorf("unsupported RDB version %d", version)
	}
	reader.version = version
	flags, err := reader.uint16()
	if err != nil {
		return decodedRDB{}, err
	}
	if flags != 0 && (version != rdbBinaryVersion || flags != rdbFlagAOFBase) {
		return decodedRDB{}, fmt.Errorf("unsupported RDB flags %#x", flags)
	}
	if _, err := reader.int64(); err != nil { // dumped_at，当前只用于诊断
		return decodedRDB{}, err
	}
	if flags == rdbFlagAOFBase {
		if _, err := reader.bodyBytes(rdbGenerationNonceBytes); err != nil {
			return decodedRDB{}, fmt.Errorf("read snapshot generation: %w", err)
		}
	}

	// AOF 中可能还有过期前的 PERSIST、续期或条件写入；先保留历史值及其
	// 原始过期时间，整段回放后再启用正常的过期回收。合法过期时间均为正数。
	loadNow := time.Now()
	if keepExpired {
		loadNow = time.Unix(0, 0)
	}
	result := decodedRDB{version: int(version), bound: flags == rdbFlagAOFBase}
	// 校验整份快照后才能把句柄交给 manager。失败也要能在同一目录重试或读取备份。
	defer func() {
		if err != nil {
			for _, tenant := range result.tenants {
				err = errors.Join(err, tenant.CloseStorage())
			}
		}
	}()
	seenTenants := make(map[string]struct{})
	for {
		recordType, err := reader.byte()
		if err != nil {
			return decodedRDB{}, err
		}
		if recordType == rdbBinaryEndRecord {
			break
		}
		if recordType != rdbBinaryTenantRecord {
			return decodedRDB{}, fmt.Errorf("unknown top-level record %#x", recordType)
		}
		tenant, err := reader.tenant(loadNow)
		if err != nil {
			return decodedRDB{}, err
		}
		result.tenants = append(result.tenants, tenant)
		if _, duplicate := seenTenants[tenant.InstanceID]; duplicate {
			return decodedRDB{}, fmt.Errorf("duplicate tenant %q", tenant.InstanceID)
		}
		seenTenants[tenant.InstanceID] = struct{}{}
	}
	if err := reader.verifyChecksumAndEOF(); err != nil {
		return decodedRDB{}, err
	}
	return result, nil
}

type binarySnapshotReader struct {
	in        *bufio.Reader
	checksum  hash.Hash64
	remaining int64
	version   uint16
	manager   *redis.TenantManager
	scratch   [8]byte
}

func (r *binarySnapshotReader) bodyBytes(size int) ([]byte, error) {
	if size < 0 || int64(size) > r.remaining-rdbChecksumBytes {
		return nil, io.ErrUnexpectedEOF
	}
	value := make([]byte, size)
	if err := r.readBody(value); err != nil {
		return nil, err
	}
	return value, nil
}

func (r *binarySnapshotReader) readBody(destination []byte) error {
	if int64(len(destination)) > r.remaining-rdbChecksumBytes {
		return io.ErrUnexpectedEOF
	}
	if _, err := io.ReadFull(r.in, destination); err != nil {
		return err
	}
	r.remaining -= int64(len(destination))
	_, _ = r.checksum.Write(destination)
	return nil
}

func (r *binarySnapshotReader) byte() (byte, error) {
	if err := r.readBody(r.scratch[:1]); err != nil {
		return 0, err
	}
	return r.scratch[0], nil
}

func (r *binarySnapshotReader) bool() (bool, error) {
	value, err := r.byte()
	if err != nil {
		return false, err
	}
	switch value {
	case 0:
		return false, nil
	case 1:
		return true, nil
	default:
		return false, fmt.Errorf("invalid boolean byte %#x", value)
	}
}

func (r *binarySnapshotReader) uint16() (uint16, error) {
	if err := r.readBody(r.scratch[:2]); err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint16(r.scratch[:2]), nil
}

func (r *binarySnapshotReader) uint64() (uint64, error) {
	if err := r.readBody(r.scratch[:8]); err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint64(r.scratch[:8]), nil
}

func (r *binarySnapshotReader) int64() (int64, error) {
	value, err := r.uint64()
	return int64(value), err
}

func (r *binarySnapshotReader) float64() (float64, error) {
	value, err := r.uint64()
	return math.Float64frombits(value), err
}

func (r *binarySnapshotReader) uvarint() (uint64, error) {
	var value uint64
	for shift := uint(0); shift < 70; shift += 7 {
		current, err := r.byte()
		if err != nil {
			return 0, err
		}
		if current < 0x80 {
			if shift == 63 && current > 1 {
				return 0, errors.New("RDB uvarint overflows uint64")
			}
			return value | uint64(current)<<shift, nil
		}
		value |= uint64(current&0x7f) << shift
	}
	return 0, errors.New("RDB uvarint is too long")
}

func (r *binarySnapshotReader) count(label string, minimumBytes uint64) (int, error) {
	value, err := r.uvarint()
	if err != nil {
		return 0, fmt.Errorf("%s count: %w", label, err)
	}
	if value > uint64(maxInt()) {
		return 0, fmt.Errorf("%s count %d overflows int", label, value)
	}
	if minimumBytes == 0 {
		minimumBytes = 1
	}
	available := r.remaining - rdbChecksumBytes
	if available < 0 || value > uint64(available)/minimumBytes {
		return 0, fmt.Errorf("%s count %d exceeds remaining snapshot bytes", label, value)
	}
	return int(value), nil
}

func (r *binarySnapshotReader) blob() ([]byte, error) {
	size, err := r.uvarint()
	if err != nil {
		return nil, err
	}
	if size > uint64(maxInt()) {
		return nil, fmt.Errorf("blob length %d overflows int", size)
	}
	if size > uint64(max64(0, r.remaining-rdbChecksumBytes)) {
		return nil, io.ErrUnexpectedEOF
	}
	return r.bodyBytes(int(size))
}

func (r *binarySnapshotReader) string() (string, error) {
	value, err := r.blob()
	if err != nil {
		return "", err
	}
	return ownedBytesString(value), nil
}

func (r *binarySnapshotReader) verifyChecksumAndEOF() error {
	if r.remaining != rdbChecksumBytes {
		return fmt.Errorf("RDB has %d unexpected bytes before checksum", r.remaining-rdbChecksumBytes)
	}
	if _, err := io.ReadFull(r.in, r.scratch[:rdbChecksumBytes]); err != nil {
		return err
	}
	r.remaining -= rdbChecksumBytes
	want := binary.LittleEndian.Uint64(r.scratch[:rdbChecksumBytes])
	got := r.checksum.Sum64()
	if got != want {
		return fmt.Errorf("RDB checksum mismatch: got %016x want %016x", got, want)
	}
	if _, err := r.in.ReadByte(); err == nil {
		return errors.New("RDB contains trailing data")
	} else if !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

func (r *binarySnapshotReader) tenant(loadNow time.Time) (_ *redis.TenantStore, err error) {
	instanceID, err := r.string()
	if err != nil {
		return nil, fmt.Errorf("tenant id: %w", err)
	}
	password, err := r.string()
	if err != nil {
		return nil, fmt.Errorf("tenant %q password: %w", instanceID, err)
	}
	memoryLimit, err := r.int64()
	if err != nil {
		return nil, fmt.Errorf("tenant %q memory limit: %w", instanceID, err)
	}
	qpsValue, err := r.int64()
	if err != nil {
		return nil, fmt.Errorf("tenant %q qps limit: %w", instanceID, err)
	}
	tpsValue, err := r.int64()
	if err != nil {
		return nil, fmt.Errorf("tenant %q tps limit: %w", instanceID, err)
	}
	if qpsValue > int64(maxInt()) || qpsValue < int64(minInt()) ||
		tpsValue > int64(maxInt()) || tpsValue < int64(minInt()) {
		return nil, fmt.Errorf("tenant %q rate limit overflows int", instanceID)
	}
	policyName, err := r.string()
	if err != nil {
		return nil, fmt.Errorf("tenant %q eviction policy: %w", instanceID, err)
	}
	storageMode := redis.StorageModeMemory
	if r.version >= 3 {
		modeName, modeErr := r.string()
		if modeErr != nil {
			return nil, fmt.Errorf("tenant %q storage mode: %w", instanceID, modeErr)
		}
		parsed, ok := redis.ParseStorageMode(modeName)
		if !ok {
			return nil, fmt.Errorf("tenant %q invalid storage mode %q", instanceID, modeName)
		}
		storageMode = parsed
	}

	memoryLimit, qpsLimit, tpsLimit := persistenceLimits(memoryLimit, int(qpsValue), int(tpsValue))
	tenant := r.manager.NewTenantForPersistence(instanceID, password, memoryLimit, qpsLimit, tpsLimit)
	defer func() {
		if err != nil {
			err = errors.Join(err, tenant.CloseStorage())
		}
	}()
	if err := tenant.SetStorageMode(storageMode); err != nil {
		return nil, err
	}
	if policy, ok := redis.ParseEvictionPolicy(policyName); ok {
		tenant.SetEvictionPolicy(policy)
	}

	databaseCount, err := r.count("database", 2)
	if err != nil {
		return nil, fmt.Errorf("tenant %q: %w", instanceID, err)
	}
	if databaseCount > redis.NumDBs {
		return nil, fmt.Errorf("tenant %q has %d databases, maximum is %d", instanceID, databaseCount, redis.NumDBs)
	}
	seenDatabases := make(map[byte]struct{}, databaseCount)
	tenant.Lock()
	defer tenant.Unlock()
	for index := 0; index < databaseCount; index++ {
		databaseIndex, err := r.byte()
		if err != nil {
			return nil, fmt.Errorf("tenant %q database index: %w", instanceID, err)
		}
		if int(databaseIndex) >= redis.NumDBs {
			return nil, fmt.Errorf("tenant %q has invalid database index %d", instanceID, databaseIndex)
		}
		if _, duplicate := seenDatabases[databaseIndex]; duplicate {
			return nil, fmt.Errorf("tenant %q repeats database %d", instanceID, databaseIndex)
		}
		seenDatabases[databaseIndex] = struct{}{}
		if err := r.database(tenant.GetDBForPersistence(int(databaseIndex)), loadNow); err != nil {
			return nil, fmt.Errorf("tenant %q database %d: %w", instanceID, databaseIndex, err)
		}
	}
	return tenant, nil
}

func (r *binarySnapshotReader) database(db *redis.RedisDB, loadNow time.Time) error {
	entryCount, err := r.count("key", 4)
	if err != nil {
		return err
	}
	if err := db.ResetForPersistence(allocationHint(entryCount)); err != nil {
		return fmt.Errorf("initialize snapshot database: %w", err)
	}
	for index := 0; index < entryCount; index++ {
		item, err := r.entry()
		if err != nil {
			return fmt.Errorf("key record %d: %w", index, err)
		}
		if item.ExpireAtUnixNano > 0 && item.ExpireAtUnixNano <= loadNow.UnixNano() {
			continue
		}
		if !db.LoadEntryForPersistence(item) {
			return fmt.Errorf("key record %d has duplicate key, invalid type, or missing value", index)
		}
	}
	return nil
}

func (r *binarySnapshotReader) entry() (redis.PersistenceEntry, error) {
	typeCode, err := r.byte()
	if err != nil {
		return redis.PersistenceEntry{}, err
	}
	key, err := r.string()
	if err != nil {
		return redis.PersistenceEntry{}, fmt.Errorf("key: %w", err)
	}
	expireAtUnixNano, err := r.int64()
	if err != nil {
		return redis.PersistenceEntry{}, fmt.Errorf("expire-at: %w", err)
	}
	if expireAtUnixNano < 0 {
		return redis.PersistenceEntry{}, fmt.Errorf("negative expire-at %d", expireAtUnixNano)
	}

	item := redis.PersistenceEntry{Key: key, ExpireAtUnixNano: expireAtUnixNano}

	switch typeCode {
	case rdbBinaryTypeString:
		item.Type = persistenceTypeString
		item.StringBytes, err = r.blob()
	case rdbBinaryTypeHash:
		item.Type = persistenceTypeHash
		item.Hash, err = r.hash()
	case rdbBinaryTypeList:
		item.Type = persistenceTypeList
		item.List, err = r.list()
	case rdbBinaryTypeSet:
		item.Type = persistenceTypeSet
		item.Set, err = r.set()
	case rdbBinaryTypeZSet:
		item.Type = persistenceTypeZSet
		item.ZSet, err = r.sortedSet()
	case rdbBinaryTypeStream:
		item.Type = persistenceTypeStream
		item.Stream, err = r.stream()
	default:
		return redis.PersistenceEntry{}, fmt.Errorf("unknown value type %#x", typeCode)
	}
	if err != nil {
		return redis.PersistenceEntry{}, err
	}
	return item, nil
}

func (r *binarySnapshotReader) hash() (map[string]string, error) {
	count, err := r.count("hash field", 2)
	if err != nil {
		return nil, err
	}
	values := make(map[string]string, allocationHint(count))
	for index := 0; index < count; index++ {
		field, err := r.string()
		if err != nil {
			return nil, err
		}
		if _, duplicate := values[field]; duplicate {
			return nil, fmt.Errorf("duplicate hash field %q", field)
		}
		value, err := r.string()
		if err != nil {
			return nil, err
		}
		values[field] = value
	}
	return values, nil
}

func (r *binarySnapshotReader) list() (*redis.List, error) {
	count, err := r.count("list element", 1)
	if err != nil {
		return nil, err
	}
	values := redis.NewList()
	for index := 0; index < count; index++ {
		value, err := r.string()
		if err != nil {
			return nil, err
		}
		values.PushBack(value)
	}
	return values, nil
}

func (r *binarySnapshotReader) set() (map[string]struct{}, error) {
	count, err := r.count("set member", 1)
	if err != nil {
		return nil, err
	}
	values := make(map[string]struct{}, allocationHint(count))
	for index := 0; index < count; index++ {
		member, err := r.string()
		if err != nil {
			return nil, err
		}
		if _, duplicate := values[member]; duplicate {
			return nil, fmt.Errorf("duplicate set member %q", member)
		}
		values[member] = struct{}{}
	}
	return values, nil
}

func (r *binarySnapshotReader) sortedSet() (*redis.SortedSet, error) {
	count, err := r.count("sorted-set member", 9)
	if err != nil {
		return nil, err
	}
	values := redis.NewSortedSet()
	for index := 0; index < count; index++ {
		member, err := r.string()
		if err != nil {
			return nil, err
		}
		if _, duplicate := values.Score(member); duplicate {
			return nil, fmt.Errorf("duplicate sorted-set member %q", member)
		}
		score, err := r.float64()
		if err != nil {
			return nil, err
		}
		values.Add(member, score)
	}
	return values, nil
}

func (r *binarySnapshotReader) stream() (*redis.Stream, error) {
	lastID, err := r.streamID("last ID")
	if err != nil {
		return nil, err
	}
	maxDeletedID, err := r.streamID("maximum deleted ID")
	if err != nil {
		return nil, err
	}
	entriesAdded, err := r.uint64()
	if err != nil {
		return nil, err
	}
	entryCount, err := r.count("stream entry", 2)
	if err != nil {
		return nil, err
	}
	stream := &redis.Stream{
		Entries:      make([]redis.StreamEntry, 0, allocationHint(entryCount)),
		LastID:       lastID,
		MaxDeletedID: maxDeletedID,
		EntriesAdded: entriesAdded,
	}
	for index := 0; index < entryCount; index++ {
		id, err := r.streamID("entry ID")
		if err != nil {
			return nil, err
		}
		fieldCount, err := r.count("stream field/value", 1)
		if err != nil {
			return nil, err
		}
		fields := make([]string, 0, allocationHint(fieldCount))
		for fieldIndex := 0; fieldIndex < fieldCount; fieldIndex++ {
			field, err := r.string()
			if err != nil {
				return nil, err
			}
			fields = append(fields, field)
		}
		stream.Entries = append(stream.Entries, redis.StreamEntry{ID: id, Fields: fields})
	}

	groupCount, err := r.count("stream group", 4)
	if err != nil {
		return nil, err
	}
	if groupCount == 0 {
		return stream, nil
	}
	stream.Groups = make(map[string]*redis.StreamGroup, allocationHint(groupCount))
	for index := 0; index < groupCount; index++ {
		group, err := r.streamGroup()
		if err != nil {
			return nil, err
		}
		if _, duplicate := stream.Groups[group.Name]; duplicate {
			return nil, fmt.Errorf("duplicate stream group %q", group.Name)
		}
		stream.Groups[group.Name] = group
	}
	return stream, nil
}

func (r *binarySnapshotReader) streamGroup() (*redis.StreamGroup, error) {
	name, err := r.string()
	if err != nil {
		return nil, err
	}
	lastDelivered, err := r.streamID("group last-delivered ID")
	if err != nil {
		return nil, err
	}
	entriesRead, err := r.int64()
	if err != nil {
		return nil, err
	}
	entriesReadValid, err := r.bool()
	if err != nil {
		return nil, err
	}
	group := &redis.StreamGroup{
		Name:             name,
		LastDelivered:    lastDelivered,
		EntriesRead:      entriesRead,
		EntriesReadValid: entriesReadValid,
	}

	pendingCount, err := r.count("stream pending entry", 19)
	if err != nil {
		return nil, err
	}
	group.Pending = make(map[redis.StreamID]*redis.StreamPending, allocationHint(pendingCount))
	for index := 0; index < pendingCount; index++ {
		id, err := r.streamID("pending ID")
		if err != nil {
			return nil, err
		}
		if _, duplicate := group.Pending[id]; duplicate {
			return nil, fmt.Errorf("duplicate pending ID %s", id)
		}
		consumer, err := r.string()
		if err != nil {
			return nil, err
		}
		deliveryTime, err := r.int64()
		if err != nil {
			return nil, err
		}
		deliveryCount, err := r.int64()
		if err != nil {
			return nil, err
		}
		group.Pending[id] = &redis.StreamPending{
			ID:            id,
			Consumer:      consumer,
			DeliveryTime:  deliveryTime,
			DeliveryCount: deliveryCount,
		}
	}

	consumerCount, err := r.count("stream consumer", 17)
	if err != nil {
		return nil, err
	}
	group.Consumers = make(map[string]*redis.StreamConsumer, allocationHint(consumerCount))
	for index := 0; index < consumerCount; index++ {
		consumerName, err := r.string()
		if err != nil {
			return nil, err
		}
		if _, duplicate := group.Consumers[consumerName]; duplicate {
			return nil, fmt.Errorf("duplicate stream consumer %q", consumerName)
		}
		seenTime, err := r.int64()
		if err != nil {
			return nil, err
		}
		activeTime, err := r.int64()
		if err != nil {
			return nil, err
		}
		group.Consumers[consumerName] = &redis.StreamConsumer{
			Name:       consumerName,
			SeenTime:   seenTime,
			ActiveTime: activeTime,
			Pending:    make(map[redis.StreamID]struct{}),
		}
	}
	for id, pending := range group.Pending {
		if consumer := group.Consumers[pending.Consumer]; consumer != nil {
			consumer.Pending[id] = struct{}{}
		}
	}
	return group, nil
}

func (r *binarySnapshotReader) streamID(label string) (redis.StreamID, error) {
	raw, err := r.string()
	if err != nil {
		return redis.StreamID{}, err
	}
	if raw == "" {
		return redis.StreamID{}, nil
	}
	id, ok := redis.ParseStreamID(raw)
	if !ok {
		return redis.StreamID{}, fmt.Errorf("invalid %s %q", label, raw)
	}
	return id, nil
}

func allocationHint(count int) int {
	if count > maxCollectionAllocHint {
		return maxCollectionAllocHint
	}
	return count
}

func maxInt() int {
	return int(^uint(0) >> 1)
}

func minInt() int {
	return -maxInt() - 1
}

func max64(left, right int64) int64 {
	if left > right {
		return left
	}
	return right
}

// ownedBytesString 把刚从快照读取、后续不会再修改的独占 []byte 转为 string，
// 不再复制第二份 key/field/member 数据。这个所有权转移是安全的，因为：
//
//   - 调用者不会保留或修改输入切片；
//   - 返回的 string 是唯一对底层数组的长期引用；
//   - Redis 字符串本来就是任意字节序列，不要求 UTF-8。
func ownedBytesString(value []byte) string {
	if len(value) == 0 {
		return ""
	}
	return unsafe.String(unsafe.SliceData(value), len(value))
}
