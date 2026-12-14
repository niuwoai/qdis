package persistence

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"hash"
	"hash/crc64"
	"io"
	"math"
	"sort"
	"time"
)

const (
	rdbBinaryVersion        uint16 = 3
	rdbFlagAOFBase          uint16 = 1
	rdbGenerationNonceBytes        = 16

	rdbBinaryTenantRecord byte = 0x01
	rdbBinaryEndRecord    byte = 0xff

	rdbBinaryTypeString byte = 0x01
	rdbBinaryTypeHash   byte = 0x02
	rdbBinaryTypeList   byte = 0x03
	rdbBinaryTypeSet    byte = 0x04
	rdbBinaryTypeZSet   byte = 0x05
	rdbBinaryTypeStream byte = 0x06
)

var (
	rdbBinaryMagic   = [8]byte{'Q', 'L', 'I', 'T', 'E', 'R', 'D', 'B'}
	rdbChecksumTable = crc64.MakeTable(crc64.ECMA)
	errShortRDBWrite = fmt.Errorf("short RDB write")
)

// writeSnapshot 写入 v3 二进制记录流。
//
// 格式使用长度前缀保存原始字节，因此 key/value、集合成员、Stream 字段等
// Redis 字符串都不经过 UTF-8 转码。租户用 record tag 逐个输出而不是预写总数，
// 避免 ListTenants 与并发删除之间的竞态，也让前一个租户写完后立即释放快照。
// 文件末尾的 CRC64 覆盖 magic 到 end record，Load 可在安装租户前发现损坏。
func (r *RDB) writeSnapshot(out io.Writer) error {
	writer := newBinarySnapshotWriter(out)
	writer.bytes(rdbBinaryMagic[:])
	writer.uint16(rdbBinaryVersion)
	if r.snapshotAt == 0 {
		writer.uint16(0)
		writer.int64UnixNano()
	} else {
		// 世代号是整份 RDB 的 SHA-256。随机数使相同内容、相同时钟精度的
		// 两次切换也不会共用世代号，并与时间戳一起受文件校验和保护。
		var nonce [rdbGenerationNonceBytes]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			return fmt.Errorf("generate snapshot nonce: %w", err)
		}
		writer.uint16(rdbFlagAOFBase)
		writer.int64(r.snapshotAt)
		writer.bytes(nonce[:])
	}

	tenantIDs := r.manager.ListTenants()
	sort.Strings(tenantIDs)
	for _, instanceID := range tenantIDs {
		snapshot := r.collectTenantWriteSnapshot(instanceID)
		if snapshot == nil {
			continue
		}
		if snapshot.readErr != nil {
			return snapshot.readErr
		}
		writer.byte(rdbBinaryTenantRecord)
		writer.tenant(snapshot)
		if writer.err != nil {
			break
		}
	}
	writer.byte(rdbBinaryEndRecord)
	writer.finish()
	if writer.err != nil {
		return fmt.Errorf("failed to encode RDB v%d: %w", rdbBinaryVersion, writer.err)
	}
	return nil
}

type binarySnapshotWriter struct {
	out      io.Writer
	checksum hash.Hash64
	err      error
	scratch  [10]byte
}

func newBinarySnapshotWriter(out io.Writer) *binarySnapshotWriter {
	return &binarySnapshotWriter{
		out:      out,
		checksum: crc64.New(rdbChecksumTable),
	}
}

func (w *binarySnapshotWriter) bytes(value []byte) {
	if w.err != nil {
		return
	}
	_, _ = w.checksum.Write(value)
	w.err = writeAll(w.out, value)
}

func (w *binarySnapshotWriter) string(value string) {
	w.uvarint(uint64(len(value)))
	if w.err != nil || len(value) == 0 {
		return
	}
	_, _ = io.WriteString(w.checksum, value)
	w.err = writeStringAll(w.out, value)
}

func (w *binarySnapshotWriter) blob(value []byte) {
	w.uvarint(uint64(len(value)))
	w.bytes(value)
}

func (w *binarySnapshotWriter) byte(value byte) {
	w.scratch[0] = value
	w.bytes(w.scratch[:1])
}

func (w *binarySnapshotWriter) bool(value bool) {
	if value {
		w.byte(1)
		return
	}
	w.byte(0)
}

func (w *binarySnapshotWriter) uint16(value uint16) {
	binary.LittleEndian.PutUint16(w.scratch[:2], value)
	w.bytes(w.scratch[:2])
}

func (w *binarySnapshotWriter) uint64(value uint64) {
	binary.LittleEndian.PutUint64(w.scratch[:8], value)
	w.bytes(w.scratch[:8])
}

func (w *binarySnapshotWriter) int64(value int64) {
	w.uint64(uint64(value))
}

func (w *binarySnapshotWriter) int64UnixNano() {
	w.int64(time.Now().UnixNano())
}

func (w *binarySnapshotWriter) float64(value float64) {
	w.uint64(math.Float64bits(value))
}

func (w *binarySnapshotWriter) uvarint(value uint64) {
	size := binary.PutUvarint(w.scratch[:], value)
	w.bytes(w.scratch[:size])
}

func (w *binarySnapshotWriter) tenant(snapshot *tenantWriteSnapshot) {
	w.string(snapshot.instanceID)
	w.string(snapshot.password)
	w.int64(snapshot.memoryLimitBytes)
	w.int64(int64(snapshot.qpsLimit))
	w.int64(int64(snapshot.tpsLimit))
	w.string(snapshot.maxmemoryPolicy)
	w.string(snapshot.storageMode)

	indexes := make([]int, 0, len(snapshot.databases))
	for index := range snapshot.databases {
		indexes = append(indexes, index)
	}
	sort.Ints(indexes)
	w.uvarint(uint64(len(indexes)))
	for _, index := range indexes {
		w.byte(byte(index))
		w.database(snapshot.databases[index])
	}
}

func (w *binarySnapshotWriter) database(data dbWriteSnapshot) {
	entryCount := len(data.stringKeys) +
		len(data.hashKeys) +
		len(data.listKeys) +
		len(data.setKeys) +
		len(data.sortedsetKeys) +
		len(data.streamKeys)
	w.uvarint(uint64(entryCount))

	for _, key := range sortedMapKeys(data.stringKeys) {
		w.entryHeader(rdbBinaryTypeString, key, data.expireAt[key])
		w.blob(data.stringKeys[key])
	}
	for _, key := range sortedMapKeys(data.hashKeys) {
		w.entryHeader(rdbBinaryTypeHash, key, data.expireAt[key])
		w.hash(data.hashKeys[key])
	}
	for _, key := range sortedMapKeys(data.listKeys) {
		w.entryHeader(rdbBinaryTypeList, key, data.expireAt[key])
		w.stringSlice(data.listKeys[key])
	}
	for _, key := range sortedMapKeys(data.setKeys) {
		w.entryHeader(rdbBinaryTypeSet, key, data.expireAt[key])
		w.stringSlice(data.setKeys[key])
	}
	for _, key := range sortedMapKeys(data.sortedsetKeys) {
		w.entryHeader(rdbBinaryTypeZSet, key, data.expireAt[key])
		w.sortedSet(data.sortedsetKeys[key])
	}
	for _, key := range sortedMapKeys(data.streamKeys) {
		w.entryHeader(rdbBinaryTypeStream, key, data.expireAt[key])
		w.stream(data.streamKeys[key])
	}
}

func (w *binarySnapshotWriter) entryHeader(valueType byte, key string, expireAtUnixNano int64) {
	w.byte(valueType)
	w.string(key)
	w.int64(expireAtUnixNano)
}

func (w *binarySnapshotWriter) hash(values map[string]string) {
	keys := sortedMapKeys(values)
	w.uvarint(uint64(len(keys)))
	for _, field := range keys {
		w.string(field)
		w.string(values[field])
	}
}

func (w *binarySnapshotWriter) stringSlice(values []string) {
	w.uvarint(uint64(len(values)))
	for _, value := range values {
		w.string(value)
	}
}

func (w *binarySnapshotWriter) sortedSet(values map[string]float64) {
	members := sortedMapKeys(values)
	w.uvarint(uint64(len(members)))
	for _, member := range members {
		w.string(member)
		w.float64(values[member])
	}
}

func (w *binarySnapshotWriter) stream(stream StreamData) {
	w.string(stream.LastID)
	w.string(stream.MaxDeletedID)
	w.uint64(stream.EntriesAdded)

	w.uvarint(uint64(len(stream.Entries)))
	for _, entry := range stream.Entries {
		w.string(entry.ID)
		w.stringSlice(entry.Fields)
	}

	w.uvarint(uint64(len(stream.Groups)))
	for _, group := range stream.Groups {
		w.string(group.Name)
		w.string(group.LastDelivered)
		w.int64(group.EntriesRead)
		w.bool(group.EntriesReadValid)

		w.uvarint(uint64(len(group.Pending)))
		for _, pending := range group.Pending {
			w.string(pending.ID)
			w.string(pending.Consumer)
			w.int64(pending.DeliveryTime)
			w.int64(pending.DeliveryCount)
		}

		w.uvarint(uint64(len(group.Consumers)))
		for _, consumer := range group.Consumers {
			w.string(consumer.Name)
			w.int64(consumer.SeenTime)
			w.int64(consumer.ActiveTime)
		}
	}
}

func (w *binarySnapshotWriter) finish() {
	if w.err != nil {
		return
	}
	binary.LittleEndian.PutUint64(w.scratch[:8], w.checksum.Sum64())
	w.err = writeAll(w.out, w.scratch[:8])
}

func writeAll(out io.Writer, value []byte) error {
	for len(value) > 0 {
		written, err := out.Write(value)
		if err != nil {
			return err
		}
		if written <= 0 {
			return errShortRDBWrite
		}
		value = value[written:]
	}
	return nil
}

func writeStringAll(out io.Writer, value string) error {
	for len(value) > 0 {
		written, err := io.WriteString(out, value)
		if err != nil {
			return err
		}
		if written <= 0 {
			return errShortRDBWrite
		}
		value = value[written:]
	}
	return nil
}
