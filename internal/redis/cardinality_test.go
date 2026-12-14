package redis

import "testing"

func TestInterCardValidatesTypesAfterEmptyKey(t *testing.T) {
	_, _, db := benchServer(t)
	db.setKeyTypeUnsafe("not-set", TypeString).buf = []byte("value")

	if _, errMsg := db.interCard([]string{"missing", "not-set"}, 0); errMsg != ErrMsgWrongType {
		t.Fatalf("SINTERCARD 应返回 WRONGTYPE，实际为 %q", errMsg)
	}
}

func TestZInterCardMixedSourcesAndLimit(t *testing.T) {
	_, _, db := benchServer(t)
	set := map[string]struct{}{"a": {}, "b": {}, "c": {}}
	db.setKeyTypeUnsafe("set", TypeSet).setObject(set)
	zset := NewSortedSet()
	zset.Add("b", 1)
	zset.Add("c", 2)
	zset.Add("d", 3)
	db.setKeyTypeUnsafe("zset", TypeZSet).obj = zset

	count, errMsg := db.zinterCard([]string{"set", "zset"}, 1)
	if errMsg != "" || count != 1 {
		t.Fatalf("ZINTERCARD LIMIT 1 = %d, %q；期望 1", count, errMsg)
	}
	count, errMsg = db.zinterCard([]string{"zset", "set"}, 0)
	if errMsg != "" || count != 2 {
		t.Fatalf("ZINTERCARD = %d, %q；期望 2", count, errMsg)
	}
}

func TestZInterCardValidatesTypesAfterEmptyKey(t *testing.T) {
	_, _, db := benchServer(t)
	db.setKeyTypeUnsafe("not-zset", TypeString).buf = []byte("value")

	if _, errMsg := db.zinterCard([]string{"missing", "not-zset"}, 0); errMsg != ErrMsgWrongType {
		t.Fatalf("ZINTERCARD 应返回 WRONGTYPE，实际为 %q", errMsg)
	}
}
