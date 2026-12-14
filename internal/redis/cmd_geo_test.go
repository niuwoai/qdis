package redis

import "testing"

func TestGeoSearchOrigin(t *testing.T) {
	m := newTxManager(t)
	sess := newTxSession(t, m, "t")
	checkTxFrame(t, sess, ":1\r\n", "GEOADD", "geo", "0", "0", "p")
	for _, shape := range [][]string{{"BYRADIUS", "1", "km"}, {"BYBOX", "1", "1", "km"}} {
		args := append([]string{"geo", "FROMLONLAT", "0", "0"}, shape...)
		checkTxFrame(t, sess, "*1\r\n$1\r\np\r\n", append([]string{"GEOSEARCH"}, args...)...)
		checkTxFrame(t, sess, ":1\r\n", append([]string{"GEOSEARCHSTORE", "dst"}, args...)...)
		checkTxFrame(t, sess, ":1\r\n", "ZCARD", "dst")
	}
	checkTxFrame(t, sess, "*0\r\n", "GEOSEARCH", "absent", "FROMMEMBER", "p", "BYRADIUS", "1", "km")
	checkTxFrame(t, sess, ":0\r\n", "GEOSEARCHSTORE", "dst", "absent", "FROMMEMBER", "p", "BYRADIUS", "1", "km")
	checkTxFrame(t, sess, ":0\r\n", "EXISTS", "dst")
}

func TestGeoStoreLegacyReplay(t *testing.T) {
	m := newTxManager(t)
	sess := newTxSession(t, m, "t")
	// rc3 把空目标当成只读查询，但仍可能将原始命令记入 AOF。
	for _, cmd := range [][]string{
		{"GEOADD", "geo", "0", "0", "STORE"},
		{"SET", "", "old"},
		{"ZADD", "removed", "1", "p"},
		{"GEORADIUS", "missing", "0", "0", "-1", "km", "STORE", "removed"},
		{"GEORADIUS", "missing", "1", "1", "1", "km", "STORE", "dst", "STORE", "", "WITHDIST"},
		{"GEOSEARCHSTORE", "", "geo", "FROMMEMBER", "STORE", "BYRADIUS", "1", "km"},
		{"GEORADIUSBYMEMBER", "geo", "STORE", "1", "km", "STORE", ""},
		{"GEORADIUSBYMEMBER", "geo", "STORE", "1", "km", "STOREDIST", "skip", "STORE", "dist"},
		{"GEOSEARCHSTORE", "mixed", "geo", "FROMMEMBER", "STORE", "FROMLONLAT", "90", "45", "BYRADIUS", "1", "km"},
	} {
		if err := ReplayCommand(m, "t", 0, cmd[0], cmd[1:]); err != nil {
			t.Fatalf("旧版 %s 回放失败 %v", cmd[0], err)
		}
	}
	checkTxFrame(t, sess, "$3\r\nold\r\n", "GET", "")
	checkTxFrame(t, sess, ":0\r\n", "EXISTS", "removed", "dst")
	checkTxFrame(t, sess, ":1\r\n", "ZCARD", "mixed")
	checkTxFrame(t, sess, ":1\r\n", "ZCOUNT", "dist", "0", "0.001")
}

func TestGeoStoreReplayAndWatch(t *testing.T) {
	m := newTxManager(t)
	sess, src, dst := newTxSession(t, m, "t"), newTxSession(t, m, "t"), newTxSession(t, m, "t")
	log := &recordingAOF{}
	sess.s.SetAOF(log)
	checkTxFrame(t, sess, ":1\r\n", "GEOADD", "geo", "0", "0", "p")
	checkTxFrame(t, sess, "+OK\r\n", "SET", "", "old")
	checkTxFrame(t, src, "+OK\r\n", "WATCH", "geo", "skip")
	checkTxFrame(t, dst, "+OK\r\n", "WATCH", "")
	checkTxFrame(t, sess, ":1\r\n", "GEOSEARCHSTORE", "", "geo", "FROMLONLAT", "0", "0", "BYRADIUS", "1", "km")
	checkTxFrame(t, sess, ":1\r\n", "GEORADIUSBYMEMBER", "geo", "p", "1", "km", "STOREDIST", "skip", "STORE", "result")
	checkTxFrame(t, src, "+OK\r\n", "MULTI")
	checkTxFrame(t, src, "*0\r\n", "EXEC")
	checkTxFrame(t, dst, "+OK\r\n", "MULTI")
	checkTxFrame(t, dst, "$-1\r\n", "EXEC")
	replayed := newTxManager(t)
	for _, e := range log.snapshot() {
		if err := ReplayCommand(replayed, e.instanceID, e.db, e.command, e.args); err != nil {
			t.Fatal(err)
		}
	}
	for _, probe := range []*txSession{sess, newTxSession(t, replayed, "t")} {
		checkTxFrame(t, probe, ":0\r\n", "EXISTS", "skip")
		for _, key := range []string{"", "result"} {
			checkTxFrame(t, probe, ":1\r\n", "ZCOUNT", key, "1", "+inf")
		}
	}
}

func TestGeoStoreRejectsBeforeWrite(t *testing.T) {
	m := newTxManager(t)
	sess, observer := newTxSession(t, m, "t"), newTxSession(t, m, "t")
	checkTxFrame(t, sess, ":1\r\n", "GEOADD", "geo", "0", "0", "p")
	checkTxFrame(t, sess, "+OK\r\n", "SET", "dst", "old", "PXAT", "4000000000000")
	verify := expectNoCounterOrExpiryWrite(t, sess, observer, "geo", "dst")
	for _, tc := range []struct {
		msg  string
		args []string
	}{
		{"ERR exactly one of FROMMEMBER or FROMLONLAT can be specified for GEOSEARCHSTORE", []string{"BYRADIUS", "1", "km", "COUNT", "1"}},
		{"ERR exactly one of BYRADIUS and BYBOX can be specified for GEOSEARCHSTORE", []string{"FROMLONLAT", "0", "0", "COUNT", "1"}},
		{errMsgSyntax, []string{"FROMLONLAT", "0", "0", "FROMMEMBER", "p", "BYRADIUS", "1", "km"}},
		{errMsgSyntax, []string{"FROMMEMBER", "p", "FROMLONLAT", "0", "0", "BYRADIUS", "1", "km"}},
		{errMsgSyntax, []string{"FROMMEMBER", "p", "BYRADIUS", "1", "km", "BYBOX", "1", "1", "km"}},
		{errMsgSyntax, []string{"FROMMEMBER", "p", "BYBOX", "1", "1", "km", "BYRADIUS", "1", "km"}},
		{"ERR invalid longitude,latitude pair 181.000000,0.000000", []string{"FROMLONLAT", "181", "0", "BYRADIUS", "1", "km"}},
		{"ERR need numeric radius", []string{"FROMMEMBER", "p", "BYRADIUS", "nan", "km"}},
		{"ERR need numeric width", []string{"FROMMEMBER", "p", "BYBOX", "nan", "1", "km"}},
		{"ERR height or width cannot be negative", []string{"FROMMEMBER", "p", "BYBOX", "1", "-1", "km"}},
		{"ERR radius cannot be negative", []string{"FROMMEMBER", "p", "BYRADIUS", "-1", "km"}},
		{"ERR could not decode requested zset member", []string{"FROMMEMBER", "absent", "BYRADIUS", "1", "km"}},
	} {
		checkTxFrame(t, sess, "-"+tc.msg+"\r\n", append([]string{"GEOSEARCHSTORE", "dst", "geo"}, tc.args...)...)
	}
	checkTxFrame(t, sess, "-ERR radius cannot be negative\r\n", "GEORADIUS", "geo", "0", "0", "-1", "km", "STORE", "dst")
	checkTxFrame(t, sess, "-ERR radius cannot be negative\r\n", "GEORADIUSBYMEMBER", "geo", "p", "-1", "km", "STORE", "dst")
	checkTxFrame(t, sess, "$3\r\nold\r\n", "GET", "dst")
	checkTxFrame(t, sess, ":4000000000000\r\n", "PEXPIRETIME", "dst")
	verify()
}
