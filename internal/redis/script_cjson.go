package redis

import (
	"encoding/json"
	"math"
	"strconv"

	lua "github.com/yuin/gopher-lua"
)

// cjson 库。Redis 自带它，而现实里的脚本（限流器、分布式锁、状态机）
// 大量用 cjson.encode/decode 在 Redis 里存结构化数据，缺了它这些脚本直接跑不了。
//
// 与真正的 lua-cjson 的已知差异：
//   - 空表编码成 {}（lua-cjson 同样如此，因为分不清空数组和空对象）
//   - 不支持 cjson.encode_sparse_array 等调节项
//   - decode 出来的 JSON null 是 cjson.null 这个哨兵，与 lua-cjson 一致

func registerCJSON(L *lua.LState) {
	tbl := L.NewTable()

	// null 哨兵：Lua 表里存 nil 等于删除该键，所以 JSON 的 null 必须用
	// 一个独立的值来表示，否则 decode 再 encode 会丢字段
	null := L.NewUserData()
	tbl.RawSetString("null", null)

	tbl.RawSetString("encode", L.NewFunction(func(L *lua.LState) int {
		v, err := luaToJSON(L.CheckAny(1), null, 0)
		if err != nil {
			L.RaiseError("Cannot serialise to JSON: %s", err.Error())
			return 0
		}
		out, err := json.Marshal(v)
		if err != nil {
			L.RaiseError("Cannot serialise to JSON: %s", err.Error())
			return 0
		}
		L.Push(lua.LString(out))
		return 1
	}))

	tbl.RawSetString("decode", L.NewFunction(func(L *lua.LState) int {
		var v any
		if err := json.Unmarshal([]byte(L.CheckString(1)), &v); err != nil {
			L.RaiseError("Expected value but found invalid token")
			return 0
		}
		L.Push(jsonToLua(L, v, null))
		return 1
	}))

	L.G.Global.RawSetString("cjson", tbl)
}

// maxJSONDepth 防止自引用的表把编码撑爆栈。
const maxJSONDepth = 100

func luaToJSON(v lua.LValue, null lua.LValue, depth int) (any, error) {
	if depth > maxJSONDepth {
		return nil, errTooDeep{}
	}
	if v == null {
		return nil, nil
	}
	switch val := v.(type) {
	case *lua.LNilType:
		return nil, nil
	case lua.LBool:
		return bool(val), nil
	case lua.LNumber:
		f := float64(val)
		if math.IsInf(f, 0) || math.IsNaN(f) {
			return nil, errBadNumber{}
		}
		return f, nil
	case lua.LString:
		return string(val), nil
	case *lua.LTable:
		return luaTableToJSON(val, null, depth)
	}
	return nil, errUnsupported{}
}

// luaTableToJSON 按 lua-cjson 的规则区分数组与对象：
// 键恰好是 1..n 的连续整数就编码成数组，否则编码成对象。
func luaTableToJSON(t *lua.LTable, null lua.LValue, depth int) (any, error) {
	n := t.Len()
	if n > 0 {
		arr := make([]any, 0, n)
		for i := 1; i <= n; i++ {
			item, err := luaToJSON(t.RawGetInt(i), null, depth+1)
			if err != nil {
				return nil, err
			}
			arr = append(arr, item)
		}
		return arr, nil
	}

	obj := make(map[string]any)
	var err error
	t.ForEach(func(k, v lua.LValue) {
		if err != nil {
			return
		}
		var key string
		switch kv := k.(type) {
		case lua.LString:
			key = string(kv)
		case lua.LNumber:
			key = strconv.FormatFloat(float64(kv), 'g', -1, 64)
		default:
			err = errBadKey{}
			return
		}
		var jv any
		jv, err = luaToJSON(v, null, depth+1)
		if err != nil {
			return
		}
		obj[key] = jv
	})
	if err != nil {
		return nil, err
	}
	return obj, nil
}

func jsonToLua(L *lua.LState, v any, null lua.LValue) lua.LValue {
	switch val := v.(type) {
	case nil:
		return null
	case bool:
		if val {
			return lua.LTrue
		}
		return lua.LFalse
	case float64:
		return lua.LNumber(val)
	case string:
		return lua.LString(val)
	case []any:
		t := L.NewTable()
		for i, item := range val {
			t.RawSetInt(i+1, jsonToLua(L, item, null))
		}
		return t
	case map[string]any:
		t := L.NewTable()
		for k, item := range val {
			t.RawSetString(k, jsonToLua(L, item, null))
		}
		return t
	}
	return lua.LNil
}

type errTooDeep struct{}

func (errTooDeep) Error() string { return "table is circular or nested too deeply" }

type errBadNumber struct{}

func (errBadNumber) Error() string { return "number must be finite" }

type errUnsupported struct{}

func (errUnsupported) Error() string { return "type not supported" }

type errBadKey struct{}

func (errBadKey) Error() string { return "table key must be a number or string" }
