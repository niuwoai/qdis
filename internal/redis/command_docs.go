package redis

import (
	"strings"

	"github.com/tidwall/redcon"
)

// since 是对应 Redis 命令首次出现的版本，供客户端帮助和补全使用。
// 这里只提供说明文字，是否对外公开、参数个数和键位置仍由命令目录决定。
type commandDoc struct {
	group   string
	since   string
	summary string
}

var commandDocs = map[string]commandDoc{
	"PING":   {"connection", "1.0.0", "Checks the connection or echoes a message."},
	"AUTH":   {"connection", "1.0.0", "Authenticates the connection."},
	"QUIT":   {"connection", "1.0.0", "Closes the connection."},
	"SELECT": {"connection", "1.0.0", "Selects a logical database."},
	"ECHO":   {"connection", "1.0.0", "Returns the supplied message."},
	"HELLO":  {"connection", "6.0.0", "Negotiates the RESP version and returns server information."},

	"MULTI":   {"transactions", "1.2.0", "Starts queuing commands for a transaction."},
	"EXEC":    {"transactions", "1.2.0", "Executes the queued transaction."},
	"DISCARD": {"transactions", "1.2.0", "Discards the queued transaction."},
	"WATCH":   {"transactions", "2.2.0", "Watches keys for changes before EXEC."},
	"UNWATCH": {"transactions", "2.2.0", "Stops watching all keys on this connection."},

	"GET":         {"string", "1.0.0", "Returns the string value of a key."},
	"SET":         {"string", "1.0.0", "Sets the string value of a key, optionally with an expiration."},
	"SETNX":       {"string", "1.0.0", "Sets a string only if the key does not exist."},
	"SETEX":       {"string", "2.0.0", "Sets a string with a lifetime in seconds."},
	"PSETEX":      {"string", "2.6.0", "Sets a string with a lifetime in milliseconds."},
	"GETSET":      {"string", "1.0.0", "Replaces a string and returns its previous value."},
	"APPEND":      {"string", "2.0.0", "Appends data to a string and returns its new length."},
	"STRLEN":      {"string", "2.2.0", "Returns the byte length of a string."},
	"GETRANGE":    {"string", "2.4.0", "Returns a substring by byte offsets."},
	"SUBSTR":      {"string", "1.0.0", "Returns a substring by byte offsets."},
	"SETRANGE":    {"string", "2.2.0", "Overwrites part of a string at an offset."},
	"GETDEL":      {"string", "6.2.0", "Returns a string and deletes its key."},
	"GETEX":       {"string", "6.2.0", "Returns a string and optionally changes its expiration."},
	"INCRBYFLOAT": {"string", "2.6.0", "Adds a floating-point increment to a string value."},
	"INCR":        {"string", "1.0.0", "Increments an integer by one."},
	"INCRBY":      {"string", "1.0.0", "Adds an integer to a string value."},
	"DECR":        {"string", "1.0.0", "Decrements an integer by one."},
	"DECRBY":      {"string", "1.0.0", "Subtracts an integer from a string value."},
	"MGET":        {"string", "1.0.0", "Returns the string values of multiple keys."},
	"MSET":        {"string", "1.0.1", "Atomically sets the string values of multiple keys."},
	"MSETNX":      {"string", "1.0.1", "Sets multiple strings only if none of the keys exist."},
	"LCS":         {"string", "7.0.0", "Finds the longest common subsequence of two strings."},

	"DEL":         {"generic", "1.0.0", "Deletes keys and returns the number removed."},
	"EXISTS":      {"generic", "1.0.0", "Counts the specified keys that exist."},
	"EXPIRE":      {"generic", "1.0.0", "Sets the lifetime of a key in seconds."},
	"PEXPIRE":     {"generic", "2.6.0", "Sets the lifetime of a key in milliseconds."},
	"EXPIREAT":    {"generic", "1.2.0", "Sets an expiration at a Unix timestamp in seconds."},
	"PEXPIREAT":   {"generic", "2.6.0", "Sets an expiration at a Unix timestamp in milliseconds."},
	"EXPIRETIME":  {"generic", "7.0.0", "Returns the expiration timestamp in seconds."},
	"PEXPIRETIME": {"generic", "7.0.0", "Returns the expiration timestamp in milliseconds."},
	"PERSIST":     {"generic", "2.2.0", "Removes a key's expiration."},
	"RENAME":      {"generic", "1.0.0", "Renames a key, replacing the destination if necessary."},
	"RENAMENX":    {"generic", "1.0.0", "Renames a key if the destination does not exist."},
	"COPY":        {"generic", "6.2.0", "Copies a key to a destination, optionally in another database."},
	"UNLINK":      {"generic", "4.0.0", "Removes the specified keys from the database."},
	"TOUCH":       {"generic", "3.2.1", "Touches the specified keys and counts those that exist."},
	"RANDOMKEY":   {"generic", "1.0.0", "Returns a random key from the selected database."},
	"TTL":         {"generic", "1.0.0", "Returns the remaining lifetime in seconds."},
	"PTTL":        {"generic", "2.6.0", "Returns the remaining lifetime in milliseconds."},
	"KEYS":        {"generic", "1.0.0", "Returns keys matching a glob pattern."},
	"SCAN":        {"generic", "2.8.0", "Iterates over database keys using a cursor."},
	"TYPE":        {"generic", "1.0.0", "Returns the type of a key."},
	"SORT":        {"generic", "1.0.0", "Sorts a collection and optionally stores the result."},
	"SORT_RO":     {"generic", "7.0.0", "Sorts a collection without storing the result."},
	"MOVE":        {"generic", "1.0.0", "Moves a key to another database."},
	"DUMP":        {"generic", "2.6.0", "Returns the serialized value of a key."},
	"RESTORE":     {"generic", "2.6.0", "Creates a key from a serialized value."},

	"HGET":         {"hash", "2.0.0", "Returns the value of a hash field."},
	"HSET":         {"hash", "2.0.0", "Sets one or more hash fields."},
	"HGETALL":      {"hash", "2.0.0", "Returns all fields and values of a hash."},
	"HDEL":         {"hash", "2.0.0", "Deletes hash fields."},
	"HINCRBY":      {"hash", "2.0.0", "Adds an integer to a hash field."},
	"HMGET":        {"hash", "2.0.0", "Returns the values of multiple hash fields."},
	"HMSET":        {"hash", "2.0.0", "Sets multiple hash fields."},
	"HLEN":         {"hash", "2.0.0", "Counts the fields in a hash."},
	"HKEYS":        {"hash", "2.0.0", "Returns all field names in a hash."},
	"HVALS":        {"hash", "2.0.0", "Returns all values in a hash."},
	"HEXISTS":      {"hash", "2.0.0", "Tests whether a hash field exists."},
	"HSETNX":       {"hash", "2.0.0", "Sets a hash field only if it does not exist."},
	"HINCRBYFLOAT": {"hash", "2.6.0", "Adds a floating-point increment to a hash field."},
	"HRANDFIELD":   {"hash", "6.2.0", "Returns random fields from a hash."},
	"HSCAN":        {"hash", "2.8.0", "Iterates over hash fields and values."},
	"HSTRLEN":      {"hash", "3.2.0", "Returns the byte length of a hash field value."},

	"LPUSH":      {"list", "1.0.0", "Prepends elements to a list."},
	"RPUSH":      {"list", "1.0.0", "Appends elements to a list."},
	"LPUSHX":     {"list", "2.2.0", "Prepends elements to an existing list."},
	"RPUSHX":     {"list", "2.2.0", "Appends elements to an existing list."},
	"LPOP":       {"list", "1.0.0", "Removes and returns elements from the head of a list."},
	"RPOP":       {"list", "1.0.0", "Removes and returns elements from the tail of a list."},
	"LRANGE":     {"list", "1.0.0", "Returns a range of list elements."},
	"LLEN":       {"list", "1.0.0", "Returns the length of a list."},
	"LINDEX":     {"list", "1.0.0", "Returns a list element by index."},
	"LSET":       {"list", "1.0.0", "Replaces a list element by index."},
	"LTRIM":      {"list", "1.0.0", "Trims a list to an index range."},
	"LREM":       {"list", "1.0.0", "Removes occurrences of a list element."},
	"LINSERT":    {"list", "2.2.0", "Inserts an element before or after another element."},
	"LPOS":       {"list", "6.0.6", "Finds positions of an element in a list."},
	"RPOPLPUSH":  {"list", "1.2.0", "Moves the last list element to the head of a destination list."},
	"LMOVE":      {"list", "6.2.0", "Moves an element between list ends."},
	"BLPOP":      {"list", "2.0.0", "Waits for and removes the first available list head."},
	"BRPOP":      {"list", "2.0.0", "Waits for and removes the first available list tail."},
	"BLMOVE":     {"list", "6.2.0", "Waits for an element and moves it between list ends."},
	"BRPOPLPUSH": {"list", "2.2.0", "Waits for a tail element and prepends it to another list."},
	"LMPOP":      {"list", "7.0.0", "Pops elements from the first non-empty list."},
	"BLMPOP":     {"list", "7.0.0", "Waits for elements and pops them from the first non-empty list."},

	"SADD":        {"set", "1.0.0", "Adds members to a set."},
	"SREM":        {"set", "1.0.0", "Removes members from a set."},
	"SMEMBERS":    {"set", "1.0.0", "Returns all members of a set."},
	"SISMEMBER":   {"set", "1.0.0", "Tests whether a value belongs to a set."},
	"SCARD":       {"set", "1.0.0", "Returns the cardinality of a set."},
	"SINTER":      {"set", "1.0.0", "Returns the intersection of sets."},
	"SUNION":      {"set", "1.0.0", "Returns the union of sets."},
	"SDIFF":       {"set", "1.0.0", "Subtracts other sets from the first set."},
	"SINTERSTORE": {"set", "1.0.0", "Stores the intersection of sets."},
	"SUNIONSTORE": {"set", "1.0.0", "Stores the union of sets."},
	"SDIFFSTORE":  {"set", "1.0.0", "Stores the difference of sets."},
	"SPOP":        {"set", "1.0.0", "Removes and returns random set members."},
	"SRANDMEMBER": {"set", "1.0.0", "Returns random set members."},
	"SMOVE":       {"set", "1.0.0", "Moves a member between sets."},
	"SMISMEMBER":  {"set", "6.2.0", "Tests set membership for multiple values."},
	"SSCAN":       {"set", "2.8.0", "Iterates over set members."},
	"SINTERCARD":  {"set", "7.0.0", "Counts members in the intersection of sets."},

	"ZADD":             {"sorted-set", "1.2.0", "Adds members or changes their scores in a sorted set."},
	"ZRANGE":           {"sorted-set", "1.2.0", "Returns a range of sorted set members by rank, score or lexicographical order."},
	"ZREVRANGE":        {"sorted-set", "1.2.0", "Returns a range of members in descending score order."},
	"ZRANGEBYSCORE":    {"sorted-set", "1.0.5", "Returns members in a score range."},
	"ZREVRANGEBYSCORE": {"sorted-set", "2.2.0", "Returns members in a descending score range."},
	"ZREM":             {"sorted-set", "1.2.0", "Removes members from a sorted set."},
	"ZCARD":            {"sorted-set", "1.2.0", "Counts members of a sorted set."},
	"ZSCORE":           {"sorted-set", "1.2.0", "Returns a member's score."},
	"ZCOUNT":           {"sorted-set", "2.0.0", "Counts members in a score range."},
	"ZRANK":            {"sorted-set", "2.0.0", "Returns a member's rank in ascending score order."},
	"ZREVRANK":         {"sorted-set", "2.0.0", "Returns a member's rank in descending score order."},
	"ZINCRBY":          {"sorted-set", "1.2.0", "Increments a member's score."},
	"ZPOPMIN":          {"sorted-set", "5.0.0", "Removes and returns the lowest-scoring members."},
	"ZPOPMAX":          {"sorted-set", "5.0.0", "Removes and returns the highest-scoring members."},
	"ZREMRANGEBYRANK":  {"sorted-set", "2.0.0", "Deletes members in a rank range."},
	"ZREMRANGEBYSCORE": {"sorted-set", "1.2.0", "Deletes members in a score range."},
	"ZMSCORE":          {"sorted-set", "6.2.0", "Returns scores for multiple members."},
	"ZRANDMEMBER":      {"sorted-set", "6.2.0", "Returns random sorted set members."},
	"ZSCAN":            {"sorted-set", "2.8.0", "Iterates over sorted set members and scores."},
	"ZRANGEBYLEX":      {"sorted-set", "2.8.9", "Returns members in a lexicographical range."},
	"ZREVRANGEBYLEX":   {"sorted-set", "2.8.9", "Returns members in a reverse lexicographical range."},
	"ZLEXCOUNT":        {"sorted-set", "2.8.9", "Counts members in a lexicographical range."},
	"ZREMRANGEBYLEX":   {"sorted-set", "2.8.9", "Deletes members in a lexicographical range."},
	"ZUNION":           {"sorted-set", "6.2.0", "Returns the union of sorted sets."},
	"ZINTER":           {"sorted-set", "6.2.0", "Returns the intersection of sorted sets."},
	"ZDIFF":            {"sorted-set", "6.2.0", "Returns the difference of sorted sets."},
	"ZINTERCARD":       {"sorted-set", "7.0.0", "Counts members in the intersection of sorted sets."},
	"ZUNIONSTORE":      {"sorted-set", "2.0.0", "Stores the union of sorted sets."},
	"ZINTERSTORE":      {"sorted-set", "2.0.0", "Stores the intersection of sorted sets."},
	"ZDIFFSTORE":       {"sorted-set", "6.2.0", "Stores the difference of sorted sets."},
	"ZRANGESTORE":      {"sorted-set", "6.2.0", "Stores a range of sorted set members."},
	"ZMPOP":            {"sorted-set", "7.0.0", "Pops members from the first non-empty sorted set."},
	"BZMPOP":           {"sorted-set", "7.0.0", "Waits for members and pops them from a sorted set."},
	"BZPOPMIN":         {"sorted-set", "5.0.0", "Waits for and pops the lowest-scoring member."},
	"BZPOPMAX":         {"sorted-set", "5.0.0", "Waits for and pops the highest-scoring member."},

	"XADD":                  {"stream", "5.0.0", "Appends an entry to a stream."},
	"XRANGE":                {"stream", "5.0.0", "Returns stream entries in an ID range."},
	"XREVRANGE":             {"stream", "5.0.0", "Returns stream entries in reverse ID order."},
	"XLEN":                  {"stream", "5.0.0", "Counts entries in a stream."},
	"XREAD":                 {"stream", "5.0.0", "Reads entries after the supplied IDs from one or more streams."},
	"XDEL":                  {"stream", "5.0.0", "Deletes entries from a stream."},
	"XTRIM":                 {"stream", "5.0.0", "Trims older entries from a stream."},
	"XSETID":                {"stream", "5.0.0", "Sets the last generated stream ID."},
	"XREADGROUP":            {"stream", "5.0.0", "Reads stream entries as a consumer group member."},
	"XACK":                  {"stream", "5.0.0", "Acknowledges pending stream entries."},
	"XPENDING":              {"stream", "5.0.0", "Inspects pending entries in a consumer group."},
	"XCLAIM":                {"stream", "5.0.0", "Transfers pending entries to a consumer."},
	"XAUTOCLAIM":            {"stream", "6.2.0", "Claims idle pending entries using a cursor."},
	"XGROUP":                {"stream", "5.0.0", "Manages stream consumer groups."},
	"XGROUP|CREATE":         {"stream", "5.0.0", "Creates a consumer group."},
	"XGROUP|CREATECONSUMER": {"stream", "6.2.0", "Creates a group consumer."},
	"XGROUP|DELCONSUMER":    {"stream", "5.0.0", "Deletes a group consumer."},
	"XGROUP|DESTROY":        {"stream", "5.0.0", "Destroys a consumer group."},
	"XGROUP|SETID":          {"stream", "5.0.0", "Sets the last delivered ID of a consumer group."},
	"XGROUP|HELP":           {"stream", "5.0.0", "Lists XGROUP subcommands."},
	"XINFO":                 {"stream", "5.0.0", "Inspects streams and consumer groups."},
	"XINFO|STREAM":          {"stream", "5.0.0", "Returns information about a stream."},
	"XINFO|GROUPS":          {"stream", "5.0.0", "Lists the consumer groups of a stream."},
	"XINFO|CONSUMERS":       {"stream", "5.0.0", "Lists the consumers in a group."},
	"XINFO|HELP":            {"stream", "5.0.0", "Lists XINFO subcommands."},

	"SUBSCRIBE":       {"pubsub", "2.0.0", "Subscribes to channels."},
	"UNSUBSCRIBE":     {"pubsub", "2.0.0", "Unsubscribes from channels."},
	"PSUBSCRIBE":      {"pubsub", "2.0.0", "Subscribes to channel patterns."},
	"PUNSUBSCRIBE":    {"pubsub", "2.0.0", "Unsubscribes from channel patterns."},
	"PUBLISH":         {"pubsub", "2.0.0", "Publishes a message to a channel."},
	"PUBSUB":          {"pubsub", "2.8.0", "Inspects Pub/Sub subscriptions."},
	"PUBSUB|CHANNELS": {"pubsub", "2.8.0", "Lists active channels."},
	"PUBSUB|NUMSUB":   {"pubsub", "2.8.0", "Counts subscribers for each channel."},
	"PUBSUB|NUMPAT":   {"pubsub", "2.8.0", "Counts subscribed patterns."},
	"PUBSUB|HELP":     {"pubsub", "6.2.0", "Lists PUBSUB subcommands."},

	"SETBIT":      {"bitmap", "2.2.0", "Sets or clears a bit and returns its previous value."},
	"GETBIT":      {"bitmap", "2.2.0", "Returns the bit at an offset."},
	"BITCOUNT":    {"bitmap", "2.6.0", "Counts set bits in a string."},
	"BITPOS":      {"bitmap", "2.8.7", "Finds the first bit of the specified value."},
	"BITOP":       {"bitmap", "2.6.0", "Stores the result of a bitwise operation on strings."},
	"BITFIELD":    {"bitmap", "3.2.0", "Reads and writes integer fields in a string."},
	"BITFIELD_RO": {"bitmap", "6.0.0", "Reads integer fields in a string."},

	"PFADD":   {"hyperloglog", "2.8.9", "Adds elements to a HyperLogLog."},
	"PFCOUNT": {"hyperloglog", "2.8.9", "Estimates the number of distinct elements."},
	"PFMERGE": {"hyperloglog", "2.8.9", "Merges HyperLogLogs into a destination key."},

	"GEOADD":               {"geo", "3.2.0", "Adds or updates geographical positions."},
	"GEOPOS":               {"geo", "3.2.0", "Returns coordinates of members."},
	"GEOHASH":              {"geo", "3.2.0", "Returns geohash strings for members."},
	"GEODIST":              {"geo", "3.2.0", "Returns the distance between two members."},
	"GEOSEARCH":            {"geo", "6.2.0", "Finds members in a circle or box."},
	"GEOSEARCHSTORE":       {"geo", "6.2.0", "Stores geographical search results."},
	"GEORADIUS":            {"geo", "3.2.0", "Finds members within a radius of coordinates."},
	"GEORADIUSBYMEMBER":    {"geo", "3.2.0", "Finds members within a radius of another member."},
	"GEORADIUS_RO":         {"geo", "3.2.10", "Queries a radius around coordinates without storing results."},
	"GEORADIUSBYMEMBER_RO": {"geo", "3.2.10", "Queries a radius around a member without storing results."},

	"EVAL":          {"scripting", "2.6.0", "Executes a Lua script."},
	"EVALSHA":       {"scripting", "2.6.0", "Executes a cached Lua script by SHA1 digest."},
	"EVAL_RO":       {"scripting", "7.0.0", "Executes a read-only Lua script."},
	"EVALSHA_RO":    {"scripting", "7.0.0", "Executes a read-only cached script by SHA1 digest."},
	"SCRIPT":        {"scripting", "2.6.0", "Manages the script cache."},
	"SCRIPT|LOAD":   {"scripting", "2.6.0", "Caches a script and returns its SHA1 digest."},
	"SCRIPT|EXISTS": {"scripting", "2.6.0", "Checks whether scripts are cached."},
	"SCRIPT|FLUSH":  {"scripting", "2.6.0", "Clears the script cache."},
	"SCRIPT|HELP":   {"scripting", "5.0.0", "Lists SCRIPT subcommands."},

	"OBJECT":          {"generic", "2.2.3", "Inspects the object stored at a key."},
	"OBJECT|ENCODING": {"generic", "2.2.3", "Returns the encoding of a value."},
	"OBJECT|FREQ":     {"generic", "4.0.0", "Returns the access frequency of a key."},
	"OBJECT|IDLETIME": {"generic", "2.2.3", "Returns the idle time of a key in seconds."},
	"OBJECT|REFCOUNT": {"generic", "2.2.3", "Returns the reference count of a value."},
	"OBJECT|HELP":     {"generic", "6.2.0", "Lists OBJECT subcommands."},

	"CLIENT":         {"connection", "2.4.0", "Manages client connections."},
	"CLIENT|ID":      {"connection", "5.0.0", "Returns the current connection ID."},
	"CLIENT|INFO":    {"connection", "6.2.0", "Returns information about this connection."},
	"CLIENT|GETNAME": {"connection", "2.6.9", "Returns the name of this connection."},
	"CLIENT|SETNAME": {"connection", "2.6.9", "Names this connection."},
	"CLIENT|SETINFO": {"connection", "7.2.0", "Records client library information."},
	"CLIENT|HELP":    {"connection", "5.0.0", "Lists CLIENT subcommands."},

	"FLUSHDB":                 {"server", "1.0.0", "Deletes all keys in the selected database."},
	"FLUSHALL":                {"server", "1.0.0", "Deletes all keys in all databases of this tenant."},
	"INFO":                    {"server", "1.0.0", "Returns server information and statistics."},
	"DBSIZE":                  {"server", "1.0.0", "Counts keys in the selected database."},
	"TIME":                    {"server", "2.6.0", "Returns server time."},
	"ROLE":                    {"server", "2.8.12", "Returns the server replication role."},
	"CONFIG":                  {"server", "2.0.0", "Inspects server settings."},
	"CONFIG|GET":              {"server", "2.0.0", "Returns settings matching the supplied patterns."},
	"CONFIG|RESETSTAT":        {"server", "2.0.0", "Acknowledges the request without resetting counters."},
	"CONFIG|HELP":             {"server", "5.0.0", "Lists CONFIG subcommands."},
	"COMMAND":                 {"server", "2.8.13", "Returns metadata for all available commands."},
	"COMMAND|COUNT":           {"server", "2.8.13", "Counts top-level commands."},
	"COMMAND|DOCS":            {"server", "7.0.0", "Returns command documentation."},
	"COMMAND|GETKEYS":         {"server", "2.8.13", "Extracts the keys of a command without executing it."},
	"COMMAND|GETKEYSANDFLAGS": {"server", "7.0.0", "Extracts keys and access flags from a command."},
	"COMMAND|HELP":            {"server", "5.0.0", "Lists COMMAND subcommands."},
	"COMMAND|INFO":            {"server", "2.8.13", "Returns command metadata in request order."},
	"COMMAND|LIST":            {"server", "7.0.0", "Lists commands and subcommands matching an optional filter."},
}

func writeCommandDocs(conn redcon.Conn, commands []*commandMeta) {
	writeMapLen(conn, len(commands))
	for _, m := range commands {
		conn.WriteBulkString(lowerASCII(m.name))
		fields := 3
		complexity := m.complexity()
		if complexity != "" {
			fields++
		}
		args := m.arguments()
		if len(args) > 0 || len(m.children) > 0 {
			fields++
		}
		writeMapLen(conn, fields)
		conn.WriteBulkString("summary")
		conn.WriteBulkString(m.doc.summary)
		conn.WriteBulkString("since")
		conn.WriteBulkString(m.doc.since)
		conn.WriteBulkString("group")
		conn.WriteBulkString(m.doc.group)
		if complexity != "" {
			conn.WriteBulkString("complexity")
			conn.WriteBulkString(complexity)
		}
		if len(m.children) > 0 {
			conn.WriteBulkString("subcommands")
			writeCommandDocs(conn, m.children)
		} else if len(args) > 0 {
			writeCommandArguments(conn, args)
		}
	}
}

func (m *commandMeta) complexity() string {
	switch m.name {
	case "GET", "SET", "SETNX", "SETEX", "PSETEX", "GETDEL", "GETEX", "TTL", "PTTL", "TYPE", "HGET", "HLEN", "LLEN", "STRLEN", "SCARD", "ZCARD", "XLEN", "COMMAND|COUNT":
		return "O(1)"
	case "MSET", "MSETNX", "MGET", "EXISTS", "TOUCH", "WATCH":
		return "O(N) where N is the number of keys."
	}
	return ""
}

// key_spec_index 指向 COMMAND INFO 同一条命令的 key specs，索引从零开始。
type commandArgument struct {
	name, kind, token string
	keyIndex          int
	optional          bool
	multiple          bool
	children          []commandArgument
}

func (m *commandMeta) arguments() []commandArgument {
	arg := func(name, kind string) commandArgument { return commandArgument{name: name, kind: kind} }
	text := func(name string) commandArgument { return arg(name, "string") }
	integer := func(name string) commandArgument { return arg(name, "integer") }
	optional := func(a commandArgument) commandArgument { a.optional = true; return a }
	many := func(a commandArgument) commandArgument { a.multiple = true; return a }
	token := func(s string) commandArgument {
		return commandArgument{name: lowerASCII(s), kind: "pure-token", token: s}
	}
	choice := func(name string, options ...string) commandArgument {
		a := arg(name, "oneof")
		for _, opt := range options {
			a.children = append(a.children, token(opt))
		}
		return a
	}
	block := func(name, keyword string, args ...commandArgument) commandArgument {
		return commandArgument{name: name, kind: "block", token: keyword, children: args}
	}
	option := func(t string, a commandArgument) commandArgument { a.token = t; return optional(a) }
	key := arg("key", "key")
	src, dst := arg("source", "key"), arg("destination", "key")
	value, member := text("value"), text("member")
	count := option("COUNT", integer("count"))
	switch m.name {
	case "SET", "GETEX":
		args := []commandArgument{key}
		last := token("PERSIST")
		if m.name == "SET" {
			args = append(args, value, optional(choice("condition", "NX", "XX")), optional(token("GET")))
			last = token("KEEPTTL")
		}
		expiration := arg("expiration", "oneof")
		for _, unit := range []string{"EX", "PX", "EXAT", "PXAT"} {
			expiration.children = append(expiration.children, commandArgument{name: lowerASCII(unit), kind: "integer", token: unit})
		}
		expiration.children = append(expiration.children, last)
		return append(args, optional(expiration))
	case "MSET", "MSETNX":
		return []commandArgument{many(block("data", "", key, value))}
	case "APPEND", "GETSET", "SETNX":
		return []commandArgument{key, value}
	case "SETEX", "PSETEX":
		return []commandArgument{key, integer("ttl"), value}
	case "INCRBY", "DECRBY":
		return []commandArgument{key, integer("amount")}
	case "INCRBYFLOAT":
		return []commandArgument{key, arg("increment", "double")}
	case "EXPIRE", "PEXPIRE", "EXPIREAT", "PEXPIREAT":
		unit := "seconds"
		if strings.HasPrefix(m.name, "P") {
			unit = "milliseconds"
		}
		if strings.HasSuffix(m.name, "AT") {
			unit = "unix-time-" + unit
		}
		return []commandArgument{key, integer(unit), optional(choice("condition", "NX", "XX", "GT", "LT"))}
	case "COPY":
		dst.keyIndex = 1
		return []commandArgument{src, dst, option("DB", integer("destination-db")), optional(token("REPLACE"))}
	case "MOVE":
		return []commandArgument{key, integer("db")}
	case "RENAME", "RENAMENX", "RPOPLPUSH", "BRPOPLPUSH", "LMOVE", "BLMOVE", "SMOVE":
		dst.keyIndex = 1
		args := []commandArgument{src, dst}
		if m.name == "SMOVE" {
			return append(args, member)
		}
		if strings.HasSuffix(m.name, "LMOVE") {
			args = append(args, choice("wherefrom", "LEFT", "RIGHT"), choice("whereto", "LEFT", "RIGHT"))
		}
		if strings.HasPrefix(m.name, "B") {
			args = append(args, arg("timeout", "double"))
		}
		return args
	case "HSET", "HMSET":
		return []commandArgument{key, many(block("data", "", text("field"), value))}
	case "HGET", "HEXISTS", "HSTRLEN":
		return []commandArgument{key, text("field")}
	case "HMGET", "HDEL":
		return []commandArgument{key, many(text("field"))}
	case "HSETNX":
		return []commandArgument{key, text("field"), value}
	case "HINCRBY", "HINCRBYFLOAT":
		amount := integer("increment")
		if m.name == "HINCRBYFLOAT" {
			amount.kind = "double"
		}
		return []commandArgument{key, text("field"), amount}
	case "LPUSH", "LPUSHX", "RPUSH", "RPUSHX":
		return []commandArgument{key, many(text("element"))}
	case "LPOP", "RPOP", "ZPOPMIN", "ZPOPMAX", "SPOP", "SRANDMEMBER":
		return []commandArgument{key, optional(integer("count"))}
	case "GETRANGE", "SUBSTR", "LRANGE", "LTRIM", "ZREMRANGEBYRANK":
		return []commandArgument{key, integer("start"), integer("stop")}
	case "BLPOP", "BRPOP", "BZPOPMIN", "BZPOPMAX":
		return []commandArgument{many(key), arg("timeout", "double")}
	case "LMPOP", "ZMPOP", "BLMPOP", "BZMPOP":
		direction := choice("where", "LEFT", "RIGHT")
		if strings.Contains(m.name, "Z") {
			direction = choice("where", "MIN", "MAX")
		}
		var args []commandArgument
		if m.keys[0].index == 2 {
			args = append(args, arg("timeout", "double"))
		}
		return append(args, integer("numkeys"), many(key), direction, count)
	case "SADD", "SREM", "SMISMEMBER", "ZREM", "ZMSCORE":
		return []commandArgument{key, many(member)}
	case "SISMEMBER", "ZSCORE":
		return []commandArgument{key, member}
	case "SINTERSTORE", "SUNIONSTORE", "SDIFFSTORE", "PFMERGE":
		src.keyIndex, src.optional = 1, m.name == "PFMERGE"
		return []commandArgument{dst, many(src)}
	case "ZADD":
		return []commandArgument{key, optional(choice("condition", "NX", "XX")), optional(choice("comparison", "GT", "LT")),
			optional(token("CH")), optional(token("INCR")), many(block("data", "", arg("score", "double"), member))}
	case "ZRANGE", "ZRANGESTORE":
		args := []commandArgument{key}
		if m.name == "ZRANGESTORE" {
			src.keyIndex = 1
			args = []commandArgument{dst, src}
		}
		args = append(args, text("start"), text("stop"), optional(choice("sortby", "BYSCORE", "BYLEX")),
			optional(token("REV")), optional(block("limit", "LIMIT", integer("offset"), integer("count"))))
		if m.name == "ZRANGE" {
			args = append(args, optional(token("WITHSCORES")))
		}
		return args
	case "ZRANK", "ZREVRANK":
		return []commandArgument{key, member, optional(token("WITHSCORE"))}
	case "SINTERCARD", "ZINTERCARD":
		return []commandArgument{integer("numkeys"), many(key), option("LIMIT", integer("limit"))}
	case "ZUNION", "ZINTER", "ZDIFF", "ZUNIONSTORE", "ZINTERSTORE", "ZDIFFSTORE":
		var args []commandArgument
		store := strings.HasSuffix(m.name, "STORE")
		if store {
			args = append(args, dst)
			key.keyIndex = 1
		}
		args = append(args, integer("numkeys"), many(key))
		if !strings.HasPrefix(m.name, "ZDIFF") {
			args = append(args, option("WEIGHTS", many(arg("weight", "double"))), option("AGGREGATE", choice("aggregate", "SUM", "MIN", "MAX")))
		}
		if !store {
			args = append(args, optional(token("WITHSCORES")))
		}
		return args
	case "BITOP":
		src.keyIndex = 1
		return []commandArgument{choice("operation", "AND", "OR", "XOR", "NOT"), dst, many(src)}
	case "EVAL", "EVALSHA", "EVAL_RO", "EVALSHA_RO":
		script := text("script")
		if strings.HasPrefix(m.name, "EVALSHA") {
			script.name = "sha1"
		}
		return []commandArgument{script, integer("numkeys"), optional(many(key)), optional(many(text("arg")))}
	case "XREAD", "XREADGROUP":
		var args []commandArgument
		if m.name == "XREADGROUP" {
			args = append(args, block("group", "GROUP", text("group"), text("consumer")))
		}
		args = append(args, count, option("BLOCK", integer("milliseconds")))
		if m.name == "XREADGROUP" {
			args = append(args, optional(token("NOACK")))
		}
		return append(args, block("streams", "STREAMS", many(key), many(text("id"))))
	case "SCAN", "HSCAN", "SSCAN", "ZSCAN":
		var args []commandArgument
		if m.name != "SCAN" {
			args = append(args, key)
		}
		args = append(args, integer("cursor"), option("MATCH", text("pattern")), count)
		if m.name == "SCAN" {
			args = append(args, option("TYPE", text("type")))
		}
		return args
	case "COMMAND|INFO", "COMMAND|DOCS":
		return []commandArgument{optional(many(text("command-name")))}
	case "COMMAND|GETKEYS", "COMMAND|GETKEYSANDFLAGS":
		return []commandArgument{text("command"), optional(many(text("arg")))}
	case "COMMAND|LIST":
		return []commandArgument{optional(block("filterby", "FILTERBY", choice("filter", "MODULE", "ACLCAT", "PATTERN"), text("value")))}
	case "KEYS":
		return []commandArgument{text("pattern")}
	case "PING":
		return []commandArgument{optional(text("message"))}
	case "ECHO":
		return []commandArgument{text("message")}
	case "SELECT":
		return []commandArgument{integer("index")}
	}
	// 固定单键命令与全键参数命令直接使用同一份位置描述。
	if len(m.keys) == 1 {
		k := m.keys[0]
		if m.arity == k.index+1 && k.last == 0 {
			return []commandArgument{key}
		}
		if k.index == 1 && k.last == -1 && k.limit == 0 && k.step == 1 {
			return []commandArgument{many(key)}
		}
	}
	return nil
}

func writeCommandArguments(conn redcon.Conn, args []commandArgument) {
	conn.WriteBulkString("arguments")
	conn.WriteArray(len(args))
	for _, a := range args {
		fields := 2
		if a.kind == "key" {
			fields++
		}
		if a.token != "" {
			fields++
		}
		if a.optional || a.multiple {
			fields++
		}
		// 叶子提供 display_text，复合参数提供 arguments。
		writeMapLen(conn, fields+1)
		conn.WriteBulkString("name")
		conn.WriteBulkString(a.name)
		conn.WriteBulkString("type")
		conn.WriteBulkString(a.kind)
		if a.kind == "key" {
			conn.WriteBulkString("key_spec_index")
			conn.WriteInt(a.keyIndex)
		}
		if a.token != "" {
			conn.WriteBulkString("token")
			conn.WriteBulkString(a.token)
		}
		if a.optional || a.multiple {
			conn.WriteBulkString("flags")
			var flags []string
			if a.optional {
				flags = append(flags, "optional")
			}
			if a.multiple {
				flags = append(flags, "multiple")
			}
			writeCommandFlags(conn, flags)
		}
		if len(a.children) != 0 {
			writeCommandArguments(conn, a.children)
		} else {
			conn.WriteBulkString("display_text")
			conn.WriteBulkString(a.name)
		}
	}
}
