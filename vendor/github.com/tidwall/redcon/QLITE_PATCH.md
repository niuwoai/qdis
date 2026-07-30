# QLite redcon hot-path patch

This directory vendors `github.com/tidwall/redcon` v1.6.2 with a local RESP
reader optimization:

- reuse command, argument, and parser-mark scratch buffers per connection;
- let parsed commands reference the connection read buffer instead of copying
  the complete RESP frame.
- read directly into redcon's own growable buffer instead of passing through a
  second 4 KiB `bufio.Reader` buffer.
- compact an unread suffix at the 4 KiB boundary and reuse retained capacity,
  avoiding periodic 8 KiB allocations in a steady P=1 stream.

QLite's handler consumes commands synchronously on redcon's per-connection
goroutine. Transaction/AOF paths copy arguments before retaining them, and the
subscriber loop consumes a detached command before reading the next one. These
properties are required for the zero-copy frame lifetime to remain safe.

Running `go mod vendor` overwrites this patch. Reapply the changes in
`redcon.go` and run the Redis package, race, Pub/Sub, transaction, compatibility,
and RESP pipeline tests after dependency updates.
