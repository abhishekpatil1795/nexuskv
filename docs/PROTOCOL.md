# RESP2 subset

Clients send flat arrays of 1–128 bulk strings. Each header ends in CRLF. Bulk lengths count bytes and the payload has a trailing CRLF. Replies use simple strings, prefixed errors, signed integers, bulk strings, ordered arrays and null bulk strings. The SDK also decodes null arrays. Inline commands, incoming null arguments and nested request arrays are unsupported. Malformed wire frames close the connection. Correctly framed application errors leave it open.

The GET request for hello is encoded as `*2\r\n$3\r\nGET\r\n$5\r\nhello\r\n`. Commands and SET options are case-insensitive ASCII. Keys are nonempty binary strings and values may be empty. Default maxima are 1 KiB per key, 1 MiB per value and 2 MiB per frame. Numeric arguments are signed 64-bit decimal with optional minus. Invalid, overflowing and oversized inputs produce explicit errors.

| Command | Behavior |
| --- | --- |
| AUTH token | OK or NOAUTH. TCP session authentication. |
| PING [payload] | Simple PONG or the original binary payload. |
| GET key | Binary value or null. |
| SET key value [NX or XX] [EX seconds, PX milliseconds, or KEEPTTL] | OK or null for failed condition. Positive new TTL, cleared by default. Options may be reordered without duplicates. |
| SETNX key value | 1 if stored, 0 if already present. |
| DEL key ... | Number of unique existing keys removed. |
| EXISTS key ... | Number of argument positions with existing keys. |
| INCR key, DECR key | Signed updated integer. Missing starts at zero. Keeps existing TTL. |
| EXPIRE key seconds, PEXPIRE key milliseconds | 1 for existing key. Non-positive duration deletes immediately. |
| TTL key, PTTL key | Whole seconds rounded down or milliseconds. -1 means persistent and -2 means missing. |
| PERSIST key | 1 if an existing TTL was removed. |
| MGET key ... | Values and nulls in request order. |
| MSET key value ... | Atomic update, with last assignment winning for duplicate keys. Clears previous TTLs. |
| SCAN cursor [count] | Array of next cursor and a key array. Begin at 0 and finish when response cursor is 0. Count of 1–256 bounds inspected slots, so empty pages may precede completion. |
| DBSIZE | Physical entry count after a bounded expiry pass. It can include keys pending cleanup. |
| INFO | Bulk shard summaries. |
| RATE_LIMIT identity policy cost [request_id] | Array of allowed flag, remaining, retry milliseconds, reset milliseconds, policy name and algorithm. |

SCAN has weak consistency. Restart or membership change invalidates cursors. Multi-key commands return CROSSSHARD before execution if owners differ. Other codes include ERR, NOAUTH, NOPERM, OOM, PROTO, BUSY, LIMIT, STALE and UNAVAILABLE. A mutation that returns UNAVAILABLE after dispatch may have committed.

HTTP performs the same operations via the router. PUT uses Base64 and optional positive TTL in milliseconds. Errors have the shape `{"error":{"code":"...","message":"..."}}`. Missing keys return 404. See the OpenAPI schema for route parameters and the [rate-limit response](RATE_LIMITING.md).
