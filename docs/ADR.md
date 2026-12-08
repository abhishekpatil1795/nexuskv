# Architectural decisions

## 001 · Serialize at the shard

A shard-owned asyncio lock establishes explicit ordering for multi-key commands, eviction and persistence. Per-key locks would improve some workloads at the cost of lock ordering and independent mutation sequencing. A command may complete after a caller times out.

## 002 · Store and replicate resolved effects

Effects encode absolute deadlines, selected eviction victims and quota state. Replaying caller commands could yield different victims or TTLs. The shared format makes replicas and crash recovery easier to compare at the cost of encoding bytes and copying images.

## 003 · Budget quota separately

LRU is applicable to cached objects. Evicting active quota state could reset a request budget. A separate memory budget returns an explicit enforcement error at capacity. Strict quota writes force an fsync under each cache durability setting.

## 004 · Fence offline maintenance

A shared persistent Linux lock and one atomic membership manifest make maintenance inspectable and recoverable on a single host. An online or multi-host design requires a stronger remote fencing primitive and migration coordination.

## 005 · Publish snapshot generations

Switch a manifest pointer atomically once both snapshot and its matching journal are durable. This avoids exposing a torn two-file update. Staging costs disk space and old membership versions are kept for operator inspection.
