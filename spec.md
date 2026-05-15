# ustream
process commands serially in a one main event loop
no lock contention
predictable performance
easier consistency

millions of ops/sec
non-blocked io with multiplexeded epoll/kqueue so one thread can handle many concurrent clients efficiently.

atomic ops as execution is serialized

## how it works?
we start the ustream bus

    ./ustream

we can then issue commands to it via. TCP like Redis. a unary protocol. one request -> one response.

    create-topic <topic-name> --partition-count 4 --retention-ms <retention time>

publishing messages:

    publish <topic-name> --key <key bytes> --value <value bytes>

### consumption
register as a consumer of a topic

    subscribe <topic-name> --group-id <group id>

we will then be returned virtual shards.
generation number.

### polling
poll for a message

    poll <topic> <shard> <offs> <max records> <timeout>

returns:

next_offset, records;

### offset management
commit an offset in the group

    commit
        group_id
        topic
        shard
        offset
        generation

response: OK

records are managed in segments. 
log striping is used to break smaller segments to balance i/o load.

## segments and log striping
segment is a sequence of records
segments can be active or sealed.
records in a segment are stamped with a logical offset relative to the start of the segment.

segments can be sealed due to replica failure or the segment exceeding a size of 1gb or being active
for over an hour.

### ranges
ranges are a sequence of segments associated with a contiguous range of a keyspace.
ranges can either be active or sealed.
an active range could have no segments at all, only sealed segments, or could have its most recently segment be active.

### topics
topics are named collections of ranges that cover a whole key-space.
split a range seals that range and creates two new ranges.
merging two seals those two ranges and creates a new child range.

a range can only be merged with its unique buddy range (the same way the buddy allocator algo. works).
topics can be sealed or deleted.
sealing a topic seals all of its ranges.
deleting a topic deletes all of its ranges.

### log striping
log striping is a way of breaking a log into smaller segments to balance IO load
these chunks have their own replica sets as opposed to the log
segments are created relatively often. existing segments do not need to be moved onto new brokers
new brokers organically become segment replicas of new segments.

### segment storage
write-ahead log based.
file per segment. direct i/o
sparse index in rocksdb?
appends accumulate in a batch until sufficient time has passed, e.g. 10ms, batch exceeds configurable size, or
batch exceeds configurable number of appends.
flush batch is a sync write to WAL, records to 1 or more seg files, fsync the files, update the index.
direct i/o avoids double buffering. consistent state across fsyncs.


## impl notes

Phase 1
    fixed virtual shards
    append-only segments
    long polling
    consumer groups
    offset commits
    replication optional

Do NOT implement:

    dynamic splits
    merges
    streaming protocols
    lineage cursors
    SWIM
    raft metadata sharding

Phase 2

    segment striping
    segment-level replication
    background balancing
    leader election

Phase 3

    dynamic shard splitting
    lineage tracking
    virtualized metadata
    topology evolution