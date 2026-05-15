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

we can then issue commands to it via. TCP like Redis

    create-topic <topic-name> --partition-count 4 --retention-ms <retention time>

publishing messages:

    publish <topic-name> --key <key bytes> --value <value bytes>

register as a consumer of a topic

    subscribe <topic-name> --group-id <group id>

poll for a message

    poll <topic-name> # not sure on args here

commit an offset in the group

    commit <topic-name> # not sure on the offset stuff yet?