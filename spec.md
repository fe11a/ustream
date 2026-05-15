# ustream
process commands serially in a one main event loop
no lock contention
predictable performance
easier consistency

millions of ops/sec
non-blocked io with multiplexeded epoll/kqueue so one thread can handle many concurrent clients efficiently.

atomic ops as execution is serialized

