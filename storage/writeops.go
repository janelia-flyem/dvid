package storage

import (
	"sync/atomic"
	"time"
)

// A count of the write operations that DVID has sent to its stores and
// logs, and the time of the latest one.  Every backend write call and every
// append to a mutation log calls NoteWrite, so the pair shows whether
// anything in DVID is still writing, whichever goroutine does it.  The
// server's freeze-mutations command reports both.
var (
	writeOps      atomic.Uint64
	lastWriteNano atomic.Int64
)

// NoteWrite records that DVID is about to write to a store or a log.
func NoteWrite() {
	writeOps.Add(1)
	lastWriteNano.Store(time.Now().UnixNano())
}

// WriteOps returns the number of writes noted since the server started, and
// the time of the latest one.  The time is zero if there has been no write.
func WriteOps() (n uint64, last time.Time) {
	n = writeOps.Load()
	if nano := lastWriteNano.Load(); nano != 0 {
		last = time.Unix(0, nano)
	}
	return n, last
}
