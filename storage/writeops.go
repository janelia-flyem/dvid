package storage

import (
	"sync/atomic"
	"time"
)

// A record of the write operations that DVID sends to its stores and logs:
// how many are in flight, how many have finished, and when the latest one
// finished.  Every backend write call and every append to a mutation log is
// recorded, so the three values show whether anything in DVID is still
// writing, whichever goroutine does it.  The server's freeze-mutations
// command reports them.
var (
	writesInFlight atomic.Int64
	writeOps       atomic.Uint64
	lastWriteNano  atomic.Int64
)

// BeginWrite records that DVID is about to change a store or a log.  The
// caller must call EndWrite when the operation has returned, also on error.
func BeginWrite() {
	writesInFlight.Add(1)
}

// EndWrite records that a write operation begun with BeginWrite has returned.
// It counts the operation as finished before it stops counting it as in
// flight, so that a reader of both values never misses it.
func EndWrite() {
	writeOps.Add(1)
	lastWriteNano.Store(time.Now().UnixNano())
	writesInFlight.Add(-1)
}

// NoteWrite records a write that returns at once and that the store may
// apply later, like a put into a write batch.  The flush of the batch is
// recorded with BeginWrite and EndWrite.
func NoteWrite() {
	writeOps.Add(1)
	lastWriteNano.Store(time.Now().UnixNano())
}

// WriteOps returns the number of write operations in flight, the number
// that have finished since the server started, and the time at which the
// latest one finished.  The time is zero if there has been no write.  It
// reads the number in flight first: an operation that it does not see in
// flight has either finished, and is in the count, or begins later.
func WriteOps() (inFlight int64, finished uint64, last time.Time) {
	inFlight = writesInFlight.Load()
	finished = writeOps.Load()
	if nano := lastWriteNano.Load(); nano != 0 {
		last = time.Unix(0, nano)
	}
	return inFlight, finished, last
}
