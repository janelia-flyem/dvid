package storage

import (
	"sync"
	"time"
)

// WriteStats is a record of the write operations that DVID sends to its
// stores and logs.  Every backend write call and every append to a mutation
// log is recorded, so it shows whether anything in DVID is still writing,
// whichever goroutine does it.  The server's freeze-mutations command
// reports it.
type WriteStats struct {
	InFlight int64     // operations that have begun and not returned
	Finished uint64    // operations that have returned since the server started
	Last     time.Time // when the latest one returned; zero if there has been none
	At       time.Time // when this record was read
}

// writes is guarded by a mutex, so that its values always belong together.
// No store operation runs while the mutex is held.
var writes struct {
	sync.Mutex
	inFlight int64
	finished uint64
	last     time.Time
}

// BeginWrite records that DVID is about to change a store or a log.  The
// caller must defer EndWrite right after it, so that the operation is also
// ended on an error and on a panic that a caller recovers.
func BeginWrite() {
	writes.Lock()
	writes.inFlight++
	writes.Unlock()
}

// EndWrite records that a write operation begun with BeginWrite has returned.
func EndWrite() {
	writes.Lock()
	writes.inFlight--
	writes.finished++
	writes.last = time.Now()
	writes.Unlock()
}

// GetWriteStats returns the record of write operations at one moment.
func GetWriteStats() WriteStats {
	writes.Lock()
	defer writes.Unlock()
	return WriteStats{
		InFlight: writes.inFlight,
		Finished: writes.finished,
		Last:     writes.last,
		At:       time.Now(),
	}
}
