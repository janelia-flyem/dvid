package server

import (
	"fmt"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/janelia-flyem/dvid/datastore"
	"github.com/janelia-flyem/dvid/dvid"
	"github.com/janelia-flyem/dvid/storage"
	"github.com/zenazn/goji/web"
)

// Frozen mutations: a mode that an operator turns on and off while the
// server runs, to copy its stores.  While it is on, DVID refuses every
// request that mutates, whoever sends it, and serves every request that
// only reads.  It is separate from read-only mode: it has no admin bypass,
// and turning it off changes neither readonly nor fullwrite.

// FreezeQuietPeriod is how long the stores must have seen no write before a
// frozen server counts as drained.  It is a variable so that tests can
// shorten it.
var FreezeQuietPeriod = 30 * time.Second

var (
	mutationsFrozen atomic.Bool
	frozenSinceNano atomic.Int64

	// activeMutations counts the requests in flight that can mutate.
	activeMutations atomic.Int64
)

// FreezeMutations turns the frozen mode on or off.
func FreezeMutations(on bool) {
	if !on {
		mutationsFrozen.Store(false)
		return
	}
	if mutationsFrozen.CompareAndSwap(false, true) {
		frozenSinceNano.Store(time.Now().UnixNano())
	}
}

// MutationsFrozen returns true while the frozen mode is on.
func MutationsFrozen() bool {
	return mutationsFrozen.Load()
}

// FreezeStatus describes the frozen mode and what is still writing.
type FreezeStatus struct {
	Frozen          bool
	ActiveMutations int64         // requests in flight that can mutate
	WritesInFlight  int64         // store and log writes that have begun and not returned
	WriteOps        uint64        // store and log writes finished since the server started
	LastWrite       time.Time     // when the latest write finished; zero if there has been none
	Quiet           time.Duration // time since the latest write finished, or since the freeze if that is later
	Drained         bool          // frozen, nothing in flight, and quiet for FreezeQuietPeriod
}

// GetFreezeStatus returns the current FreezeStatus.
func GetFreezeStatus() FreezeStatus {
	var s FreezeStatus
	s.Frozen = mutationsFrozen.Load()
	s.ActiveMutations = activeMutations.Load()
	writes := storage.GetWriteStats()
	s.WritesInFlight, s.WriteOps, s.LastWrite = writes.InFlight, writes.Finished, writes.Last
	if !s.Frozen {
		return s
	}
	since := time.Unix(0, frozenSinceNano.Load())
	if s.LastWrite.After(since) {
		since = s.LastWrite
	}
	s.Quiet = writes.At.Sub(since)
	s.Drained = s.ActiveMutations == 0 && s.WritesInFlight == 0 && s.Quiet >= FreezeQuietPeriod
	return s
}

// String gives the status as the freeze-mutations command prints it.
func (s FreezeStatus) String() string {
	last := "none since the server started"
	if !s.LastWrite.IsZero() {
		last = s.LastWrite.Format(time.RFC3339)
	}
	text := fmt.Sprintf("mutations frozen: %t\nmutating requests in flight: %d\nstore writes in flight: %d\nstore writes finished: %d\nlast store write: %s\n",
		s.Frozen, s.ActiveMutations, s.WritesInFlight, s.WriteOps, last)
	if !s.Frozen {
		return text
	}
	text += fmt.Sprintf("quiet for: %s\n", s.Quiet.Round(time.Second))
	if s.Drained {
		text += fmt.Sprintf("drained: yes (note the store writes finished, %d; after the copy this status must show the same number and \"drained: yes\")\n", s.WriteOps)
	} else {
		text += fmt.Sprintf("drained: no (needs no mutating request and no store write in flight, and %s without a store write)\n", FreezeQuietPeriod)
	}
	return text
}

// requestMutates returns true if the request can change stored data.  A
// request to a data instance is classified by its datatype, so a POST that
// only reads, like neuronjson /query, is not a mutation.  Any other request
// is classified by its method.  It fails closed for an unknown instance.
func requestMutates(c *web.C, r *http.Request, uuid dvid.UUID) bool {
	if isReadMethod(r.Method) {
		return false
	}
	dataname := c.URLParams["dataname"]
	if dataname == "" {
		return true
	}
	data, err := datastore.GetDataByUUIDName(uuid, dvid.InstanceName(dataname))
	if err != nil {
		return true
	}
	return data.IsMutationRequest(r.Method, c.URLParams["keyword"])
}

// admitMutation decides whether a mutating request may proceed.  If it may,
// the caller must call release when the request has been handled.  If not,
// admitMutation has already written the refusal.
//
// The request is counted before the frozen flag is read, and FreezeMutations
// sets the flag before anyone reads the count, so no request can pass
// unseen between the two.
func admitMutation(w http.ResponseWriter, r *http.Request, adminPriv bool) (release func(), ok bool) {
	activeMutations.Add(1)
	if mutationsFrozen.Load() {
		activeMutations.Add(-1)
		msg := "Server has frozen mutations for maintenance and serves only requests that read"
		dvid.Errorf("%s: %s %s\n", msg, r.Method, r.URL.Path)
		http.Error(w, msg, http.StatusServiceUnavailable)
		return nil, false
	}
	if readonly && !adminPriv {
		activeMutations.Add(-1)
		BadRequest(w, r, "Server in read-only mode and will only accept requests that do not mutate data")
		return nil, false
	}
	return func() { activeMutations.Add(-1) }, true
}

// skipMutationLog returns true for a request that must not reach the HTTP
// mutation log: one that does not mutate, on a server that is read-only or
// frozen.  Logging it would write to the blob store and the log.
func skipMutationLog(c *web.C) bool {
	if !readonly && !mutationsFrozen.Load() {
		return false
	}
	mutates, known := c.Env["mutates"].(bool)
	return known && !mutates
}
