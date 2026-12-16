package server

// Tests for the freeze-mutations mode (clientauth-0008).

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/janelia-flyem/dvid/datastore"
	"github.com/janelia-flyem/dvid/storage"
	"github.com/zenazn/goji/web"
)

func TestFreezeLeavesReadOnlyAndFullWrite(t *testing.T) {
	for _, mode := range []struct{ readOnly, fullWrite bool }{{false, false}, {true, false}, {false, true}} {
		restore := SetTestRWMode(mode.readOnly, mode.fullWrite)
		FreezeMutations(true)
		if !MutationsFrozen() {
			t.Errorf("expected mutations frozen after FreezeMutations(true)")
		}
		FreezeMutations(false)
		if MutationsFrozen() {
			t.Errorf("expected mutations not frozen after FreezeMutations(false)")
		}
		if readonly != mode.readOnly || fullwrite != mode.fullWrite {
			t.Errorf("freeze changed modes: readonly %t -> %t, fullwrite %t -> %t",
				mode.readOnly, readonly, mode.fullWrite, fullwrite)
		}
		restore()
	}
}

func TestFreezeStatusDrained(t *testing.T) {
	origQuiet := FreezeQuietPeriod
	FreezeQuietPeriod = 50 * time.Millisecond
	defer func() { FreezeQuietPeriod = origQuiet }()
	defer FreezeMutations(false)

	// A mutation that was admitted before the freeze is still in flight.
	req := httptest.NewRequest(http.MethodPost, "/api/node/abc/kv/key/a", strings.NewReader("v"))
	release, ok := admitMutation(httptest.NewRecorder(), req, false)
	if !ok {
		t.Fatalf("a mutation was refused on a server that is not frozen")
	}
	if s := GetFreezeStatus(); s.Frozen || s.Drained || s.ActiveMutations != 1 {
		t.Errorf("before freeze: unexpected status %+v", s)
	}

	FreezeMutations(true)
	time.Sleep(2 * FreezeQuietPeriod)
	if s := GetFreezeStatus(); !s.Frozen || s.Drained || s.ActiveMutations != 1 {
		t.Errorf("frozen with a mutation in flight: unexpected status %+v", s)
	}

	// A new mutation is refused and does not stay in the count.
	w := httptest.NewRecorder()
	if _, ok := admitMutation(w, req, true); ok {
		t.Errorf("a mutation with admin privileges was admitted on a frozen server")
	}
	if w.Code != http.StatusServiceUnavailable {
		t.Errorf("expected 503 for a mutation on a frozen server, got %d", w.Code)
	}

	release()
	if s := GetFreezeStatus(); !s.Drained || s.ActiveMutations != 0 {
		t.Errorf("after the mutation ended: unexpected status %+v", s)
	}

	// A store write that has begun and not returned, from any goroutine,
	// keeps the server from draining, however long the write takes.  The
	// count of finished writes does not move until it returns.
	_, before, _ := storage.WriteOps()
	storage.BeginWrite()
	time.Sleep(2 * FreezeQuietPeriod)
	if s := GetFreezeStatus(); s.Drained || s.WritesInFlight != 1 || s.WriteOps != before {
		t.Errorf("with a store write in flight past the quiet period: unexpected status %+v (writes before: %d)", s, before)
	}
	if !strings.Contains(GetFreezeStatus().String(), "drained: no") {
		t.Errorf("status text says drained with a store write in flight: %s", GetFreezeStatus().String())
	}

	// When the write returns, the count rises and the quiet period starts again.
	storage.EndWrite()
	if s := GetFreezeStatus(); s.Drained || s.WritesInFlight != 0 || s.WriteOps != before+1 {
		t.Errorf("just after a store write returned: unexpected status %+v (writes before: %d)", s, before)
	}
	time.Sleep(2 * FreezeQuietPeriod)
	if s := GetFreezeStatus(); !s.Drained || s.WriteOps != before+1 {
		t.Errorf("after a quiet period: unexpected status %+v", s)
	}

	// A write that returns at once, like a put into a write batch, also ends
	// the drained state and changes the count.
	storage.NoteWrite()
	if s := GetFreezeStatus(); s.Drained || s.WriteOps != before+2 {
		t.Errorf("after a batch write: unexpected status %+v (writes before: %d)", s, before)
	}
	time.Sleep(2 * FreezeQuietPeriod)
	if s := GetFreezeStatus(); !s.Drained {
		t.Errorf("after a second quiet period: unexpected status %+v", s)
	}
	if !strings.Contains(GetFreezeStatus().String(), "drained: yes") {
		t.Errorf("status text lacks the drained line: %s", GetFreezeStatus().String())
	}
}

// While the server is frozen or read-only, a POST that only reads must not
// reach the HTTP mutation log, which stores the body in the blob store.
func TestMutationLogSkipsReadsWhenFrozenOrReadOnly(t *testing.T) {
	if err := OpenTest(); err != nil {
		t.Fatalf("can't open test server: %v", err)
	}
	defer CloseTest()

	uuid, _ := datastore.NewTestRepo()
	var blobAlias storage.Alias
	stores, err := storage.AllStores()
	if err != nil {
		t.Fatalf("can't get stores: %v", err)
	}
	for alias, store := range stores {
		if _, ok := store.(storage.BlobStore); ok {
			blobAlias = alias
			break
		}
	}
	if blobAlias == "" {
		t.Fatalf("test backend lacks a blob store")
	}
	origMutations := tc.Mutations
	defer func() { tc.Mutations = origMutations }()
	tc.Mutations.Httpstore = "kafka:test-mutations"
	tc.Mutations.Blobstore = blobAlias

	mutationOrder := func() uint64 {
		mutOrderMux.RLock()
		defer mutOrderMux.RUnlock()
		return mutOrderID
	}
	url := fmt.Sprintf("%snode/%s/nj/query", WebAPIPath, uuid)
	post := func(mutates bool) (logged bool) {
		next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {})
		c := web.C{Env: map[interface{}]interface{}{"uuid": uuid, "mutates": mutates}}
		order := mutationOrder()
		w := httptest.NewRecorder()
		mutationsHandler(&c, next).ServeHTTP(w, httptest.NewRequest(http.MethodPost, url, strings.NewReader(`{"a": 1}`)))
		if w.Code != http.StatusOK {
			t.Fatalf("POST: expected 200, got %d: %s", w.Code, w.Body.String())
		}
		return mutationOrder() != order
	}

	if !post(false) {
		t.Errorf("with neither mode on, a POST that reads was not logged; the log must stay as it was")
	}

	FreezeMutations(true)
	before := CaptureTestState(t, uuid)
	if post(false) {
		t.Errorf("frozen: a POST that only reads was logged as a mutation")
	}
	if diff := before.Diff(CaptureTestState(t, uuid)); diff != "" {
		t.Errorf("frozen: a POST that only reads stored its body: %s", diff)
	}
	FreezeMutations(false)

	restore := SetTestRWMode(true, false)
	before = CaptureTestState(t, uuid)
	if post(false) {
		t.Errorf("read-only: a POST that only reads was logged as a mutation")
	}
	if diff := before.Diff(CaptureTestState(t, uuid)); diff != "" {
		t.Errorf("read-only: a POST that only reads stored its body: %s", diff)
	}
	if !post(true) {
		t.Errorf("read-only: a mutation that was admitted was not logged")
	}
	restore()
}

func TestFreezeMutationsCommand(t *testing.T) {
	defer FreezeMutations(false)
	run := func(args ...string) (string, error) {
		reply, err := handleCommand(&datastore.Request{Command: append([]string{"server", "freeze-mutations"}, args...)})
		if err != nil {
			return "", err
		}
		return reply.Text, nil
	}

	text, err := run("on")
	if err != nil || !MutationsFrozen() || !strings.Contains(text, "mutations frozen: true") {
		t.Errorf("on: frozen %t, err %v, text %q", MutationsFrozen(), err, text)
	}
	text, err = run("status")
	if err != nil || !MutationsFrozen() || !strings.Contains(text, "drained: no") {
		t.Errorf("status: frozen %t, err %v, text %q", MutationsFrozen(), err, text)
	}
	text, err = run("off")
	if err != nil || MutationsFrozen() || !strings.Contains(text, "mutations frozen: false") {
		t.Errorf("off: frozen %t, err %v, text %q", MutationsFrozen(), err, text)
	}
	for _, bad := range [][]string{{}, {"maybe"}} {
		if _, err := run(bad...); err == nil {
			t.Errorf("freeze-mutations %v: expected an error", bad)
		}
		if MutationsFrozen() {
			t.Errorf("freeze-mutations %v froze the server", bad)
		}
	}
	if _, err := handleCommand(&datastore.Request{Command: []string{"server", "nonsense"}}); err == nil {
		t.Errorf("server nonsense: expected an error")
	}
}
