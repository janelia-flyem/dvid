package tests_integration

// Tests for the freeze-mutations mode and for read-only mode blocking only
// what a datatype calls a mutation (clientauth-0008).

import (
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/janelia-flyem/dvid/datastore"
	"github.com/janelia-flyem/dvid/dvid"
	"github.com/janelia-flyem/dvid/server"
	"github.com/janelia-flyem/dvid/storage"

	_ "github.com/janelia-flyem/dvid/datatype/keyvalue"
	_ "github.com/janelia-flyem/dvid/datatype/neuronjson"
	_ "github.com/janelia-flyem/dvid/datatype/roi"
)

type freezeFixture struct {
	uuid dvid.UUID
}

func newFreezeFixture(t *testing.T) freezeFixture {
	uuid, _ := datastore.NewTestRepo()
	server.CreateTestInstance(t, uuid, "keyvalue", "kv", dvid.NewConfig())
	server.CreateTestInstance(t, uuid, "neuronjson", "nj", dvid.NewConfig())
	server.CreateTestInstance(t, uuid, "roi", "roi", dvid.NewConfig())
	f := freezeFixture{uuid}
	server.TestHTTP(t, "POST", f.url("kv/key/a"), strings.NewReader("one"))
	return f
}

func (f freezeFixture) url(path string) string {
	return fmt.Sprintf("%snode/%s/%s", server.WebAPIPath, f.uuid, path)
}

// status sends a request and returns its status code.
func (f freezeFixture) status(t *testing.T, method, url, body string) int {
	t.Helper()
	return server.TestHTTPResponse(t, method, url, strings.NewReader(body)).Code
}

// expectReadsServed checks the requests that only read: GET, HEAD, and the
// two POSTs that neuronjson and roi mark as reads.
func (f freezeFixture) expectReadsServed(t *testing.T, mode string) {
	t.Helper()
	if got := string(server.TestHTTP(t, "GET", f.url("kv/key/a"), nil)); got != "one" {
		t.Errorf("%s: GET returned %q, expected \"one\"", mode, got)
	}
	for _, read := range []struct{ method, path, body string }{
		{"HEAD", "kv/key/a", ""},
		{"POST", "nj/query", `{"a": 1}`},
		{"POST", "roi/ptquery", `[[1,2,3]]`},
	} {
		if code := f.status(t, read.method, f.url(read.path), read.body); code != http.StatusOK {
			t.Errorf("%s: %s %s returned %d, expected 200", mode, read.method, read.path, code)
		}
	}
}

func TestFreezeMutationsRefusesWritesAndServesReads(t *testing.T) {
	if err := server.OpenTest(); err != nil {
		t.Fatalf("can't open test server: %v", err)
	}
	defer server.CloseTest()
	defer server.SetTestMutationJSONStore(t.TempDir())()

	f := newFreezeFixture(t)
	server.SetAdminToken("freeze-admin")
	defer server.SetAdminToken("")

	server.FreezeMutations(true)
	defer server.FreezeMutations(false)

	before := server.CaptureTestState(t, f.uuid)
	writesBefore := storage.GetWriteStats().Finished

	admin := "?admintoken=freeze-admin"
	for _, write := range []struct{ method, url, body string }{
		{"POST", f.url("kv/key/a"), "two"},
		{"POST", f.url("kv/key/a") + admin, "two"},
		{"DELETE", f.url("kv/key/a") + admin, ""},
		{"POST", f.url("kv/blobstore") + admin, "a blob"},
		{"POST", f.url("nj/key/1000") + admin, `{"bodyid": 1000}`},
		{"POST", f.url("log") + admin, `{"log": ["a line"]}`},
		{"POST", f.url("commit") + admin, `{"note": "a commit"}`},
		{"POST", fmt.Sprintf("%srepo/%s/instance", server.WebAPIPath, f.uuid) + admin, `{"typename": "keyvalue", "dataname": "kv2"}`},
		{"POST", fmt.Sprintf("%srepos", server.WebAPIPath) + admin, `{"alias": "another"}`},
	} {
		if code := f.status(t, write.method, write.url, write.body); code != http.StatusServiceUnavailable {
			t.Errorf("frozen: %s %s returned %d, expected 503", write.method, write.url, code)
		}
	}
	f.expectReadsServed(t, "frozen")

	if diff := before.Diff(server.CaptureTestState(t, f.uuid)); diff != "" {
		t.Errorf("frozen: stored state changed: %s", diff)
	}
	if writesAfter := storage.GetWriteStats().Finished; writesAfter != writesBefore {
		t.Errorf("frozen: the store write count went from %d to %d", writesBefore, writesAfter)
	}
	if s := server.GetFreezeStatus(); !s.Frozen || s.ActiveMutations != 0 {
		t.Errorf("frozen: unexpected status %+v", s)
	}

	server.FreezeMutations(false)
	server.TestHTTP(t, "POST", f.url("kv/key/a"), strings.NewReader("two"))
	if got := string(server.TestHTTP(t, "GET", f.url("kv/key/a"), nil)); got != "two" {
		t.Errorf("after the freeze: GET returned %q, expected \"two\"", got)
	}
	if writesAfter := storage.GetWriteStats().Finished; writesAfter <= writesBefore {
		t.Errorf("after the freeze: a POST did not raise the store write count (%d)", writesAfter)
	}
}

func TestReadOnlyModeBlocksOnlyMutations(t *testing.T) {
	if err := server.OpenTest(); err != nil {
		t.Fatalf("can't open test server: %v", err)
	}
	defer server.CloseTest()
	defer server.SetTestMutationJSONStore(t.TempDir())()

	f := newFreezeFixture(t)
	server.SetAdminToken("readonly-admin")
	defer server.SetAdminToken("")
	defer server.SetTestRWMode(true, false)()

	before := server.CaptureTestState(t, f.uuid)
	for _, write := range []struct{ method, path, body string }{
		{"POST", "kv/key/a", "two"},
		{"DELETE", "kv/key/a", ""},
		{"POST", "nj/key/1000", `{"bodyid": 1000}`},
		{"POST", "log", `{"log": ["a line"]}`},
	} {
		if code := f.status(t, write.method, f.url(write.path), write.body); code != http.StatusBadRequest {
			t.Errorf("read-only: %s %s returned %d, expected 400", write.method, write.path, code)
		}
	}
	f.expectReadsServed(t, "read-only")
	if diff := before.Diff(server.CaptureTestState(t, f.uuid)); diff != "" {
		t.Errorf("read-only: stored state changed: %s", diff)
	}

	// Read-only mode keeps its admin bypass.
	if code := f.status(t, "POST", f.url("kv/key/a")+"?admintoken=readonly-admin", "two"); code != http.StatusOK {
		t.Errorf("read-only: a POST with the admin token returned %d, expected 200", code)
	}
	if got := string(server.TestHTTP(t, "GET", f.url("kv/key/a"), nil)); got != "two" {
		t.Errorf("read-only: GET returned %q after the admin POST, expected \"two\"", got)
	}
}
