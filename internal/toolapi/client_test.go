// SPDX-License-Identifier: Apache-2.0

package toolapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

func TestMigrateNeoToPGHappyPath(t *testing.T) {
	var polls atomic.Int32
	var calls []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls = append(calls, r.Method+" "+r.URL.Path)
		switch r.Method + " " + r.URL.Path {
		case "PUT /pg-migration/neo-to-pg":
			w.WriteHeader(http.StatusAccepted)
		case "GET /pg-migration/status":
			if polls.Add(1) < 3 {
				_, _ = w.Write([]byte(`{"state":"migrating"}`))
			} else {
				_, _ = w.Write([]byte(`{"state":"idle"}`))
			}
		case "PUT /graph-db/switch/pg":
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := Client{BaseURL: srv.URL, Transport: HTTPTransport{Client: srv.Client()}}
	if err := c.MigrateNeoToPG(context.Background(), time.Millisecond, time.Second); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if calls[0] != "PUT /pg-migration/neo-to-pg" || calls[len(calls)-1] != "PUT /graph-db/switch/pg" {
		t.Fatalf("unexpected call order: %v", calls)
	}
	if polls.Load() < 3 {
		t.Fatalf("expected at least 3 polls, got %d", polls.Load())
	}
}

func TestMigrateFailsWhenStartRejected(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"errors":[{"message":"migration already running"}]}`, http.StatusConflict)
	}))
	defer srv.Close()
	c := Client{BaseURL: srv.URL, Transport: HTTPTransport{Client: srv.Client()}}
	err := c.MigrateNeoToPG(context.Background(), time.Millisecond, time.Second)
	if err == nil || !contains(err.Error(), "409") {
		t.Fatalf("expected a 409 error, got %v", err)
	}
}

func TestWaitUntilIdleTimesOut(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"state":"migrating"}`))
	}))
	defer srv.Close()
	c := Client{BaseURL: srv.URL, Transport: HTTPTransport{Client: srv.Client()}}
	if err := c.WaitUntilIdle(context.Background(), time.Millisecond, 20*time.Millisecond); err == nil {
		t.Fatal("expected timeout error")
	}
}

func contains(s, sub string) bool { return len(s) >= len(sub) && (s == sub || indexOf(s, sub) >= 0) }
func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}

// TestMigrateCancelsAMigrationItStopsWaitingFor pins that the migration is
// cancelled on the server when the installer stops waiting for it -- past
// --migration-timeout, or on Ctrl-C -- rather than left inserting into
// PostgreSQL behind an install that has already reported failure. The cancel
// is sent on a context of its own, since an interrupted one is already done.
func TestMigrateCancelsAMigrationItStopsWaitingFor(t *testing.T) {
	for _, c := range []struct {
		name   string
		ctx    func() (context.Context, context.CancelFunc)
		expect string
	}{
		{"the timeout", func() (context.Context, context.CancelFunc) { return context.WithCancel(context.Background()) }, "still"},
		{"an interrupt", func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.Background(), 50*time.Millisecond)
		}, "deadline"},
	} {
		t.Run(c.name, func(t *testing.T) {
			var cancelled atomic.Bool
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.Method + " " + r.URL.Path {
				case "PUT /pg-migration/neo-to-pg":
					w.WriteHeader(http.StatusAccepted)
				case "GET /pg-migration/status":
					_, _ = w.Write([]byte(`{"state":"migrating"}`))
				case "PUT /pg-migration/cancel":
					cancelled.Store(true)
					w.WriteHeader(http.StatusAccepted)
				default:
					t.Errorf("unexpected call %s %s", r.Method, r.URL.Path)
				}
			}))
			defer srv.Close()
			ctx, stop := c.ctx()
			defer stop()
			timeout := 20 * time.Millisecond
			if c.name == "an interrupt" {
				timeout = time.Hour
			}
			cl := Client{BaseURL: srv.URL, Transport: HTTPTransport{Client: srv.Client()}}
			err := cl.MigrateNeoToPG(ctx, 5*time.Millisecond, timeout)
			if err == nil || !contains(err.Error(), c.expect) {
				t.Fatalf("expected the wait to fail (%s), got %v", c.expect, err)
			}
			if !cancelled.Load() {
				t.Fatal("the migration was left running on the server")
			}
			if !contains(err.Error(), "cancelled") {
				t.Errorf("the error does not say the migration was cancelled: %v", err)
			}
		})
	}
}

// flakyStatus is a tool API whose status requests answer with states in turn,
// "" standing for a request that fails, and with the last one from then on.
type flakyStatus struct {
	states []string
	asked  int
	onFail func()
}

func (f *flakyStatus) Do(_ context.Context, method, _ string) (int, []byte, error) {
	if method != http.MethodGet {
		return http.StatusAccepted, nil, nil
	}
	state := f.states[min(f.asked, len(f.states)-1)]
	f.asked++
	if state == "" {
		if f.onFail != nil {
			f.onFail()
		}
		return 0, nil, errors.New("docker: Error response from daemon: timeout")
	}
	return http.StatusOK, []byte(`{"state":"` + state + `"}`), nil
}

// TestWaitUntilIdleToleratesFailedPolls pins how a migration of hours survives
// a status request that fails: five in a row are asked again, the sixth is
// returned, and an answer in between starts the count over.
func TestWaitUntilIdleToleratesFailedPolls(t *testing.T) {
	five := []string{"", "", "", "", ""}
	for _, c := range []struct {
		name   string
		states []string
		ok     bool
		asked  int
	}{
		{"five in a row", append(slices.Clone(five), StateIdle), true, 6},
		{"five in a row, twice", slices.Concat(five, []string{StateMigrating}, five, []string{StateIdle}), true, 12},
		{"six in a row", append(slices.Clone(five), "", StateIdle), false, 6},
	} {
		t.Run(c.name, func(t *testing.T) {
			api := &flakyStatus{states: c.states}
			err := (Client{BaseURL: "http://x", Transport: api}).WaitUntilIdle(context.Background(), time.Microsecond, time.Hour)
			if (err == nil) != c.ok || api.asked != c.asked {
				t.Errorf("asked %d times, error %v; want %d times, success %v", api.asked, err, c.asked, c.ok)
			}
			if err != nil && !contains(err.Error(), "daemon: timeout") {
				t.Errorf("the error is not the failed request's: %v", err)
			}
		})
	}
}

// TestWaitUntilIdleStopsAtAnInterruptedPoll pins that an interrupt, which is
// what makes the request under way fail, is not taken for a failed poll.
func TestWaitUntilIdleStopsAtAnInterruptedPoll(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	api := &flakyStatus{states: []string{""}, onFail: cancel}
	if err := (Client{BaseURL: "http://x", Transport: api}).WaitUntilIdle(ctx, time.Hour, time.Hour); err == nil || api.asked != 1 {
		t.Errorf("asked %d times, error %v; want one request and its error", api.asked, err)
	}
}
