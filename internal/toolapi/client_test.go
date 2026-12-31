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

// migrator is BloodHound's migrator behind the tool API: idle until a start
// request reaches it, which then runs until it is cancelled. As in BloodHound,
// it refuses to cancel when it is idle. startErr and statusErr, when set, are
// what the caller sees of those requests in place of the answer.
type migrator struct {
	state     string
	cancels   int
	startErr  func() error
	statusErr func() error
	lost      bool // the start request never reaches the server
}

func (m *migrator) Do(_ context.Context, _, url string) (int, []byte, error) {
	switch url {
	case "http://x/pg-migration/neo-to-pg":
		if !m.lost {
			m.state = StateMigrating
		}
		if m.startErr != nil {
			return 0, nil, m.startErr()
		}
		return http.StatusAccepted, nil, nil
	case "http://x/pg-migration/cancel":
		m.cancels++
		if m.state != StateMigrating {
			return http.StatusInternalServerError, []byte("migrator state is idle but expected one of: [migrating]"), nil
		}
		m.state = StateIdle
		return http.StatusAccepted, nil, nil
	}
	if m.statusErr != nil {
		if err := m.statusErr(); err != nil {
			return 0, nil, err
		}
	}
	return http.StatusOK, []byte(`{"state":"` + m.state + `"}`), nil
}

// TestMigrateCancelsWheneverTheMigrationMayBeRunning covers the other ways to
// stop waiting for a migration that is under way: a start request interrupted,
// or failing, once it had reached the server, and status requests that keep
// failing or fail past the timeout. Each leaves an install that has given up,
// so the migration is cancelled in each.
func TestMigrateCancelsWheneverTheMigrationMayBeRunning(t *testing.T) {
	broken := func() error { return errors.New("curl container: exit status 28") }
	for _, c := range []struct {
		name    string
		api     func(stop context.CancelFunc) *migrator
		timeout time.Duration
	}{
		{"an interrupt during the start request", func(stop context.CancelFunc) *migrator {
			return &migrator{startErr: func() error { stop(); return errors.New("signal: killed") }}
		}, time.Hour},
		{"a start request whose answer is lost", func(context.CancelFunc) *migrator {
			return &migrator{startErr: broken}
		}, time.Hour},
		{"status requests that keep failing", func(context.CancelFunc) *migrator {
			return &migrator{statusErr: broken}
		}, time.Hour},
		{"a status request that fails past the timeout", func(context.CancelFunc) *migrator {
			return &migrator{statusErr: broken}
		}, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx, stop := context.WithCancel(context.Background())
			defer stop()
			api := c.api(stop)
			err := (Client{BaseURL: "http://x", Transport: api}).MigrateNeoToPG(ctx, time.Microsecond, c.timeout)
			if err == nil {
				t.Fatal("the migration is reported as complete")
			}
			if api.state != StateIdle || api.cancels != 1 {
				t.Errorf("the migrator is %q after %d cancel requests; want it cancelled by one", api.state, api.cancels)
			}
			if !contains(err.Error(), "was cancelled on the server") {
				t.Errorf("the error does not say the migration was cancelled: %v", err)
			}
		})
	}
}

// TestMigrateReportsACancelTheServerRefuses is a start request that got
// nowhere: BloodHound's migrator is idle and refuses to cancel, which says
// only that nothing runs yet. The failure reported is still the start's, and
// the message does not claim more than is known.
func TestMigrateReportsACancelTheServerRefuses(t *testing.T) {
	api := &migrator{state: StateIdle, lost: true, startErr: func() error { return errors.New("no route to host") }}
	err := (Client{BaseURL: "http://x", Transport: api}).MigrateNeoToPG(context.Background(), time.Microsecond, time.Hour)
	if err == nil || api.cancels != 1 {
		t.Fatalf("error %v after %d cancel requests; want the start's failure, and one", err, api.cancels)
	}
	for _, want := range []string{"no route to host", "no migration to cancel", "may still"} {
		if !contains(err.Error(), want) {
			t.Errorf("the error does not say %q: %v", want, err)
		}
	}
}

// TestMigrateLeavesARefusedStartAlone pins that a start BloodHound answers
// with a refusal is not followed by a cancel: whatever its migrator is doing
// then is not this install's migration.
func TestMigrateLeavesARefusedStartAlone(t *testing.T) {
	cancels := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/pg-migration/cancel" {
			cancels++
		}
		http.Error(w, "migrator state is migrating but expected one of: [idle]", http.StatusInternalServerError)
	}))
	defer srv.Close()
	err := (Client{BaseURL: srv.URL, Transport: HTTPTransport{Client: srv.Client()}}).MigrateNeoToPG(context.Background(), time.Millisecond, time.Second)
	if err == nil || cancels != 0 {
		t.Errorf("error %v after %d cancel requests; want the refusal, and none", err, cancels)
	}
}
