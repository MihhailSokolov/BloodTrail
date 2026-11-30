// SPDX-License-Identifier: Apache-2.0

package installer

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MihhailSokolov/BloodTrail/internal/dockerx"
)

// TestInstallGivesTheShutdownSaveTimeToFinish pins the stop grace period the
// override gives the bloodhound service. Docker allows a container 10 s after
// SIGTERM by default and then kills it, while BloodTrail's shutdown save of
// the snapshot file takes about 30 s at 4.9 million nodes, after BloodHound
// has given its daemons up to a minute to stop. The override sets 120 s,
// unless the operator's own configuration already gives the service longer,
// which the override, merged last, would otherwise cut short.
func TestInstallGivesTheShutdownSaveTimeToFinish(t *testing.T) {
	for _, c := range []struct {
		name, own, want string
	}{
		{"no period of the operator's", "", "    stop_grace_period: 120s\n"},
		{"a shorter one of the operator's", `"30s"`, "    stop_grace_period: 120s\n"},
		{"a longer one of the operator's, kept", `"5m"`, ""},
		{"one that cannot be read, kept", `"soon"`, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir, composeFile := setupProject(t)
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(`{"data":{}}`)) }))
			defer api.Close()
			image := "ghcr.io/x/bt:v9.6.0-bt0.1.0"
			base := "docker compose --project-directory " + dir + " -f " + composeFile + " "
			overridePath := filepath.Join(dir, "docker-compose.bloodtrail.yml")
			fake := scriptPGInstall(&dockerx.FakeRunner{}, base, overridePath, image)
			if c.own != "" {
				cfg := composeConfigJSON(upstreamImage, "pg")
				cfg = bytes.Replace(cfg, []byte(`"image":"`+upstreamImage+`"`), []byte(`"image":"`+upstreamImage+`","stop_grace_period":`+c.own), 1)
				fake.Outputs[base+"config --format json"] = cfg
			}
			opts := Options{ComposeFile: composeFile, Image: image, APIURL: api.URL, Yes: true, VerifyTimeout: time.Second,
				Now: func() time.Time { return time.Date(2026, 9, 2, 0, 0, 0, 0, time.UTC) }}
			if err := Install(context.Background(), Deps{Runner: fake, HTTP: api.Client(), Out: &bytes.Buffer{}}, opts); err != nil {
				t.Fatalf("install: %v", err)
			}
			override, err := os.ReadFile(overridePath)
			if err != nil {
				t.Fatal(err)
			}
			if c.want == "" {
				if strings.Contains(string(override), "stop_grace_period") {
					t.Fatalf("the override cuts the operator's own stop grace period short:\n%s", override)
				}
				return
			}
			if !strings.Contains(string(override), c.want) {
				t.Fatalf("the override does not give the shutdown save time (%q missing):\n%s", c.want, override)
			}
		})
	}
}
