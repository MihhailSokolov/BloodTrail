// SPDX-License-Identifier: Apache-2.0

package installer

import (
	"context"
	"fmt"

	"github.com/MihhailSokolov/BloodTrail/internal/dbswitch"
)

// newestMigration is the newest database migration each BloodHound release
// ships (cmd/api/src/database/migration/migrations). A database that has
// applied a later one was last started by a newer release. A release that is
// not listed is not checked.
var newestMigration = map[string]int64{
	"v9.6.0":  20260805120000,
	"v9.7.0":  20260901134902,
	"v9.7.1":  20260901134902,
	"v9.8.0":  20260918160445,
	"v9.9.0":  20261014222926,
	"v9.9.1":  20261014222926,
	"v9.9.2":  20261014222926,
	"v9.10.0": 20261106164808,
	"v9.10.1": 20261106164808,
	"v9.11.0": 20261123153001,
	"v9.11.2": 20261123153001,
}

// checkSchema refuses an image of an older BloodHound release than the one that
// last migrated BloodHound's database (store). It is what an image tag set to
// another release than the running one leads to.
func checkSchema(ctx context.Context, store dbswitch.Store, images ...string) error {
	for _, image := range images {
		if older := olderThanDatabase(ctx, store, image); older != "" {
			return fmt.Errorf("%s; set BLOODHOUND_TAG in .env (or the image in your compose file) to the release that has been running, or a newer one, %s, take the BloodTrail image for that release if you pass --image, and rerun; nothing has been changed", older, hubTagForm)
		}
	}
	return nil
}

// olderThanDatabase says so when image is certainly of an older BloodHound
// release than the one that last migrated BloodHound's database (store), and so
// would come up on a schema it does not know. It is "" otherwise, and so
// without the database's own record, or for a release whose newest migration is
// not known here.
func olderThanDatabase(ctx context.Context, store dbswitch.Store, image string) string {
	release := upstreamTagFromImage(image)
	newest, known := newestMigration[release]
	if !known {
		return ""
	}
	if applied, err := store.SchemaVersion(ctx); err == nil && applied > newest {
		return fmt.Sprintf("the image %s is of BloodHound %s, but a newer release has already migrated this deployment's database (it records migration %d, and the newest one %s has is %d), so BloodHound would come up on a database it does not know",
			image, release, applied, release, newest)
	}
	return ""
}
