// SPDX-License-Identifier: Apache-2.0

// case_mapping_check.go settles, once at startup, how far the interpreter may
// compute toLower() and toUpper() -- and match a `(?i)` regular expression --
// in Go for the database it reads (interpret.CaseMapping). dawgs lowers
// toLower(x) to PostgreSQL's lower(x), which maps by the database's ctype and
// locale provider, so the answer is the database's, not Go's: the C ctype
// maps ASCII letters only, a Turkic locale maps `I` to `ı`, ICU applies full
// case mapping, and a libc UTF-8 ctype maps by the C library's own Unicode
// tables. The check reads the settings and asks PostgreSQL what it makes of
// a few strings, and the verdict is what the interpreter serves by:
//
//   - CaseMappingNone when the check cannot run, or ASCII letters do not map
//     (or match case-insensitively) as they do in Go;
//   - CaseMappingUnicode on a vetted libc UTF-8 ctype (caseMappingVettedCtype)
//     whose C library is a vetted glibc (caseMappingGlibcVetted) and maps a
//     sample of non-ASCII letters as Go does;
//   - CaseMappingASCII otherwise.

package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/interpret"
)

// caseMappingCheckTimeout bounds the whole check: a check still waiting when
// it expires fails, which leaves the verdict at CaseMappingNone.
const caseMappingCheckTimeout = 30 * time.Second

// caseMappingSettingsSQL reads the current database's locale settings.
// to_jsonb keeps the one statement valid on every PostgreSQL release:
// datlocprovider exists from 15 (before it, every database is libc), and the
// ICU or builtin locale is daticulocale in 15 and 16, datlocale from 17.
const caseMappingSettingsSQL = `select coalesce(to_jsonb(d) ->> 'datlocprovider', 'c'), d.datctype,
coalesce(to_jsonb(d) ->> 'datlocale', to_jsonb(d) ->> 'daticulocale', ''), pg_encoding_to_char(d.encoding),
current_setting('server_version_num')
from pg_database d where d.datname = current_database()`

// caseMappingVersionSQL reads the version of the library that provides the
// database's collation -- for libc, glibc's own version -- as it is now, not
// as recorded when the database was created. PostgreSQL 15 and later.
const caseMappingVersionSQL = `select coalesce(pg_database_collation_actual_version(d.oid), '')
from pg_database d where d.datname = current_database()`

// caseMappingSample is a string of letters from many scripts, every one
// assigned by Unicode 14.0, whose lower() and upper() are compared with Go's:
// Latin-1 and its sharp s (a simple mapping keeps it; a full one makes
// upper('ß') `SS`), the Turkic dotted and dotless i, a titlecase digraph,
// Greek with a final sigma (a full mapping lowercases a word-final Σ to ς),
// Cyrillic, Armenian, Georgian, Cherokee, Deseret, Osage, Adlam, and pairs
// Unicode 13.0 and 14.0 added (U+A7C7, U+2C2F, U+A7C0, U+A7D0, U+10570), which
// a C library older than Unicode 14.0 does not map.
const caseMappingSample = "ÀÉÎÕÜàéîõüßẞÿŸİıǅΑΣάσςЖжԱաႠაᎠꭰ𐐀𐐨𐒰𐓘𞤀𞤢ꟇꟈⰯⱟꟀꟁꟐꟑ𐕰𐖗 ΑΣ"

// caseMappingProbeSQL asks PostgreSQL to map the ASCII alphabet both ways,
// to match ASCII letters case-insensitively in a regular expression, and to
// map caseMappingSample. A Turkic locale fails the first: it lowers `I` to
// `ı`. The second asks directly whether `(?i)` pairs ASCII letters as Go
// does, whatever rules PostgreSQL's regular expressions apply to them.
const caseMappingProbeSQL = `select lower('ABCDEFGHIJKLMNOPQRSTUVWXYZ'), upper('abcdefghijklmnopqrstuvwxyz'),
'I' ~ '(?i)i' and 'i' ~ '(?i)I' and 'Q' ~ '(?i)q' and not 'İ' ~ '(?i)i' and not 'ı' ~ '(?i)I',
lower('` + caseMappingSample + `'), upper('` + caseMappingSample + `')`

// caseMappingVettedCtype matches the libc ctypes whose case mapping beyond
// ASCII is vetted: the English locales, whose LC_CTYPE is glibc's i18n table
// (en_US.utf8 is the postgres image's default). Other libc locales are served
// for ASCII only: most share the table, but Turkic and a few others do not.
var caseMappingVettedCtype = regexp.MustCompile(`^en_[A-Z]{2}\.(?i:utf-?8)$`)

// caseMappingGlibcVetted reports whether version is a glibc whose Unicode
// tables are no older than Unicode 14.0, the repertoire the interpreter serves
// (caseMappingServed), and no newer than the newest checked against Go's
// mapping code point by code point: glibc 2.35 and 2.36 have Unicode 14.0,
// and glibc 2.41 has Unicode 16.0 -- the Debian trixie glibc of the
// postgres:18 image BloodHound's compose file names in v9.6.0 to v9.10.1.
// The 14.0 floor is for PostgreSQL run elsewhere on an older distribution,
// and for the engine's own build: Go 1.26 has Unicode 15.0. An older glibc
// lacks mappings Unicode 13.0 and 14.0 added; a newer one may map characters
// no Go release's tables do yet, so both are served for ASCII only until
// they have been checked. PostgreSQL 14 cannot report the version
// (pg_database_collation_actual_version arrived in 15), nor can a C library
// other than glibc (musl, in the alpine images), nor the C.UTF-8 ctype, which
// PostgreSQL gives no version: all of them get ASCII.
func caseMappingGlibcVetted(version string) bool {
	major, minor, ok := strings.Cut(strings.TrimSpace(version), ".")
	if !ok {
		return false
	}
	maj, err1 := strconv.Atoi(major)
	mnr, err2 := strconv.Atoi(minor)
	return err1 == nil && err2 == nil && maj == 2 && mnr >= 35 && mnr <= 41
}

// caseMappingObservation is what the check read from the database.
type caseMappingObservation struct {
	provider, ctype, locale, encoding, glibc string

	asciiLower, asciiUpper string
	asciiFolds             bool
	sampleLower            string
	sampleUpper            string
}

// verdict classifies o (see the file comment).
func (o caseMappingObservation) verdict() interpret.CaseMapping {
	if o.asciiLower != "abcdefghijklmnopqrstuvwxyz" || o.asciiUpper != "ABCDEFGHIJKLMNOPQRSTUVWXYZ" || !o.asciiFolds {
		return interpret.CaseMappingNone
	}
	if o.provider == "c" && o.encoding == "UTF8" && caseMappingVettedCtype.MatchString(o.ctype) &&
		caseMappingGlibcVetted(o.glibc) &&
		o.sampleLower == strings.ToLower(caseMappingSample) && o.sampleUpper == strings.ToUpper(caseMappingSample) {
		return interpret.CaseMappingUnicode
	}
	return interpret.CaseMappingASCII
}

// checkCaseMapping runs the check and records its verdict for every query
// served from now on (caseMappingVerdict). It runs from the dialect
// self-check (confirmDialect), once the probes have confirmed the dialect and
// before the dialect is stored as confirmed, so before the first snapshot is
// published.
//
// A check that could not run for a reason a later run can get past
// (transientProbeError: PostgreSQL unreachable, or answering with an error
// that can clear; the check's own deadline) records nothing and returns that
// error, and
// confirmDialect runs the self-check again as it does for a probe that could
// not run. Any other failure records CaseMappingNone and is logged
// (giveUpCaseMapping): toLower(), toUpper() and `(?i)` then go to PostgreSQL
// for the life of the engine.
func (e *Engine) checkCaseMapping(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, caseMappingCheckTimeout)
	defer cancel()

	o, err := observeCaseMappingFunc(ctx, e.pgDriver)
	if err != nil {
		if transientProbeError(err) {
			return err
		}
		e.giveUpCaseMapping(ctx, err)
		return nil
	}
	verdict := o.verdict()
	e.caseMapping.Store(uint32(verdict))
	if verdict != interpret.CaseMappingUnicode {
		e.cfg.Log.InfoContext(ctx, "bloodtrail: the database's ctype is not vetted for case mapping beyond ASCII",
			slog.String("case_mapping", verdict.String()),
			slog.String("provider", o.provider),
			slog.String("ctype", o.ctype),
			slog.String("locale", o.locale),
			slog.String("encoding", o.encoding),
			slog.String("library_version", o.glibc),
		)
	}
	return nil
}

// giveUpCaseMapping records CaseMappingNone for a check that will not
// complete, err being why, and logs it.
func (e *Engine) giveUpCaseMapping(ctx context.Context, err error) {
	e.caseMapping.Store(uint32(interpret.CaseMappingNone))
	e.cfg.Log.WarnContext(ctx, "bloodtrail: could not read the database's ctype, case mapping goes to PostgreSQL",
		slog.String("error", err.Error()))
}

// caseMappingVerdict is the verdict checkCaseMapping recorded, and
// CaseMappingNone before it has run.
func (e *Engine) caseMappingVerdict() interpret.CaseMapping {
	return interpret.CaseMapping(e.caseMapping.Load())
}

// observeCaseMappingFunc is observeCaseMapping, held in a package-level var
// purely as a test seam, as newWritePathPool is: the tests of a check that
// cannot run (case_mapping_check_integration_test.go) replace it. Production
// always runs with this default value.
var observeCaseMappingFunc = observeCaseMapping

// observeCaseMapping reads the settings and the probes in one read
// transaction on pgDriver.
func observeCaseMapping(ctx context.Context, pgDriver *pg.Driver) (o caseMappingObservation, err error) {
	if pgDriver == nil {
		return o, errors.New("no PostgreSQL driver")
	}
	err = pgDriver.ReadTransaction(ctx, func(tx graph.Transaction) error {
		settings, err := rawStrings(tx, caseMappingSettingsSQL, 5)
		if err != nil {
			return fmt.Errorf("settings: %w", err)
		}
		o.provider, o.ctype, o.locale, o.encoding = settings[0], settings[1], settings[2], settings[3]
		if serverVersion, err := strconv.Atoi(settings[4]); err == nil && serverVersion >= 150000 {
			version, err := rawStrings(tx, caseMappingVersionSQL, 1)
			if err != nil {
				return fmt.Errorf("collation version: %w", err)
			}
			o.glibc = version[0]
		}
		probe := tx.Raw(caseMappingProbeSQL, nil)
		defer probe.Close()
		if !probe.Next() {
			if err := probe.Error(); err != nil {
				return fmt.Errorf("probe: %w", err)
			}
			return errors.New("probe: no row")
		}
		values := probe.Values()
		if len(values) != 5 {
			return fmt.Errorf("probe: %d columns, want 5", len(values))
		}
		var ok [5]bool
		o.asciiLower, ok[0] = values[0].(string)
		o.asciiUpper, ok[1] = values[1].(string)
		o.asciiFolds, ok[2] = values[2].(bool)
		o.sampleLower, ok[3] = values[3].(string)
		o.sampleUpper, ok[4] = values[4].(string)
		if ok != [5]bool{true, true, true, true, true} {
			return fmt.Errorf("probe: unexpected types %T %T %T %T %T", values...)
		}
		return probe.Error()
	})
	return o, err
}

// rawStrings runs a one-row statement and returns its columns, which must
// all be text.
func rawStrings(tx graph.Transaction, sql string, columns int) ([]string, error) {
	result := tx.Raw(sql, nil)
	defer result.Close()
	if !result.Next() {
		if err := result.Error(); err != nil {
			return nil, err
		}
		return nil, errors.New("no row")
	}
	values := result.Values()
	if len(values) != columns {
		return nil, fmt.Errorf("%d columns, want %d", len(values), columns)
	}
	out := make([]string, columns)
	for i, v := range values {
		s, ok := v.(string)
		if !ok {
			return nil, fmt.Errorf("column %d is %T, want text", i, v)
		}
		out[i] = s
	}
	return out, result.Error()
}
