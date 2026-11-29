// SPDX-License-Identifier: Apache-2.0
package snapshot

import (
	"math"
	"reflect"
	"strings"
	"testing"
)

func TestKindTableNameAndID(t *testing.T) {
	tbl := NewKindTable(map[KindID]string{1: "User", 2: "Group"})

	if got, ok := tbl.Name(1); !ok || got != "User" {
		t.Fatalf("Name(1) = (%q, %v), want (%q, true)", got, ok, "User")
	}
	if got, ok := tbl.ID("Group"); !ok || got != 2 {
		t.Fatalf(`ID("Group") = (%d, %v), want (2, true)`, got, ok)
	}

	if _, ok := tbl.Name(3); ok {
		t.Fatal("Name(3) found, want not found")
	}
	if _, ok := tbl.ID("Computer"); ok {
		t.Fatal(`ID("Computer") found, want not found`)
	}
	if _, ok := tbl.ID(""); ok {
		t.Fatal(`ID("") found, want not found`)
	}
}

func TestKindTableLen(t *testing.T) {
	tbl := NewKindTable(map[KindID]string{1: "User", 2: "Group"})
	if got := tbl.Len(); got != 2 {
		t.Fatalf("Len() = %d, want 2", got)
	}

	empty := NewKindTable(nil)
	if got := empty.Len(); got != 0 {
		t.Fatalf("Len() on empty table = %d, want 0", got)
	}
}

func TestKindTableMaxKindID(t *testing.T) {
	const maxID KindID = math.MaxInt16 // 32767, the largest a SMALLSERIAL column holds

	tbl := NewKindTable(map[KindID]string{maxID: "MaxKind"})

	if got, ok := tbl.Name(maxID); !ok || got != "MaxKind" {
		t.Fatalf("Name(%d) = (%q, %v), want (%q, true)", maxID, got, ok, "MaxKind")
	}
	if got, ok := tbl.ID("MaxKind"); !ok || got != maxID {
		t.Fatalf(`ID("MaxKind") = (%d, %v), want (%d, true)`, got, ok, maxID)
	}
}

func TestKindTableApproxBytesGrowsWithEntries(t *testing.T) {
	empty := NewKindTable(nil)
	small := NewKindTable(map[KindID]string{1: "User"})
	bigger := NewKindTable(map[KindID]string{1: "User", 2: "Group", 3: "Computer"})

	if small.ApproxBytes() == 0 {
		t.Fatal("ApproxBytes() = 0, want > 0")
	}
	if small.ApproxBytes() <= empty.ApproxBytes() {
		t.Fatalf("ApproxBytes() with 1 entry (%d) not greater than empty table (%d)", small.ApproxBytes(), empty.ApproxBytes())
	}
	if bigger.ApproxBytes() <= small.ApproxBytes() {
		t.Fatalf("ApproxBytes() with 3 entries (%d) not greater than 1 entry (%d)", bigger.ApproxBytes(), small.ApproxBytes())
	}
}

func TestKindTableMergeNames(t *testing.T) {
	file := NewKindTable(map[KindID]string{1: "User", 2: "Group", 4: "MemberOf"})

	t.Run("adds the kinds the table lacks", func(t *testing.T) {
		merged, err := file.MergeNames(map[KindID]string{1: "User", 2: "Group", 4: "MemberOf", 3: "ADCSESC16", 7: "CoerceAndRelayNTLMToADCSRPC"})
		if err != nil {
			t.Fatalf("MergeNames: %v", err)
		}
		want := map[KindID]string{1: "User", 2: "Group", 3: "ADCSESC16", 4: "MemberOf", 7: "CoerceAndRelayNTLMToADCSRPC"}
		if got := kindTableIDs(merged); !reflect.DeepEqual(got, want) {
			t.Fatalf("merged pairs = %v, want %v", got, want)
		}
		if got, ok := merged.ID("CoerceAndRelayNTLMToADCSRPC"); !ok || got != 7 {
			t.Fatalf(`merged ID("CoerceAndRelayNTLMToADCSRPC") = (%d, %v), want (7, true)`, got, ok)
		}
		if got, ok := merged.Name(3); !ok || got != "ADCSESC16" {
			t.Fatalf("merged Name(3) = (%q, %v), want (%q, true)", got, ok, "ADCSESC16")
		}

		// A new table: the receiver is shared by every View built on it.
		if merged == file {
			t.Fatal("MergeNames returned its receiver, want a new table")
		}
		if got, want := kindTableIDs(file), (map[KindID]string{1: "User", 2: "Group", 4: "MemberOf"}); !reflect.DeepEqual(got, want) {
			t.Fatalf("receiver pairs after MergeNames = %v, want %v (unchanged)", got, want)
		}
		if _, ok := file.ID("ADCSESC16"); ok {
			t.Fatal(`receiver ID("ADCSESC16") found after MergeNames, want the receiver unchanged`)
		}
	})

	t.Run("is idempotent", func(t *testing.T) {
		pg := map[KindID]string{1: "User", 2: "Group", 3: "ADCSESC16", 4: "MemberOf"}
		once, err := file.MergeNames(pg)
		if err != nil {
			t.Fatalf("first MergeNames: %v", err)
		}
		twice, err := once.MergeNames(pg)
		if err != nil {
			t.Fatalf("second MergeNames: %v", err)
		}
		if got, want := kindTableIDs(twice), kindTableIDs(once); !reflect.DeepEqual(got, want) {
			t.Fatalf("merging the same pairs twice = %v, want %v", got, want)
		}
		if twice.Len() != once.Len() {
			t.Fatalf("Len after merging the same pairs twice = %d, want %d", twice.Len(), once.Len())
		}

		same, err := file.MergeNames(kindTableIDs(file))
		if err != nil {
			t.Fatalf("MergeNames of the table's own pairs: %v", err)
		}
		if got, want := kindTableIDs(same), kindTableIDs(file); !reflect.DeepEqual(got, want) {
			t.Fatalf("merging the table's own pairs = %v, want %v", got, want)
		}

		empty, err := file.MergeNames(nil)
		if err != nil {
			t.Fatalf("MergeNames(nil): %v", err)
		}
		if got, want := kindTableIDs(empty), kindTableIDs(file); !reflect.DeepEqual(got, want) {
			t.Fatalf("MergeNames(nil) = %v, want %v", got, want)
		}
	})

	t.Run("refuses an id that names another kind", func(t *testing.T) {
		merged, err := file.MergeNames(map[KindID]string{1: "User", 2: "GroupRenamed", 4: "MemberOf"})
		if err == nil {
			t.Fatalf("MergeNames returned %v, want an error: id 2 is Group in the table and GroupRenamed in the input", kindTableIDs(merged))
		}
		if merged != nil {
			t.Fatalf("MergeNames returned a table alongside its error: %v", kindTableIDs(merged))
		}
		if !strings.Contains(err.Error(), "GroupRenamed") {
			t.Fatalf("error %q does not name the clashing kind", err)
		}
	})

	t.Run("refuses a name under another id", func(t *testing.T) {
		merged, err := file.MergeNames(map[KindID]string{1: "User", 4: "MemberOf", 9: "Group"})
		if err == nil {
			t.Fatalf("MergeNames returned %v, want an error: Group is id 2 in the table and id 9 in the input", kindTableIDs(merged))
		}
		if merged != nil {
			t.Fatalf("MergeNames returned a table alongside its error: %v", kindTableIDs(merged))
		}
		if !strings.Contains(err.Error(), "Group") {
			t.Fatalf("error %q does not name the clashing kind", err)
		}

		// The input holding one name under two ids is the same clash.
		if _, err := file.MergeNames(map[KindID]string{8: "ADCSESC16", 9: "ADCSESC16"}); err == nil {
			t.Fatal("MergeNames accepted one name under two ids, want an error")
		}
	})
}

func TestKindTableNamesMissingFrom(t *testing.T) {
	file := NewKindTable(map[KindID]string{1: "User", 2: "Group", 4: "MemberOf", 5: "Old"})

	if got := file.NamesMissingFrom(map[KindID]string{1: "User", 2: "Group", 3: "ADCSESC16", 4: "MemberOf", 5: "Old"}); len(got) != 0 {
		t.Fatalf("NamesMissingFrom a superset = %v, want none", got)
	}

	// A lost id, and an id holding another name, are both missing; the
	// result is sorted.
	got := file.NamesMissingFrom(map[KindID]string{1: "User", 2: "GroupRenamed", 3: "ADCSESC16"})
	if want := []string{"Group", "MemberOf", "Old"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("NamesMissingFrom = %v, want %v", got, want)
	}

	if got, want := file.NamesMissingFrom(nil), []string{"Group", "MemberOf", "Old", "User"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("NamesMissingFrom(nil) = %v, want %v", got, want)
	}
}
