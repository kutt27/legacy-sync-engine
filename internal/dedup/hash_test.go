package dedup

import (
	"bytes"
	"testing"

	syncv1 "github.com/kutt27/legacy-sync-engine/gen/sync/v1"
)

func fields(pairs ...string) *syncv1.FieldSet {
	fs := &syncv1.FieldSet{Fields: map[string]*syncv1.Value{}}
	for i := 0; i+1 < len(pairs); i += 2 {
		fs.Fields[pairs[i]] = StringValue(pairs[i+1])
	}
	return fs
}

func TestContentHashIsOrderIndependent(t *testing.T) {
	a := fields("name", "Acme", "status", "active")
	b := fields("status", "active", "name", "Acme")
	if !Equal(ContentHash(a), ContentHash(b)) {
		t.Fatal("hash depends on map iteration order")
	}
}

func TestContentHashDistinguishesValues(t *testing.T) {
	a := fields("name", "Acme")
	b := fields("name", "Acme ")
	if Equal(ContentHash(a), ContentHash(b)) {
		t.Fatal("hash ignores a trailing space")
	}
}

func TestContentHashEmptyIsStable(t *testing.T) {
	want := ContentHash(nil)
	if got := ContentHash(&syncv1.FieldSet{}); !Equal(got, want) {
		t.Fatal("nil and empty fieldsets must hash equally")
	}
	if got := ContentHash(&syncv1.FieldSet{}); len(got) != 32 {
		t.Fatalf("hash length = %d", len(got))
	}
}

func TestChangeIDIsDeterministic(t *testing.T) {
	h := ContentHash(fields("name", "Acme"))
	a := ChangeID("customer", "42", 7, h)
	b := ChangeID("customer", "42", 7, h)
	if a != b {
		t.Fatalf("change id not deterministic: %s != %s", a, b)
	}
	if a == ChangeID("customer", "42", 8, h) {
		t.Fatal("change id must include version")
	}
	if a == ChangeID("customer", "43", 7, h) {
		t.Fatal("change id must include pk")
	}
	if a == ChangeID("order", "42", 7, h) {
		t.Fatal("change id must include entity type")
	}
}

func TestCanonicalValueKeepsDecimalPrecision(t *testing.T) {
	big := DecimalValue("12345678901234567.89")
	if got := string(CanonicalValue(big)); got != "d:12345678901234567.89" {
		t.Fatalf("decimal canonicalization = %q", got)
	}
	if !bytes.HasPrefix(CanonicalValue(NullValue()), []byte("n:")) {
		t.Fatal("null canonicalization")
	}
}
