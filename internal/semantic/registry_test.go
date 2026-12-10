package semantic

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func writeConfig(t *testing.T, name, body string) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

const validConfig = `
entities:
  - name: customer
    legacy_table: Customers
    legacy_pk: CustomerID
    modern_table: customers
    detection: rowversion
    batch_size: 250
    poll_interval: 75ms
    fields:
      - {column: Name, name: name, type: string, mergeable: true}
      - {column: CreditLimit, name: credit_limit, type: decimal, mergeable: true}
`

func TestLoadAppliesDefaults(t *testing.T) {
	path := writeConfig(t, "entities.yaml", validConfig)

	reg, err := Load(path)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(reg.Entities) != 1 {
		t.Fatalf("entities = %d, want 1", len(reg.Entities))
	}
	e := reg.Entities[0]
	if e.IdentityColumn != "global_id" {
		t.Errorf("identity column = %q", e.IdentityColumn)
	}
	if e.WatermarkColumn != "rv" {
		t.Errorf("watermark column = %q", e.WatermarkColumn)
	}
	if e.Policy != "three_way_field_merge" {
		t.Errorf("policy = %q", e.Policy)
	}
	if e.BatchSize != 250 {
		t.Errorf("batch = %d", e.BatchSize)
	}
	if got := e.PollInterval.Std(); got != 75*time.Millisecond {
		t.Errorf("poll interval = %v", got)
	}
	if _, ok := reg.ByTable("Customers"); !ok {
		t.Error("ByTable lookup failed")
	}
}

func TestLoadTimestampDefaults(t *testing.T) {
	body := `
entities:
  - name: order
    legacy_table: Orders
    legacy_pk: OrderID
    detection: timestamp
    fields:
      - {column: Total, name: total, type: decimal}
`
	reg, err := Load(writeConfig(t, "orders.yaml", body))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if got := reg.Entities[0].WatermarkColumn; got != "UpdatedAt" {
		t.Errorf("watermark column = %q, want UpdatedAt", got)
	}
}

func TestLoadRejectsDuplicates(t *testing.T) {
	body := validConfig + `
  - name: customer
    legacy_table: Other
    legacy_pk: ID
    fields:
      - {column: Name, name: name, type: string}
`
	if _, err := Load(writeConfig(t, "dup.yaml", body)); err == nil {
		t.Fatal("expected duplicate entity error")
	}
}

func TestLoadRejectsUnknownType(t *testing.T) {
	body := `
entities:
  - name: customer
    legacy_table: Customers
    legacy_pk: CustomerID
    fields:
      - {column: Name, name: name, type: polygon}
`
	if _, err := Load(writeConfig(t, "bad.yaml", body)); err == nil {
		t.Fatal("expected unknown type error")
	}
}

func TestLoadRequiresFields(t *testing.T) {
	body := `
entities:
  - name: customer
    legacy_table: Customers
    legacy_pk: CustomerID
`
	if _, err := Load(writeConfig(t, "nofields.yaml", body)); err == nil {
		t.Fatal("expected missing fields error")
	}
}
