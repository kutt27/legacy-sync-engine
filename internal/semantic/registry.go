package semantic

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	"gopkg.in/yaml.v3"
)

type FieldType string

const (
	TypeInt       FieldType = "int"
	TypeString    FieldType = "string"
	TypeDecimal   FieldType = "decimal"
	TypeBool      FieldType = "bool"
	TypeUUID      FieldType = "uuid"
	TypeTimestamp FieldType = "timestamp"
	TypeRaw       FieldType = "raw"
)

type Detection string

const (
	DetectionRowVersion Detection = "rowversion"
	DetectionTimestamp  Detection = "timestamp"
)

type Field struct {
	Column    string    `yaml:"column"`
	Name      string    `yaml:"name"`
	Type      FieldType `yaml:"type"`
	Mergeable bool      `yaml:"mergeable"`
}

type Duration time.Duration

func (d *Duration) UnmarshalYAML(node *yaml.Node) error {
	var s string
	if err := node.Decode(&s); err != nil {
		return err
	}
	parsed, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", s, err)
	}
	*d = Duration(parsed)
	return nil
}

func (d Duration) Std() time.Duration { return time.Duration(d) }

type Entity struct {
	Name            string    `yaml:"name"`
	LegacyTable     string    `yaml:"legacy_table"`
	LegacyPK        string    `yaml:"legacy_pk"`
	ModernTable     string    `yaml:"modern_table"`
	IdentityColumn  string    `yaml:"identity_column"`
	Detection       Detection `yaml:"detection"`
	WatermarkColumn string    `yaml:"watermark_column"`
	Policy          string    `yaml:"policy"`
	BatchSize       int       `yaml:"batch_size"`
	PollInterval    Duration  `yaml:"poll_interval"`
	Fields          []Field   `yaml:"fields"`
}

func (e *Entity) FieldByName(name string) (Field, bool) {
	for _, f := range e.Fields {
		if f.Name == name {
			return f, true
		}
	}
	return Field{}, false
}

type Registry struct {
	Entities []*Entity

	byName  map[string]*Entity
	byTable map[string]*Entity
}

func (r *Registry) ByName(name string) (*Entity, bool) {
	e, ok := r.byName[name]
	return e, ok
}

func (r *Registry) ByTable(table string) (*Entity, bool) {
	e, ok := r.byTable[table]
	return e, ok
}

type document struct {
	Entities []*Entity `yaml:"entities"`
}

func Load(patterns ...string) (*Registry, error) {
	var files []string
	for _, pattern := range patterns {
		matches, err := filepath.Glob(pattern)
		if err != nil {
			return nil, fmt.Errorf("glob %q: %w", pattern, err)
		}
		files = append(files, matches...)
	}
	sort.Strings(files)
	if len(files) == 0 {
		return nil, fmt.Errorf("no semantic config found for %v", patterns)
	}

	r := &Registry{
		byName:  make(map[string]*Entity),
		byTable: make(map[string]*Entity),
	}

	for _, file := range files {
		raw, err := os.ReadFile(file)
		if err != nil {
			return nil, err
		}
		var doc document
		if err := yaml.Unmarshal(raw, &doc); err != nil {
			return nil, fmt.Errorf("%s: %w", file, err)
		}
		for _, e := range doc.Entities {
			applyDefaults(e)
			if err := validate(e); err != nil {
				return nil, fmt.Errorf("%s: %w", file, err)
			}
			if _, dup := r.byName[e.Name]; dup {
				return nil, fmt.Errorf("%s: duplicate entity %q", file, e.Name)
			}
			if _, dup := r.byTable[e.LegacyTable]; dup {
				return nil, fmt.Errorf("%s: duplicate legacy table %q", file, e.LegacyTable)
			}
			r.Entities = append(r.Entities, e)
			r.byName[e.Name] = e
			r.byTable[e.LegacyTable] = e
		}
	}
	if len(r.Entities) == 0 {
		return nil, fmt.Errorf("semantic config defines no entities")
	}
	return r, nil
}

func applyDefaults(e *Entity) {
	if e.IdentityColumn == "" {
		e.IdentityColumn = "global_id"
	}
	if e.Detection == "" {
		e.Detection = DetectionRowVersion
	}
	if e.WatermarkColumn == "" {
		if e.Detection == DetectionTimestamp {
			e.WatermarkColumn = "UpdatedAt"
		} else {
			e.WatermarkColumn = "rv"
		}
	}
	if e.Policy == "" {
		e.Policy = "three_way_field_merge"
	}
	if e.BatchSize <= 0 {
		e.BatchSize = 500
	}
	if e.PollInterval == 0 {
		e.PollInterval = Duration(100 * time.Millisecond)
	}
}

func validate(e *Entity) error {
	if e.Name == "" {
		return fmt.Errorf("entity is missing name")
	}
	if e.LegacyTable == "" {
		return fmt.Errorf("entity %q is missing legacy_table", e.Name)
	}
	if e.LegacyPK == "" {
		return fmt.Errorf("entity %q is missing legacy_pk", e.Name)
	}
	if e.IdentityColumn == "" {
		return fmt.Errorf("entity %q is missing identity_column", e.Name)
	}
	if len(e.Fields) == 0 {
		return fmt.Errorf("entity %q has no fields", e.Name)
	}
	if e.Detection != DetectionRowVersion && e.Detection != DetectionTimestamp {
		return fmt.Errorf("entity %q has unknown detection %q", e.Name, e.Detection)
	}
	seen := make(map[string]bool, len(e.Fields))
	for _, f := range e.Fields {
		if f.Column == "" || f.Name == "" {
			return fmt.Errorf("entity %q has a field with empty column or name", e.Name)
		}
		if seen[f.Column] {
			return fmt.Errorf("entity %q has duplicate column %q", e.Name, f.Column)
		}
		seen[f.Column] = true
		switch f.Type {
		case TypeInt, TypeString, TypeDecimal, TypeBool, TypeUUID, TypeTimestamp, TypeRaw:
		default:
			return fmt.Errorf("entity %q field %q has unknown type %q", e.Name, f.Column, f.Type)
		}
	}
	return nil
}
