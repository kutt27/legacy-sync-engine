package legacy

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	syncv1 "github.com/kutt27/legacy-sync-engine/gen/sync/v1"
	"github.com/kutt27/legacy-sync-engine/internal/dedup"
	"github.com/kutt27/legacy-sync-engine/internal/semantic"
)

func encodeField(v any, typ semantic.FieldType) (*syncv1.Value, error) {
	if v == nil {
		return dedup.NullValue(), nil
	}
	switch typ {
	case semantic.TypeInt:
		n, err := int64Of(v)
		if err != nil {
			return nil, err
		}
		return dedup.IntValue(n), nil
	case semantic.TypeDecimal:
		return dedup.DecimalValue(textOf(v)), nil
	case semantic.TypeString:
		return dedup.StringValue(textOf(v)), nil
	case semantic.TypeBool:
		switch x := v.(type) {
		case bool:
			return &syncv1.Value{V: &syncv1.Value_B{B: x}}, nil
		}
		s := strings.ToLower(strings.TrimSpace(textOf(v)))
		return &syncv1.Value{V: &syncv1.Value_B{B: s == "1" || s == "true"}}, nil
	case semantic.TypeTimestamp:
		ts, ok := v.(time.Time)
		if !ok {
			return nil, fmt.Errorf("cannot encode %T as timestamp", v)
		}
		return &syncv1.Value{V: &syncv1.Value_Ts{Ts: timestamppb.New(ts)}}, nil
	case semantic.TypeUUID:
		raw, err := uuidBytes(v)
		if err != nil {
			return nil, err
		}
		return dedup.RawValue(raw), nil
	case semantic.TypeRaw:
		switch x := v.(type) {
		case []byte:
			return dedup.RawValue(x), nil
		case string:
			return dedup.RawValue([]byte(x)), nil
		}
		return nil, fmt.Errorf("cannot encode %T as raw", v)
	default:
		return nil, fmt.Errorf("unknown field type %q", typ)
	}
}

func textOf(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case []byte:
		return string(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case int32:
		return strconv.FormatInt(int64(x), 10)
	case int:
		return strconv.Itoa(x)
	case uint64:
		return strconv.FormatUint(x, 10)
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	case bool:
		return strconv.FormatBool(x)
	case time.Time:
		return x.UTC().Format(time.RFC3339Nano)
	case fmt.Stringer:
		return x.String()
	default:
		return fmt.Sprintf("%v", v)
	}
}

func int64Of(v any) (int64, error) {
	switch x := v.(type) {
	case int64:
		return x, nil
	case int32:
		return int64(x), nil
	case int:
		return int64(x), nil
	case uint64:
		return int64(x), nil
	case []byte:
		return strconv.ParseInt(strings.TrimSpace(string(x)), 10, 64)
	case string:
		return strconv.ParseInt(strings.TrimSpace(x), 10, 64)
	default:
		return 0, fmt.Errorf("cannot treat %T as an integer", v)
	}
}

func uuidBytes(v any) ([]byte, error) {
	switch x := v.(type) {
	case []byte:
		if len(x) == 16 {
			return x, nil
		}
		return parseUUIDText(string(x))
	case string:
		return parseUUIDText(x)
	default:
		return nil, fmt.Errorf("cannot treat %T as a uuid", v)
	}
}

func parseUUIDText(s string) ([]byte, error) {
	s = strings.TrimSpace(s)
	s = strings.TrimPrefix(s, "{")
	s = strings.TrimSuffix(s, "}")
	s = strings.ReplaceAll(s, "-", "")
	if len(s) != 32 {
		return nil, fmt.Errorf("invalid uuid %q", s)
	}
	raw, err := hex.DecodeString(s)
	if err != nil {
		return nil, fmt.Errorf("invalid uuid %q: %w", s, err)
	}
	return raw, nil
}

func rowversionBytes(v uint64) []byte {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], v)
	return buf[:]
}
