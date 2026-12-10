package dedup

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"sort"
	"strconv"

	syncv1 "github.com/kutt27/legacy-sync-engine/gen/sync/v1"
)

func ContentHash(fields *syncv1.FieldSet) []byte {
	h := sha256.New()
	if fields == nil {
		return h.Sum(nil)
	}
	names := make([]string, 0, len(fields.Fields))
	for name := range fields.Fields {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		h.Write([]byte(name))
		h.Write([]byte{0})
		h.Write(CanonicalValue(fields.Fields[name]))
		h.Write([]byte{0})
	}
	return h.Sum(nil)
}

func CanonicalValue(v *syncv1.Value) []byte {
	if v == nil {
		return []byte("n:")
	}
	switch x := v.GetV().(type) {
	case *syncv1.Value_NullV:
		return []byte("n:")
	case *syncv1.Value_I64:
		return []byte("i:" + strconv.FormatInt(x.I64, 10))
	case *syncv1.Value_F64:
		return []byte("f:" + strconv.FormatFloat(x.F64, 'g', -1, 64))
	case *syncv1.Value_B:
		if x.B {
			return []byte("b:1")
		}
		return []byte("b:0")
	case *syncv1.Value_S:
		return []byte("s:" + x.S)
	case *syncv1.Value_Raw:
		return append([]byte("r:"), x.Raw...)
	case *syncv1.Value_DecimalStr:
		return []byte("d:" + x.DecimalStr)
	case *syncv1.Value_Ts:
		if x.Ts == nil {
			return []byte("t:0")
		}
		var buf [12]byte
		binary.BigEndian.PutUint64(buf[:8], uint64(x.Ts.Seconds))
		binary.BigEndian.PutUint32(buf[8:], uint32(x.Ts.Nanos))
		return append([]byte("t:"), buf[:]...)
	default:
		return []byte("?:")
	}
}

func ChangeID(entityType, pk string, version uint64, contentHash []byte) string {
	h := sha256.New()
	h.Write([]byte(entityType))
	h.Write([]byte{0})
	h.Write([]byte(pk))
	h.Write([]byte{0})
	var v [8]byte
	binary.BigEndian.PutUint64(v[:], version)
	h.Write(v[:])
	h.Write(contentHash)
	return hex.EncodeToString(h.Sum(nil))
}

func Equal(a, b []byte) bool { return bytes.Equal(a, b) }

func NullValue() *syncv1.Value {
	return &syncv1.Value{V: &syncv1.Value_NullV{NullV: 0}}
}

func StringValue(s string) *syncv1.Value {
	return &syncv1.Value{V: &syncv1.Value_S{S: s}}
}

func IntValue(n int64) *syncv1.Value {
	return &syncv1.Value{V: &syncv1.Value_I64{I64: n}}
}

func DecimalValue(s string) *syncv1.Value {
	return &syncv1.Value{V: &syncv1.Value_DecimalStr{DecimalStr: s}}
}

func RawValue(b []byte) *syncv1.Value {
	return &syncv1.Value{V: &syncv1.Value_Raw{Raw: b}}
}

func Stringify(fields *syncv1.FieldSet) string {
	if fields == nil {
		return "{}"
	}
	names := make([]string, 0, len(fields.Fields))
	for name := range fields.Fields {
		names = append(names, name)
	}
	sort.Strings(names)
	var b bytes.Buffer
	b.WriteByte('{')
	for i, name := range names {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "%q:%q", name, string(CanonicalValue(fields.Fields[name])))
	}
	b.WriteByte('}')
	return b.String()
}
