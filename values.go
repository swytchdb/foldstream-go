package foldstream

import (
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"time"
)

// formatScalar renders one value as the text Foldstream stores: strings as they are, numbers in plain decimal,
// booleans as true or false, and times in RFC 3339. It reports false for nil and for what has no such form.
func formatScalar(v any) (string, bool) {
	switch v := v.(type) {
	case nil:
		return "", false
	case string:
		return v, true
	case []byte:
		return string(v), true
	case bool:
		return strconv.FormatBool(v), true
	case json.Number:
		return v.String(), true
	case time.Time:
		return v.UTC().Format(time.RFC3339Nano), true
	case fmt.Stringer:
		if rv := reflect.ValueOf(v); rv.Kind() == reflect.Pointer && rv.IsNil() {
			return "", false
		}
		return v.String(), true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.String:
		return rv.String(), true
	case reflect.Bool:
		return strconv.FormatBool(rv.Bool()), true
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.FormatInt(rv.Int(), 10), true
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return strconv.FormatUint(rv.Uint(), 10), true
	case reflect.Float32, reflect.Float64:
		f := rv.Float()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return "", false
		}
		bits := 64
		if rv.Kind() == reflect.Float32 {
			bits = 32
		}
		return strconv.FormatFloat(f, 'f', -1, bits), true
	case reflect.Pointer, reflect.Interface:
		if rv.IsNil() {
			return "", false
		}
		return formatScalar(rv.Elem().Interface())
	}
	return "", false
}

// isNil reports whether v is nil or a nil pointer, the values a caller means as "no value".
func isNil(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	return (rv.Kind() == reflect.Pointer || rv.Kind() == reflect.Interface) && rv.IsNil()
}

// formatValues renders a property's value: one text for a scalar, one per element for a slice or array, and none
// for nil.
func formatValues(v any) ([]string, error) {
	if isNil(v) {
		return nil, nil
	}
	if s, ok := formatScalar(v); ok {
		return []string{s}, nil
	}
	rv := reflect.ValueOf(v)
	if rv.Kind() != reflect.Slice && rv.Kind() != reflect.Array {
		return nil, fmt.Errorf("a %T cannot be sent", v)
	}
	out := make([]string, 0, rv.Len())
	for i := range rv.Len() {
		elem := rv.Index(i).Interface()
		if isNil(elem) {
			continue
		}
		s, ok := formatScalar(elem)
		if !ok {
			return nil, fmt.Errorf("a %T cannot be sent", elem)
		}
		out = append(out, s)
	}
	return out, nil
}

// breakoutValues renders the values that pick one combination of an aggregate with a breakout. A value with no
// text form is rendered as fmt.Sprint does.
func breakoutValues(values []any) []string {
	if len(values) == 0 {
		return nil
	}
	out := make([]string, len(values))
	for i, v := range values {
		s, ok := formatScalar(v)
		if !ok && v != nil {
			s = fmt.Sprint(v)
		}
		out[i] = s
	}
	return out
}
