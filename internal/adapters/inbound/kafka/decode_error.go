package kafka

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// describeDecode says why data did not decode into a T without quoting any of
// it: DataAs, encoding/json and time errors all copy payload bytes into their
// text, which would reach logs, span status and the dead-letter cause header.
func describeDecode[T any](data []byte) string {
	var v T
	err := json.Unmarshal(data, &v)
	var syntax *json.SyntaxError
	var kind *json.UnmarshalTypeError
	switch {
	case errors.As(err, &syntax):
		return fmt.Sprintf("invalid JSON at byte %d", syntax.Offset)
	case errors.As(err, &kind):
		// Value is "number 12345" for an overflow: keep the JSON kind only.
		jsonKind, _, _ := strings.Cut(kind.Value, " ")
		return fmt.Sprintf("field %q cannot take a JSON %s", kind.Field, jsonKind)
	case err != nil:
		return "a field holds an invalid value"
	default:
		return "unsupported data encoding"
	}
}
