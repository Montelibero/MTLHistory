// Package jsoncanon provides deterministic JSON encoding that preserves
// numeric literals verbatim and keeps unknown fields untouched.
package jsoncanon

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// Compact decodes a JSON value and re-encodes it deterministically: object
// keys are sorted, numbers keep their original literal form (no float64
// round-trip), HTML escaping is disabled. Unknown fields at any level survive.
func Compact(raw []byte) ([]byte, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	if err := expectEOF(dec); err != nil {
		return nil, err
	}
	return Encode(v)
}

// Encode marshals v with sorted map keys, json.Number literals preserved and
// HTML escaping disabled.
func Encode(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

// EncodeLine is Encode plus a trailing newline (for standalone files).
func EncodeLine(v any) ([]byte, error) {
	b, err := Encode(v)
	if err != nil {
		return nil, err
	}
	return append(b, '\n'), nil
}

// ArrayFile renders records as a valid JSON array with one compact record per
// line and a trailing newline. An empty set renders as "[]\n".
func ArrayFile(records [][]byte) []byte {
	var buf bytes.Buffer
	buf.WriteByte('[')
	for i, r := range records {
		if i > 0 {
			buf.WriteByte(',')
		}
		buf.WriteByte('\n')
		buf.Write(r)
	}
	if len(records) > 0 {
		buf.WriteByte('\n')
	}
	buf.WriteString("]\n")
	return buf.Bytes()
}

// ParseArray reads any JSON array (pretty or compact) and returns its
// elements as raw messages. The input must contain exactly one array.
func ParseArray(raw []byte) ([][]byte, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if d, ok := tok.(json.Delim); !ok || d != '[' {
		return nil, errors.New("not a JSON array")
	}
	var out [][]byte
	for dec.More() {
		var r json.RawMessage
		if err := dec.Decode(&r); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	if _, err := dec.Token(); err != nil {
		return nil, fmt.Errorf("unterminated array: %w", err)
	}
	if err := expectEOF(dec); err != nil {
		return nil, err
	}
	return out, nil
}

// CountArray returns the number of elements in a JSON array without keeping
// the elements.
func CountArray(raw []byte) (int, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return 0, err
	}
	if d, ok := tok.(json.Delim); !ok || d != '[' {
		return 0, errors.New("not a JSON array")
	}
	n := 0
	for dec.More() {
		var r json.RawMessage
		if err := dec.Decode(&r); err != nil {
			return 0, err
		}
		n++
	}
	if _, err := dec.Token(); err != nil {
		return 0, fmt.Errorf("unterminated array: %w", err)
	}
	if err := expectEOF(dec); err != nil {
		return 0, err
	}
	return n, nil
}

func expectEOF(dec *json.Decoder) error {
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("trailing data after JSON value")
	}
	return nil
}
