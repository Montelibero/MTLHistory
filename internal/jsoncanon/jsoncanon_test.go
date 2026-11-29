package jsoncanon

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestCompactSortsKeysAndKeepsNumbers(t *testing.T) {
	in := []byte(`{ "b": 1, "a": { "d": 9007199254740993, "c": "<x>&", "e": 1.23456789012345678e+300, "f": -0.0000001, "g": 123456789012345678901234567890 } }`)
	out, err := Compact(in)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"a":{"c":"<x>&","d":9007199254740993,"e":1.23456789012345678e+300,"f":-0.0000001,"g":123456789012345678901234567890},"b":1}`
	if string(out) != want {
		t.Fatalf("got  %s\nwant %s", out, want)
	}
}

func TestCompactIsOrderIndependent(t *testing.T) {
	a, err := Compact([]byte(`{"x":1,"y":[1,{"q":true,"p":null}],"z":"s"}`))
	if err != nil {
		t.Fatal(err)
	}
	b, err := Compact([]byte(`{ "z":"s", "y" : [ 1, { "p": null, "q": true } ], "x":1 }`))
	if err != nil {
		t.Fatal(err)
	}
	if string(a) != string(b) {
		t.Fatalf("outputs differ:\n%s\n%s", a, b)
	}
	var v any
	dec := json.NewDecoder(strings.NewReader(string(a)))
	dec.UseNumber()
	if err := dec.Decode(&v); err != nil {
		t.Fatalf("output is not valid JSON: %v", err)
	}
}

func TestCompactRejectsTrailingData(t *testing.T) {
	if _, err := Compact([]byte(`{"a":1} {"b":2}`)); err == nil {
		t.Fatal("expected error for trailing data")
	}
	if _, err := Compact([]byte(`not json`)); err == nil {
		t.Fatal("expected error for invalid JSON")
	}
}

func TestArrayFileAndParseArray(t *testing.T) {
	recs := [][]byte{[]byte(`{"a":1}`), []byte(`{"b":[1,2]}`)}
	file := ArrayFile(recs)
	want := "[\n{\"a\":1},\n{\"b\":[1,2]}\n]\n"
	if string(file) != want {
		t.Fatalf("got %q want %q", file, want)
	}
	if !json.Valid(file) {
		t.Fatal("array file is not valid JSON")
	}
	if got := string(ArrayFile(nil)); got != "[]\n" {
		t.Fatalf("empty array: got %q", got)
	}
	back, err := ParseArray(file)
	if err != nil {
		t.Fatal(err)
	}
	if len(back) != 2 || string(back[0]) != `{"a":1}` || string(back[1]) != `{"b":[1,2]}` {
		t.Fatalf("round trip mismatch: %q", back)
	}

	pretty := []byte("[\n  {\"a\": 1},\n  {\"b\": [1, 2]}\n]\n")
	back, err = ParseArray(pretty)
	if err != nil {
		t.Fatal(err)
	}
	if len(back) != 2 {
		t.Fatalf("pretty input: got %d records", len(back))
	}
	empty, err := ParseArray([]byte("[]"))
	if err != nil || len(empty) != 0 {
		t.Fatalf("empty array: %v %d", err, len(empty))
	}
	if _, err := ParseArray([]byte(`{"a":1}`)); err == nil {
		t.Fatal("expected error for non-array")
	}
	if _, err := ParseArray([]byte(`[1,2] [3]`)); err == nil {
		t.Fatal("expected error for trailing data")
	}
	if _, err := ParseArray([]byte(`[1,2`)); err == nil {
		t.Fatal("expected error for unterminated array")
	}
	n, err := CountArray(pretty)
	if err != nil || n != 2 {
		t.Fatalf("CountArray: %d %v", n, err)
	}
}

func TestEncodeLineAndEscapeHTML(t *testing.T) {
	type m struct {
		Link string `json:"link"`
	}
	b, err := EncodeLine(m{Link: "https://h/x?a=1&b=2"})
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != "{\"link\":\"https://h/x?a=1&b=2\"}\n" {
		t.Fatalf("got %q", b)
	}
}
