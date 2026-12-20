package packages

import (
	"reflect"
	"strconv"
	"strings"
	"testing"
)

// goodJSON is good, as a program writes it: one JSON object.
const goodJSON = `{"package":"test_one","kind":"agent","version":1,"title":"Test one","description":"A test agent.",` +
	`"inputs":{"type":"object","properties":{"harness":{"type":"string"}},"required":["harness"]},` +
	`"spec":{"name":"Test one","description":"Reviews things.","harness":"$inputs.harness","access":"subscription","mode":"sandbox"}}`

// A package reads the same whether it was sent as YAML or as JSON.
func TestParseJSONReadsAsYAMLDoes(t *testing.T) {
	fromYAML, err := Parse([]byte(good))
	if err != nil {
		t.Fatal(err)
	}
	fromJSON, err := Parse([]byte(goodJSON))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(fromYAML, fromJSON) {
		t.Fatalf("as JSON %+v, as YAML %+v", fromJSON, fromYAML)
	}
}

// JSON is taken with every escape JSON has, as the encoders of other
// languages write it. yaml.v3's reader takes neither \/ (PHP's json_encode
// writes every slash so) nor a character past U+FFFF written as two \u
// escapes (Python's json.dumps writes an emoji so). Seen 2026-12-20 with
// gopkg.in/yaml.v3 v3.0.1: each was refused as "not valid YAML or JSON".
func TestParseJSONAsOtherEncodersWriteIt(t *testing.T) {
	for _, c := range []struct{ name, written, want string }{
		{"two \\u escapes for one character", `Ships it \ud83d\ude80`, "Ships it \U0001F680"},
		{"an escaped slash", `Reads docs\/ and src\/`, "Reads docs/ and src/"},
		{"both, with a \\u escape YAML also takes", `caf\u00e9 \ud83d\ude80 a\/b`, "caf\u00e9 \U0001F680 a/b"},
	} {
		doc := strings.Replace(goodJSON, `"description":"A test agent."`, `"description":"`+c.written+`"`, 1)
		p, err := Parse([]byte(doc))
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		if p.Description != c.want {
			t.Errorf("%s: description %q, want %q", c.name, p.Description, c.want)
		}
	}
	// A byte order mark before the object, as Windows PowerShell's
	// Out-File -Encoding utf8 writes one.
	if _, err := Parse([]byte("\xef\xbb\xbf" + strings.Replace(goodJSON, "A test agent.", `Ships it \ud83d\ude80`, 1))); err != nil {
		t.Errorf("a byte order mark: %v", err)
	}
	// Indented, with Windows line ends and a last empty line, as a file
	// saved from an editor is.
	indented := "{\r\n  " + strings.ReplaceAll(strings.Replace(goodJSON[1:], "A test agent.", `docs\/ \ud83d\ude80`, 1), `,"`, ",\r\n  \"") + "\r\n\r\n"
	if p, err := Parse([]byte(indented)); err != nil || p.Description != "docs/ \U0001F680" {
		t.Errorf("indented: %q, %v", p.Description, err)
	}
}

// Half of a \u pair is left to YAML's reader, which refuses it as before:
// encoding/json would put U+FFFD in its place and say nothing. A pair, and
// a backslash written before the letter u, are no half.
func TestParseJSONHalfPair(t *testing.T) {
	with := func(written string) string {
		return strings.Replace(goodJSON, `"description":"A test agent."`, `"description":"`+written+`"`, 1)
	}
	for _, c := range []struct{ name, written string }{
		{"a high half alone", `a \ud83d b`},
		{"a high half at the end", `a \ud83d`},
		{"a low half alone", `a \ude80 b`},
		{"the halves the wrong way round", `\ude80\ud83d`},
		{"a high half before another escape", `\ud83d\u0041`},
		{"two high halves", `\ud83d\ud83d\ude80`},
		{"a half after a pair", `\ud83d\ude80\ude80`},
	} {
		_, err := Parse([]byte(with(c.written)))
		if err == nil || !strings.Contains(err.Error(), "not valid YAML or JSON") {
			t.Errorf("%s: %v, want it refused as before", c.name, err)
		}
	}
	for _, c := range []struct{ name, written, want string }{
		{"a pair", `\ud83d\ude80`, "\U0001F680"},
		{"two pairs", `\uD83D\uDE80\ud83d\ude80`, "\U0001F680\U0001F680"},
		{"a backslash, then the letters", `\\ud83d`, `\ud83d`},
		{"a backslash, then a pair", `\\\ud83d\ude80`, "\\\U0001F680"},
		{"an escape below the range", `\ud7ff`, "\ud7ff"},
		{"an escape above the range", `\ue000`, "\ue000"},
	} {
		p, err := Parse([]byte(with(c.written)))
		if err != nil || p.Description != c.want {
			t.Errorf("%s: %q, %v, want %q", c.name, p.Description, err, c.want)
		}
	}
}

// A raw character YAML does not call printable stays refused in JSON, as
// before; written as an escape it is JSON like any other. JSON that YAML's
// reader takes is read by it, as before: a raw next line (U+0085) is a
// space to it.
func TestParseJSONLeftToYAML(t *testing.T) {
	with := func(written string) []byte {
		return []byte(strings.Replace(goodJSON, "A test agent.", written, 1))
	}
	for _, c := range []struct{ name, written string }{
		{"a raw DEL", `a\/` + "\x7fb"},
		{"a raw C1 control character", `a\/` + "\u009b31m"},
		{"a raw U+FFFE", `a\/` + "\ufffeb"},
	} {
		if _, err := Parse(with(c.written)); err == nil || !strings.Contains(err.Error(), "not valid YAML or JSON") {
			t.Errorf("%s: %v, want it refused as before", c.name, err)
		}
	}
	if p, err := Parse(with(`a\/\u007f\u009b\u0085\u2028b`)); err != nil || p.Description != "a/\u007f\u009b\u0085\u2028b" {
		t.Errorf("escaped: %q, %v", p.Description, err)
	}
	if p, err := Parse(with("a\u0085b")); err != nil || p.Description != "a b" {
		t.Errorf("a raw next line: %q, %v, want it read by YAML's reader", p.Description, err)
	}
}

// The two readers make the same tree of the same document, and refuse the
// same documents for the same field in the same words: each value JSON has,
// alone and nested.
func TestJSONAndYAMLReadersAgree(t *testing.T) {
	for i, doc := range []string{
		`{"a":"s","b":1,"c":-7,"d":0,"e":true,"f":false,"g":null}`,
		`{"a":[],"b":{},"c":[[]],"d":[{}],"e":{"f":{}}}`,
		`{"a":[1,"two",true,null,[3,[4]],{"b":[{"c":null}]}]}`,
		`{"a":"","b":" ","c":"true","d":"1","e":"null","f":"~","g":"1.5"}`,
		`{"":1,"a b":2,"a.b":3,"1":4,"true":5}`,
		`{"a":"caf\u00e9 \u0041 \n \t \" \\"}`,
		`[]`, `{}`, `"s"`, `1`, `true`, `null`,
		`{"a":{"b":1,"b":2}}`,
		`{"a":[{"b":1},{"c":1,"c":2}]}`,
		`{"a":1.5}`, `{"a":[1e2]}`, `{"a":1e999}`, `{"a":-1e999}`, `{"a":-5}`, `{"a":18446744073709551615}`, `{"a":{"b":99999999999999999999}}`,
		strings.Repeat("[", 200) + strings.Repeat("]", 200),
		strings.Repeat(`{"a":`, 200) + `1` + strings.Repeat("}", 200),
	} {
		name := strconv.Itoa(i) + " " + doc
		if len(name) > 60 {
			name = name[:60]
		}
		fromJSON, jr := readJSON([]byte(doc))
		fromYAML, yr := readYAML([]byte(doc))
		if (jr == nil) != (yr == nil) || (jr != nil && *jr != *yr) {
			t.Errorf("%s: as JSON refused %v, as YAML %v", name, jr, yr)
			continue
		}
		if !reflect.DeepEqual(fromJSON, fromYAML) {
			t.Errorf("%s: as JSON %#v, as YAML %#v", name, fromJSON, fromYAML)
		}
	}
}
