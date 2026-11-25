package contract

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"
)

const maxDepth = 64

// DecodeDocument is used for human-authored input, where whitespace and field
// order are flexible but two interpretations of a field are unacceptable.
func DecodeDocument(data []byte, target any) error {
	if len(data) > MaxRecord {
		return ErrLimit
	}
	if !utf8.Valid(data) {
		return fmt.Errorf("invalid UTF-8")
	}
	if trimmed := bytes.TrimSpace(data); len(trimmed) == 0 || trimmed[0] != '{' {
		return fmt.Errorf("expected a JSON document object")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := scanValue(decoder, 0); err != nil {
		return err
	}
	if _, err := decoder.Token(); err != io.EOF {
		if err == nil {
			return fmt.Errorf("multiple JSON values")
		}
		return err
	}
	return Decode(data, target)
}

func scanValue(decoder *json.Decoder, depth int) error {
	if depth > maxDepth {
		return fmt.Errorf("configuration JSON nesting exceeds %d", maxDepth)
	}
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	switch token {
	case json.Delim('{'):
		return scanFields(decoder, depth)
	case json.Delim('['):
		for decoder.More() {
			if err := scanValue(decoder, depth+1); err != nil {
				return err
			}
		}
		return scanEnd(decoder, json.Delim(']'))
	default:
		return nil
	}
}

func scanFields(decoder *json.Decoder, depth int) error {
	seen := make(map[string]struct{})
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		name, ok := token.(string)
		if !ok {
			return fmt.Errorf("expected JSON object field")
		}
		folded := strings.ToLower(name)
		if _, exists := seen[folded]; exists {
			return fmt.Errorf("repeated JSON field %q at byte %d", name, decoder.InputOffset())
		}
		seen[folded] = struct{}{}
		if err := scanValue(decoder, depth+1); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
	}
	return scanEnd(decoder, json.Delim('}'))
}

func scanEnd(decoder *json.Decoder, end json.Delim) error {
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	if token != end {
		return fmt.Errorf("JSON container is missing %s", end)
	}
	return nil
}
