package main

import (
	"errors"
	"fmt"
	"strconv"
)

// Unescape interprets the escapes \n, \r, \t, \\, \, and \xHH in s.
func Unescape(s string) ([]byte, error) {
	parts, err := parseEscaped(s, false)
	if err != nil {
		return nil, err
	}
	return parts[0], nil
}

// SplitEscaped interprets the same escapes as [Unescape] and splits s on
// every comma that is not escaped.
func SplitEscaped(s string) ([][]byte, error) {
	return parseEscaped(s, true)
}

func parseEscaped(s string, split bool) ([][]byte, error) {
	parts := [][]byte{{}}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == ',' && split {
			parts = append(parts, []byte{})
			continue
		}
		if c != '\\' {
			parts[len(parts)-1] = append(parts[len(parts)-1], c)
			continue
		}
		i++
		if i >= len(s) {
			return nil, errors.New("trailing backslash")
		}
		var b byte
		switch s[i] {
		case 'n':
			b = '\n'
		case 'r':
			b = '\r'
		case 't':
			b = '\t'
		case '\\':
			b = '\\'
		case ',':
			b = ','
		case 'x':
			if i+2 >= len(s) {
				return nil, fmt.Errorf("incomplete escape %q", s[i-1:])
			}
			v, err := strconv.ParseUint(s[i+1:i+3], 16, 8)
			if err != nil {
				return nil, fmt.Errorf("invalid escape %q", s[i-1:i+3])
			}
			b = byte(v)
			i += 2
		default:
			return nil, fmt.Errorf("unknown escape %q", s[i-1:i+1])
		}
		parts[len(parts)-1] = append(parts[len(parts)-1], b)
	}
	return parts, nil
}
