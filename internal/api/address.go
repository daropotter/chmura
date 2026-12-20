package api

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

// ValidAddressName reports whether the name can be used as one address segment.
func ValidAddressName(name string) bool {
	return utf8.ValidString(name) && name != "" && name != "." && name != ".." && !strings.ContainsAny(name, `/\:`) &&
		!strings.ContainsFunc(name, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) })
}
