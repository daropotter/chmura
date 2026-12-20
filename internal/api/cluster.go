package api

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

// MaxClusterRequestBytes bounds the JSON body for cluster creation.
const MaxClusterRequestBytes = 4 << 10

// CreateClusterRequest registers an explicitly named, empty cluster.
type CreateClusterRequest struct {
	Name string `json:"name"`
}

// Cluster identifies a registered cluster in an installation.
type Cluster struct {
	ID   string `json:"cluster-id"`
	Name string `json:"name"`
}

// ValidClusterName reports whether the name can be used as one address segment.
func ValidClusterName(name string) bool {
	return utf8.ValidString(name) && name != "" && name != "." && name != ".." && !strings.ContainsAny(name, `/\:`) &&
		!strings.ContainsFunc(name, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) })
}
