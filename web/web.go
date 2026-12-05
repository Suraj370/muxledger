// Package web holds the dashboard the API serves at /.
package web

import _ "embed"

// Index is the single-file, dependency-free dashboard.
//
//go:embed index.html
var Index []byte
