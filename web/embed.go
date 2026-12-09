// Package web embeds the dashboard so the final binary is fully self-contained.
package web

import _ "embed"

//go:embed index.html
var IndexHTML []byte
