//go:build embedweb

package web

import "embed"

// Embedded reports whether the production web bundle is compiled into the binary.
const Embedded = true

// Dist contains the Vite build output (web/dist).
//
//go:embed all:dist
var Dist embed.FS
