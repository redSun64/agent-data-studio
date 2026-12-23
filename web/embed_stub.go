//go:build !embedweb

package web

import "embed"

// Embedded is false for normal development/test builds that do not include
// the web bundle. Active Go files in web/ are excluded from frontend tooling.
const Embedded = false

var Dist embed.FS
