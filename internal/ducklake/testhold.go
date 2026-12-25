package ducklake

import "context"

type testHoldKey struct{}

// WithTestHold carries a test-only, gated hold into the DuckLake Python
// executor. Production callers never set this context value.
func WithTestHold(ctx context.Context, stage, dir string) context.Context {
	return context.WithValue(ctx, testHoldKey{}, [2]string{stage, dir})
}

func testHoldFromContext(ctx context.Context) (stage, dir string) {
	if ctx == nil {
		return "", ""
	}
	if v, ok := ctx.Value(testHoldKey{}).([2]string); ok {
		return v[0], v[1]
	}
	return "", ""
}
