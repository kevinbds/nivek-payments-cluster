//go:build !unix

package objectstore

import "io"

// lockDir does nothing here. In the browser the runtime gives a volume to one
// pod at a time.
func lockDir(string) (io.Closer, error) { return io.NopCloser(nil), nil }
