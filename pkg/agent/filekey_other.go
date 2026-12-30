//go:build !linux

package agent

import "io/fs"

// fileKeyOf always returns false, so digests are not kept. The sandbox runs Linux.
func fileKeyOf(fs.FileInfo) (fileKey, bool) { return fileKey{}, false }
