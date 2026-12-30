package execapi

import "testing"

func TestMatchGlob(t *testing.T) {
	for _, tc := range []struct {
		pattern, name string
		want          bool
	}{
		{"*.xml", "a.xml", true},
		{"*.xml", "dir/a.xml", false},
		{"dir/*", "dir/a", true},
		{"dir/*", "dir", false},
		{"dir/*", "dir-2/a", false},
		{"bazel-testlogs/**", "bazel-testlogs/a/b/test.log", true},
		{"bazel-testlogs/**", "bazel-testlogs", false},
		{"bazel-testlogs/**", "Makefile", false},
		{"bazel-testlogs/**/", "bazel-testlogs/a", true},
		{"**/*.xml", "a.xml", true},
		{"**/*.xml", "a/b/c.xml", true},
		{"**/*.xml", "a/b/c.txt", false},
		{"a/**/er/**", "a/b/er/c", true},
		{"a/**/er/**", "a/b/er", false},
		{"a/z[13]?", "a/z12", true},
		{"a/z[13]?", "a/z2x", false},
		// Without a pattern character, the directory is a name and not a pattern.
		{`a\b/*`, `a\b/x`, true},
		{`a\b/*`, "ab/x", false},
	} {
		if got := MatchGlob(tc.pattern, tc.name); got != tc.want {
			t.Errorf("MatchGlob(%q, %q) = %v", tc.pattern, tc.name, got)
		}
	}
}
