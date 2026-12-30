package execapi

import (
	"path"
	"slices"
	"strings"
)

// Glob matches slash-separated paths element by element, so that a walk can skip a directory without a
// match. Each segment is a pattern of path.Match, or "**" for any number of directories.
//
// The set of segments that the next path element can match is a []bool with one more item, which is
// true if the whole path matches.
type Glob struct{ segments []string }

// NewGlob returns the glob of some segments, such as the ones of SplitGlob. A "**" at the end matches the
// files below the directory, at any depth.
func NewGlob(segments ...string) Glob {
	segments = slices.Clone(segments)
	if len(segments) > 0 && segments[len(segments)-1] == "**" {
		segments = append(segments, "*") // at least one file below the directory
	}
	return Glob{segments}
}

// Start returns the state before the first path element.
func (g Glob) Start() []bool {
	state := make([]bool, len(g.segments)+1)
	state[0] = true
	return g.skipDoubleStars(state)
}

// Step returns the state after one more path element.
func (g Glob) Step(state []bool, element string) []bool {
	next := make([]bool, len(state))
	for i, segment := range g.segments {
		if !state[i] {
			continue
		}
		if segment == "**" {
			next[i] = true
		} else if ok, _ := path.Match(segment, element); ok {
			next[i+1] = true
		}
	}
	return g.skipDoubleStars(next)
}

// skipDoubleStars lets each reached "**" match no directory.
func (g Glob) skipDoubleStars(state []bool) []bool {
	for i, segment := range g.segments {
		if state[i] && segment == "**" {
			state[i+1] = true
		}
	}
	return state
}

// Matches reports whether the path up to state is a match.
func (g Glob) Matches(state []bool) bool { return state[len(g.segments)] }

// Descends reports whether a path below the one of state can match.
func (g Glob) Descends(state []bool) bool { return slices.Contains(state[:len(g.segments)], true) }

// MatchGlob reports whether the agent can list the file name for pattern. Both are relative to the
// workspace, and name must be clean.
func MatchGlob(pattern, name string) bool {
	base, segments := SplitGlob(pattern)
	if base != "." {
		if !IsBelow(base, name) {
			return false
		}
		name = name[len(base)+1:]
	}
	g := NewGlob(segments...)
	state := g.Start()
	for element := range strings.SplitSeq(name, "/") {
		state = g.Step(state, element)
	}
	return g.Matches(state)
}

// IsBelow reports whether the clean path name is below the directory dir.
func IsBelow(dir, name string) bool { return strings.HasPrefix(name, dir+"/") }
