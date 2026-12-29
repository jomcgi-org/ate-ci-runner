package agent

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jomcgi-org/ate-ci-runner/pkg/execapi"
)

const (
	maxExecLogBytes   = 64 << 20
	maxLogChunkBytes  = 32 << 10
	maxLogPollBytes   = 1 << 20
	chunkBookkeeping  = 64 // approximate cost of a chunk besides its data
	truncationMessage = "\n[ate-ci-runner: dropped %d output chunks that were not read in time]\n"
)

var errLogOffset = errors.New("offset is past the end of the output")

// execLog keeps the newest output of one exec. A chunk index never changes its content after
// read returned it, so a reader can safely repeat a poll with the same offset.
type execLog struct {
	mu       sync.Mutex
	chunks   []execapi.Chunk
	first    int // index of chunks[0]
	sealed   int // chunks below this index were read and do not grow any more
	size     int
	maxSize  int
	changed  chan struct{} // closed and replaced on every change
	done     bool
	exitCode int
	errMsg   string
	duration time.Duration
}

func newExecLog(maxSize int) *execLog {
	return &execLog{maxSize: maxSize, changed: make(chan struct{})}
}

func (l *execLog) wakeLocked() {
	close(l.changed)
	l.changed = make(chan struct{})
}

// append copies p into the log. Small writes to one stream share a chunk until it is read.
func (l *execLog) append(stream string, p []byte) {
	if len(p) == 0 {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.done {
		return
	}
	for len(p) > 0 {
		piece := p[:min(len(p), maxLogChunkBytes)]
		p = p[len(piece):]
		last := len(l.chunks) - 1
		if last >= 0 && l.first+last >= l.sealed && l.chunks[last].Stream == stream &&
			len(l.chunks[last].Data)+len(piece) <= maxLogChunkBytes {
			l.chunks[last].Data = append(l.chunks[last].Data, piece...)
			l.size += len(piece)
			continue
		}
		l.chunks = append(l.chunks, execapi.Chunk{Stream: stream, Data: append([]byte(nil), piece...)})
		l.size += len(piece) + chunkBookkeeping
	}
	for l.size > l.maxSize && len(l.chunks) > 1 {
		l.size -= len(l.chunks[0].Data) + chunkBookkeeping
		l.chunks[0] = execapi.Chunk{}
		l.chunks = l.chunks[1:]
		l.first++
	}
	l.wakeLocked()
}

func (l *execLog) finish(exitCode int, errMsg string, duration time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.done {
		return
	}
	l.done, l.exitCode, l.errMsg, l.duration = true, exitCode, errMsg, duration
	l.wakeLocked()
}

// readLocked returns the output from offset on, limited to maxLogPollBytes.
func (l *execLog) readLocked(offset int) (execapi.LogsResponse, error) {
	end := l.first + len(l.chunks)
	if offset < 0 || offset > end {
		return execapi.LogsResponse{}, errLogOffset
	}
	res := execapi.LogsResponse{OK: true, Chunks: []execapi.Chunk{}}
	if offset < l.first {
		res.Chunks = append(res.Chunks, execapi.Chunk{
			Stream: execapi.StreamErr,
			Data:   fmt.Appendf(nil, truncationMessage, l.first-offset),
		})
		offset = l.first
	}
	for size := 0; offset < end; offset++ {
		chunk := l.chunks[offset-l.first]
		if size > 0 && size+len(chunk.Data) > maxLogPollBytes {
			break
		}
		size += len(chunk.Data)
		res.Chunks = append(res.Chunks, chunk)
	}
	l.sealed = max(l.sealed, offset)
	res.NextOffset = offset
	if l.done && offset == end {
		res.Done = true
		res.ExitCode = l.exitCode
		res.Error = l.errMsg
		res.DurationMS = l.duration.Milliseconds()
	}
	return res, nil
}

// poll returns as soon as there is output past offset or the exec is done, and otherwise an
// empty response after wait.
func (l *execLog) poll(ctx context.Context, offset int, wait time.Duration) (execapi.LogsResponse, error) {
	timer := time.NewTimer(wait)
	defer timer.Stop()
	for {
		l.mu.Lock()
		res, err := l.readLocked(offset)
		changed := l.changed
		l.mu.Unlock()
		if err != nil || res.Done || len(res.Chunks) > 0 {
			return res, err
		}
		select {
		case <-changed:
		case <-timer.C:
			return res, nil
		case <-ctx.Done():
			return res, ctx.Err()
		}
	}
}

// logWriter sends one process stream to an execLog.
type logWriter struct {
	log    *execLog
	stream string
}

func (w logWriter) Write(p []byte) (int, error) {
	w.log.append(w.stream, p)
	return len(p), nil
}
