package postgresworld

import (
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	// streamPlacesAge is how long a walk of a stream is gone on from. A
	// writer that does not take the stream's lock, such as the Workflow
	// SDK's, can store a row before the last, which only a new walk finds.
	streamPlacesAge = time.Second
	// maxStreamPlaces is how many places are remembered.
	maxStreamPlaces = 10_000
)

// streamPlaces remembers for a moment where walks of streams came to. No index
// counts a stream's chunks or finds its end, so both take a walk of its rows:
// a read or an append that goes on from a place reads only the rows after it.
type streamPlaces struct {
	mu    sync.Mutex
	walks map[string]*streamWalk
	// count is how many walks and places are kept, and pruned is when the
	// old ones were last removed.
	count  int
	pruned time.Time
}

// streamWalk is what is known of a stream from a walk of it that began at
// began, and from the reads that went on from it.
type streamWalk struct {
	began time.Time
	tail  streamTail
	// before holds the ID of the chunk before each index a read started or
	// ended at.
	before map[int]string
}

// streamStart is where a read or an append starts: tail is what is known of
// the stream, and the read's first chunk is the one that follows skip others
// after id.
type streamStart struct {
	walk  *streamWalk // nil starts a new walk
	began time.Time
	tail  streamTail
	id    string
	skip  int
}

// streamPlace is the ID of the chunk before index, nil when it is not known.
type streamPlace struct {
	index int
	id    *string
}

// at returns the start of a read from index of the stream key.
func (p *streamPlaces) at(key string, index int) streamStart {
	p.mu.Lock()
	defer p.mu.Unlock()
	walk := p.walks[key]
	if walk == nil || time.Since(walk.began) >= streamPlacesAge {
		return streamStart{began: time.Now(), skip: index}
	}
	start := streamStart{walk: walk, began: walk.began, tail: walk.tail, skip: index}
	if id, ok := walk.before[index]; ok {
		start.id, start.skip = id, 0
	} else if index >= walk.tail.chunks {
		start.id, start.skip = walk.tail.last, index-walk.tail.chunks
	}
	return start
}

// keep remembers the tail and the places a read from start came to. It
// reports false when the walk start went on from no longer holds, and the
// read has to start again.
func (p *streamPlaces) keep(key string, start streamStart, tail streamTail, places ...streamPlace) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	walk := p.walks[key]
	if !tail.known {
		if walk != nil && walk == start.walk {
			p.remove(key, walk)
		}
		return false
	}
	if p.walks == nil {
		p.walks = map[string]*streamWalk{}
	}
	if time.Since(p.pruned) >= streamPlacesAge {
		p.prune()
		walk = p.walks[key]
	}
	if walk != start.walk {
		// Of two walks, the one that began last is kept.
		if start.walk != nil || walk.began.After(start.began) {
			return true
		}
		p.remove(key, walk)
		walk = nil
	}
	if walk == nil {
		if p.count >= maxStreamPlaces {
			return true
		}
		walk = &streamWalk{began: start.began, tail: tail, before: map[int]string{}}
		p.walks[key] = walk
		p.count++
	} else if tail.last > walk.tail.last {
		walk.tail = tail
	}
	for _, place := range places {
		if place.id == nil || p.count >= maxStreamPlaces {
			continue
		}
		if _, ok := walk.before[place.index]; !ok {
			p.count++
		}
		walk.before[place.index] = *place.id
	}
	return true
}

// prune removes the walks too old to go on from.
func (p *streamPlaces) prune() {
	p.pruned = time.Now()
	for key, walk := range p.walks {
		if time.Since(walk.began) >= streamPlacesAge {
			p.remove(key, walk)
		}
	}
}

func (p *streamPlaces) remove(key string, walk *streamWalk) {
	delete(p.walks, key)
	p.count -= 1 + len(walk.before)
}

// streamTail is where a walk of a stream's rows came to: the ID of the last,
// how many of them are chunks, and whether one closes the stream.
type streamTail struct {
	last   string
	chunks int
	closed bool
	// known reports that the row the walk went on after is still there: a
	// purge deletes a stream's rows.
	known bool
}

// scan reads the tail that follows from.
func (t *streamTail) scan(row pgx.Row, from streamTail) error {
	err := row.Scan(&t.known, &t.last, &t.chunks, &t.closed)
	t.follow(from)
	return err
}

// follow adds the rows up to from.
func (t *streamTail) follow(from streamTail) {
	t.chunks += from.chunks
	t.closed = t.closed || from.closed
}
