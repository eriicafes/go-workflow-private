package localworld

import (
	"context"
	"sync"
	"time"
)

// pollInterval is how often the World checks, while anything waits, for a
// commit made by another process.
const pollInterval = 100 * time.Millisecond

// subject is what a waiter waits for a change of, and what a write reports it
// changed.
type subject struct {
	kind subjectKind
	id   string
}

type subjectKind int

const (
	// runEnd is the end of the run with the ID.
	runEnd subjectKind = iota
	// runEvents is the event log of the run with the ID.
	runEvents
	// streamChunks is the chunks and the end of the stream with the name.
	streamChunks
)

// signals wakes the waiters of a World. A commit of the World wakes those of
// the subjects it changed. While anything waits, one poll looks for a commit
// made elsewhere, in another process or by another World of this one, which
// wakes every waiter.
type signals struct {
	db *database

	mu      sync.Mutex
	changes map[subject]*change
	polling bool
	closed  bool
	poller  sync.WaitGroup
	// stop ends the poll.
	stop context.CancelFunc
}

// change is the next change of a subject.
type change struct {
	happened chan struct{}
	waiters  int
}

// wait returns a channel closed by the next change of on, and a function
// that releases it, to be called once. A waiter calls wait before it reads
// the subject, so it misses no change made while it reads.
func (s *signals) wait(on subject) (<-chan struct{}, func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	next := s.changes[on]
	if next == nil {
		next = &change{happened: make(chan struct{})}
		if s.closed {
			// The read that follows reports the closed World.
			close(next.happened)
			return next.happened, func() {}
		}
		if s.changes == nil {
			s.changes = map[subject]*change{}
		}
		s.changes[on] = next
	}
	next.waiters++
	if !s.polling {
		s.polling = true
		ctx, cancel := context.WithCancel(context.Background())
		s.stop = cancel
		s.poller.Go(func() {
			defer cancel()
			s.poll(ctx)
		})
	}
	return next.happened, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		next.waiters--
		if next.waiters == 0 && s.changes[on] == next {
			delete(s.changes, on)
		}
	}
}

// signal wakes the waiters of the subjects a write changed.
func (s *signals) signal(changed map[subject]struct{}) {
	if len(changed) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for on := range changed {
		if next := s.changes[on]; next != nil {
			close(next.happened)
			delete(s.changes, on)
		}
	}
}

// signalAll wakes every waiter.
func (s *signals) signalAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, next := range s.changes {
		close(next.happened)
	}
	clear(s.changes)
}

// close wakes every waiter and ends the poll. Later waits return at once.
func (s *signals) close() {
	s.mu.Lock()
	s.closed = true
	if s.stop != nil {
		s.stop()
	}
	s.mu.Unlock()
	s.signalAll()
	s.poller.Wait()
}

// poll wakes every waiter each time the database was changed elsewhere, until
// ctx ends or nothing waits.
func (s *signals) poll(ctx context.Context) {
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		s.mu.Lock()
		if len(s.changes) == 0 {
			s.polling = false
			s.mu.Unlock()
			return
		}
		s.mu.Unlock()
		if s.db.changedElsewhere(ctx) {
			s.signalAll()
		}
	}
}

// waitChange waits until changed closes, the timer fires or ctx ends.
func waitChange(ctx context.Context, changed <-chan struct{}, timer <-chan time.Time) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer:
	case <-changed:
	}
	return nil
}
