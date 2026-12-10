package legacy

import "sync/atomic"

type Sequencer struct {
	n atomic.Uint64
}

func NewSequencer(start uint64) *Sequencer {
	s := &Sequencer{}
	s.n.Store(start)
	return s
}

func (s *Sequencer) Next() uint64 { return s.n.Add(1) }

func (s *Sequencer) Current() uint64 { return s.n.Load() }
