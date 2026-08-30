// SPDX-FileCopyrightText: 2026 The Pion community <https://pion.ly>
// SPDX-License-Identifier: MIT

package sctp

import "sync"

// callbackDispatcher runs callbacks serially without blocking the protocol
// goroutine that submitted them. Close rejects new callbacks and drains callbacks
// that were already queued.
type callbackDispatcher struct {
	lock  sync.Mutex
	runWG sync.WaitGroup
	// The queue is intentionally unbounded across streams: protocol loops avoid
	// callback backpressure while repeated crossings on one stream are coalesced.
	callbacks     []bufferedAmountLowCallback
	queuedStreams map[*Stream]struct{}
	wakeCh        chan struct{}
	closeCh       chan struct{}
	started       bool
	closed        bool
}

type bufferedAmountLowCallback struct {
	stream   *Stream
	callback func()
}

func newCallbackDispatcher() *callbackDispatcher {
	return &callbackDispatcher{
		queuedStreams: make(map[*Stream]struct{}),
		wakeCh:        make(chan struct{}, 1),
		closeCh:       make(chan struct{}),
	}
}

func (d *callbackDispatcher) dispatch(stream *Stream, callback func()) {
	if stream == nil || callback == nil {
		return
	}

	d.lock.Lock()
	if d.closed {
		d.lock.Unlock()

		return
	}
	if _, ok := d.queuedStreams[stream]; ok {
		d.lock.Unlock()

		return
	}
	d.callbacks = append(d.callbacks, bufferedAmountLowCallback{
		stream:   stream,
		callback: callback,
	})
	d.queuedStreams[stream] = struct{}{}
	start := !d.started
	d.started = true
	if start {
		d.runWG.Add(1)
	}
	d.lock.Unlock()

	if start {
		go d.run()
	}
	select {
	case d.wakeCh <- struct{}{}:
	default:
	}
}

func (d *callbackDispatcher) next() func() {
	d.lock.Lock()
	defer d.lock.Unlock()

	if len(d.callbacks) == 0 {
		return nil
	}

	entry := d.callbacks[0]
	d.callbacks[0] = bufferedAmountLowCallback{}
	delete(d.queuedStreams, entry.stream)
	if len(d.callbacks) == 1 {
		d.callbacks = nil
	} else {
		d.callbacks = d.callbacks[1:]
	}

	return entry.callback
}

func (d *callbackDispatcher) run() {
	defer d.runWG.Done()

	for {
		select {
		case <-d.closeCh:
			for callback := d.next(); callback != nil; callback = d.next() {
				callback()
			}

			return
		case <-d.wakeCh:
			for callback := d.next(); callback != nil; callback = d.next() {
				callback()
			}
		}
	}
}

func (d *callbackDispatcher) close() {
	d.lock.Lock()
	if d.closed {
		d.lock.Unlock()

		return
	}
	d.closed = true
	d.lock.Unlock()

	close(d.closeCh)
}

// wait is used by tests to join the dispatcher after close.
func (d *callbackDispatcher) wait() {
	d.runWG.Wait()
}
