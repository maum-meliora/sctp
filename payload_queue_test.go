// SPDX-FileCopyrightText: 2026 The Pion community <https://pion.ly>
// SPDX-License-Identifier: MIT

package sctp

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func makePayload(tsn uint32, nBytes int) *chunkPayloadData {
	return &chunkPayloadData{tsn: tsn, userData: make([]byte, nBytes)}
}

func TestPayloadQueue(t *testing.T) {
	t.Run("pushNoCheck", func(t *testing.T) {
		pq := newPayloadQueue()
		pq.pushNoCheck(makePayload(0, 10))
		assert.Equal(t, 10, pq.getNumBytes(), "total bytes mismatch")
		assert.Equal(t, 1, pq.size(), "item count mismatch")
		pq.pushNoCheck(makePayload(1, 11))
		assert.Equal(t, 21, pq.getNumBytes(), "total bytes mismatch")
		assert.Equal(t, 2, pq.size(), "item count mismatch")
		pq.pushNoCheck(makePayload(2, 12))
		assert.Equal(t, 33, pq.getNumBytes(), "total bytes mismatch")
		assert.Equal(t, 3, pq.size(), "item count mismatch")

		for i := range uint32(3) {
			c, ok := pq.pop(i)
			assert.True(t, ok, "pop should succeed")
			assert.Equal(t, i, c.tsn, "TSN should match")
		}

		assert.Equal(t, 0, pq.getNumBytes(), "total bytes mismatch")
		assert.Equal(t, 0, pq.size(), "item count mismatch")

		pq.pushNoCheck(makePayload(3, 13))
		assert.Equal(t, 13, pq.getNumBytes(), "total bytes mismatch")
		pq.pushNoCheck(makePayload(4, 14))
		assert.Equal(t, 27, pq.getNumBytes(), "total bytes mismatch")

		for i := uint32(3); i < 5; i++ {
			c, ok := pq.pop(i)
			assert.True(t, ok, "pop should succeed")
			assert.Equal(t, i, c.tsn, "TSN should match")
		}

		assert.Equal(t, 0, pq.getNumBytes(), "total bytes mismatch")
		assert.Equal(t, 0, pq.size(), "item count mismatch")
	})

	t.Run("markAllToRetrasmit", func(t *testing.T) {
		pq := newPayloadQueue()
		for i := range 3 {
			pq.pushNoCheck(makePayload(uint32(i+1), 10)) //nolint:gosec // G115
		}
		pq.markAsAcked(2)
		pq.markAllToRetrasmit()
		assert.Equal(t, 2, pq.nChunksToRetransmit)

		c, ok := pq.get(1)
		assert.True(t, ok, "should be true")
		assert.True(t, c.retransmit, "should be marked as retransmit")
		c, ok = pq.get(2)
		assert.True(t, ok, "should be true")
		assert.False(t, c.retransmit, "should NOT be marked as retransmit")
		c, ok = pq.get(3)
		assert.True(t, ok, "should be true")
		assert.True(t, c.retransmit, "should be marked as retransmit")
	})

	t.Run("marking retransmit twice does not leak the count", func(t *testing.T) {
		pq := newPayloadQueue()
		chunkPayload := makePayload(1, 10)
		pq.pushNoCheck(chunkPayload)

		pq.markAllToRetrasmit()
		pq.markAllToRetrasmit()

		assert.Equal(t, 1, pq.nChunksToRetransmit)
		pq.clearRetransmit(chunkPayload)
		assert.False(t, pq.hasChunksToRetransmit())
	})

	t.Run("reset retransmit flag on ack", func(t *testing.T) {
		pq := newPayloadQueue()
		for i := range 4 {
			pq.pushNoCheck(makePayload(uint32(i+1), 10)) //nolint:gosec // G115
		}

		pq.markAllToRetrasmit()
		assert.Equal(t, 4, pq.nChunksToRetransmit)
		pq.markAsAcked(2) // should cancel retransmission for TSN 2
		pq.markAsAcked(4) // should cancel retransmission for TSN 4
		assert.Equal(t, 2, pq.nChunksToRetransmit)

		c, ok := pq.get(1)
		assert.True(t, ok, "should be true")
		assert.True(t, c.retransmit, "should be marked as retransmit")
		c, ok = pq.get(2)
		assert.True(t, ok, "should be true")
		assert.False(t, c.retransmit, "should NOT be marked as retransmit")
		c, ok = pq.get(3)
		assert.True(t, ok, "should be true")
		assert.True(t, c.retransmit, "should be marked as retransmit")
		c, ok = pq.get(4)
		assert.True(t, ok, "should be true")
		assert.False(t, c.retransmit, "should NOT be marked as retransmit")
	})

	t.Run("pop clears retransmit count", func(t *testing.T) {
		pq := newPayloadQueue()
		chunkPayload := makePayload(1, 10)
		chunkPayload.retransmit = true
		pq.pushNoCheck(chunkPayload)
		assert.True(t, pq.hasChunksToRetransmit())

		popped, ok := pq.pop(chunkPayload.tsn)
		require.True(t, ok)
		assert.Same(t, chunkPayload, popped)
		assert.False(t, pq.hasChunksToRetransmit())
	})

	t.Run("abandoned bytes are removed from outstanding accounting once", func(t *testing.T) {
		pq := newPayloadQueue()
		chunkPayload := makePayload(1, 10)
		pq.pushNoCheck(chunkPayload)
		pq.markToRetransmit(chunkPayload)
		assert.True(t, pq.hasChunksToRetransmit())

		pq.markAsAbandoned(chunkPayload)
		assert.Zero(t, pq.getNumBytes(), "abandoned bytes should no longer be outstanding")
		assert.False(t, pq.hasChunksToRetransmit())
		assert.False(t, chunkPayload.countedAsOutstanding)
		assert.Len(t, chunkPayload.userData, 10, "payload must remain until buffered amount is released")

		popped, ok := pq.pop(chunkPayload.tsn)
		assert.True(t, ok, "pop should succeed")
		assert.Same(t, chunkPayload, popped)
		assert.Zero(t, pq.getNumBytes(), "pop must not subtract abandoned bytes twice")
	})

	t.Run("ack after abandonment does not subtract outstanding bytes twice", func(t *testing.T) {
		pq := newPayloadQueue()
		chunkPayload := makePayload(1, 10)
		pq.pushNoCheck(chunkPayload)

		pq.markAsAbandoned(chunkPayload)
		nBytesReleased := pq.markAsAcked(chunkPayload.tsn)

		assert.Equal(t, 10, nBytesReleased, "ack should release the retained payload")
		assert.Zero(t, pq.getNumBytes(), "ack must not subtract abandoned bytes twice")
		assert.Empty(t, chunkPayload.userData)

		_, ok := pq.pop(chunkPayload.tsn)
		assert.True(t, ok, "pop should succeed")
		assert.Zero(t, pq.getNumBytes(), "pop must preserve zero outstanding bytes")
	})

	t.Run("tracks message fragments without an external index", func(t *testing.T) {
		pq := newPayloadQueue()
		head := makePayload(1, 10)
		head.nSent = 1
		middle := makePayload(2, 10)
		middle.head = head
		middle.nSent = 3
		end := makePayload(3, 10)
		end.head = head
		end.nSent = 2

		pq.pushNoCheck(head)
		pq.pushNoCheck(middle)
		pq.pushNoCheck(end)

		assert.Same(t, head, head.inflightMessageFirst)
		assert.Same(t, end, head.inflightMessageLast)
		assert.Same(t, middle, head.messageNext)
		assert.Same(t, middle, end.messagePrev)
		_, ok := pq.pop(head.tsn)
		require.True(t, ok)
		assert.Same(t, middle, head.inflightMessageFirst)
		assert.Nil(t, head.messagePrev)
		assert.Nil(t, head.messageNext)

		_, ok = pq.pop(middle.tsn)
		require.True(t, ok)
		_, ok = pq.pop(end.tsn)
		require.True(t, ok)
		assert.Nil(t, head.inflightMessageFirst)
		assert.Nil(t, head.inflightMessageLast)
	})
}
