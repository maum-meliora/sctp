// SPDX-FileCopyrightText: 2026 The Pion community <https://pion.ly>
// SPDX-License-Identifier: MIT

package sctp

type payloadQueue struct {
	chunks              *queue[*chunkPayloadData]
	nBytes              int
	nChunksToRetransmit int
}

func newPayloadQueue() *payloadQueue {
	return &payloadQueue{chunks: newQueue[*chunkPayloadData](128)}
}

func (q *payloadQueue) pushNoCheck(chunkPayload *chunkPayloadData) {
	q.chunks.PushBack(chunkPayload)
	q.nBytes += len(chunkPayload.userData)
	chunkPayload.countedAsOutstanding = true
	if chunkPayload.retransmit {
		q.nChunksToRetransmit++
	}

	head := chunkPayload.messageHead()
	chunkPayload.messagePrev = head.inflightMessageLast
	chunkPayload.messageNext = nil
	if head.inflightMessageLast == nil {
		head.inflightMessageFirst = chunkPayload
	} else {
		head.inflightMessageLast.messageNext = chunkPayload
	}
	head.inflightMessageLast = chunkPayload
}

func (q *payloadQueue) removeMessageChunk(chunkPayload *chunkPayloadData) {
	head := chunkPayload.messageHead()
	previous := chunkPayload.messagePrev
	next := chunkPayload.messageNext
	if previous == nil {
		head.inflightMessageFirst = next
	} else {
		previous.messageNext = next
	}
	if next == nil {
		head.inflightMessageLast = previous
	} else {
		next.messagePrev = previous
	}
	chunkPayload.messagePrev = nil
	chunkPayload.messageNext = nil
}

// pop pops only if the oldest chunk's TSN matches the given TSN.
func (q *payloadQueue) pop(tsn uint32) (*chunkPayloadData, bool) {
	if q.chunks.Len() > 0 && tsn == q.chunks.Front().tsn {
		c := q.chunks.PopFront()
		q.removeMessageChunk(c)
		q.clearRetransmit(c)
		if c.countedAsOutstanding {
			q.nBytes -= len(c.userData)
			c.countedAsOutstanding = false
		}

		return c, true
	}

	return nil, false
}

// get returns reference to chunkPayloadData with the given TSN value.
func (q *payloadQueue) get(tsn uint32) (*chunkPayloadData, bool) {
	length := q.chunks.Len()
	if length == 0 {
		return nil, false
	}

	offset := tsn - q.chunks.Front().tsn
	if int64(offset) >= int64(length) {
		return nil, false
	}

	return q.chunks.At(int(offset)), true
}

func (q *payloadQueue) markAsAcked(tsn uint32) int {
	var nBytesAcked int
	if c, ok := q.get(tsn); ok {
		c.acked = true
		q.clearRetransmit(c)
		nBytesAcked = len(c.userData)
		if c.countedAsOutstanding {
			q.nBytes -= nBytesAcked
			c.countedAsOutstanding = false
		}
		c.userData = []byte{}
	}

	return nBytesAcked
}

func (q *payloadQueue) markAsAbandoned(chunkPayload *chunkPayloadData) {
	q.clearRetransmit(chunkPayload)
	if chunkPayload.countedAsOutstanding {
		q.nBytes -= len(chunkPayload.userData)
		chunkPayload.countedAsOutstanding = false
	}
}

func (q *payloadQueue) markAllToRetrasmit() {
	for i := 0; i < q.chunks.Len(); i++ {
		c := q.chunks.At(i)
		if c.acked || c.abandoned() {
			continue
		}
		q.markToRetransmit(c)
	}
}

func (q *payloadQueue) markToRetransmit(chunkPayload *chunkPayloadData) {
	if chunkPayload.retransmit {
		return
	}

	chunkPayload.retransmit = true
	q.nChunksToRetransmit++
}

func (q *payloadQueue) clearRetransmit(chunkPayload *chunkPayloadData) {
	if !chunkPayload.retransmit {
		return
	}

	chunkPayload.retransmit = false
	q.nChunksToRetransmit--
}

func (q *payloadQueue) hasChunksToRetransmit() bool {
	return q.nChunksToRetransmit > 0
}

func (q *payloadQueue) getNumBytes() int {
	return q.nBytes
}

func (q *payloadQueue) size() int {
	return q.chunks.Len()
}
