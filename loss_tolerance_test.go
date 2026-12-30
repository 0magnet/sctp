// SPDX-FileCopyrightText: 2026 The Pion community <https://pion.ly>
// SPDX-License-Identifier: MIT

package sctp

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const lossTestChunkSize = 1000

// lossTestAssoc returns an association with 40 chunks in flight from TSN 100 on, which fill the
// window. The path has shown a round trip of 50 ms, and rtt is the current one.
func lossTestAssoc(t *testing.T, tolerant bool, rtt time.Duration) *Association {
	t.Helper()
	assoc := newRackTestAssoc(t)
	t.Cleanup(func() { assoc.t3RTX.stop() })
	assoc.lossTolerance = newLossTolerance(tolerant)
	assoc.createStream(1, false)
	now := time.Now()
	assoc.lossTolerance.onDelivered(&chunkPayloadData{nSent: 1, since: now.Add(-50 * time.Millisecond)}, now)
	for tsn := uint32(100); tsn < 140; tsn++ {
		chunk := mkChunk(tsn, now.Add(-rtt))
		chunk.userData = make([]byte, lossTestChunkSize)
		assoc.inflightQueue.pushNoCheck(chunk)
		assoc.rackInsert(chunk)
	}
	assoc.myNextTSN = 140
	assoc.setCWND(40 * lossTestChunkSize)
	assoc.ssthresh = assoc.CWND() / 2

	return assoc
}

// acknowledgeAllButFirst reports TSN 100 missing until fast retransmit starts.
func acknowledgeAllButFirst(t *testing.T, assoc *Association) {
	t.Helper()
	assoc.lock.Lock()
	defer assoc.lock.Unlock()
	for end := uint16(10); end <= 30; end += 10 {
		require.NoError(t, assoc.handleSack(&chunkSelectiveAck{
			cumulativeTSNAck:               99,
			advertisedReceiverWindowCredit: 1 << 20,
			gapAckBlocks:                   []gapAckBlock{{start: 2, end: end}},
		}))
	}
	require.True(t, assoc.inFastRecovery)
}

func TestLossToleranceKeepsCWNDWithoutQueue(t *testing.T) {
	for _, tc := range []struct {
		name     string
		tolerant bool
		rtt      time.Duration
		cwnd     uint32
	}{
		{"random loss", true, 55 * time.Millisecond, 40000},
		{"loss with a queue", true, 100 * time.Millisecond, 20000},
		{"default", false, 55 * time.Millisecond, 20000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assoc := lossTestAssoc(t, tc.tolerant, tc.rtt)
			acknowledgeAllButFirst(t, assoc)
			assert.Equal(t, tc.cwnd, assoc.CWND())
		})
	}
}

func TestLossToleranceReducesOnHeavyLoss(t *testing.T) {
	tolerance := newLossTolerance(true)
	now := time.Now()
	round := func(delivered, lost int) bool {
		sent := now
		now = now.Add(50 * time.Millisecond)
		for range lost {
			tolerance.onLost(&chunkPayloadData{nSent: 1, since: sent})
		}
		for range delivered {
			tolerance.onDelivered(&chunkPayloadData{nSent: 1, since: sent}, now)
		}
		now = now.Add(time.Millisecond)

		return tolerance.heavyLoss()
	}
	assert.False(t, round(200, 0))
	assert.False(t, round(200, 2), "one percent")
	assert.False(t, round(20, 5), "too few chunks to tell")
	assert.False(t, round(200, 0))
	assert.True(t, round(200, 20), "ten percent")

	// The chunks sent before a reduction belong to the same event.
	tolerance.onReduced(now)
	for range 200 {
		tolerance.onLost(&chunkPayloadData{nSent: 1, since: now.Add(-time.Millisecond)})
	}
	assert.False(t, round(200, 2))
}

func TestLossToleranceRatesLossOncePerRoundTrip(t *testing.T) {
	tolerance := newLossTolerance(true)
	sent := time.Now()
	now := sent.Add(50 * time.Millisecond)
	tolerance.onDelivered(&chunkPayloadData{nSent: 1, since: sent}, now)
	lose := func() {
		for range 200 {
			tolerance.onLost(&chunkPayloadData{nSent: 1, since: sent})
		}
	}
	lose()
	assert.True(t, tolerance.heavyLoss())
	lose()
	tolerance.onDelivered(&chunkPayloadData{nSent: 1, since: sent}, now)
	assert.False(t, tolerance.heavyLoss())
}

func TestLossToleranceGrowth(t *testing.T) {
	for _, tc := range []struct {
		name     string
		tolerant bool
		rtt      time.Duration
		cwnd     uint32
		grown    uint32
	}{
		{"without a queue", true, 55 * time.Millisecond, 40000, 45000},
		{"with a queue", true, 100 * time.Millisecond, 40000, 40000 + initialMTU},
		{"window larger than the flight", true, 55 * time.Millisecond, 80000, 80000},
		{"default", false, 55 * time.Millisecond, 40000, 40000 + initialMTU},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assoc := lossTestAssoc(t, tc.tolerant, tc.rtt)
			assoc.setCWND(tc.cwnd)
			assoc.partialBytesAcked = tc.cwnd
			assoc.pendingQueue.push(&chunkPayloadData{userData: []byte{1}, beginningFragment: true, endingFragment: true})
			assoc.lock.Lock()
			defer assoc.lock.Unlock()
			require.NoError(t, assoc.handleSack(&chunkSelectiveAck{
				cumulativeTSNAck: 110, advertisedReceiverWindowCredit: 1 << 20,
			}))
			assert.Equal(t, tc.grown, assoc.CWND())
		})
	}
}

func TestLossToleranceEndsSlowStartAtAQueue(t *testing.T) {
	assoc := lossTestAssoc(t, true, 100*time.Millisecond)
	assoc.ssthresh = 1 << 20
	assoc.lock.Lock()
	defer assoc.lock.Unlock()
	require.NoError(t, assoc.handleSack(&chunkSelectiveAck{
		cumulativeTSNAck: 110, advertisedReceiverWindowCredit: 1 << 20,
	}))
	assert.Equal(t, uint32(40000), assoc.ssthresh)
}

func TestLossToleranceResendsLostRetransmission(t *testing.T) {
	for _, tolerant := range []bool{true, false} {
		assoc := lossTestAssoc(t, tolerant, 55*time.Millisecond)
		first, ok := assoc.inflightQueue.get(100)
		require.True(t, ok)
		first.nSent = 2
		first.since = first.since.Add(-100 * time.Millisecond)

		assoc.lock.Lock()
		// A chunk sent well after the retransmission arrives first.
		require.NoError(t, assoc.handleSack(&chunkSelectiveAck{
			cumulativeTSNAck: 99, advertisedReceiverWindowCredit: 1 << 20,
			gapAckBlocks: []gapAckBlock{{start: 2, end: 2}},
		}))
		assoc.lock.Unlock()
		assert.Equal(t, tolerant, first.retransmit)
	}
}
