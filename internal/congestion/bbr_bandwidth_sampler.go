package congestion

import (
	"time"

	"github.com/quic-go/quic-go/internal/monotime"
	"github.com/quic-go/quic-go/internal/protocol"
)

// rateSample holds the delivery rate sample computed from ACKs.
type rateSample struct {
	// deliveryRate is the computed delivery rate in Bandwidth units.
	deliveryRate Bandwidth
	// isAppLimited indicates whether the sample was taken during app-limited conditions.
	isAppLimited bool
	// interval is the time interval over which the sample was computed.
	interval time.Duration
	// delivered is the total bytes delivered during this sample.
	delivered protocol.ByteCount
	// priorDelivered is the delivered count when the most recently acked packet was sent.
	priorDelivered protocol.ByteCount
	// priorTime is the time when the most recently acked packet was sent.
	priorTime monotime.Time
	// sendElapsed is the time elapsed for sending the sampled data.
	sendElapsed time.Duration
	// ackElapsed is the time elapsed for acknowledging the sampled data.
	ackElapsed time.Duration
	// packetLoss is the number of bytes lost during this sample period.
	packetLoss protocol.ByteCount
	// priorInFlight is the bytes in flight before this ACK.
	priorInFlight protocol.ByteCount
	// txInFlight is the bytes in flight when the most recently acked packet was sent.
	txInFlight protocol.ByteCount
}

// packetState tracks per-packet delivery state at the time of sending.
type packetState struct {
	// sendTime is when the packet was sent.
	sendTime monotime.Time
	// size is the packet size in bytes.
	size protocol.ByteCount
	// delivered is the total delivered byte count when this packet was sent.
	delivered protocol.ByteCount
	// deliveredTime is the time at which delivered was recorded.
	deliveredTime monotime.Time
	// firstSentTime is the send time of the first packet sent during the current
	// delivery sample interval (for send rate estimation).
	firstSentTime monotime.Time
	// isAppLimited is true if the sender was app-limited when this packet was sent.
	isAppLimited bool
	// txInFlight is the total bytes in flight when this packet was sent.
	txInFlight protocol.ByteCount
}

// bandwidthSampler tracks delivery rate by recording per-packet state at send time
// and computing rate samples when packets are acknowledged.
type bandwidthSampler struct {
	// totalDelivered is the cumulative bytes delivered (acknowledged) so far.
	totalDelivered protocol.ByteCount
	// totalLost is the cumulative bytes lost so far.
	totalLost protocol.ByteCount
	// deliveredTime is the time at which totalDelivered was last updated.
	deliveredTime monotime.Time
	// firstSentTime tracks the send time of the first packet sent during the
	// current delivery interval.
	firstSentTime monotime.Time
	// lastSentPacket is the packet number of the most recently sent packet.
	lastSentPacket protocol.PacketNumber
	// isAppLimited indicates whether the connection is currently app-limited.
	isAppLimited bool
	// endOfAppLimitedPhase is the packet number at which the app-limited phase ends.
	endOfAppLimitedPhase protocol.PacketNumber
	// packetStates stores per-packet state indexed by packet number.
	packetStates map[protocol.PacketNumber]*packetState
}

func newBandwidthSampler() *bandwidthSampler {
	return &bandwidthSampler{
		lastSentPacket: protocol.InvalidPacketNumber,
		packetStates:   make(map[protocol.PacketNumber]*packetState),
	}
}

// OnPacketSent records state for a sent packet.
func (s *bandwidthSampler) OnPacketSent(
	sentTime monotime.Time,
	packetNumber protocol.PacketNumber,
	bytes protocol.ByteCount,
	bytesInFlight protocol.ByteCount,
	isRetransmittable bool,
) {
	s.lastSentPacket = packetNumber

	if !isRetransmittable {
		return
	}

	// If there's nothing in flight, treat this send as the start of a new delivery interval.
	if bytesInFlight == 0 {
		s.deliveredTime = sentTime
		s.firstSentTime = sentTime
	}

	s.packetStates[packetNumber] = &packetState{
		sendTime:      sentTime,
		size:          bytes,
		delivered:     s.totalDelivered,
		deliveredTime: s.deliveredTime,
		firstSentTime: s.firstSentTime,
		isAppLimited:  s.isAppLimited,
		txInFlight:    bytesInFlight,
	}
}

// OnPacketAcked processes an acknowledged packet and returns a rate sample.
// Returns nil if no valid sample can be computed.
func (s *bandwidthSampler) OnPacketAcked(
	ackTime monotime.Time,
	packetNumber protocol.PacketNumber,
) *rateSample {
	ps, ok := s.packetStates[packetNumber]
	if !ok {
		return nil
	}
	delete(s.packetStates, packetNumber)

	s.totalDelivered += ps.size
	s.deliveredTime = ackTime

	// Update firstSentTime: the send time of the packet that starts the
	// current delivery interval.
	s.firstSentTime = ps.sendTime

	// Exit app-limited phase if this packet was sent after the phase started.
	if s.isAppLimited && packetNumber > s.endOfAppLimitedPhase {
		s.isAppLimited = false
	}

	// Compute the delivery rate based on send rate and ack rate.
	deliveredBytes := s.totalDelivered - ps.delivered
	sendElapsed := ps.sendTime.Sub(ps.firstSentTime)
	ackElapsed := ackTime.Sub(ps.deliveredTime)

	// Use the larger of the two intervals to avoid inflated estimates.
	interval := sendElapsed
	if ackElapsed > interval {
		interval = ackElapsed
	}

	rs := &rateSample{
		delivered:      deliveredBytes,
		priorDelivered: ps.delivered,
		priorTime:      ps.sendTime,
		sendElapsed:    sendElapsed,
		ackElapsed:     ackElapsed,
		isAppLimited:   ps.isAppLimited,
		txInFlight:     ps.txInFlight,
	}

	if interval > 0 {
		rs.deliveryRate = BandwidthFromDelta(deliveredBytes, interval)
		rs.interval = interval
	}

	return rs
}

// OnPacketLost records a lost packet and removes it from tracking.
func (s *bandwidthSampler) OnPacketLost(packetNumber protocol.PacketNumber) {
	ps, ok := s.packetStates[packetNumber]
	if !ok {
		return
	}
	s.totalLost += ps.size
	delete(s.packetStates, packetNumber)
}

// OnAppLimited marks the connection as currently app-limited.
func (s *bandwidthSampler) OnAppLimited() {
	s.isAppLimited = true
	s.endOfAppLimitedPhase = s.lastSentPacket
}

// TotalDelivered returns the total bytes delivered so far.
func (s *bandwidthSampler) TotalDelivered() protocol.ByteCount {
	return s.totalDelivered
}

// TotalLost returns the total bytes lost so far.
func (s *bandwidthSampler) TotalLost() protocol.ByteCount {
	return s.totalLost
}
