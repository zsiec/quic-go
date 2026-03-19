package congestion

import (
	"fmt"
	"time"

	"github.com/quic-go/quic-go/internal/monotime"
	"github.com/quic-go/quic-go/internal/protocol"
	"github.com/quic-go/quic-go/internal/utils"
)

// BBRv3 constants from the specification.
const (
	// Pacing gains for each state.
	startupPacingGain = 2.77 // 2/ln(2) ≈ 2.885 in BBRv1, 2.77 in BBRv3
	drainPacingGain   = 0.35 // Reciprocal-ish of startup gain for draining
	defaultCwndGain   = 2.0  // cwnd_gain during Startup and steady state
	probeRTTCwndGain  = 0.5  // cwnd_gain during ProbeRTT

	// ProbeBW sub-state pacing gains.
	probeBWDownPacingGain   = 0.90
	probeBWCruisePacingGain = 1.0
	probeBWRefillPacingGain = 1.0
	probeBWUpPacingGain     = 1.25

	// Loss response parameters.
	bbrLossThresh = 0.02 // 2% loss threshold for inflight_too_high
	bbrBeta       = 0.7  // Multiplicative decrease factor
	bbrHeadroom   = 0.15 // Headroom for inflight target

	// Timing parameters.
	probeRTTDuration = 200 * time.Millisecond // Duration to hold in ProbeRTT
	probeRTTInterval = 5 * time.Second        // How often to enter ProbeRTT
	minRTTFilterLen  = 10 * time.Second       // Min RTT filter window

	// Filter lengths.
	maxBWFilterLen      = int64(2)  // Max BW filter: 2 ProbeBW cycles
	extraAckedFilterLen = int64(10) // Extra acked filter window

	// Startup parameters.
	startupFullLossCnt   = int64(6) // Loss ranges before startup exit
	startupGrowthTarget  = 1.25     // 25% BW growth required per round
	roundsWithoutGrowth  = int64(3) // Rounds without growth before full BW
	bbrPacingMarginPercent = 1.0    // 1% pacing margin

	// MinPipeCwnd is the minimum cwnd (4 * SMSS).
	minPipeCwndPackets = 4
)

// bbrMode represents the main BBR state.
type bbrMode int

const (
	bbrStartup  bbrMode = iota // Exponential bandwidth discovery
	bbrDrain                   // Drain queue created during startup
	bbrProbeBW                 // Steady state bandwidth probing
	bbrProbeRTT                // Reduce cwnd to measure min RTT
)

// probeBWPhase represents ProbeBW sub-states.
type probeBWPhase int

const (
	probeBWDown   probeBWPhase = iota // Drain inflight after UP
	probeBWCruise                     // Cruise at estimated BDP
	probeBWRefill                     // Refill pipe before probing up
	probeBWUp                         // Probe for more bandwidth
)

var (
	_ SendAlgorithm               = &bbrSender{}
	_ SendAlgorithmWithDebugInfos = &bbrSender{}
)

// bbrSender implements BBRv3 congestion control.
type bbrSender struct {
	clock     Clock
	rttStats  *utils.RTTStats
	connStats *utils.ConnectionStats
	pacer     *pacer
	sampler   *bandwidthSampler

	// Current BBR state.
	mode       bbrMode
	cyclePhase probeBWPhase

	// Pacing and cwnd gains.
	pacingGain float64
	cwndGain   float64

	// Congestion window.
	congestionWindow    protocol.ByteCount
	maxCongestionWindow protocol.ByteCount
	maxDatagramSize     protocol.ByteCount

	// Pacing rate.
	pacingRate Bandwidth

	// Bandwidth model.
	maxBWFilter     *windowedFilter // windowed max of delivery rate
	bwShortterm     Bandwidth       // short-term BW lower bound
	bwLatest        Bandwidth       // most recent BW sample
	fullBWReached   bool            // true when startup growth stagnates
	fullBWCount     int64           // rounds without 25% growth
	fullBWLastRound Bandwidth       // BW at last round check

	// Inflight model.
	inflightLongterm  protocol.ByteCount // long-term inflight limit on loss
	inflightShortterm protocol.ByteCount // short-term inflight limit

	// Extra acked tracking.
	extraAckedFilter       *windowedFilter // windowed max of extra acked bytes
	extraAckedEpochStart   monotime.Time   // start of current epoch
	extraAckedEpochBytes   protocol.ByteCount
	extraAckedRoundStart   int64

	// Round trip tracking.
	roundCount           int64                  // total completed rounds
	nextRoundDelivered   protocol.ByteCount     // delivered bytes when this round started
	roundStart           bool                   // is this the start of a new round?
	lastSentPacket       protocol.PacketNumber  // most recently sent packet

	// Min RTT tracking.
	minRTT          time.Duration  // current min RTT estimate
	minRTTTimestamp  monotime.Time  // when minRTT was last updated
	probeRTTMinRTT  time.Duration  // min RTT seen since last ProbeRTT

	// ProbeRTT state.
	probeRTTDoneTime    monotime.Time // time at which ProbeRTT can exit
	probeRTTRoundDone   bool          // has a round passed during ProbeRTT?

	// ProbeBW cycle tracking.
	cycleStart      monotime.Time // when the current ProbeBW phase started
	cycleCount      int64         // completed ProbeBW cycles (for max_bw filter)

	// Loss tracking.
	lossRoundCount  int64 // rounds with loss above threshold
	lossRoundStart  bool  // new loss round started
	lossInRound     bool  // any loss in current round?

	// Recovery state.
	inLossRecovery        bool
	recoveryStartTime     monotime.Time
	lastLostPacket        protocol.PacketNumber

	// Startup loss exit.
	startupLossEvents int64 // cumulative loss events in startup

	// Initial cwnd for returning to Startup after ProbeRTT.
	initialCongestionWindow protocol.ByteCount
}

// NewBBRSender creates a new BBRv3 congestion controller.
func NewBBRSender(
	clock Clock,
	rttStats *utils.RTTStats,
	connStats *utils.ConnectionStats,
	initialMaxDatagramSize protocol.ByteCount,
	initialCongestionWindow protocol.ByteCount,
	maxCongestionWindow protocol.ByteCount,
) *bbrSender {
	b := &bbrSender{
		clock:                   clock,
		rttStats:                rttStats,
		connStats:               connStats,
		sampler:                 newBandwidthSampler(),
		mode:                    bbrStartup,
		pacingGain:              startupPacingGain,
		cwndGain:                defaultCwndGain,
		congestionWindow:        initialCongestionWindow,
		initialCongestionWindow: initialCongestionWindow,
		maxCongestionWindow:     maxCongestionWindow,
		maxDatagramSize:         initialMaxDatagramSize,
		maxBWFilter:             newWindowedFilter(maxBWFilterLen, maxFilterFunc),
		extraAckedFilter:        newWindowedFilter(extraAckedFilterLen, maxFilterFunc),
		lastSentPacket:          protocol.InvalidPacketNumber,
		lastLostPacket:          protocol.InvalidPacketNumber,
	}
	b.pacer = newPacer(b.BandwidthEstimate)
	b.pacer.SetMaxDatagramSize(initialMaxDatagramSize)
	return b
}

// ---- SendAlgorithm interface ----

// TimeUntilSend returns when the next packet should be sent.
func (b *bbrSender) TimeUntilSend(_ protocol.ByteCount) monotime.Time {
	return b.pacer.TimeUntilSend()
}

// HasPacingBudget returns whether there is budget to send a packet now.
func (b *bbrSender) HasPacingBudget(now monotime.Time) bool {
	return b.pacer.Budget(now) >= b.maxDatagramSize
}

// OnPacketSent records a sent packet.
func (b *bbrSender) OnPacketSent(
	sentTime monotime.Time,
	bytesInFlight protocol.ByteCount,
	packetNumber protocol.PacketNumber,
	bytes protocol.ByteCount,
	isRetransmittable bool,
) {
	b.pacer.SentPacket(sentTime, bytes)
	b.lastSentPacket = packetNumber
	b.sampler.OnPacketSent(sentTime, packetNumber, bytes, bytesInFlight, isRetransmittable)
}

// CanSend returns whether sending is allowed given current inflight bytes.
func (b *bbrSender) CanSend(bytesInFlight protocol.ByteCount) bool {
	return bytesInFlight < b.GetCongestionWindow()
}

// MaybeExitSlowStart is a no-op for BBR (startup exit is handled internally).
func (b *bbrSender) MaybeExitSlowStart() {
	// BBR handles startup exit internally via CheckIfFullBWReached.
}

// OnPacketAcked processes an acknowledged packet.
func (b *bbrSender) OnPacketAcked(
	number protocol.PacketNumber,
	ackedBytes protocol.ByteCount,
	priorInFlight protocol.ByteCount,
	eventTime monotime.Time,
) {
	// Get rate sample from bandwidth sampler.
	rs := b.sampler.OnPacketAcked(eventTime, number)

	// Update round-trip counter.
	b.updateRoundCount(number)

	// Update bandwidth model.
	if rs != nil && rs.deliveryRate > 0 {
		b.bwLatest = rs.deliveryRate
		if !rs.isAppLimited || rs.deliveryRate > b.maxBW() {
			b.maxBWFilter.Update(int64(rs.deliveryRate), b.cycleCount)
		}
	}

	// Update min RTT.
	b.updateMinRTT(eventTime)

	// Update extra acked.
	b.updateExtraAcked(ackedBytes, eventTime)

	// Check for full bandwidth reached (Startup exit).
	if b.roundStart && !b.fullBWReached {
		b.checkIfFullBWReached()
	}

	// State-specific logic.
	switch b.mode {
	case bbrStartup:
		b.handleStartup(ackedBytes, priorInFlight, eventTime)
	case bbrDrain:
		b.handleDrain(priorInFlight, eventTime)
	case bbrProbeBW:
		b.handleProbeBW(ackedBytes, priorInFlight, eventTime)
	case bbrProbeRTT:
		b.handleProbeRTT(priorInFlight, eventTime)
	}

	// Recalculate pacing rate and cwnd.
	b.calculatePacingRate()
	b.calculateCwnd(ackedBytes)
}

// OnCongestionEvent handles a lost packet.
func (b *bbrSender) OnCongestionEvent(
	number protocol.PacketNumber,
	lostBytes protocol.ByteCount,
	priorInFlight protocol.ByteCount,
) {
	b.connStats.PacketsLost.Add(1)
	b.connStats.BytesLost.Add(uint64(lostBytes))

	b.sampler.OnPacketLost(number)
	b.lastLostPacket = number
	b.lossInRound = true

	// Check if inflight is too high based on this loss event.
	if b.isInflightTooHigh(lostBytes, priorInFlight) {
		b.handleInflightTooHigh(priorInFlight)
	}

	// Track loss events in startup.
	if b.mode == bbrStartup {
		b.startupLossEvents++
		if b.startupLossEvents >= startupFullLossCnt {
			b.fullBWReached = true
			b.fullBWCount = roundsWithoutGrowth
		}
	}

	// If in ProbeBW_UP with high loss, exit UP immediately.
	if b.mode == bbrProbeBW && b.cyclePhase == probeBWUp {
		if b.isInflightTooHigh(lostBytes, priorInFlight) {
			b.advanceProbeBWCycle(b.clock.Now())
		}
	}

	// Enter recovery if not already in it.
	if !b.inLossRecovery {
		b.inLossRecovery = true
		b.recoveryStartTime = b.clock.Now()
	}
}

// OnRetransmissionTimeout handles an RTO event.
func (b *bbrSender) OnRetransmissionTimeout(packetsRetransmitted bool) {
	// BBR doesn't do anything special on RTO beyond what the ACK handler does.
	if !packetsRetransmitted {
		return
	}
	// Reset recovery state on RTO.
	b.inLossRecovery = false
}

// SetMaxDatagramSize updates the maximum datagram size.
func (b *bbrSender) SetMaxDatagramSize(s protocol.ByteCount) {
	if s < b.maxDatagramSize {
		panic(fmt.Sprintf("congestion BUG: decreased max datagram size from %d to %d", b.maxDatagramSize, s))
	}
	b.maxDatagramSize = s
	b.pacer.SetMaxDatagramSize(s)
}

// ---- SendAlgorithmWithDebugInfos interface ----

// InSlowStart returns whether we're in the Startup phase (BBR's "slow start").
func (b *bbrSender) InSlowStart() bool {
	return b.mode == bbrStartup
}

// InRecovery returns whether we're currently in loss recovery.
func (b *bbrSender) InRecovery() bool {
	return b.inLossRecovery
}

// GetCongestionWindow returns the current congestion window.
func (b *bbrSender) GetCongestionWindow() protocol.ByteCount {
	if b.mode == bbrProbeRTT {
		return b.probeRTTCwnd()
	}
	return b.congestionWindow
}

// BandwidthEstimate returns the current bandwidth estimate.
func (b *bbrSender) BandwidthEstimate() Bandwidth {
	return b.bw()
}

// ---- Internal methods ----

// bw returns the current effective bandwidth: min(max_bw, bw_shortterm).
func (b *bbrSender) bw() Bandwidth {
	maxBW := b.maxBW()
	if b.bwShortterm > 0 && b.bwShortterm < maxBW {
		return b.bwShortterm
	}
	return maxBW
}

// maxBW returns the windowed max bandwidth.
func (b *bbrSender) maxBW() Bandwidth {
	return Bandwidth(b.maxBWFilter.GetBest())
}

// minCwnd returns the minimum allowed congestion window.
func (b *bbrSender) minCwnd() protocol.ByteCount {
	return protocol.ByteCount(minPipeCwndPackets) * b.maxDatagramSize
}

// bdp returns the estimated bandwidth-delay product.
func (b *bbrSender) bdp() protocol.ByteCount {
	rtt := b.getMinRTT()
	bw := b.bw()
	if rtt == 0 || bw == 0 {
		return b.congestionWindow
	}
	// BDP = bw (bytes/sec in Bandwidth units) * rtt
	// Bandwidth is in bits/s, so convert.
	bytesPerSec := uint64(bw / BytesPerSecond)
	bdpBytes := protocol.ByteCount(bytesPerSec * uint64(rtt) / uint64(time.Second))
	if bdpBytes == 0 {
		return b.congestionWindow
	}
	return bdpBytes
}

// targetInflight returns the target bytes in flight.
func (b *bbrSender) targetInflight() protocol.ByteCount {
	return protocol.ByteCount(float64(b.bdp()) * b.cwndGain)
}

// maxInflight returns the maximum inflight based on BDP, cwnd gain, and extra acked.
func (b *bbrSender) maxInflight() protocol.ByteCount {
	target := b.targetInflight()
	extraAcked := protocol.ByteCount(b.extraAckedFilter.GetBest())
	return target + extraAcked
}

// probeRTTCwnd returns the cwnd to use during ProbeRTT.
func (b *bbrSender) probeRTTCwnd() protocol.ByteCount {
	cwnd := protocol.ByteCount(float64(b.bdp()) * probeRTTCwndGain)
	if cwnd < b.minCwnd() {
		cwnd = b.minCwnd()
	}
	return cwnd
}

// getMinRTT returns the current min RTT estimate.
func (b *bbrSender) getMinRTT() time.Duration {
	if b.minRTT > 0 {
		return b.minRTT
	}
	return b.rttStats.SmoothedRTT()
}

// ---- Round counting ----

// updateRoundCount checks if a new round has started based on delivered bytes.
func (b *bbrSender) updateRoundCount(ackedPacket protocol.PacketNumber) {
	delivered := b.sampler.TotalDelivered()
	if delivered >= b.nextRoundDelivered {
		b.roundCount++
		b.roundStart = true
		b.nextRoundDelivered = delivered

		// Reset per-round state.
		b.lossRoundStart = b.lossInRound
		if b.lossInRound {
			b.lossRoundCount++
		}
		b.lossInRound = false
	} else {
		b.roundStart = false
	}
}

// ---- Min RTT tracking ----

// updateMinRTT updates the min RTT estimate.
func (b *bbrSender) updateMinRTT(now monotime.Time) {
	rtt := b.rttStats.LatestRTT()
	if rtt <= 0 {
		return
	}

	// Update the min RTT value (uses the longer filter window).
	minRTTExpired := b.minRTT > 0 && !b.minRTTTimestamp.IsZero() && now.Sub(b.minRTTTimestamp) > minRTTFilterLen
	if minRTTExpired || rtt < b.minRTT || b.minRTT == 0 {
		b.minRTT = rtt
		b.minRTTTimestamp = now
	}

	// Track min RTT since last ProbeRTT for deciding when to enter ProbeRTT.
	if b.probeRTTMinRTT == 0 || rtt < b.probeRTTMinRTT {
		b.probeRTTMinRTT = rtt
	}

	// Check if it's time to enter ProbeRTT (uses the shorter ProbeRTT interval).
	probeRTTDue := b.minRTT > 0 && !b.minRTTTimestamp.IsZero() && now.Sub(b.minRTTTimestamp) > probeRTTInterval
	if probeRTTDue && b.mode != bbrProbeRTT && b.mode != bbrStartup {
		b.enterProbeRTT(now)
	}
}

// ---- Extra acked tracking ----

// updateExtraAcked tracks bytes acked above the expected rate.
func (b *bbrSender) updateExtraAcked(ackedBytes protocol.ByteCount, now monotime.Time) {
	if b.extraAckedEpochStart.IsZero() {
		b.extraAckedEpochStart = now
		b.extraAckedEpochBytes = 0
		b.extraAckedRoundStart = b.roundCount
		return
	}

	// Compute expected bytes delivered in this epoch.
	elapsed := now.Sub(b.extraAckedEpochStart)
	if elapsed <= 0 {
		b.extraAckedEpochBytes += ackedBytes
		return
	}

	bw := b.bw()
	expectedBytes := protocol.ByteCount(0)
	if bw > 0 {
		bytesPerSec := uint64(bw / BytesPerSecond)
		expectedBytes = protocol.ByteCount(bytesPerSec * uint64(elapsed) / uint64(time.Second))
	}

	b.extraAckedEpochBytes += ackedBytes

	extra := b.extraAckedEpochBytes - expectedBytes
	if extra > 0 {
		b.extraAckedFilter.Update(int64(extra), b.roundCount)
	}

	// Reset epoch if a round has passed.
	if b.roundCount > b.extraAckedRoundStart {
		b.extraAckedEpochStart = now
		b.extraAckedEpochBytes = 0
		b.extraAckedRoundStart = b.roundCount
	}
}

// ---- Full bandwidth detection ----

// checkIfFullBWReached checks whether bandwidth has plateaued (Startup exit condition).
func (b *bbrSender) checkIfFullBWReached() {
	bwTarget := Bandwidth(float64(b.fullBWLastRound) * startupGrowthTarget)
	currentBW := b.bw()

	if currentBW >= bwTarget {
		b.fullBWLastRound = currentBW
		b.fullBWCount = 0
		return
	}

	b.fullBWCount++
	if b.fullBWCount >= roundsWithoutGrowth {
		b.fullBWReached = true
	}
}

// ---- Loss response ----

// isInflightTooHigh returns whether loss rate exceeds the threshold.
func (b *bbrSender) isInflightTooHigh(lostBytes protocol.ByteCount, txInFlight protocol.ByteCount) bool {
	if txInFlight == 0 {
		return false
	}
	lossRate := float64(lostBytes) / float64(txInFlight)
	return lossRate >= bbrLossThresh
}

// handleInflightTooHigh adjusts the inflight model when loss is too high.
func (b *bbrSender) handleInflightTooHigh(priorInFlight protocol.ByteCount) {
	target := b.targetInflight()

	// Reduce bw_shortterm.
	bwLatest := b.bwLatest
	bwShort := Bandwidth(float64(b.bwShortterm) * bbrBeta)
	if bwLatest > bwShort {
		b.bwShortterm = bwLatest
	} else {
		b.bwShortterm = bwShort
	}

	// Reduce inflight_longterm.
	newInflight := protocol.ByteCount(float64(target) * bbrBeta)
	if priorInFlight > newInflight {
		b.inflightLongterm = protocol.ByteCount(float64(priorInFlight) * bbrBeta)
	} else {
		b.inflightLongterm = newInflight
	}
}

// ---- State handlers ----

// handleStartup processes events during the Startup phase.
func (b *bbrSender) handleStartup(ackedBytes protocol.ByteCount, priorInFlight protocol.ByteCount, now monotime.Time) {
	if b.fullBWReached {
		b.enterDrain(now)
	}
}

// handleDrain processes events during the Drain phase.
func (b *bbrSender) handleDrain(priorInFlight protocol.ByteCount, now monotime.Time) {
	if priorInFlight <= b.bdp() {
		b.enterProbeBW(now)
	}
}

// handleProbeBW processes events during the ProbeBW phase.
func (b *bbrSender) handleProbeBW(ackedBytes protocol.ByteCount, priorInFlight protocol.ByteCount, now monotime.Time) {
	b.updateProbeBWCycle(priorInFlight, now)
}

// handleProbeRTT processes events during the ProbeRTT phase.
func (b *bbrSender) handleProbeRTT(priorInFlight protocol.ByteCount, now monotime.Time) {
	// Wait until inflight is low enough.
	if b.probeRTTDoneTime.IsZero() {
		if priorInFlight <= b.probeRTTCwnd()+b.maxDatagramSize {
			b.probeRTTDoneTime = now.Add(probeRTTDuration)
			b.probeRTTRoundDone = false
		}
		return
	}

	// Wait for a round to pass.
	if b.roundStart {
		b.probeRTTRoundDone = true
	}

	// Exit ProbeRTT after the timer and a round have passed.
	if b.probeRTTRoundDone && now.After(b.probeRTTDoneTime) {
		b.minRTTTimestamp = now
		b.probeRTTMinRTT = 0
		if b.fullBWReached {
			b.enterProbeBW(now)
		} else {
			b.enterStartup(now)
		}
	}
}

// ---- State transitions ----

// enterStartup transitions to the Startup state.
func (b *bbrSender) enterStartup(now monotime.Time) {
	b.mode = bbrStartup
	b.pacingGain = startupPacingGain
	b.cwndGain = defaultCwndGain
}

// enterDrain transitions to the Drain state.
func (b *bbrSender) enterDrain(now monotime.Time) {
	b.mode = bbrDrain
	b.pacingGain = drainPacingGain
	b.cwndGain = defaultCwndGain
}

// enterProbeBW transitions to the ProbeBW state.
func (b *bbrSender) enterProbeBW(now monotime.Time) {
	b.mode = bbrProbeBW
	b.cyclePhase = probeBWDown
	b.pacingGain = probeBWDownPacingGain
	b.cwndGain = defaultCwndGain
	b.cycleStart = now
	b.cycleCount++
}

// enterProbeRTT transitions to the ProbeRTT state.
func (b *bbrSender) enterProbeRTT(now monotime.Time) {
	b.mode = bbrProbeRTT
	b.pacingGain = 1.0
	b.cwndGain = probeRTTCwndGain
	b.probeRTTDoneTime = 0
	b.probeRTTRoundDone = false
}

// ---- ProbeBW cycle management ----

// updateProbeBWCycle advances the ProbeBW cycle phases.
func (b *bbrSender) updateProbeBWCycle(priorInFlight protocol.ByteCount, now monotime.Time) {
	elapsed := now.Sub(b.cycleStart)
	rtt := b.getMinRTT()
	if rtt == 0 {
		rtt = b.rttStats.SmoothedRTT()
	}

	switch b.cyclePhase {
	case probeBWDown:
		// Exit DOWN when inflight drops below target or an RTT has passed.
		if priorInFlight <= b.bdp() || elapsed > rtt {
			b.advanceProbeBWCycle(now)
		}
	case probeBWCruise:
		// Exit CRUISE after an RTT to transition to REFILL.
		if elapsed > rtt {
			b.advanceProbeBWCycle(now)
		}
	case probeBWRefill:
		// Exit REFILL after an RTT.
		if elapsed > rtt {
			b.advanceProbeBWCycle(now)
		}
	case probeBWUp:
		// Exit UP after an RTT (or earlier on high loss, handled in OnCongestionEvent).
		if elapsed > rtt {
			b.advanceProbeBWCycle(now)
		}
	}
}

// advanceProbeBWCycle moves to the next ProbeBW phase.
func (b *bbrSender) advanceProbeBWCycle(now monotime.Time) {
	b.cycleStart = now

	switch b.cyclePhase {
	case probeBWDown:
		b.cyclePhase = probeBWCruise
		b.pacingGain = probeBWCruisePacingGain
	case probeBWCruise:
		b.cyclePhase = probeBWRefill
		b.pacingGain = probeBWRefillPacingGain
		// Reset bw_shortterm on entering REFILL.
		b.bwShortterm = 0
	case probeBWRefill:
		b.cyclePhase = probeBWUp
		b.pacingGain = probeBWUpPacingGain
	case probeBWUp:
		b.cyclePhase = probeBWDown
		b.pacingGain = probeBWDownPacingGain
		b.cycleCount++

		// Exit recovery on completing a full cycle.
		b.inLossRecovery = false
	}
}

// ---- Rate and window calculations ----

// calculatePacingRate computes the pacing rate from bandwidth and pacing gain.
func (b *bbrSender) calculatePacingRate() {
	bw := b.bw()
	if bw == 0 {
		return
	}

	targetRate := Bandwidth(float64(bw) * b.pacingGain * (1.0 - bbrPacingMarginPercent/100.0))

	if b.mode == bbrStartup {
		// In startup, pacing rate only increases.
		if targetRate > b.pacingRate {
			b.pacingRate = targetRate
		}
		// Set an initial pacing rate if we don't have one yet.
		if b.pacingRate == 0 && b.rttStats.SmoothedRTT() > 0 {
			b.pacingRate = BandwidthFromDelta(b.initialCongestionWindow, b.rttStats.SmoothedRTT())
		}
	} else {
		b.pacingRate = targetRate
	}
}

// calculateCwnd computes the congestion window.
func (b *bbrSender) calculateCwnd(ackedBytes protocol.ByteCount) {
	if b.mode == bbrProbeRTT {
		// ProbeRTT cwnd is handled by probeRTTCwnd()
		return
	}

	maxInfl := b.maxInflight()

	if b.mode == bbrStartup {
		// In startup, cwnd grows freely up to max_inflight.
		b.congestionWindow += ackedBytes
		if b.congestionWindow > maxInfl {
			b.congestionWindow = maxInfl
		}
	} else if b.fullBWReached {
		// After startup, cwnd = min(cwnd + newly_acked, max_inflight).
		newCwnd := b.congestionWindow + ackedBytes
		if newCwnd > maxInfl {
			newCwnd = maxInfl
		}
		b.congestionWindow = newCwnd
	}

	// Apply model bounds.
	b.boundCwndForModel()

	// Enforce minimum.
	if b.congestionWindow < b.minCwnd() {
		b.congestionWindow = b.minCwnd()
	}

	// Enforce maximum.
	if b.congestionWindow > b.maxCongestionWindow {
		b.congestionWindow = b.maxCongestionWindow
	}
}

// boundCwndForModel applies inflight_longterm/inflight_shortterm caps.
func (b *bbrSender) boundCwndForModel() {
	if b.inflightLongterm > 0 {
		cap := protocol.ByteCount(float64(b.inflightLongterm) * (1.0 - bbrHeadroom))
		if cap < b.minCwnd() {
			cap = b.minCwnd()
		}
		if b.congestionWindow > cap {
			b.congestionWindow = cap
		}
	}
}
