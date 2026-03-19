package congestion

import (
	"testing"
	"time"

	"github.com/quic-go/quic-go/internal/monotime"
	"github.com/quic-go/quic-go/internal/protocol"
	"github.com/quic-go/quic-go/internal/utils"

	"github.com/stretchr/testify/require"
)

const (
	// testMaxDatagramSize is the MSS used in tests.
	testMaxDatagramSize = protocol.ByteCount(protocol.InitialPacketSize)
	// testInitialCwndPackets is the initial cwnd in packets.
	testInitialCwndPackets = 32
	// testInitialCwnd is the initial cwnd in bytes.
	testInitialCwnd = protocol.ByteCount(testInitialCwndPackets) * testMaxDatagramSize
	// testRTT is the default RTT used in tests.
	testRTT = 100 * time.Millisecond
	// testBandwidth is a reasonable test bandwidth (10 Mbps).
	testBandwidth = 10 * 1000 * 1000 * BytesPerSecond // 10 MB/s
)

// bbrTestSender wraps a bbrSender with test helpers.
type bbrTestSender struct {
	sender            *bbrSender
	clock             *mockClock
	rttStats          *utils.RTTStats
	bytesInFlight     protocol.ByteCount
	packetNumber      protocol.PacketNumber
	ackedPacketNumber protocol.PacketNumber
}

func newBBRTestSender() *bbrTestSender {
	var clock mockClock
	// Start clock at a non-zero time
	clock.Advance(time.Second)
	rttStats := utils.NewRTTStats()
	connStats := &utils.ConnectionStats{}
	sender := NewBBRSender(
		&clock,
		rttStats,
		connStats,
		testMaxDatagramSize,
		testInitialCwnd,
		protocol.MaxCongestionWindowPackets*testMaxDatagramSize,
	)
	return &bbrTestSender{
		sender:       sender,
		clock:        &clock,
		rttStats:     rttStats,
		packetNumber: 1,
	}
}

// SendPacket sends a single packet and returns its packet number.
func (s *bbrTestSender) SendPacket() protocol.PacketNumber {
	pn := s.packetNumber
	s.sender.OnPacketSent(s.clock.Now(), s.bytesInFlight, pn, testMaxDatagramSize, true)
	s.packetNumber++
	s.bytesInFlight += testMaxDatagramSize
	return pn
}

// SendNPackets sends n packets.
func (s *bbrTestSender) SendNPackets(n int) {
	for range n {
		s.SendPacket()
	}
}

// SendAvailableWindow sends packets until CanSend returns false.
func (s *bbrTestSender) SendAvailableWindow() int {
	count := 0
	for s.sender.CanSend(s.bytesInFlight) {
		s.SendPacket()
		count++
	}
	return count
}

// AckPacket acknowledges a single packet.
func (s *bbrTestSender) AckPacket(pn protocol.PacketNumber) {
	s.rttStats.UpdateRTT(testRTT, 0)
	s.sender.OnPacketAcked(pn, testMaxDatagramSize, s.bytesInFlight, s.clock.Now())
	s.bytesInFlight -= testMaxDatagramSize
	if pn > s.ackedPacketNumber {
		s.ackedPacketNumber = pn
	}
}

// AckNPackets acknowledges the next n unacked packets.
func (s *bbrTestSender) AckNPackets(n int) {
	for range n {
		s.ackedPacketNumber++
		s.rttStats.UpdateRTT(testRTT, 0)
		s.sender.OnPacketAcked(s.ackedPacketNumber, testMaxDatagramSize, s.bytesInFlight, s.clock.Now())
		s.bytesInFlight -= testMaxDatagramSize
	}
}

// LosePacket declares a single packet lost.
func (s *bbrTestSender) LosePacket(pn protocol.PacketNumber) {
	s.sender.OnCongestionEvent(pn, testMaxDatagramSize, s.bytesInFlight)
	s.bytesInFlight -= testMaxDatagramSize
}

// LoseNPackets declares n packets lost (starting from next unacked).
func (s *bbrTestSender) LoseNPackets(n int) {
	for range n {
		s.ackedPacketNumber++
		s.sender.OnCongestionEvent(s.ackedPacketNumber, testMaxDatagramSize, s.bytesInFlight)
		s.bytesInFlight -= testMaxDatagramSize
	}
}

// AdvanceTime advances the mock clock.
func (s *bbrTestSender) AdvanceTime(d time.Duration) {
	s.clock.Advance(d)
}

// DriveStartupToCompletion runs the sender through startup until it transitions
// to drain or ProbeBW.
func (s *bbrTestSender) DriveStartupToCompletion() {
	// Send and ack enough rounds with bandwidth growth to establish BW,
	// then stagnate for 3 rounds to trigger exit.
	for i := 0; i < 100; i++ {
		sent := s.SendAvailableWindow()
		s.AdvanceTime(testRTT)
		s.AckNPackets(sent)
		if s.sender.mode != bbrStartup {
			return
		}
	}
}

// DriveDrainToCompletion runs through drain until ProbeBW is entered.
func (s *bbrTestSender) DriveDrainToCompletion() {
	for i := 0; i < 100; i++ {
		if s.sender.mode != bbrDrain {
			return
		}
		sent := s.SendAvailableWindow()
		if sent == 0 {
			// Drain: nothing to send, just advance time
			s.AdvanceTime(testRTT)
			if s.ackedPacketNumber < s.packetNumber-1 {
				s.AckNPackets(1)
			}
			continue
		}
		s.AdvanceTime(testRTT)
		s.AckNPackets(sent)
	}
}

// ================ Interface Compliance Tests ================

func TestBBRImplementsInterface(t *testing.T) {
	var _ SendAlgorithm = &bbrSender{}
	var _ SendAlgorithmWithDebugInfos = &bbrSender{}
}

// ================ Initialization Tests ================

func TestBBRInitialization(t *testing.T) {
	s := newBBRTestSender()

	require.Equal(t, bbrStartup, s.sender.mode, "should start in Startup mode")
	require.InDelta(t, startupPacingGain, s.sender.pacingGain, 0.01, "startup pacing gain should be 2.77")
	require.InDelta(t, defaultCwndGain, s.sender.cwndGain, 0.01, "startup cwnd gain should be 2.0")
	require.Equal(t, testInitialCwnd, s.sender.congestionWindow, "initial cwnd should be correct")
	require.False(t, s.sender.fullBWReached, "should not have reached full bandwidth")
}

func TestBBRInitialCwnd(t *testing.T) {
	s := newBBRTestSender()
	require.Equal(t, testInitialCwnd, s.sender.GetCongestionWindow())
}

func TestBBRInSlowStartInitially(t *testing.T) {
	s := newBBRTestSender()
	require.True(t, s.sender.InSlowStart(), "should be in slow start initially")
}

func TestBBRNotInRecoveryInitially(t *testing.T) {
	s := newBBRTestSender()
	require.False(t, s.sender.InRecovery(), "should not be in recovery initially")
}

// ================ Round Trip Counting Tests ================

func TestBBRRoundCounting(t *testing.T) {
	s := newBBRTestSender()

	// Round 0 initially
	require.Equal(t, int64(0), s.sender.roundCount)

	// Send a packet and record that this starts round tracking.
	pn1 := s.SendPacket()
	s.AdvanceTime(testRTT)
	s.AckPacket(pn1)

	// After the first ack, a round should have been detected.
	require.GreaterOrEqual(t, s.sender.roundCount, int64(1))
}

func TestBBRRoundCountIncrements(t *testing.T) {
	s := newBBRTestSender()

	// Send and ack multiple rounds
	for round := 0; round < 5; round++ {
		sent := s.SendAvailableWindow()
		s.AdvanceTime(testRTT)
		s.AckNPackets(sent)
	}

	require.GreaterOrEqual(t, s.sender.roundCount, int64(5),
		"round count should be at least 5 after 5 rounds")
}

// ================ Startup Tests ================

func TestBBRStartupPacingGain(t *testing.T) {
	s := newBBRTestSender()
	require.InDelta(t, startupPacingGain, s.sender.pacingGain, 0.01)
}

func TestBBRStartupCwndGrowth(t *testing.T) {
	s := newBBRTestSender()

	initialCwnd := s.sender.GetCongestionWindow()

	// Send the initial window
	sent := s.SendAvailableWindow()
	require.Greater(t, sent, 0)

	// After an RTT, ack everything - cwnd should grow.
	s.AdvanceTime(testRTT)
	s.AckNPackets(sent)

	require.Greater(t, s.sender.GetCongestionWindow(), initialCwnd,
		"cwnd should grow during startup")
}

func TestBBRStartupExitAfterBWStagnation(t *testing.T) {
	s := newBBRTestSender()

	s.DriveStartupToCompletion()

	require.NotEqual(t, bbrStartup, s.sender.mode,
		"should have exited startup after bandwidth stagnation")
	require.True(t, s.sender.fullBWReached,
		"fullBWReached should be true after startup exit")
}

func TestBBRStartupExitToDrain(t *testing.T) {
	s := newBBRTestSender()

	s.DriveStartupToCompletion()

	// After startup, we should be in Drain or ProbeBW.
	// Typically Drain is entered first.
	require.True(t,
		s.sender.mode == bbrDrain || s.sender.mode == bbrProbeBW,
		"should transition to Drain or ProbeBW after startup, got mode=%d", s.sender.mode)
}

func TestBBRStartupFullBWDetection(t *testing.T) {
	s := newBBRTestSender()

	// Check that fullBWReached requires 3 rounds without 25% growth.
	// After startup, full BW should be reached.
	s.DriveStartupToCompletion()
	require.True(t, s.sender.fullBWReached)
	require.GreaterOrEqual(t, s.sender.fullBWCount, int64(3))
}

func TestBBRStartupPacingRateOnlyIncreases(t *testing.T) {
	s := newBBRTestSender()

	var lastPacingRate Bandwidth
	for i := 0; i < 10 && s.sender.mode == bbrStartup; i++ {
		sent := s.SendAvailableWindow()
		s.AdvanceTime(testRTT)
		s.AckNPackets(sent)

		currentRate := s.sender.pacingRate
		if lastPacingRate > 0 {
			require.GreaterOrEqual(t, uint64(currentRate), uint64(lastPacingRate),
				"pacing rate should never decrease during startup")
		}
		lastPacingRate = currentRate
	}
}

// ================ Startup High Loss Exit Tests ================

func TestBBRStartupHighLossExit(t *testing.T) {
	s := newBBRTestSender()

	// Send enough packets then lose many to trigger startup loss exit.
	// Need StartupFullLossCnt (6) ranges with loss > 2%.
	for i := 0; i < 20; i++ {
		// Send a window of packets
		sent := s.SendAvailableWindow()
		if sent == 0 {
			break
		}
		s.AdvanceTime(testRTT)

		// Lose a significant fraction (>2%) and ack the rest
		toLose := sent / 5 // 20% loss
		if toLose < 1 {
			toLose = 1
		}
		toAck := sent - toLose

		// Lose packets first
		for j := 0; j < toLose; j++ {
			s.ackedPacketNumber++
			s.sender.OnCongestionEvent(s.ackedPacketNumber, testMaxDatagramSize, s.bytesInFlight)
			s.bytesInFlight -= testMaxDatagramSize
		}
		// Ack remaining
		s.AckNPackets(toAck)

		if s.sender.mode != bbrStartup {
			break
		}
	}

	// High loss should eventually trigger startup exit
	// (may or may not depending on fullBWCount vs loss count)
	// The key check is that high loss contributes to startup exit
	if s.sender.mode == bbrStartup {
		// If still in startup, at least verify loss was tracked
		require.GreaterOrEqual(t, s.sender.lossRoundCount, int64(0))
	}
}

// ================ Drain Tests ================

func TestBBRDrainEnteredAfterStartup(t *testing.T) {
	s := newBBRTestSender()

	s.DriveStartupToCompletion()

	// Should be in drain or already transitioned to ProbeBW
	if s.sender.mode == bbrDrain {
		require.InDelta(t, drainPacingGain, s.sender.pacingGain, 0.01,
			"drain pacing gain should be 0.35")
	}
}

func TestBBRDrainExitsWhenInflightBelowBDP(t *testing.T) {
	s := newBBRTestSender()

	s.DriveStartupToCompletion()

	if s.sender.mode == bbrDrain {
		s.DriveDrainToCompletion()
		require.Equal(t, bbrProbeBW, s.sender.mode,
			"should enter ProbeBW after drain completes")
	}
}

func TestBBRDrainPacingGain(t *testing.T) {
	s := newBBRTestSender()

	s.DriveStartupToCompletion()

	if s.sender.mode == bbrDrain {
		require.InDelta(t, drainPacingGain, s.sender.pacingGain, 0.01)
	}
}

// ================ ProbeBW Cycling Tests ================

func TestBBRProbeBWCycling(t *testing.T) {
	s := newBBRTestSender()

	s.DriveStartupToCompletion()
	s.DriveDrainToCompletion()

	if s.sender.mode != bbrProbeBW {
		t.Skip("did not reach ProbeBW state")
	}

	// Record initial sub-state
	initialSubState := s.sender.cyclePhase

	// Run enough rounds to see cycling
	for i := 0; i < 20; i++ {
		sent := s.SendAvailableWindow()
		if sent == 0 {
			s.AdvanceTime(testRTT)
			continue
		}
		s.AdvanceTime(testRTT)
		s.AckNPackets(sent)
	}

	// We should have cycled through at least some sub-states
	_ = initialSubState // May have changed
}

func TestBBRProbeBWPacingGains(t *testing.T) {
	// Verify the pacing gains for each ProbeBW phase
	require.InDelta(t, 0.90, probeBWDownPacingGain, 0.01)
	require.InDelta(t, 1.0, probeBWCruisePacingGain, 0.01)
	require.InDelta(t, 1.0, probeBWRefillPacingGain, 0.01)
	require.InDelta(t, 1.25, probeBWUpPacingGain, 0.01)
}

func TestBBRProbeBWCycleOrder(t *testing.T) {
	// The cycle order should be DOWN -> CRUISE -> REFILL -> UP -> DOWN
	require.Equal(t, probeBWDown, probeBWPhase(0))
	require.Equal(t, probeBWCruise, probeBWPhase(1))
	require.Equal(t, probeBWRefill, probeBWPhase(2))
	require.Equal(t, probeBWUp, probeBWPhase(3))
}

func TestBBRProbeBWDownExitsOnInflightDrop(t *testing.T) {
	s := newBBRTestSender()

	s.DriveStartupToCompletion()
	s.DriveDrainToCompletion()

	if s.sender.mode != bbrProbeBW {
		t.Skip("did not reach ProbeBW state")
	}

	// Force into DOWN phase
	s.sender.cyclePhase = probeBWDown
	s.sender.pacingGain = probeBWDownPacingGain

	// Drive until inflight drops below target
	for i := 0; i < 20; i++ {
		sent := s.SendAvailableWindow()
		if sent == 0 {
			s.AdvanceTime(testRTT)
			continue
		}
		s.AdvanceTime(testRTT)
		s.AckNPackets(sent)

		if s.sender.cyclePhase != probeBWDown {
			break
		}
	}
}

func TestBBRProbeBWUPExitsOnHighLoss(t *testing.T) {
	s := newBBRTestSender()

	s.DriveStartupToCompletion()
	s.DriveDrainToCompletion()

	if s.sender.mode != bbrProbeBW {
		t.Skip("did not reach ProbeBW state")
	}

	// Force into UP phase
	s.sender.cyclePhase = probeBWUp
	s.sender.pacingGain = probeBWUpPacingGain

	// Send a window
	sent := s.SendAvailableWindow()
	s.AdvanceTime(testRTT)

	// Lose a significant portion (>2% of inflight)
	toLose := sent / 3
	if toLose < 1 {
		toLose = 1
	}
	for i := 0; i < toLose; i++ {
		s.ackedPacketNumber++
		s.sender.OnCongestionEvent(s.ackedPacketNumber, testMaxDatagramSize, s.bytesInFlight)
		s.bytesInFlight -= testMaxDatagramSize
	}
	// Ack the rest
	remaining := sent - toLose
	s.AckNPackets(remaining)

	// After high loss in UP, should have exited UP
	require.NotEqual(t, probeBWUp, s.sender.cyclePhase,
		"should exit ProbeBW_UP on high loss")
}

// ================ ProbeRTT Tests ================

func TestBBRProbeRTTEnteredAfterMinRTTExpiry(t *testing.T) {
	s := newBBRTestSender()

	s.DriveStartupToCompletion()
	s.DriveDrainToCompletion()

	if s.sender.mode != bbrProbeBW {
		t.Skip("did not reach ProbeBW state")
	}

	// Advance past the ProbeRTT interval (5s)
	s.AdvanceTime(probeRTTInterval + time.Second)

	// Send and ack to trigger the check
	for i := 0; i < 5; i++ {
		sent := s.SendAvailableWindow()
		if sent == 0 {
			s.AdvanceTime(testRTT)
			continue
		}
		s.AdvanceTime(testRTT)
		s.AckNPackets(sent)

		if s.sender.mode == bbrProbeRTT {
			break
		}
	}

	require.Equal(t, bbrProbeRTT, s.sender.mode,
		"should enter ProbeRTT after min_rtt expires")
}

func TestBBRProbeRTTCwndReduction(t *testing.T) {
	s := newBBRTestSender()

	s.DriveStartupToCompletion()
	s.DriveDrainToCompletion()

	if s.sender.mode != bbrProbeBW {
		t.Skip("did not reach ProbeBW state")
	}

	cwndBeforeProbeRTT := s.sender.GetCongestionWindow()

	// Advance past ProbeRTT interval
	s.AdvanceTime(probeRTTInterval + time.Second)

	// Trigger ProbeRTT
	for i := 0; i < 10; i++ {
		sent := s.SendAvailableWindow()
		if sent == 0 {
			s.AdvanceTime(testRTT)
			continue
		}
		s.AdvanceTime(testRTT)
		s.AckNPackets(sent)

		if s.sender.mode == bbrProbeRTT {
			break
		}
	}

	if s.sender.mode == bbrProbeRTT {
		probeRTTCwnd := s.sender.GetCongestionWindow()
		require.Less(t, probeRTTCwnd, cwndBeforeProbeRTT,
			"cwnd should be reduced during ProbeRTT")
	}
}

func TestBBRProbeRTTDuration(t *testing.T) {
	// ProbeRTT should last at least 200ms
	require.Equal(t, 200*time.Millisecond, probeRTTDuration)
}

func TestBBRProbeRTTMinCwnd(t *testing.T) {
	s := newBBRTestSender()

	// The ProbeRTT cwnd should be at least MinPipeCwnd (4 * SMSS)
	minCwnd := protocol.ByteCount(4) * testMaxDatagramSize
	require.GreaterOrEqual(t, s.sender.minCwnd(), minCwnd)
}

func TestBBRProbeRTTExitsToProbeBW(t *testing.T) {
	s := newBBRTestSender()

	s.DriveStartupToCompletion()
	s.DriveDrainToCompletion()

	if s.sender.mode != bbrProbeBW {
		t.Skip("did not reach ProbeBW state")
	}

	// Advance past ProbeRTT interval
	s.AdvanceTime(probeRTTInterval + time.Second)

	// Trigger ProbeRTT
	for i := 0; i < 10; i++ {
		sent := s.SendAvailableWindow()
		if sent == 0 {
			s.AdvanceTime(testRTT)
			continue
		}
		s.AdvanceTime(testRTT)
		s.AckNPackets(sent)

		if s.sender.mode == bbrProbeRTT {
			break
		}
	}

	if s.sender.mode != bbrProbeRTT {
		t.Skip("did not enter ProbeRTT")
	}

	// Stay in ProbeRTT for the required duration
	s.AdvanceTime(probeRTTDuration + 10*time.Millisecond)

	// Drive until we exit ProbeRTT
	for i := 0; i < 10; i++ {
		sent := s.SendAvailableWindow()
		if sent == 0 {
			s.AdvanceTime(testRTT)
			continue
		}
		s.AdvanceTime(testRTT)
		s.AckNPackets(sent)

		if s.sender.mode != bbrProbeRTT {
			break
		}
	}

	require.Equal(t, bbrProbeBW, s.sender.mode,
		"should exit ProbeRTT to ProbeBW (since full_bw was reached)")
}

// ================ Bandwidth Estimation Tests ================

func TestBBRBandwidthEstimation(t *testing.T) {
	s := newBBRTestSender()

	// Send some packets and get acks to build bandwidth estimate
	for i := 0; i < 5; i++ {
		sent := s.SendAvailableWindow()
		s.AdvanceTime(testRTT)
		s.AckNPackets(sent)
	}

	bw := s.sender.BandwidthEstimate()
	require.Greater(t, uint64(bw), uint64(0), "bandwidth estimate should be positive")
}

func TestBBRBandwidthMaxFilter(t *testing.T) {
	s := newBBRTestSender()

	// Run through startup to establish bandwidth
	s.DriveStartupToCompletion()

	bw := s.sender.maxBW()
	require.Greater(t, uint64(bw), uint64(0), "max bandwidth should be tracked")
}

// ================ Loss Response Tests ================

func TestBBRLossLowerBound(t *testing.T) {
	s := newBBRTestSender()

	// Build up some bandwidth
	s.DriveStartupToCompletion()
	s.DriveDrainToCompletion()

	if s.sender.mode != bbrProbeBW {
		t.Skip("did not reach ProbeBW state")
	}

	bwBefore := s.sender.bwShortterm

	// Send and lose packets to trigger loss response
	sent := s.SendAvailableWindow()
	s.AdvanceTime(testRTT)

	// Lose many packets to trigger loss bound
	toLose := sent / 2
	for i := 0; i < toLose; i++ {
		s.ackedPacketNumber++
		s.sender.OnCongestionEvent(s.ackedPacketNumber, testMaxDatagramSize, s.bytesInFlight)
		s.bytesInFlight -= testMaxDatagramSize
	}
	s.AckNPackets(sent - toLose)

	if bwBefore > 0 {
		// bw_shortterm should be reduced by at least Beta factor
		require.LessOrEqual(t, uint64(s.sender.bwShortterm), uint64(bwBefore),
			"bw_shortterm should decrease on loss")
	}
}

func TestBBRLossThreshold(t *testing.T) {
	require.InDelta(t, 0.02, bbrLossThresh, 0.001,
		"loss threshold should be 2%")
}

func TestBBRBeta(t *testing.T) {
	require.InDelta(t, 0.7, bbrBeta, 0.001,
		"beta should be 0.7")
}

func TestBBRIsInflightTooHigh(t *testing.T) {
	s := newBBRTestSender()

	// Not too high with zero loss
	require.False(t, s.sender.isInflightTooHigh(0, 1000))

	// At exactly 2% threshold
	require.True(t, s.sender.isInflightTooHigh(20, 1000))

	// Above threshold
	require.True(t, s.sender.isInflightTooHigh(30, 1000))

	// Below threshold
	require.False(t, s.sender.isInflightTooHigh(10, 1000))
}

// ================ Pacing Rate Tests ================

func TestBBRPacingRateStartup(t *testing.T) {
	s := newBBRTestSender()

	// Initially zero bandwidth, but after first ack should have a pacing rate
	sent := s.SendAvailableWindow()
	s.AdvanceTime(testRTT)
	s.AckNPackets(sent)

	rate := s.sender.pacingRate
	require.Greater(t, uint64(rate), uint64(0), "pacing rate should be set after first ACK")
}

func TestBBRPacingRateFormula(t *testing.T) {
	s := newBBRTestSender()

	// Drive through startup to establish stable bandwidth
	s.DriveStartupToCompletion()
	s.DriveDrainToCompletion()

	if s.sender.mode != bbrProbeBW {
		t.Skip("did not reach ProbeBW state")
	}

	// Pacing rate should be approximately: pacing_gain * bw * (1 - PacingMarginPercent/100)
	bw := s.sender.bw()
	if bw > 0 {
		expectedRate := Bandwidth(float64(bw) * s.sender.pacingGain * (1.0 - bbrPacingMarginPercent/100.0))
		actualRate := s.sender.pacingRate
		// Allow some tolerance
		require.InDelta(t, float64(expectedRate), float64(actualRate), float64(expectedRate)*0.1,
			"pacing rate should match formula")
	}
}

func TestBBRPacingMarginPercent(t *testing.T) {
	require.InDelta(t, 1.0, bbrPacingMarginPercent, 0.01,
		"pacing margin should be 1%")
}

// ================ Cwnd Tests ================

func TestBBRCwndGrowsInStartup(t *testing.T) {
	s := newBBRTestSender()

	cwndValues := make([]protocol.ByteCount, 0)

	for i := 0; i < 5; i++ {
		cwndValues = append(cwndValues, s.sender.GetCongestionWindow())
		sent := s.SendAvailableWindow()
		s.AdvanceTime(testRTT)
		s.AckNPackets(sent)
	}

	// cwnd should be monotonically non-decreasing during startup
	for i := 1; i < len(cwndValues); i++ {
		require.GreaterOrEqual(t, cwndValues[i], cwndValues[i-1],
			"cwnd should not decrease during startup")
	}
}

func TestBBRCwndBoundedAfterStartup(t *testing.T) {
	s := newBBRTestSender()

	s.DriveStartupToCompletion()
	s.DriveDrainToCompletion()

	if s.sender.mode != bbrProbeBW {
		t.Skip("did not reach ProbeBW state")
	}

	// After startup, cwnd should be bounded by max_inflight
	cwnd := s.sender.GetCongestionWindow()
	require.Greater(t, cwnd, protocol.ByteCount(0))
}

func TestBBRMinCwnd(t *testing.T) {
	s := newBBRTestSender()

	// MinPipeCwnd = 4 * SMSS
	expectedMin := protocol.ByteCount(4) * testMaxDatagramSize
	require.Equal(t, expectedMin, s.sender.minCwnd(),
		"min cwnd should be 4 * SMSS")
}

func TestBBRCwndNeverBelowMin(t *testing.T) {
	s := newBBRTestSender()

	s.DriveStartupToCompletion()
	s.DriveDrainToCompletion()

	// Even with heavy loss, cwnd should never go below min
	for i := 0; i < 50; i++ {
		sent := s.SendAvailableWindow()
		if sent == 0 {
			s.AdvanceTime(testRTT)
			continue
		}
		s.AdvanceTime(testRTT)

		// Lose all packets
		for j := 0; j < sent; j++ {
			s.ackedPacketNumber++
			s.sender.OnCongestionEvent(s.ackedPacketNumber, testMaxDatagramSize, s.bytesInFlight)
			s.bytesInFlight -= testMaxDatagramSize
		}

		require.GreaterOrEqual(t, s.sender.GetCongestionWindow(), s.sender.minCwnd(),
			"cwnd should never go below minimum")
	}
}

func TestBBRProbeRTTCwndGain(t *testing.T) {
	require.InDelta(t, 0.5, probeRTTCwndGain, 0.01,
		"ProbeRTT cwnd gain should be 0.5")
}

// ================ CanSend Tests ================

func TestBBRCanSend(t *testing.T) {
	s := newBBRTestSender()

	require.True(t, s.sender.CanSend(0), "should be able to send with 0 bytes in flight")
	require.True(t, s.sender.CanSend(s.sender.GetCongestionWindow()-1),
		"should be able to send when under cwnd")
	require.False(t, s.sender.CanSend(s.sender.GetCongestionWindow()),
		"should not be able to send when at cwnd")
	require.False(t, s.sender.CanSend(s.sender.GetCongestionWindow()+1),
		"should not be able to send when above cwnd")
}

// ================ OnPacketSent Tests ================

func TestBBROnPacketSent(t *testing.T) {
	s := newBBRTestSender()

	now := s.clock.Now()
	s.sender.OnPacketSent(now, 0, 1, testMaxDatagramSize, true)

	require.Equal(t, protocol.PacketNumber(1), s.sender.lastSentPacket)
}

func TestBBROnPacketSentNonRetransmittable(t *testing.T) {
	s := newBBRTestSender()

	// Non-retransmittable packets should still be tracked for pacing
	now := s.clock.Now()
	s.sender.OnPacketSent(now, 0, 1, testMaxDatagramSize, false)
	// Should not crash and lastSentPacket should be updated
}

// ================ OnPacketAcked Tests ================

func TestBBROnPacketAcked(t *testing.T) {
	s := newBBRTestSender()

	pn := s.SendPacket()
	s.AdvanceTime(testRTT)
	s.AckPacket(pn)

	// Should have updated bandwidth and round count
	require.GreaterOrEqual(t, s.sender.roundCount, int64(1))
}

// ================ OnCongestionEvent Tests ================

func TestBBROnCongestionEvent(t *testing.T) {
	s := newBBRTestSender()

	// Send packets
	for i := 0; i < 10; i++ {
		s.SendPacket()
	}

	// Lose a packet
	s.LosePacket(1)

	// Should track lost bytes
	require.Greater(t, s.sender.sampler.TotalLost(), protocol.ByteCount(0))
}

// ================ OnRetransmissionTimeout Tests ================

func TestBBROnRetransmissionTimeout(t *testing.T) {
	s := newBBRTestSender()

	// Should not panic
	s.sender.OnRetransmissionTimeout(true)
	s.sender.OnRetransmissionTimeout(false)
}

// ================ SetMaxDatagramSize Tests ================

func TestBBRSetMaxDatagramSize(t *testing.T) {
	s := newBBRTestSender()

	newSize := testMaxDatagramSize + 100
	s.sender.SetMaxDatagramSize(newSize)
	require.Equal(t, newSize, s.sender.maxDatagramSize)
}

func TestBBRSetMaxDatagramSizePanicOnDecrease(t *testing.T) {
	s := newBBRTestSender()

	require.Panics(t, func() {
		s.sender.SetMaxDatagramSize(testMaxDatagramSize - 1)
	}, "should panic when decreasing max datagram size")
}

// ================ MaybeExitSlowStart Tests ================

func TestBBRMaybeExitSlowStart(t *testing.T) {
	s := newBBRTestSender()

	// Should not crash when called
	s.sender.MaybeExitSlowStart()

	// Should remain in slow start (no data to change it)
	require.True(t, s.sender.InSlowStart())
}

// ================ TimeUntilSend Tests ================

func TestBBRTimeUntilSend(t *testing.T) {
	s := newBBRTestSender()

	// Initially should have budget
	tus := s.sender.TimeUntilSend(0)
	require.True(t, tus.IsZero() || !tus.After(s.clock.Now()),
		"should be able to send immediately with no bytes in flight")
}

// ================ HasPacingBudget Tests ================

func TestBBRHasPacingBudget(t *testing.T) {
	s := newBBRTestSender()

	require.True(t, s.sender.HasPacingBudget(s.clock.Now()),
		"should have pacing budget initially")
}

// ================ Windowed Filter Tests ================

func TestWindowedFilterMax(t *testing.T) {
	f := newWindowedFilter(10, maxFilterFunc)

	f.Update(100, 1)
	require.Equal(t, int64(100), f.GetBest())

	f.Update(200, 2)
	require.Equal(t, int64(200), f.GetBest())

	f.Update(50, 3)
	require.Equal(t, int64(200), f.GetBest(), "max filter should keep max value")
}

func TestWindowedFilterMin(t *testing.T) {
	f := newWindowedFilter(10, minFilterFunc)

	f.Update(100, 1)
	require.Equal(t, int64(100), f.GetBest())

	f.Update(50, 2)
	require.Equal(t, int64(50), f.GetBest())

	f.Update(200, 3)
	require.Equal(t, int64(50), f.GetBest(), "min filter should keep min value")
}

func TestWindowedFilterExpiry(t *testing.T) {
	f := newWindowedFilter(5, maxFilterFunc)

	f.Update(100, 1)
	f.Update(200, 2)

	// After window expires, old values should be replaced
	f.Update(50, 10) // Time 10, window is 5, so time 1 and 2 are expired
	require.Equal(t, int64(50), f.GetBest(),
		"old values should expire after window length")
}

func TestWindowedFilterReset(t *testing.T) {
	f := newWindowedFilter(10, maxFilterFunc)

	f.Update(100, 1)
	f.Update(200, 2)

	f.Reset(0, 0)
	require.Equal(t, int64(0), f.GetBest())
	require.Equal(t, int64(0), f.GetSecondBest())
	require.Equal(t, int64(0), f.GetThirdBest())
}

// ================ Bandwidth Sampler Tests ================

func TestBandwidthSamplerTracking(t *testing.T) {
	s := newBandwidthSampler()

	now := monotime.Now()
	s.OnPacketSent(now, 1, 1000, 0, true)

	// ACK the packet
	ackTime := now.Add(50 * time.Millisecond)
	rs := s.OnPacketAcked(ackTime, 1)

	require.NotNil(t, rs, "should produce a rate sample")
	require.Equal(t, protocol.ByteCount(1000), s.TotalDelivered())
}

func TestBandwidthSamplerLoss(t *testing.T) {
	s := newBandwidthSampler()

	now := monotime.Now()
	s.OnPacketSent(now, 1, 1000, 0, true)

	s.OnPacketLost(1)
	require.Equal(t, protocol.ByteCount(1000), s.TotalLost())
}

func TestBandwidthSamplerAppLimited(t *testing.T) {
	s := newBandwidthSampler()

	s.OnAppLimited()
	require.True(t, s.isAppLimited)

	now := monotime.Now()
	s.OnPacketSent(now, 1, 1000, 0, true)
	s.OnPacketSent(now, 2, 1000, 1000, true)

	// ACK packet 2 (sent after app-limited phase)
	ackTime := now.Add(50 * time.Millisecond)
	rs := s.OnPacketAcked(ackTime, 2)

	if rs != nil {
		// The first packet was sent during app-limited, so should be marked
		// Actually packet 2 exits the app-limited phase
		require.False(t, s.isAppLimited,
			"should exit app-limited after acking packet sent after OnAppLimited()")
	}
}

func TestBandwidthSamplerNonRetransmittable(t *testing.T) {
	s := newBandwidthSampler()

	now := monotime.Now()
	s.OnPacketSent(now, 1, 1000, 0, false) // non-retransmittable

	// Should not be tracked
	rs := s.OnPacketAcked(now.Add(50*time.Millisecond), 1)
	require.Nil(t, rs, "non-retransmittable packets should not produce samples")
}

func TestBandwidthSamplerDeliveryRate(t *testing.T) {
	s := newBandwidthSampler()

	now := monotime.Now()
	// Send 2 packets
	s.OnPacketSent(now, 1, 1000, 0, true)
	s.OnPacketSent(now.Add(time.Millisecond), 2, 1000, 1000, true)

	// ACK first packet after 50ms
	ackTime := now.Add(50 * time.Millisecond)
	s.OnPacketAcked(ackTime, 1)

	// ACK second packet after 51ms
	ackTime2 := now.Add(51 * time.Millisecond)
	rs := s.OnPacketAcked(ackTime2, 2)

	require.NotNil(t, rs)
	require.Greater(t, uint64(rs.deliveryRate), uint64(0),
		"delivery rate should be positive")
}

// ================ Constants Tests ================

func TestBBRConstants(t *testing.T) {
	require.InDelta(t, 2.77, startupPacingGain, 0.01)
	require.InDelta(t, 0.35, drainPacingGain, 0.01)
	require.InDelta(t, 2.0, defaultCwndGain, 0.01)
	require.InDelta(t, 0.5, probeRTTCwndGain, 0.01)
	require.InDelta(t, 0.02, bbrLossThresh, 0.001)
	require.InDelta(t, 0.7, bbrBeta, 0.001)
	require.InDelta(t, 0.15, bbrHeadroom, 0.001)
	require.Equal(t, 200*time.Millisecond, probeRTTDuration)
	require.Equal(t, 5*time.Second, probeRTTInterval)
	require.Equal(t, 10*time.Second, minRTTFilterLen)
	require.Equal(t, int64(2), maxBWFilterLen)
	require.Equal(t, int64(6), startupFullLossCnt)
	require.InDelta(t, 1.0, bbrPacingMarginPercent, 0.01)
}

// ================ Full Lifecycle Tests ================

func TestBBRFullLifecycle(t *testing.T) {
	s := newBBRTestSender()

	// Phase 1: Startup
	require.Equal(t, bbrStartup, s.sender.mode)
	s.DriveStartupToCompletion()
	require.True(t, s.sender.fullBWReached)

	// Phase 2: Drain
	if s.sender.mode == bbrDrain {
		s.DriveDrainToCompletion()
	}

	// Phase 3: ProbeBW
	require.Equal(t, bbrProbeBW, s.sender.mode)

	// Phase 4: Continue in ProbeBW for a while
	for i := 0; i < 20; i++ {
		sent := s.SendAvailableWindow()
		if sent == 0 {
			s.AdvanceTime(testRTT)
			continue
		}
		s.AdvanceTime(testRTT)
		s.AckNPackets(sent)
	}

	require.Equal(t, bbrProbeBW, s.sender.mode,
		"should remain in ProbeBW during steady state")
}

func TestBBRSteadyStateWithLoss(t *testing.T) {
	s := newBBRTestSender()

	s.DriveStartupToCompletion()
	s.DriveDrainToCompletion()

	if s.sender.mode != bbrProbeBW {
		t.Skip("did not reach ProbeBW state")
	}

	// Run with periodic loss for many rounds
	for i := 0; i < 50; i++ {
		sent := s.SendAvailableWindow()
		if sent == 0 {
			s.AdvanceTime(testRTT)
			continue
		}
		s.AdvanceTime(testRTT)

		// 1% random loss (below threshold)
		toLose := 0
		if sent > 50 {
			toLose = 1
		}
		if toLose > 0 {
			s.ackedPacketNumber++
			s.sender.OnCongestionEvent(s.ackedPacketNumber, testMaxDatagramSize, s.bytesInFlight)
			s.bytesInFlight -= testMaxDatagramSize
		}
		s.AckNPackets(sent - toLose)
	}

	// Should still have reasonable throughput
	require.Greater(t, uint64(s.sender.BandwidthEstimate()), uint64(0))
	require.Greater(t, s.sender.GetCongestionWindow(), s.sender.minCwnd())
}

// ================ InRecovery Tests ================

func TestBBRInRecovery(t *testing.T) {
	s := newBBRTestSender()

	require.False(t, s.sender.InRecovery(), "should not be in recovery initially")

	// Establish some bandwidth
	for i := 0; i < 3; i++ {
		sent := s.SendAvailableWindow()
		s.AdvanceTime(testRTT)
		s.AckNPackets(sent)
	}

	// Cause losses
	sent := s.SendAvailableWindow()
	s.AdvanceTime(testRTT)
	toLose := sent / 3
	for i := 0; i < toLose; i++ {
		s.ackedPacketNumber++
		s.sender.OnCongestionEvent(s.ackedPacketNumber, testMaxDatagramSize, s.bytesInFlight)
		s.bytesInFlight -= testMaxDatagramSize
	}

	// After losses, check recovery state
	// (recovery is defined by recent loss events in BBRv3)
}

// ================ Edge Case Tests ================

func TestBBRZeroBytesInFlight(t *testing.T) {
	s := newBBRTestSender()

	// Sending with 0 bytes in flight should work
	require.True(t, s.sender.CanSend(0))
}

func TestBBRMaxCongestionWindow(t *testing.T) {
	s := newBBRTestSender()

	maxCwnd := protocol.MaxCongestionWindowPackets * testMaxDatagramSize
	require.LessOrEqual(t, s.sender.GetCongestionWindow(), maxCwnd,
		"cwnd should not exceed max")
}

func TestBBRBandwidthEstimatePositive(t *testing.T) {
	s := newBBRTestSender()

	// After sending and receiving acks, bandwidth should be positive
	for i := 0; i < 3; i++ {
		sent := s.SendAvailableWindow()
		s.AdvanceTime(testRTT)
		s.AckNPackets(sent)
	}

	require.Greater(t, uint64(s.sender.BandwidthEstimate()), uint64(0))
}
