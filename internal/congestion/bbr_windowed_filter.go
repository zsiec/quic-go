package congestion

// windowedFilter tracks the best (max or min) of a stream of samples
// within a time-based window. Uses a 3-sample structure for efficient
// windowed tracking as described in the BBR spec.
//
// This is adapted from the Chromium windowed_filter.h implementation.
type windowedFilter struct {
	// windowLength is the time span of the filter window.
	windowLength int64
	// estimates stores the best, second-best, and third-best samples.
	estimates [3]windowedFilterSample
	// comparator returns true if the first value is "better" than the second.
	comparator func(int64, int64) bool
}

type windowedFilterSample struct {
	value int64
	time  int64
}

// maxFilterFunc returns true if a >= b (for max filter).
func maxFilterFunc(a, b int64) bool {
	return a >= b
}

// minFilterFunc returns true if a <= b (for min filter).
func minFilterFunc(a, b int64) bool {
	return a <= b
}

func newWindowedFilter(windowLength int64, comparator func(int64, int64) bool) *windowedFilter {
	return &windowedFilter{
		windowLength: windowLength,
		comparator:   comparator,
	}
}

// GetBest returns the best sample in the window.
func (f *windowedFilter) GetBest() int64 {
	return f.estimates[0].value
}

// GetSecondBest returns the second-best sample in the window.
func (f *windowedFilter) GetSecondBest() int64 {
	return f.estimates[1].value
}

// GetThirdBest returns the third-best sample in the window.
func (f *windowedFilter) GetThirdBest() int64 {
	return f.estimates[2].value
}

// Update adds a new sample to the filter at the given time.
func (f *windowedFilter) Update(sample int64, now int64) {
	// If the new sample is better than everything we have, reset.
	if f.estimates[0].time == 0 || f.comparator(sample, f.estimates[0].value) || (now-f.estimates[2].time) > f.windowLength {
		f.Reset(sample, now)
		return
	}

	if f.comparator(sample, f.estimates[1].value) {
		f.estimates[1].value = sample
		f.estimates[1].time = now
		f.estimates[2].value = sample
		f.estimates[2].time = now
	} else if f.comparator(sample, f.estimates[2].value) {
		f.estimates[2].value = sample
		f.estimates[2].time = now
	}

	// Expire and update estimates as necessary.
	if now-f.estimates[0].time > f.windowLength {
		// The best estimate hasn't been updated for an entire window.
		f.estimates[0] = f.estimates[1]
		f.estimates[1] = f.estimates[2]
		f.estimates[2] = windowedFilterSample{value: sample, time: now}
		// Check if the new best is also outside the window.
		if now-f.estimates[0].time > f.windowLength {
			f.estimates[0] = f.estimates[1]
			f.estimates[1] = f.estimates[2]
		}
		return
	}
	if f.estimates[1].value == f.estimates[0].value && now-f.estimates[1].time > f.windowLength>>2 {
		// A quarter of the window has passed without a better sample.
		f.estimates[1] = windowedFilterSample{value: sample, time: now}
		f.estimates[2] = windowedFilterSample{value: sample, time: now}
		return
	}

	if f.estimates[2].value == f.estimates[1].value && now-f.estimates[2].time > f.windowLength>>1 {
		// Half the window without a better estimate.
		f.estimates[2] = windowedFilterSample{value: sample, time: now}
	}
}

// Reset sets all estimates to the given sample value and time.
func (f *windowedFilter) Reset(value int64, now int64) {
	s := windowedFilterSample{value: value, time: now}
	f.estimates[0] = s
	f.estimates[1] = s
	f.estimates[2] = s
}
