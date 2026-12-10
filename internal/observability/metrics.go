package observability

import (
	"pondus-gateway/internal/control/admission"
	"pondus-gateway/internal/domain"
	"pondus-gateway/internal/execution"
	"time"
)

type Report struct {
	Total              int
	Completed          int
	Failed             int
	Cancelled          int
	Rejected           int
	Duration           time.Duration
	PeakUsed           uint64
	AverageUtilization float64
}

type Sampler struct {
	peakUsed     uint64
	weightedUsed float64
	elapsed      time.Duration
	lastUsed     uint64
}

func (sampler *Sampler) Observe(used uint64, elapsed time.Duration) {
	if elapsed < 0 {
		return
	}

	sampler.weightedUsed += float64(sampler.lastUsed) * elapsed.Seconds()

	sampler.elapsed += elapsed
	sampler.lastUsed = used

	if used > sampler.peakUsed {
		sampler.peakUsed = used
	}
}

func (sampler *Sampler) PeakUsed() uint64 {
	return sampler.peakUsed
}

func (sampler *Sampler) AverageUtilization(capacity uint64) float64 {
	if capacity == 0 || sampler.elapsed == 0 {
		return 0
	}

	return 100 * sampler.weightedUsed / (float64(capacity) * sampler.elapsed.Seconds())
}

func Summarize(results []execution.Result, duration time.Duration) Report {
	report := Report{
		Total:    len(results),
		Duration: duration,
	}

	for _, result := range results {
		if result.Decision == admission.Rejected {
			report.Rejected++
			continue
		}

		switch result.State {
		case domain.StateCompleted:
			report.Completed++

		case domain.StateFailed:
			report.Failed++

		case domain.StateCancelled:
			report.Cancelled++
		}
	}

	return report
}
