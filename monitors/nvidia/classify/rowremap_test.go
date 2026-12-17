package classify

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/aws/eks-node-monitoring-agent/api/monitor"
)

func TestClassifyRowRemap(t *testing.T) {
	yes, no := new(bool), new(bool)
	*yes = true

	for _, tc := range []struct {
		name            string
		pending, failed *bool
		wantReported    bool
	}{
		{name: "pending is Fatal", pending: yes, failed: no, wantReported: true},
		{name: "pending without a failed reading is Fatal", pending: yes, wantReported: true},
		{name: "pending and failed is left to code 80", pending: yes, failed: yes},
		{name: "not pending reports nothing", pending: no, failed: no},
		{name: "failed alone is left to code 80", pending: no, failed: yes},
		{name: "a pending flag that wasn't read reports nothing", failed: no},
		{name: "nothing read reports nothing"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := ClassifyRowRemap(RowRemap{GPU: "GPU 3", Pending: tc.pending, Failed: tc.failed})
			if !tc.wantReported {
				assert.Empty(t, got)
				return
			}
			assert.Equal(t, []monitor.Condition{{
				Reason:   "NvidiaRowRemapPending",
				Severity: monitor.SeverityFatal,
				Message:  "GPU 3: row remapping is pending; the GPU must be reset to apply it",
			}}, got)
		})
	}
}
