package classify

import (
	"github.com/aws/eks-node-monitoring-agent/api/monitor"
	"github.com/aws/eks-node-monitoring-agent/pkg/reasons"
)

// RowRemap is one GPU's row remapping flags, as a reader observed them. A nil
// flag was not observed: the read failed, or the GPU doesn't support row
// remapping (pre-Ampere GPUs).
type RowRemap struct {
	// GPU names the GPU in the condition message.
	GPU string
	// Pending is true when the GPU has recorded a row remapping that takes
	// effect at the next GPU reset (NVML FI_DEV_REMAPPED_PENDING, DCGM
	// DCGM_FI_DEV_ROW_REMAP_PENDING).
	Pending *bool
	// Failed is true when row remapping failed (NVML FI_DEV_REMAPPED_FAILURE,
	// DCGM DCGM_FI_DEV_ROW_REMAP_FAILED).
	Failed *bool
}

// ClassifyRowRemap reports a GPU whose row remapping is pending as Fatal
// NvidiaRowRemapPending. DCGM's health watch reads the failure flag (code 80)
// and the uncorrectable remap count (code 132) but not the pending flag, so
// without this a GPU that needs a reset before it can be used keeps
// AcceleratedHardwareReady=True.
//
// A GPU that also reads failed reports nothing here: code 80 already reports
// it, and a reset, the repair for a pending remap, can't repair a failed one.
func ClassifyRowRemap(r RowRemap) []monitor.Condition {
	if r.Pending == nil || !*r.Pending {
		return nil
	}
	if r.Failed != nil && *r.Failed {
		return nil
	}
	return []monitor.Condition{
		reasons.NvidiaRowRemapPending.Builder().
			Message(r.GPU + ": row remapping is pending; the GPU must be reset to apply it").
			Build(),
	}
}
