//go:build !darwin

package dcgm

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	dcgmapi "github.com/NVIDIA/go-dcgm/pkg/dcgm"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/aws/eks-node-monitoring-agent/api/monitor"
	"github.com/aws/eks-node-monitoring-agent/monitors/nvidia/classify"
	"github.com/aws/eks-node-monitoring-agent/pkg/reasons"
)

func (s *DCGMSystem) WatchFields(ctx context.Context) ([]monitor.Condition, error) {
	logger := log.FromContext(ctx)

	sinceTime := time.Now().Add(-s.fieldValueWindow)
	fieldValues, err := s.dcgm.GetValuesSince(sinceTime)
	if err != nil {
		if errors.Is(err, ErrNotInitialized) {
			logger.V(2).Info("could not get field values. DCGM is not yet initialized")
			return nil, nil
		}
		return nil, err
	}

	var conditions []monitor.Condition
	var masks []uint64
	remaps := rowRemapSamples{}

	for _, fieldValue := range fieldValues {
		if remaps.add(fieldValue) {
			continue
		}
		// Fabric fields encode health in the field value, not in fieldValue.Status,
		// so they must be handled before the OK/NO_DATA gate below. DCGM returns
		// DCGM_ST_OK for a successfully-read fabric field even when the value
		// indicates Failure (e.g. FM_STATUS=Failure on a node where
		// nvidia-fabricmanager.service has exited). The handler suppresses
		// emission for healthy/unsupported states internally. Health masks are
		// classified after the loop (see classifyFabricHealthMasks).
		if fieldValue.FieldID == dcgmapi.DCGM_FI_DEV_FABRIC_HEALTH_MASK {
			masks = append(masks, uint64(fieldValue.Int64()))
			continue
		}
		if c, handled := handleFabricField(fieldValue); handled {
			if c != nil {
				conditions = append(conditions, *c)
			}
			continue
		}

		// skip if there's no issue with the field or no new data was provided.
		if fieldValue.Status == dcgmapi.DCGM_ST_OK || fieldValue.Status == dcgmapi.DCGM_ST_NO_DATA {
			continue
		}

		conditionMessage := fmt.Sprintf("DCGM detected fieldID %d with statusCode %d", fieldValue.FieldID, fieldValue.Status)

		fieldValueMapper, ok := fieldValueMappers[fieldValue.FieldID]
		if !ok {
			// NOTE: if this happens, then there is a gap between the watchers
			// registered with dcgm and what is expected here.
			logger.V(4).Info("ignoring field with missing handler", "fieldId", fieldValue.FieldID)
			continue
		}
		if ok, reason := fieldValueMapper(fieldValue); ok {
			conditionMessage += fmt.Sprintf(": %s", reason)
		}

		conditions = append(conditions,
			reasons.DCGMFieldError.
				Builder(fieldValue.FieldID).
				Message(conditionMessage).
				Build(),
		)
	}

	conditions = append(conditions, s.classifyFabricHealthMasks(ctx, masks)...)
	conditions = append(conditions, remaps.classify()...)

	// These Warnings repeat on every call and once per GPU, so they are
	// rate-limited.
	return classify.SuppressRepeatedWarnings(s.fieldWarnings, s.now(), conditions, func(c monitor.Condition) bool {
		return c.Reason == reasons.FabricManagerNotRunningWarning.Template() ||
			c.Reason == reasons.NvidiaFabricWarning.Template()
	}), nil
}

// classifyFabricHealthMasks classifies one call's fabric health masks. If any
// mask is a fault, nvidia-smi is read once and passed with every mask.
func (s *DCGMSystem) classifyFabricHealthMasks(ctx context.Context, masks []uint64) []monitor.Condition {
	var signals classify.NormalizedSignals
	if slices.ContainsFunc(masks, classify.FabricHealthMaskHasFault) {
		signals.FabricCrossCheck, signals.GPUCount = s.readFabricCrossCheck(ctx)
	}
	var conditions []monitor.Condition
	for _, mask := range masks {
		signals.FabricHealthMask = &mask
		conditions = append(conditions, classify.Classify(signals)...)
	}
	return conditions
}

// readFabricCrossCheck returns nvidia-smi's view and DCGM's GPU count, or nil
// for both if either cannot be read.
func (s *DCGMSystem) readFabricCrossCheck(ctx context.Context) (*classify.FabricCrossCheck, *uint) {
	logger := log.FromContext(ctx)
	gpuCount, err := s.dcgm.GetDeviceCount()
	if err != nil {
		logger.Error(err, "could not get the DCGM GPU count to cross-check a fabric health mask fault")
		return nil, nil
	}
	check, err := s.fabricCrossCheck(ctx)
	if err != nil {
		logger.Error(err, "could not cross-check a fabric health mask fault with nvidia-smi")
		return nil, nil
	}
	return check, &gpuCount
}

// rowRemapSample is the newest observed value of one row remapping field.
type rowRemapSample struct {
	ts  int64
	set bool
}

// gpuRowRemap is one GPU's newest pending and failed samples. A nil sample was
// not observed in the window.
type gpuRowRemap struct {
	pending, failed *rowRemapSample
}

// rowRemapSamples holds the newest row remapping samples per GPU from one
// GetValuesSince window. The newest sample wins, so a GPU reads clean as soon
// as DCGM samples it clean after a reset, instead of reporting for the rest of
// the window.
type rowRemapSamples map[uint]*gpuRowRemap

// add records fv if it is a row remapping field and reports whether it was.
// A value DCGM couldn't read, whether by status or a blank value (pre-Ampere
// GPUs don't support row remapping), is not observed.
func (r rowRemapSamples) add(fv dcgmapi.FieldValue_v2) bool {
	if fv.FieldID != dcgmapi.DCGM_FI_DEV_ROW_REMAP_PENDING && fv.FieldID != dcgmapi.DCGM_FI_DEV_ROW_REMAP_FAILED {
		return false
	}
	if fv.Status != dcgmapi.DCGM_ST_OK || dcgmapi.IsInt64Blank(fv.Int64()) {
		return true
	}
	gpu, ok := r[fv.EntityID]
	if !ok {
		gpu = &gpuRowRemap{}
		r[fv.EntityID] = gpu
	}
	sample := &gpu.pending
	if fv.FieldID == dcgmapi.DCGM_FI_DEV_ROW_REMAP_FAILED {
		sample = &gpu.failed
	}
	if *sample == nil || fv.TS >= (*sample).ts {
		*sample = &rowRemapSample{ts: fv.TS, set: fv.Int64() != 0}
	}
	return true
}

// classify returns the row remapping conditions, in GPU order.
func (r rowRemapSamples) classify() []monitor.Condition {
	var out []monitor.Condition
	for _, id := range slices.Sorted(maps.Keys(r)) {
		gpu := r[id]
		out = append(out, classify.ClassifyRowRemap(classify.RowRemap{
			GPU:     fmt.Sprintf("GPU %d", id),
			Pending: gpu.pending.flag(),
			Failed:  gpu.failed.flag(),
		})...)
	}
	return out
}

// flag returns the sample as a classify flag, nil when not observed.
func (s *rowRemapSample) flag() *bool {
	if s == nil {
		return nil
	}
	return &s.set
}

// handleFabricField handles the Fabric Manager status field. Returns (nil, true)
// when healthy, (*condition, true) when unhealthy, and (nil, false) for any
// other field.
func handleFabricField(fv dcgmapi.FieldValue_v2) (*monitor.Condition, bool) {
	if fv.FieldID != dcgmapi.DCGM_FI_DEV_FABRIC_MANAGER_STATUS {
		return nil, false
	}
	status := fv.Int64()
	// classify.Classify decides which statuses are healthy, a Warning
	// (driver/NVML and DCGM version mismatch), or Fatal. Blank values
	// (DCGM could not read the field) produce no condition.
	conds := classify.Classify(classify.NormalizedSignals{FabricManagerStatus: &status})
	if len(conds) == 0 {
		return nil, true
	}
	return &conds[0], true
}

// ref: https://github.com/NVIDIA/DCGM/blob/6e947dcac9b3160d61d98fea4741d51d4bec5c1f/dcgmlib/dcgm_fields.h#L99-L103
const (
	// Nothing is running on the GPU and the clocks are dropping to Idle state
	DCGM_CLOCKS_THROTTLE_REASON_GPU_IDLE int64 = 0x0000000000000001
	// GPU clocks are limited by current setting of applications clocks
	DCGM_CLOCKS_THROTTLE_REASON_CLOCKS_SETTING int64 = 0x0000000000000002
	// SW Power Scaling algorithm is reducing the clocks below requested clocks
	DCGM_CLOCKS_THROTTLE_REASON_SW_POWER_CAP int64 = 0x0000000000000004
	// HW Slowdown (reducing the core clocks by a factor of 2 or more) is engaged
	DCGM_CLOCKS_THROTTLE_REASON_HW_SLOWDOWN int64 = 0x0000000000000008
	// Sync Boost
	DCGM_CLOCKS_THROTTLE_REASON_SYNC_BOOST int64 = 0x0000000000000010
	// SW Thermal Slowdown
	DCGM_CLOCKS_THROTTLE_REASON_SW_THERMAL int64 = 0x0000000000000020
	// HW Thermal Slowdown (reducing the core clocks by a factor of 2 or more) is engaged
	DCGM_CLOCKS_THROTTLE_REASON_HW_THERMAL int64 = 0x0000000000000040
	// HW Power Brake Slowdown (reducing the core clocks by a factor of 2 or more) is engaged
	DCGM_CLOCKS_THROTTLE_REASON_HW_POWER_BRAKE int64 = 0x0000000000000080
	// GPU clocks are limited by current setting of Display clocks
	DCGM_CLOCKS_THROTTLE_REASON_DISPLAY_CLOCKS int64 = 0x0000000000000100
)

var clockThrottleReasons = map[int64]string{
	DCGM_CLOCKS_THROTTLE_REASON_GPU_IDLE:       "gpu_idle",
	DCGM_CLOCKS_THROTTLE_REASON_CLOCKS_SETTING: "clocks_setting",
	DCGM_CLOCKS_THROTTLE_REASON_SW_POWER_CAP:   "sw_power_cap",
	DCGM_CLOCKS_THROTTLE_REASON_HW_SLOWDOWN:    "hw_slowdown",
	DCGM_CLOCKS_THROTTLE_REASON_SYNC_BOOST:     "sync_boost",
	DCGM_CLOCKS_THROTTLE_REASON_SW_THERMAL:     "sw_thermal",
	DCGM_CLOCKS_THROTTLE_REASON_HW_THERMAL:     "hw_thermal",
	DCGM_CLOCKS_THROTTLE_REASON_HW_POWER_BRAKE: "hw_power_brake",
	DCGM_CLOCKS_THROTTLE_REASON_DISPLAY_CLOCKS: "display_clocks",
}

var fieldValueMappers = map[dcgmapi.Short]func(dcgmapi.FieldValue_v2) (bool, string){
	dcgmapi.DCGM_FI_DEV_CLOCKS_EVENT_REASONS: func(fieldValue dcgmapi.FieldValue_v2) (bool, string) {
		deviceClockReasons := fieldValue.Int64()
		for throttleReasonMask, reason := range clockThrottleReasons {
			if deviceClockReasons&throttleReasonMask != 0 {
				return true, fmt.Sprintf("Clocks Throttle Reason %q", reason)
			}
		}
		return false, ""
	},
	dcgmapi.DCGM_FI_DEV_NVSWITCH_FATAL_ERRORS: func(fieldValue dcgmapi.FieldValue_v2) (bool, string) {
		return true, fmt.Sprintf("SXID Fatal Error Code %d", fieldValue.Int64())
	},
	dcgmapi.DCGM_FI_DEV_NVSWITCH_NON_FATAL_ERRORS: func(fieldValue dcgmapi.FieldValue_v2) (bool, string) {
		return true, fmt.Sprintf("SXID Non-Fatal Error Code %d", fieldValue.Int64())
	},
}
