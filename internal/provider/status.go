package provider

import (
	"bytes"
	"encoding/json"
	"strings"
	"sync"
	"time"

	clusterpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/cluster"
	insidepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/inside"
	machinepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/machine"
	"github.com/Arag0n1421/vx-k8s/internal/annotations"
	"github.com/Arag0n1421/vx-k8s/internal/guestservice"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func podKey(ns, name string) string {
	return ns + "/" + name
}

func podResourceName(pod *corev1.Pod) string {
	return "k8s-" + pod.Namespace + "-" + pod.Name
}

func podResourceLabels(pod *corev1.Pod) map[string]string {
	return map[string]string{
		LabelManaged:      "vx-kubelet",
		LabelPodNamespace: pod.Namespace,
		LabelPodName:      pod.Name,
	}
}

func extractTemplateInput(c corev1.Container) annotations.TemplateInput {
	env := make(map[string]string, len(c.Env))
	for _, e := range c.Env {
		if e.ValueFrom == nil {
			env[e.Name] = e.Value
		}
	}
	cpus := uint32(defaultCPUsPerPod)
	if q, ok := c.Resources.Requests[corev1.ResourceCPU]; ok && q.Value() > 0 {
		cpus = uint32(q.Value())
	} else if q, ok := c.Resources.Limits[corev1.ResourceCPU]; ok && q.Value() > 0 {
		cpus = uint32(q.Value())
	}
	mem := defaultMemoryPerPod
	if q, ok := c.Resources.Requests[corev1.ResourceMemory]; ok && q.Value() > 0 {
		mem = uint64(q.Value())
	} else if q, ok := c.Resources.Limits[corev1.ResourceMemory]; ok && q.Value() > 0 {
		mem = uint64(q.Value())
	}
	return annotations.TemplateInput{
		Image:       c.Image,
		Command:     append([]string(nil), c.Command...),
		Args:        append([]string(nil), c.Args...),
		Env:         env,
		WorkingDir:  c.WorkingDir,
		CPUs:        cpus,
		MemoryBytes: mem,
	}
}

func firstContainerPort(c corev1.Container) uint32 {
	if len(c.Ports) > 0 && c.Ports[0].ContainerPort > 0 {
		return uint32(c.Ports[0].ContainerPort)
	}
	return 80
}

func firstPointDisk(pt *machinepb.Point, fallback string) string {
	if pt != nil && len(pt.GetDisks()) > 0 && pt.GetDisks()[0].GetDisk() != "" {
		return pt.GetDisks()[0].GetDisk()
	}
	return fallback
}

func extractBootDiskID(placed *clusterpb.Placed) string {
	boot, _ := extractBlockDiskIDs(placed)
	return boot
}

func extractBlockDiskIDs(placed *clusterpb.Placed) (boot string, extra []string) {
	for _, dev := range placed.GetShape().GetDevices() {
		if b := dev.GetBlock(); b != nil && b.GetDisk() != "" {
			if boot == "" {
				boot = b.GetDisk()
			} else {
				extra = append(extra, b.GetDisk())
			}
		}
	}
	return boot, extra
}

func extractMachineIP(placed *clusterpb.Placed) string {
	for _, dev := range placed.GetShape().GetDevices() {
		if n := dev.GetNet(); n != nil && n.GetAddress() != "" {
			return n.GetAddress()
		}
	}
	return ""
}

type containerStateSnapshot struct {
	ready         map[string]bool
	restartCounts map[string]int32
}

func buildPodStatusLocked(rec *podRecord) corev1.PodStatus {
	st := runningPodStatusWithState(rec.pod, rec.machineID, rec.podIP, rec.hibernated, containerStateSnapshot{
		ready:         rec.containerReady,
		restartCounts: rec.restartCounts,
	})
	if len(rec.initStatuses) > 0 {
		st.InitContainerStatuses = append([]corev1.ContainerStatus(nil), rec.initStatuses...)
	}
	return st
}

func runningPodStatus(pod *corev1.Pod, machineID, podIP string, hibernated bool) corev1.PodStatus {
	return runningPodStatusWithState(pod, machineID, podIP, hibernated, containerStateSnapshot{})
}

func runningPodStatusWithState(pod *corev1.Pod, machineID, podIP string, hibernated bool, state containerStateSnapshot) corev1.PodStatus {
	now := metav1.Now()
	hibStatus := corev1.ConditionFalse
	hibReason := "Active"
	hibMsg := "microVM is running"
	if hibernated {
		hibStatus = corev1.ConditionTrue
		hibReason = "IdleTimeout"
		hibMsg = "microVM hibernated to zero RAM/CPU; auto-wakes on request"
	}

	allReady := len(pod.Spec.Containers) > 0
	statuses := make([]corev1.ContainerStatus, 0, len(pod.Spec.Containers))
	for i, c := range pod.Spec.Containers {
		cReady := true
		if state.ready != nil {
			if r, ok := state.ready[c.Name]; ok {
				cReady = r
			}
		}
		if !cReady {
			allReady = false
		}
		cid := "virtax://" + machineID
		if i > 0 {
			cid = "virtax://" + machineID + "/" + c.Name
		}
		var restarts int32
		if state.restartCounts != nil {
			restarts = state.restartCounts[c.Name]
		}
		statuses = append(statuses, corev1.ContainerStatus{
			Name:         c.Name,
			Image:        c.Image,
			Ready:        cReady,
			RestartCount: restarts,
			ContainerID:  cid,
			State: corev1.ContainerState{
				Running: &corev1.ContainerStateRunning{StartedAt: now},
			},
		})
	}

	readyCond := corev1.ConditionTrue
	readyReason := ""
	if !allReady {
		readyCond = corev1.ConditionFalse
		readyReason = "ContainersNotReady"
	}

	return corev1.PodStatus{
		Phase:             corev1.PodRunning,
		PodIP:             podIP,
		StartTime:         &now,
		ContainerStatuses: statuses,
		Conditions: []corev1.PodCondition{
			{Type: corev1.PodScheduled, Status: corev1.ConditionTrue, LastTransitionTime: now},
			{Type: corev1.PodReady, Status: readyCond, Reason: readyReason, LastTransitionTime: now},
			{Type: corev1.ContainersReady, Status: readyCond, Reason: readyReason, LastTransitionTime: now},
			{Type: ConditionHibernated, Status: hibStatus, Reason: hibReason, Message: hibMsg, LastTransitionTime: now},
		},
	}
}

func terminatedPodStatus(pod *corev1.Pod, reason string, exitCode int32) corev1.PodStatus {
	now := metav1.Now()
	phase := corev1.PodSucceeded
	if exitCode != 0 {
		phase = corev1.PodFailed
	}
	statuses := make([]corev1.ContainerStatus, 0, len(pod.Spec.Containers))
	for _, c := range pod.Spec.Containers {
		statuses = append(statuses, corev1.ContainerStatus{
			Name:  c.Name,
			Image: c.Image,
			Ready: false,
			State: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{
					ExitCode:   exitCode,
					Reason:     reason,
					FinishedAt: now,
				},
			},
		})
	}
	return corev1.PodStatus{
		Phase:             phase,
		Reason:            reason,
		ContainerStatuses: statuses,
		Conditions: []corev1.PodCondition{
			{Type: corev1.PodReady, Status: corev1.ConditionFalse, Reason: reason, LastTransitionTime: now},
			{Type: corev1.ContainersReady, Status: corev1.ConditionFalse, Reason: reason, LastTransitionTime: now},
			{Type: ConditionHibernated, Status: corev1.ConditionFalse, Reason: reason, LastTransitionTime: now},
		},
	}
}

func terminatedPodStatusFromPlaced(pod *corev1.Pod, mc *clusterpb.Placed, fallbackReason string) corev1.PodStatus {
	code, reason := extractExitInfo(mc, fallbackReason)
	return terminatedPodStatus(pod, reason, code)
}

func failedInitPodStatus(pod *corev1.Pod, initStatuses []corev1.ContainerStatus, msg string) corev1.PodStatus {
	now := metav1.Now()
	return corev1.PodStatus{
		Phase:                 corev1.PodFailed,
		Reason:                "InitContainerFailed",
		Message:               msg,
		InitContainerStatuses: initStatuses,
		Conditions: []corev1.PodCondition{
			{Type: corev1.PodScheduled, Status: corev1.ConditionTrue, LastTransitionTime: now},
			{Type: corev1.PodReady, Status: corev1.ConditionFalse, Reason: "InitContainerFailed", Message: msg, LastTransitionTime: now},
			{Type: corev1.ContainersReady, Status: corev1.ConditionFalse, Reason: "InitContainerFailed", LastTransitionTime: now},
			{Type: ConditionHibernated, Status: corev1.ConditionFalse, Reason: "InitContainerFailed", LastTransitionTime: now},
		},
	}
}

func extractExitInfo(mc *clusterpb.Placed, fallbackReason string) (int32, string) {
	if mc == nil || mc.GetEnded() == nil {
		return 0, fallbackReason
	}
	switch e := mc.GetEnded().(type) {
	case *clusterpb.Placed_Code:
		if e.Code == 0 {
			return 0, "Completed"
		}
		return e.Code, "Error"
	case *clusterpb.Placed_Signal:
		return signalExitCode(e.Signal), "Signal:" + e.Signal
	default:
		return 0, fallbackReason
	}
}

func signalExitCode(sig string) int32 {
	switch strings.ToUpper(strings.TrimPrefix(strings.TrimSpace(sig), "SIG")) {
	case "HUP":
		return 129
	case "INT":
		return 130
	case "QUIT":
		return 131
	case "KILL":
		return 137
	case "SEGV":
		return 139
	case "TERM":
		return 143
	default:
		return 137
	}
}

func restartPolicyToWhenItEnds(policy corev1.RestartPolicy) *machinepb.WhenItEnds {
	var w machinepb.WhenItEnds
	switch policy {
	case corev1.RestartPolicyOnFailure:
		w = machinepb.WhenItEnds_WHEN_IT_ENDS_RESTART_ON_FAILURE
	case corev1.RestartPolicyNever:
		w = machinepb.WhenItEnds_WHEN_IT_ENDS_STOP
	default:
		w = machinepb.WhenItEnds_WHEN_IT_ENDS_RESTART
	}
	return &w
}

func reconstructPodFromMachine(mc *clusterpb.Placed, ns, name, guestServiceName string) (*corev1.Pod, []sidecarRecord) {
	labels := make(map[string]string, len(mc.GetLabels())+2)
	for k, v := range mc.GetLabels() {
		labels[k] = v
	}
	labels[LabelMachineID] = mc.GetId()
	labels[LabelWorkerNode] = mc.GetOn()
	var cmd, args []string
	if run := mc.GetInside().GetRun(); run != nil {
		cmd = append([]string(nil), run.GetCommand()...)
		args = append([]string(nil), run.GetArgs()...)
	}
	containers := []corev1.Container{
		{
			Name:    "app",
			Command: cmd,
			Args:    args,
		},
	}
	var sidecars []sidecarRecord
	for _, svc := range mc.GetInside().GetServices() {
		if guestServiceName != "" && svc.GetService() == guestServiceName && svc.GetConfig() != "" {
			var meta guestservice.PodMetadata
			if err := json.Unmarshal([]byte(svc.GetConfig()), &meta); err == nil {
				for _, sc := range meta.Sidecars {
					if sc.Name == "" {
						continue
					}
					containers = append(containers, corev1.Container{
						Name:       sc.Name,
						Image:      sc.Image,
						Command:    append([]string(nil), sc.Command...),
						Args:       append([]string(nil), sc.Args...),
						WorkingDir: sc.WorkingDir,
					})
					sidecars = append(sidecars, sidecarRecord{
						name:    sc.Name,
						image:   sc.Image,
						command: append([]string(nil), sc.Command...),
						args:    append([]string(nil), sc.Args...),
						env:     sc.Env,
						workdir: sc.WorkingDir,
						started: true,
					})
				}
			}
		}
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: ns,
			Name:      name,
			Labels:    labels,
		},
		Spec: corev1.PodSpec{
			Containers: containers,
		},
	}, sidecars
}

const maxLogBufPoolCap = 8 << 10 // 8 KiB cap so huge log lines do not pin RAM in the pool

var logBufPool = sync.Pool{
	New: func() any {
		return bytes.NewBuffer(make([]byte, 0, 256))
	},
}

func getLogBuf() *bytes.Buffer {
	buf := logBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	return buf
}

func putLogBuf(buf *bytes.Buffer) {
	if buf == nil || buf.Cap() > maxLogBufPoolCap {
		return
	}
	buf.Reset()
	logBufPool.Put(buf)
}

func formatLogLineTo(buf *bytes.Buffer, line *insidepb.Line, timestamps bool) {
	buf.Reset()
	if timestamps && line.GetAt() != nil {
		var ts [40]byte
		buf.Write(line.GetAt().AsTime().UTC().AppendFormat(ts[:0], time.RFC3339Nano))
		buf.WriteByte(' ')
	}
	buf.WriteString(line.GetLine())
	buf.WriteByte('\n')
}

func formatLogLine(line *insidepb.Line, timestamps bool) string {
	buf := getLogBuf()
	formatLogLineTo(buf, line, timestamps)
	s := buf.String()
	putLogBuf(buf)
	return s
}

func strPtr(s string) *string { return &s }

func isControllerOwnedAnnotation(k string) bool {
	switch k {
	case annotations.LastMovePauseMs,
		annotations.Prefix + "last-called-off",
		annotations.Prefix + "last-point-error":
		return true
	default:
		return false
	}
}
