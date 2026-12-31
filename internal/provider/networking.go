package provider

import (
	"context"
	"fmt"
	"strings"

	clusterpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/cluster"
	hostpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/host"
	machinecontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/machine"
	machinepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/machine"
	"github.com/Arag0n1421/vx-k8s/internal/annotations"
	"github.com/virtual-kubelet/virtual-kubelet/errdefs"
	corev1 "k8s.io/api/core/v1"
)

const defaultNetDeviceName = "eth0"

// resolvePodNetworkDevices builds the Virtax NetDevice slice for a pod,
// honoring virtax.dev/network (falling back to Config.DefaultNetworkID) and
// virtax.dev/egress (enforcing Virtax's 32-rule IPv4 eBPF contract).
func (p *Provider) resolvePodNetworkDevices(spec annotations.Spec) ([]*machinepb.Device, error) {
	netID := spec.NetworkID
	if netID == "" {
		netID = p.cfg.DefaultNetworkID
	}
	if spec.HasEgress && netID == "" {
		return nil, errdefs.InvalidInput("virtax.dev/egress requires a network (set --network-id or virtax.dev/network)")
	}
	if netID == "" {
		return nil, nil
	}
	netDev := &machinepb.NetDevice{
		Name:    defaultNetDeviceName,
		Network: netID,
		Egress:  buildEgressProto(spec),
	}
	return []*machinepb.Device{
		{
			Kind: &machinepb.Device_Net{Net: netDev},
		},
	}, nil
}

// buildEgressProto translates validated annotations.Spec egress rules into
// Virtax v0.1.19's protobuf representation.
//
// Critical upstream invariant verified in boxd-sh/virtax@v0.1.19:
//   - worker/ebpf/src/egress.rs::first_match returns true (default-ALLOW) when
//     no rule matches.
//   - worker/network/src/entries.rs::egress translates Egress::Rules([]) to
//     verdict::RULES with count=0 (which allows ALL traffic).
//   - virtax.machine.Egress proto only has oneof { bool everything; Rules rules }.
//
// Therefore:
//   - "none" emits a single explicit ACTION_DENY 0.0.0.0/0 rule.
//   - Allowlists emit ACTION_ALLOW per CIDR followed by a trailing
//     ACTION_DENY 0.0.0.0/0 rule (omitted only if 0.0.0.0/0 is already allowed).
func buildEgressProto(spec annotations.Spec) *machinepb.Egress {
	if !spec.HasEgress {
		return nil
	}
	if spec.EgressDenyAll {
		return &machinepb.Egress{
			Egress: &machinepb.Egress_Rules{
				Rules: &machinepb.Rules{
					Rules: []*machinepb.Rule{
						{
							Action: machinepb.Rule_ACTION_DENY,
							To:     "0.0.0.0/0",
						},
					},
				},
			},
		}
	}
	rules := make([]*machinepb.Rule, 0, len(spec.EgressAllowCIDRs)+1)
	hasDefaultAllow := false
	for _, cidr := range spec.EgressAllowCIDRs {
		if cidr == "0.0.0.0/0" {
			hasDefaultAllow = true
		}
		rules = append(rules, &machinepb.Rule{
			Action: machinepb.Rule_ACTION_ALLOW,
			To:     cidr,
		})
	}
	if !hasDefaultAllow {
		rules = append(rules, &machinepb.Rule{
			Action: machinepb.Rule_ACTION_DENY,
			To:     "0.0.0.0/0",
		})
	}
	return &machinepb.Egress{
		Egress: &machinepb.Egress_Rules{
			Rules: &machinepb.Rules{Rules: rules},
		},
	}
}

func (p *Provider) applyLiveEgress(ctx context.Context, machineID string, spec annotations.Spec) error {
	egress := buildEgressProto(spec)
	if egress == nil {
		return nil
	}
	_, err := p.client.Machines.Egress(ctx, &machinecontrolpb.EgressRequest{
		Machine: machineID,
		Net:     defaultNetDeviceName,
		Egress:  egress,
	})
	return err
}

func (p *Provider) ensureExposedHost(
	ctx context.Context,
	pod *corev1.Pod,
	spec annotations.Spec,
	placed *clusterpb.Placed,
	key string,
	labels map[string]string,
) (string, error) {
	if spec.ExposeHost == "" {
		return "", nil
	}
	if conflictOwner := p.findExposeHostOwner(spec.ExposeHost, key); conflictOwner != "" {
		return "", errdefs.InvalidInputf("expose-host %q is already claimed by pod %s", spec.ExposeHost, conflictOwner)
	}
	wakes := true
	mode := clusterpb.Mode_MODE_HTTP
	port := firstContainerPort(pod.Spec.Containers[0])
	host, err := p.client.Hosts.Create(ctx, &hostpb.CreateRequest{
		Hostname: spec.ExposeHost,
		Mode:     &mode,
		To:       &clusterpb.HostTarget{Machine: placed.GetId(), Port: port},
		Wakes:    &wakes,
		Described: &machinepb.Described{
			Name:   strPtr(podResourceName(pod) + "-host"),
			Labels: &machinepb.Labels{Labels: labels},
		},
	})
	if err != nil {
		return "", fmt.Errorf("expose host %q for pod %s: %w", spec.ExposeHost, key, err)
	}
	return host.GetId(), nil
}

func (p *Provider) findExposeHostOwner(hostname, selfKey string) string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.findExposeHostOwnerLocked(hostname, selfKey)
}

func (p *Provider) findExposeHostOwnerLocked(hostname, selfKey string) string {
	for k, rec := range p.pods {
		if k == selfKey || rec.deleting {
			continue
		}
		if rec.exposeHost != "" && strings.EqualFold(rec.exposeHost, hostname) {
			return k
		}
	}
	return ""
}
