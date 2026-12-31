package provider

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	machinecontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/machine"
	networkpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/network"
	machinepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/machine"
	"github.com/Arag0n1421/vx-k8s/internal/annotations"
	"github.com/Arag0n1421/vx-k8s/internal/mockvirtax"
)

func TestPerPodNetworkAndEgressRules(t *testing.T) {
	srv := mockvirtax.NewBufconnServer()
	defer srv.Close()
	client, err := srv.Client()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	ctx := context.Background()
	netObj, err := client.Networks.Create(ctx, &networkpb.CreateRequest{
		Described: &machinepb.Described{Name: strPtr("tenant-a")},
	})
	if err != nil {
		t.Fatal(err)
	}

	p, err := New(Config{
		Client:       client,
		PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Egress without network must fail fast.
	noNetPod := newTestPod("default", "nonet", "ghcr.io/demo/app:v1", map[string]string{
		annotations.Egress: "none",
	})
	if err := p.CreatePod(ctx, noNetPod); err == nil {
		t.Fatal("expected virtax.dev/egress without network to fail")
	}

	// 2. Deny-all egress ("none") emits explicit ACTION_DENY 0.0.0.0/0 (never empty Rules{}!).
	denyPod := newTestPod("default", "isolated", "ghcr.io/demo/app:v1", map[string]string{
		annotations.Network: netObj.GetId(),
		annotations.Egress:  "none",
	})
	if err := p.CreatePod(ctx, denyPod); err != nil {
		t.Fatalf("CreatePod deny-all failed: %v", err)
	}
	gotDeny, _ := p.GetPod(ctx, "default", "isolated")
	mc, err := client.Machines.Get(ctx, &machinecontrolpb.GetRequest{Machine: gotDeny.Labels[LabelMachineID]})
	if err != nil {
		t.Fatal(err)
	}
	var netDev *machinepb.NetDevice
	for _, d := range mc.GetShape().GetDevices() {
		if n := d.GetNet(); n != nil {
			netDev = n
		}
	}
	if netDev == nil || netDev.GetNetwork() != netObj.GetId() {
		t.Fatalf("expected NetDevice on network %q, got %+v", netObj.GetId(), netDev)
	}
	rules := netDev.GetEgress().GetRules().GetRules()
	if len(rules) != 1 || rules[0].GetAction() != machinepb.Rule_ACTION_DENY || rules[0].GetTo() != "0.0.0.0/0" {
		t.Fatalf("expected single explicit ACTION_DENY 0.0.0.0/0, got %+v", rules)
	}

	// 3. Live UpdatePod egress update switches to allowlist + trailing catch-all deny.
	upd := denyPod.DeepCopy()
	upd.Annotations[annotations.Egress] = "10.0.0.0/8, 1.1.1.1"
	if err := p.UpdatePod(ctx, upd); err != nil {
		t.Fatalf("UpdatePod egress failed: %v", err)
	}
	mc, err = client.Machines.Get(ctx, &machinecontrolpb.GetRequest{Machine: gotDeny.Labels[LabelMachineID]})
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range mc.GetShape().GetDevices() {
		if n := d.GetNet(); n != nil {
			rules = n.GetEgress().GetRules().GetRules()
		}
	}
	if len(rules) != 3 ||
		rules[0].GetAction() != machinepb.Rule_ACTION_ALLOW || rules[0].GetTo() != "10.0.0.0/8" ||
		rules[1].GetAction() != machinepb.Rule_ACTION_ALLOW || rules[1].GetTo() != "1.1.1.1/32" ||
		rules[2].GetAction() != machinepb.Rule_ACTION_DENY || rules[2].GetTo() != "0.0.0.0/0" {
		t.Fatalf("unexpected allowlist+deny rules: %+v", rules)
	}

	// 4. Reject 32 non-default allow rules (33 with catch-all deny) and 33 rules.
	cidrs31 := make([]string, 31)
	for i := range cidrs31 {
		cidrs31[i] = fmt.Sprintf("10.1.%d.0/24", i)
	}
	if _, _, err := annotations.ParseEgress(strings.Join(cidrs31, ",")); err != nil {
		t.Fatalf("expected 31 allow CIDRs (+1 deny = 32) to pass, got: %v", err)
	}
	cidrs32 := append(append([]string(nil), cidrs31...), "10.2.0.0/24")
	if _, _, err := annotations.ParseEgress(strings.Join(cidrs32, ",")); err == nil {
		t.Fatal("expected 32 non-default allow CIDRs (33 with catch-all deny) to be rejected")
	}
	cidrs33 := append(append([]string(nil), cidrs32...), "10.3.0.0/24")
	if _, _, err := annotations.ParseEgress(strings.Join(cidrs33, ",")); err == nil {
		t.Fatal("expected 33 egress rules to be rejected")
	}
	// 5. Reject IPv6 CIDRs with clear message.
	if _, _, err := annotations.ParseEgress("2001:db8::/32"); err == nil || !strings.Contains(err.Error(), "IPv4") {
		t.Fatalf("expected IPv4-only error for IPv6 CIDR, got: %v", err)
	}
}
