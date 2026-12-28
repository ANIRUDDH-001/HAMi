package scheduler

import (
	"context"
	"fmt"
	"io"
	"maps"
	"math/rand"
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/klog/v2"
	extenderv1 "k8s.io/kube-scheduler/extender/v1"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/util/client"
)

// bLimits says which quotas count a pod: kind 0 all, 1 class high, 2 terminating, 3 not terminating.
func bMatches(kind int, p *corev1.Pod) bool {
	switch kind {
	case 1:
		return p.Spec.PriorityClassName == "high"
	case 2:
		return p.Spec.ActiveDeadlineSeconds != nil
	case 3:
		return p.Spec.ActiveDeadlineSeconds == nil
	}
	return true
}

func bQuota(r *rand.Rand, name, ns string, kind int) *corev1.ResourceQuota {
	q := &corev1.ResourceQuota{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}, Spec: corev1.ResourceQuotaSpec{Hard: corev1.ResourceList{}}}
	pre := []corev1.ResourceName{"limits.", "requests."}[r.Intn(2)]
	if r.Intn(4) > 0 {
		q.Spec.Hard[pre+"hami.io/gpumem"] = *resource.NewQuantity(int64(r.Intn(10))*4096, resource.DecimalSI)
	}
	if r.Intn(2) == 0 {
		q.Spec.Hard[pre+"hami.io/gpucores"] = *resource.NewQuantity(int64(r.Intn(8))*50, resource.DecimalSI)
	}
	switch kind {
	case 1:
		q.Spec.ScopeSelector = &corev1.ScopeSelector{MatchExpressions: []corev1.ScopedResourceSelectorRequirement{{ScopeName: corev1.ResourceQuotaScopePriorityClass, Operator: corev1.ScopeSelectorOpIn, Values: []string{"high"}}}}
	case 2:
		q.Spec.Scopes = []corev1.ResourceQuotaScope{corev1.ResourceQuotaScopeTerminating}
	case 3:
		q.Spec.Scopes = []corev1.ResourceQuotaScope{corev1.ResourceQuotaScopeNotTerminating}
	}
	return q
}

type bHeld struct {
	kind int
	q    *corev1.ResourceQuota
}

func TestBQuota(t *testing.T) {
	if err := initTestDevices(t, defaultTestDeviceConfig()); err != nil {
		t.Fatal(err)
	}
	klog.LogToStderr(false)
	klog.SetOutput(io.Discard)
	old := client.KubeClient
	defer func() { client.KubeClient = old }()
	bad := map[string]int{}
	report := func(kind string, seed int, f string, a ...any) {
		bad[kind]++
		if bad[kind] <= 4 {
			t.Errorf("%s seed %d: %s", kind, seed, fmt.Sprintf(f, a...))
		}
	}
	names := []string{"n", "m"}
	stat := map[string]int{}
	start := time.Now()
	for seed := 0; time.Since(start) < 90*time.Second; seed++ {
		stat["rounds"]++
		r := rand.New(rand.NewSource(int64(seed)))
		resetQuotaManager(t)
		s := NewScheduler()
		s.kubeClient = fake.NewClientset()
		client.KubeClient = s.kubeClient
		for _, n := range names {
			s.nodeManager.addNode(n, testNodeInfo(n, bGPUs))
		}
		withBudgets(t, s)
		live := map[string]*corev1.Pod{}
		quotas := map[string]bHeld{}
		// cards is the usage per card of the pods in live that skip lets through.
		cards := func(count func(*corev1.Pod) bool) map[string]bUse {
			sum := map[string]bUse{}
			for _, p := range live {
				if !count(p) {
					continue
				}
				raw, err := device.DecodePodDevices(device.SupportDevices, p.Annotations)
				if err != nil {
					report("decode", seed, "%v", err)
				}
				for k, v := range bPeak(p, raw) {
					u := sum[k]
					sum[k] = bUse{u.mem + v.mem, u.cores + v.cores, u.slots + v.slots}
				}
			}
			return sum
		}
		total := func(m map[string]bUse) (mem, cores int64) {
			for _, u := range m {
				mem, cores = mem+u.mem, cores+u.cores
			}
			return
		}
		all := func(*corev1.Pod) bool { return true }
		quotaLeft := func(p *corev1.Pod) (why string) {
			rq, _ := device.Resourcereqs(p)
			req := rq[0]["NVIDIA"]
			mem := req.Memreq
			if mem == 0 {
				mem = bMem * req.MemPercentagereq / 100
			}
			mem, cores := mem*req.Nums, req.Coresreq*req.Nums
			for _, name := range slices.Sorted(maps.Keys(quotas)) {
				h := quotas[name]
				if h.q.Namespace != p.Namespace || !bMatches(h.kind, p) {
					continue
				}
				um, uc := total(cards(func(o *corev1.Pod) bool { return o.Namespace == p.Namespace && bMatches(h.kind, o) }))
				for key, v := range h.q.Spec.Hard {
					limit := v.Value()
					if key == "limits.hami.io/gpumem" || key == "requests.hami.io/gpumem" {
						if um+mem > limit {
							why += fmt.Sprintf("%s mem %d+%d>%d ", name, um, mem, limit)
						}
					} else if cores > 0 && uc+cores > limit {
						why += fmt.Sprintf("%s cores %d+%d>%d ", name, uc, cores, limit)
					}
				}
			}
			return why
		}
		for i := range 24 {
			switch x := r.Intn(10); {
			case x == 0:
				kind := r.Intn(4)
				name := fmt.Sprintf("q%d", r.Intn(3))
				if h, ok := quotas[name]; ok {
					if r.Intn(2) == 0 {
						s.quotaManager.DelQuota(h.q)
						delete(quotas, name)
						continue
					}
					next := bQuota(r, name, h.q.Namespace, h.kind)
					s.quotaManager.UpdateQuota(h.q, next)
					quotas[name] = bHeld{h.kind, next}
					continue
				}
				q := bQuota(r, name, []string{"a", "b"}[r.Intn(2)], kind)
				s.quotaManager.AddQuota(q)
				quotas[name] = bHeld{kind, q}
				continue
			case x == 1 && len(live) > 0:
				alive := slices.Sorted(maps.Keys(live))
				name := alive[r.Intn(len(alive))]
				p := live[name]
				if r.Intn(2) == 0 {
					done := p.DeepCopy()
					done.Status.Phase = corev1.PodSucceeded
					done.Annotations = nil
					s.onUpdatePod(p, done)
				}
				s.onDelPod(p)
				delete(live, name)
				continue
			case x == 2 && len(live) > 0:
				// A running pod gets a deadline.
				alive := slices.Sorted(maps.Keys(live))
				name := alive[r.Intn(len(alive))]
				p := live[name].DeepCopy()
				sec := int64(60)
				p.Spec.ActiveDeadlineSeconds = &sec
				s.onUpdatePod(live[name], p)
				live[name] = p
				continue
			}
			p := bPod(r, i)
			p.Namespace = []string{"a", "b"}[r.Intn(2)]
			if r.Intn(2) == 0 {
				p.Spec.PriorityClassName = "high"
			}
			if r.Intn(2) == 0 {
				sec := int64(60)
				p.Spec.ActiveDeadlineSeconds = &sec
			}
			if r.Intn(2) == 0 {
				p.Spec.InitContainers, p.Spec.Containers = nil, p.Spec.Containers[:1]
			}
			if !bWants(p) {
				continue
			}
			seedPods(t, s, p)
			res, err := s.Filter(extenderv1.ExtenderArgs{Pod: p, NodeNames: &names})
			if err != nil {
				report("error", seed, "%v", err)
				continue
			}
			ok := res.NodeNames != nil && len(*res.NodeNames) == 1
			if len(p.Spec.InitContainers) == 0 && len(p.Spec.Containers) == 1 {
				room := false
				for _, n := range names {
					onNode := map[string]bUse{}
					for id, u := range cards(all) {
						if id[:1] == n {
							onNode["n"+id[1:]] = u
						}
					}
					q := p
					if n == "m" {
						q = p.DeepCopy()
						delete(q.Annotations, "nvidia.com/nouse-gpuuuid")
					}
					room = room || bCanFit(q, onNode)
				}
				why := quotaLeft(p)
				if ok != (room && why == "") {
					report("fit", seed, "Filter=%v room=%v quota=%q pod=%v %v %v failed=%v", ok, room, why, p.Spec.Containers[0].Resources.Limits, p.Annotations, p.Spec.PriorityClassName, res.FailedNodes)
				}
				if why != "" {
					stat["over quota"]++
				}
			}
			if !ok {
				stat["refused"]++
				pre, err := s.Preempt(extenderv1.ExtenderPreemptionArgs{Pod: p, NodeNameToMetaVictims: map[string]*extenderv1.MetaVictims{"n": {}, "m": {}}})
				if err != nil {
					report("preempt-error", seed, "%v", err)
					continue
				}
				for _, n := range names {
					v := pre.NodeNameToMetaVictims[n]
					if v == nil || len(v.Pods) == 0 {
						continue
					}
					stat["preempted"]++
					for _, m := range v.Pods {
						s.onDelPod(live[m.UID])
						delete(live, m.UID)
					}
					res, err = s.Filter(extenderv1.ExtenderArgs{Pod: p, NodeNames: &[]string{n}})
					ok = err == nil && res.NodeNames != nil && len(*res.NodeNames) == 1
					if !ok {
						report("preempt-no-fit", seed, "%s after %d victims: %v %v", p.Name, len(v.Pods), err, res)
					}
					break
				}
				if !ok {
					continue
				}
			}
			got, _ := s.kubeClient.CoreV1().Pods(p.Namespace).Get(context.Background(), p.Name, metav1.GetOptions{})
			got = got.DeepCopy()
			if r.Intn(5) == 0 {
				// The cycle fails after Filter, and later updates still show the old allocation.
				stat["cycle failed"]++
				s.onUpdatePod(p, got)
				failed := got.DeepCopy()
				failed.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: "Unschedulable", Message: fmt.Sprint(i)}}
				s.onUpdatePod(got, failed)
				label := failed.DeepCopy()
				label.Labels = map[string]string{"x": "y"}
				s.onUpdatePod(failed, label)
			} else {
				stat["placed"]++
				got.Spec.NodeName = (*res.NodeNames)[0]
				live[p.Name] = got
				s.onUpdatePod(p, got)
			}
			// Books.
			used := cards(all)
			usage, _, _, err := s.getNodesUsage(&names, nil)
			if err != nil {
				report("usage-error", seed, "%v", err)
				continue
			}
			for _, n := range names {
				for _, dl := range (*usage)[n].Devices.DeviceLists {
					d, w := dl.Device, used[dl.Device.ID]
					if d.Usedmem != w.mem || d.Usedcores != w.cores || d.Used != w.slots {
						report("books", seed, "after %s card %s: scheduler %d/%d/%d, annotations %+v", p.Name, d.ID, d.Usedmem, d.Usedcores, d.Used, w)
					}
				}
			}
			for _, ns := range []string{"a", "b"} {
				um, uc := total(cards(func(o *corev1.Pod) bool { return o.Namespace == ns }))
				var gm, gc int64
				if dq := s.quotaManager.GetResourceQuota()[ns]; dq != nil {
					if q := (*dq)["hami.io/gpumem"]; q != nil {
						gm = q.Used
					}
					if q := (*dq)["hami.io/gpucores"]; q != nil {
						gc = q.Used
					}
				}
				if gm != um || gc != uc {
					report("quota-books", seed, "after %s ns %s: scheduler %d/%d, annotations %d/%d", p.Name, ns, gm, gc, um, uc)
				}
			}
		}
	}
	t.Logf("%v, problems %v", stat, bad)
}
