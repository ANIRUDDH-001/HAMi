package scheduler

import (
	"context"
	"fmt"
	"io"
	"maps"
	"math/rand"
	"os"
	"slices"
	"strconv"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/klog/v2"
	extenderv1 "k8s.io/kube-scheduler/extender/v1"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/util"
	"github.com/Project-HAMi/HAMi/pkg/util/client"
)

const bMem, bGPUs = 8192, 4

type bUse struct{ mem, cores, slots int64 }

// bPeak is the most a pod uses of each card at one time, computed from its annotations only.
func bPeak(pod *corev1.Pod, raw device.PodDevices) map[string]bUse {
	peak, side, app := map[string]bUse{}, map[string]bUse{}, map[string]bUse{}
	add := func(m map[string]bUse, d device.ContainerDevice) {
		u := m[d.UUID]
		m[d.UUID] = bUse{u.mem + d.Usedmem, u.cores + d.Usedcores, u.slots + 1}
	}
	up := func(ms ...map[string]bUse) {
		sum := map[string]bUse{}
		for _, m := range ms {
			for k, v := range m {
				u := sum[k]
				sum[k] = bUse{u.mem + v.mem, u.cores + v.cores, u.slots + v.slots}
			}
		}
		for k, v := range sum {
			p := peak[k]
			peak[k] = bUse{max(p.mem, v.mem), max(p.cores, v.cores), max(p.slots, v.slots)}
		}
	}
	for _, single := range raw {
		for i, ctr := range single {
			ini := len(pod.Spec.InitContainers)
			switch {
			case i < ini && pod.Spec.InitContainers[i].RestartPolicy != nil:
				for _, d := range ctr {
					add(side, d)
				}
				up(side)
			case i < ini:
				one := map[string]bUse{}
				for _, d := range ctr {
					add(one, d)
				}
				up(side, one)
			default:
				for _, d := range ctr {
					add(app, d)
				}
			}
		}
	}
	up(side, app)
	return peak
}

func bPod(r *rand.Rand, n int) *corev1.Pod {
	ctr := func(name string) corev1.Container {
		l := corev1.ResourceList{}
		if g := r.Intn(4); g > 0 {
			l["hami.io/gpu"] = resource.MustParse(strconv.Itoa(g))
			switch r.Intn(3) {
			case 0:
				l["hami.io/gpumem"] = resource.MustParse(strconv.Itoa(1024 * (1 + r.Intn(8))))
			case 1:
				l["hami.io/gpumem-percentage"] = resource.MustParse(strconv.Itoa(10 * (1 + r.Intn(10))))
			}
			if r.Intn(2) == 0 {
				l["hami.io/gpucores"] = resource.MustParse(strconv.Itoa(10 * r.Intn(11)))
			}
		} else if r.Intn(3) == 0 {
			l["hami.io/gpu"] = resource.MustParse("0")
		}
		return corev1.Container{Name: name, Resources: corev1.ResourceRequirements{Limits: l}}
	}
	name := fmt.Sprintf("p%d", n)
	prio := int32(r.Intn(4))
	p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", UID: k8stypes.UID(name), Annotations: map[string]string{}}, Spec: corev1.PodSpec{Priority: &prio}}
	always := corev1.ContainerRestartPolicyAlways
	for i := range r.Intn(3) {
		c := ctr(fmt.Sprintf("i%d", i))
		if r.Intn(2) == 0 {
			c.RestartPolicy = &always
		}
		p.Spec.InitContainers = append(p.Spec.InitContainers, c)
	}
	for i := range 1 + r.Intn(2) {
		p.Spec.Containers = append(p.Spec.Containers, ctr(fmt.Sprintf("c%d", i)))
	}
	if r.Intn(3) == 0 {
		p.Annotations["nvidia.com/numa-bind"] = "true"
	}
	if pol := []string{"", "", "binpack", "spread", "mutex", "numa", "numa,binpack", "topology-aware"}[r.Intn(8)]; pol != "" {
		p.Annotations[util.GPUSchedulerPolicyAnnotationKey] = pol
	}
	if r.Intn(6) == 0 {
		p.Annotations["nvidia.com/nouse-gpuuuid"] = "n-gpu-" + strconv.Itoa(r.Intn(bGPUs))
	}
	return p
}

func bWants(p *corev1.Pod) bool { rq, _ := device.Resourcereqs(p); return hasDeviceRequest(rq) }

// bCanFit is a brute-force answer for a pod with one container.
func bCanFit(p *corev1.Pod, used map[string]bUse) bool {
	rq, _ := device.Resourcereqs(p)
	req := rq[0]["NVIDIA"]
	mem := req.Memreq
	if mem == 0 {
		mem = bMem * req.MemPercentagereq / 100
	}
	pol := p.Annotations[util.GPUSchedulerPolicyAnnotationKey]
	count := map[int]int64{}
	for j := range bGPUs {
		id := fmt.Sprintf("n-gpu-%d", j)
		u := used[id]
		if p.Annotations["nvidia.com/nouse-gpuuuid"] == id || u.slots >= 10 || bMem-u.mem < mem || 100-u.cores < req.Coresreq ||
			(req.Coresreq == 100 && u.slots > 0) || (u.cores == 100 && req.Coresreq == 0) || (pol == "mutex" && u.slots > 0) {
			continue
		}
		numa := 0
		if p.Annotations["nvidia.com/numa-bind"] == "true" {
			numa = j % 2
		}
		count[numa]++
	}
	return count[0] >= req.Nums || count[1] >= req.Nums
}

func TestBRandom(t *testing.T) {
	seeds := 300
	if v, err := strconv.Atoi(os.Getenv("B_SEEDS")); err == nil {
		seeds = v
	}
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
		if bad[kind] <= 3 {
			t.Errorf("%s seed %d: %s", kind, seed, fmt.Sprintf(f, a...))
		}
	}
	placed, refused, preempted := 0, 0, 0
	done, start := 0, time.Now()
	for seed := range seeds {
		if time.Since(start) > 90*time.Second {
			break
		}
		done++
		r := rand.New(rand.NewSource(int64(seed)))
		s := NewScheduler()
		s.kubeClient = fake.NewClientset()
		client.KubeClient = s.kubeClient
		node := testNodeInfo("n", bGPUs)
		s.nodeManager.addNode("n", node)
		withBudgets(t, s)
		live := map[string]*corev1.Pod{}
		used := func(skip map[string]bool) map[string]bUse {
			sum := map[string]bUse{}
			for name, p := range live {
				if skip[name] {
					continue
				}
				raw, err := device.DecodePodDevices(device.SupportDevices, p.Annotations)
				if err != nil {
					report("decode", seed, "%s: %v", name, err)
				}
				for k, v := range bPeak(p, raw) {
					u := sum[k]
					sum[k] = bUse{u.mem + v.mem, u.cores + v.cores, u.slots + v.slots}
				}
			}
			return sum
		}
		names := []string{"n"}
		bind := func(p *corev1.Pod) {
			got, _ := s.kubeClient.CoreV1().Pods("default").Get(context.Background(), p.Name, metav1.GetOptions{})
			got = got.DeepCopy()
			got.Spec.NodeName = "n"
			live[p.Name] = got
			s.onUpdatePod(p, got)
		}
		for i := range 14 {
			if len(live) > 0 && r.Intn(5) == 0 {
				alive := slices.Sorted(maps.Keys(live))
				name := alive[r.Intn(len(alive))]
				s.onDelPod(live[name])
				delete(live, name)
			}
			p := bPod(r, i)
			if !bWants(p) {
				continue
			}
			seedPods(t, s, p)
			before := used(nil)
			res, err := s.Filter(extenderv1.ExtenderArgs{Pod: p, NodeNames: &names})
			if err != nil {
				report("error", seed, "%v", err)
				continue
			}
			ok := res.NodeNames != nil && len(*res.NodeNames) == 1
			if len(p.Spec.InitContainers) == 0 && len(p.Spec.Containers) == 1 && ok != bCanFit(p, before) {
				report("fit", seed, "Filter=%v, brute force=%v, req=%v annos=%v used=%v why=%v", ok, !ok, p.Spec.Containers[0].Resources.Limits, p.Annotations, before, res.FailedNodes)
			}
			if !ok {
				refused++
				pre, err := s.Preempt(extenderv1.ExtenderPreemptionArgs{Pod: p, NodeNameToMetaVictims: map[string]*extenderv1.MetaVictims{"n": {}}})
				if err != nil {
					report("preempt-error", seed, "%v", err)
					continue
				}
				v := pre.NodeNameToMetaVictims["n"]
				if v == nil || len(v.Pods) == 0 {
					continue
				}
				preempted++
				for _, m := range v.Pods {
					s.onDelPod(live[m.UID])
					delete(live, m.UID)
				}
				res, err = s.Filter(extenderv1.ExtenderArgs{Pod: p, NodeNames: &names})
				if err != nil || res.NodeNames == nil || len(*res.NodeNames) != 1 {
					report("preempt-no-fit", seed, "%s after %d victims: %v %v", p.Name, len(v.Pods), err, res)
					continue
				}
			}
			placed++
			bind(p)
			for id, u := range used(nil) {
				if u.mem > bMem || u.cores > 100 || u.slots > 10 {
					report("overcommit", seed, "after %s card %s holds %+v", p.Name, id, u)
				}
			}
			raw, _ := device.DecodePodDevices(device.SupportDevices, live[p.Name].Annotations)
			rq, _ := device.Resourcereqs(p)
			for c, ctr := range raw["NVIDIA"][:len(rq)] {
				if int64(len(ctr)) != rq[c]["NVIDIA"].Nums {
					report("count", seed, "%s container %d got %d cards, asked %d", p.Name, c, len(ctr), rq[c]["NVIDIA"].Nums)
				}
				seen, numa := map[string]bool{}, map[byte]bool{}
				for _, d := range ctr {
					if seen[d.UUID] {
						report("twice", seed, "%s container %d has card %s twice", p.Name, c, d.UUID)
					}
					seen[d.UUID] = true
					numa[(d.UUID[len(d.UUID)-1]-'0')%2] = true
				}
				if p.Annotations["nvidia.com/numa-bind"] == "true" && len(numa) > 1 {
					report("numa", seed, "%s container %d spans NUMA nodes: %v", p.Name, c, ctr)
				}
			}
			// The scheduler's own books must agree, also in a scheduler that starts now.
			fresh := NewScheduler()
			fresh.nodeManager.addNode("n", node)
			for _, q := range live {
				fresh.onAddPod(q)
			}
			want := used(nil)
			for what, sch := range map[string]*Scheduler{"running": s, "restarted": fresh} {
				usage, _, _, err := sch.getNodesUsage(&names, nil)
				if err != nil {
					report("usage-error", seed, "%v", err)
					continue
				}
				for _, dl := range (*usage)["n"].Devices.DeviceLists {
					d, w := dl.Device, want[dl.Device.ID]
					if d.Usedmem != w.mem || d.Usedcores != w.cores || d.Used != w.slots {
						report("books-"+what, seed, "after %s card %s: scheduler %d/%d/%d, annotations %+v", p.Name, d.ID, d.Usedmem, d.Usedcores, d.Used, w)
					}
				}
			}
		}
	}
	t.Logf("rounds %d, placed %d, refused %d, preempted %d, problems %v", done, placed, refused, preempted, bad)
}
