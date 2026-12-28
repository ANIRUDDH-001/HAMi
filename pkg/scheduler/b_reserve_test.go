package scheduler

import (
	"context"
	"fmt"
	"io"
	"maps"
	"math/rand"
	"slices"
	"strconv"
	"testing"
	"time"

	"gotest.tools/v3/assert"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"
	dynfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	listerscorev1 "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
	extenderv1 "k8s.io/kube-scheduler/extender/v1"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/util/client"
)

// The suspect: two pods with 50 cores each fill the card next to a reservation without cores.
func TestBReserveCores(t *testing.T) {
	owner := asking("owner", 0, 4000)
	cores := func(name string) *corev1.Pod {
		p := asking(name, 0, 1000)
		p.Spec.Containers[0].Resources.Limits["hami.io/gpucores"] = *resource.NewQuantity(50, resource.DecimalSI)
		return p
	}
	a, b := cores("a"), cores("b")
	s := nominationScheduler(t, owner, a, b)
	sync := withReservations(t, s, reserving("r", "owner", 4000))
	phase, message := sync("r")
	assert.Equal(t, phase, reservationHeld, message)
	t.Logf("a placed: %v", filterOn(t, s, a, moveNodeX))
	t.Logf("b placed: %v", filterOn(t, s, b, moveNodeX))
	phase, message = sync("r")
	t.Logf("reservation: %s %q", phase, message)
	t.Logf("owner placed: %v", filterOn(t, s, owner, moveNodeX))
}

func TestBReserve(t *testing.T) {
	if err := initTestDevices(t, defaultTestDeviceConfig()); err != nil {
		t.Fatal(err)
	}
	enableReservations(t)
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
	stat := map[string]int{}
	names := []string{"n"}
	start := time.Now()
	for seed := 0; time.Since(start) < 90*time.Second; seed++ {
		stat["rounds"]++
		r := rand.New(rand.NewSource(int64(seed)))
		resetQuotaManager(t)
		s := NewScheduler()
		s.kubeClient = fake.NewClientset()
		client.KubeClient = s.kubeClient
		s.nodeManager.addNode("n", testNodeInfo("n", bGPUs))
		withBudgets(t, s)
		pods := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
		s.podLister = listerscorev1.NewPodLister(pods)
		held := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
		s.reservationLister = cache.NewGenericLister(held, gpuReservations.GroupResource())
		s.dynamicClient = dynfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{gpuReservations: "GPUReservationList"})
		s.synced.Store(true)
		live := map[string]*corev1.Pod{}
		all := map[string]*gpuReservation{}
		phases := map[string]string{}
		sync := func() {
			s.syncReservations()
			list, err := s.dynamicClient.Resource(gpuReservations).List(context.Background(), metav1.ListOptions{})
			if err != nil {
				t.Fatal(err)
			}
			for i := range list.Items {
				_ = held.Update(&list.Items[i])
				phases[list.Items[i].GetName()], _, _ = unstructured.NestedString(list.Items[i].Object, "status", "phase")
			}
		}
		// load is what the live pods use and what the reservations hold from task.
		load := func(task string) map[string]bUse {
			sum := map[string]bUse{}
			peaks := map[string]map[string]bUse{}
			for name, p := range live {
				raw, _ := device.DecodePodDevices(device.SupportDevices, p.Annotations)
				peaks[name] = bPeak(p, raw)
				for k, v := range peaks[name] {
					u := sum[k]
					sum[k] = bUse{u.mem + v.mem, u.cores + v.cores, u.slots + v.slots}
				}
			}
			for name, res := range all {
				owner := string(res.Spec.PodUID)
				if phases[name] == reservationReleased || owner == task || live[owner] != nil {
					continue
				}
				for _, d := range res.Spec.Devices {
					var m, c int64
					for _, v := range res.Spec.TakesOver {
						m, c = m+peaks[string(v)][d.UUID].mem, c+peaks[string(v)][d.UUID].cores
					}
					u := sum[d.UUID]
					sum[d.UUID] = bUse{u.mem + max(d.MemoryMiB-m, 0), u.cores + max(max(d.Cores, 1)-c, 0), u.slots + 1}
				}
			}
			return sum
		}
		taken := map[string]bool{}
		for i := range 20 {
			if x := r.Intn(6); x == 0 && len(live) > 0 {
				alive := slices.Sorted(maps.Keys(live))
				name := alive[r.Intn(len(alive))]
				_ = pods.Delete(live[name])
				s.onDelPod(live[name])
				delete(live, name)
				sync()
				continue
			} else if x <= 2 {
				// Reserve for the pod "o<i>", which asks for exactly this.
				name := fmt.Sprintf("r%d", i)
				res := &gpuReservation{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", UID: k8stypes.UID(name), CreationTimestamp: metav1.Now()},
					Spec: gpuReservationSpec{NodeName: "n", PodUID: k8stypes.UID(fmt.Sprintf("o%d", i)), TTLSeconds: 3600}}
				mem, cores := int64(1024*(1+r.Intn(8))), int64(0)
				if r.Intn(2) == 0 {
					cores = int64(50 * r.Intn(3))
				}
				for _, j := range r.Perm(bGPUs)[:1+r.Intn(2)] {
					res.Spec.Devices = append(res.Spec.Devices, reservedDevice{UUID: "n-gpu-" + strconv.Itoa(j), MemoryMiB: mem, Cores: cores})
				}
				for _, v := range slices.Sorted(maps.Keys(live)) {
					if !taken[v] && r.Intn(3) == 0 {
						taken[v] = true
						res.Spec.TakesOver = append(res.Spec.TakesOver, k8stypes.UID(v))
					}
				}
				content, _ := runtime.DefaultUnstructuredConverter.ToUnstructured(res)
				obj := &unstructured.Unstructured{Object: content}
				obj.SetAPIVersion("hami.io/v1alpha1")
				obj.SetKind("GPUReservation")
				if _, err := s.dynamicClient.Resource(gpuReservations).Namespace("default").Create(context.Background(), obj, metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
				_ = held.Add(obj)
				all[name] = res
				sync()
				stat[phases[name]]++
				continue
			}
			var mine *gpuReservation
			p := bPod(r, i)
			p.Spec.InitContainers, p.Spec.Containers = nil, p.Spec.Containers[:1]
			if r.Intn(2) == 0 {
				for _, name := range slices.Sorted(maps.Keys(all)) {
					if phases[name] == reservationHeld && live[string(all[name].Spec.PodUID)] == nil {
						mine = all[name]
						break
					}
				}
			}
			if _, ok := p.Spec.Containers[0].Resources.Limits["hami.io/gpucores"]; ok {
				p.Spec.Containers[0].Resources.Limits["hami.io/gpucores"] = *resource.NewQuantity(int64(50*r.Intn(3)), resource.DecimalSI)
			}
			if mine != nil {
				p.Name, p.UID, p.Annotations = string(mine.Spec.PodUID), mine.Spec.PodUID, map[string]string{}
				d := mine.Spec.Devices[0]
				p.Spec.Containers[0].Resources.Limits = corev1.ResourceList{
					"hami.io/gpu":      *resource.NewQuantity(int64(len(mine.Spec.Devices)), resource.DecimalSI),
					"hami.io/gpumem":   *resource.NewQuantity(d.MemoryMiB, resource.DecimalSI),
					"hami.io/gpucores": *resource.NewQuantity(d.Cores, resource.DecimalSI),
				}
			}
			if !bWants(p) {
				continue
			}
			if _, err := s.kubeClient.CoreV1().Pods("default").Get(context.Background(), p.Name, metav1.GetOptions{}); err != nil {
				seedPods(t, s, p)
			}
			before := load(string(p.UID))
			res, err := s.Filter(extenderv1.ExtenderArgs{Pod: p, NodeNames: &names})
			if err != nil {
				report("error", seed, "%v", err)
				continue
			}
			ok := res.NodeNames != nil && len(*res.NodeNames) == 1
			if ok != bCanFit(p, before) {
				report("fit", seed, "%s Filter=%v, limits=%v annos=%v load=%v why=%v", p.Name, ok, p.Spec.Containers[0].Resources.Limits, p.Annotations, before, res.FailedNodes)
			}
			if mine != nil {
				gone := !slices.ContainsFunc(mine.Spec.TakesOver, func(v k8stypes.UID) bool { return live[string(v)] != nil })
				stat["owners"]++
				if gone && !ok {
					report("promise", seed, "%s is refused with its reservation %+v held, load=%v why=%v", p.Name, mine.Spec, before, res.FailedNodes)
				}
			}
			if !ok {
				stat["refused"]++
				pre, err := s.Preempt(extenderv1.ExtenderPreemptionArgs{Pod: p, NodeNameToMetaVictims: map[string]*extenderv1.MetaVictims{"n": {}}})
				if err != nil {
					report("preempt-error", seed, "%v", err)
					continue
				}
				v := pre.NodeNameToMetaVictims["n"]
				if v == nil || len(v.Pods) == 0 {
					continue
				}
				stat["preempted"]++
				for _, m := range v.Pods {
					_ = pods.Delete(live[m.UID])
					s.onDelPod(live[m.UID])
					delete(live, m.UID)
				}
				res, err = s.Filter(extenderv1.ExtenderArgs{Pod: p, NodeNames: &names})
				if err != nil || res.NodeNames == nil || len(*res.NodeNames) != 1 {
					report("preempt-no-fit", seed, "%s after %d victims: %v %v", p.Name, len(v.Pods), err, res)
					continue
				}
			}
			stat["placed"]++
			got, _ := s.kubeClient.CoreV1().Pods("default").Get(context.Background(), p.Name, metav1.GetOptions{})
			got = got.DeepCopy()
			got.Spec.NodeName = "n"
			live[p.Name] = got
			_ = pods.Add(got)
			s.onUpdatePod(p, got)
			sync()
			for id, u := range load("") {
				if u.mem > bMem || u.cores > 100 || u.slots > 10 {
					report("overcommit", seed, "after %s card %s holds %+v", p.Name, id, u)
				}
			}
		}
	}
	t.Logf("%v, problems %v", stat, bad)
}

// The same for the devices held for a nominated pod without cores.
func TestBNominatedCores(t *testing.T) {
	high := asking("high", 10, 4000)
	mk := func(name string) *corev1.Pod {
		p := asking(name, 10, 1000)
		p.Spec.Containers[0].Resources.Limits["hami.io/gpucores"] = *resource.NewQuantity(50, resource.DecimalSI)
		return p
	}
	a, b := mk("a"), mk("b")
	s := nominationScheduler(t, high, a, b)
	low := holding(trackedOn(moveNodeX, "low", 1), 8000)
	track(t, s, low)
	preemptOn(t, s, high, moveNodeX, "low")
	s.podManager.DelPod(low.Pod)
	high.Status.NominatedNodeName = moveNodeX
	t.Logf("a placed: %v", filterOn(t, s, a, moveNodeX))
	t.Logf("b placed: %v", filterOn(t, s, b, moveNodeX))
	t.Logf("nominated pod placed: %v", filterOn(t, s, high, moveNodeX))
}
