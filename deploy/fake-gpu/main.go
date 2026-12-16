package main

// 一个「假」加速卡 device plugin：向 kubelet 注册 nvidia.com/gpu，
// 每节点上报 N 个健康设备。集群里没有真 GPU，但调度器会把这块资源当成
// 一等公民参与 predicates / gang / 配额计算。
//
// 为什么不用「patch Node.status」的土办法：kubelet 会周期性全量上报
// node status，patch 出来的容量会被覆盖回去，表现为资源数量漂移。
// device plugin 是 kubelet 认可的合法来源，数量稳定。

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	pluginapi "k8s.io/kubelet/pkg/apis/deviceplugin/v1beta1"
	podresourcesapi "k8s.io/kubelet/pkg/apis/podresources/v1"
)

type fakePlugin struct {
	resourceName string
	count        int
	socket       string
	stop         chan struct{}
}

func (p *fakePlugin) devices() []*pluginapi.Device {
	out := make([]*pluginapi.Device, 0, p.count)
	for i := 0; i < p.count; i++ {
		out = append(out, &pluginapi.Device{ID: fmt.Sprintf("fake-gpu-%02d", i), Health: pluginapi.Healthy})
	}
	return out
}

func (p *fakePlugin) GetDevicePluginOptions(context.Context, *pluginapi.Empty) (*pluginapi.DevicePluginOptions, error) {
	return &pluginapi.DevicePluginOptions{PreStartRequired: false}, nil
}

func (p *fakePlugin) ListAndWatch(_ *pluginapi.Empty, srv pluginapi.DevicePlugin_ListAndWatchServer) error {
	if err := srv.Send(&pluginapi.ListAndWatchResponse{Devices: p.devices()}); err != nil {
		return err
	}
	<-p.stop
	return nil
}

func (p *fakePlugin) Allocate(_ context.Context, req *pluginapi.AllocateRequest) (*pluginapi.AllocateResponse, error) {
	resp := &pluginapi.AllocateResponse{}
	for _, r := range req.ContainerRequests {
		cr := &pluginapi.ContainerAllocateResponse{
			Envs:        map[string]string{},
			Annotations: map[string]string{},
		}
		for i, d := range r.DevicesIDs {
			cr.Envs[fmt.Sprintf("FAKE_GPU_%d", i)] = d
		}
		cr.Annotations["fake-gpu/allocated"] = fmt.Sprintf("%d", len(r.DevicesIDs))
		resp.ContainerResponses = append(resp.ContainerResponses, cr)
	}
	return resp, nil
}

func (p *fakePlugin) GetPreferredAllocation(_ context.Context, req *pluginapi.PreferredAllocationRequest) (*pluginapi.PreferredAllocationResponse, error) {
	resp := &pluginapi.PreferredAllocationResponse{}
	all := p.devices()
	for _, r := range req.ContainerRequests {
		out := &pluginapi.ContainerPreferredAllocationResponse{}
		if int(r.AllocationSize) <= len(all) {
			for _, d := range all[:r.AllocationSize] {
				out.DeviceIDs = append(out.DeviceIDs, d.ID)
			}
		}
		resp.ContainerResponses = append(resp.ContainerResponses, out)
	}
	return resp, nil
}

func (p *fakePlugin) PreStartContainer(context.Context, *pluginapi.PreStartContainerRequest) (*pluginapi.PreStartContainerResponse, error) {
	return &pluginapi.PreStartContainerResponse{}, nil
}

func (p *fakePlugin) start() error {
	_ = os.Remove(p.socket)
	lis, err := net.Listen("unix", p.socket)
	if err != nil {
		return fmt.Errorf("listen %s: %w", p.socket, err)
	}
	srv := grpc.NewServer()
	pluginapi.RegisterDevicePluginServer(srv, p)
	go func() {
		if err := srv.Serve(lis); err != nil {
			log.Printf("grpc serve: %v", err)
		}
	}()
	// 等 socket 就绪再注册
	for i := 0; i < 50; i++ {
		if conn, err := net.DialTimeout("unix", p.socket, time.Second); err == nil {
			conn.Close()
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	return nil
}

func (p *fakePlugin) register() error {
	conn, err := grpc.NewClient("unix://"+pluginapi.KubeletSocket,
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	client := pluginapi.NewRegistrationClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err = client.Register(ctx, &pluginapi.RegisterRequest{
		Version:      pluginapi.Version,
		Endpoint:     filepath.Base(p.socket),
		ResourceName: p.resourceName,
	})
	return err
}

// watchAllocations 每 5s 读一次 kubelet 的 PodResources 账本，变化时才 patch 节点注解。
//
// 为什么不用 kubelet_internal_checkpoint 文件：那是内部格式，k8s 版本升级会变；
// PodResources 是 kubelet 对外承诺的 gRPC 接口（DCGM exporter 等监控组件都靠它），
// 字段稳定，而且返回的就是「这个 Pod 的这个容器拿到哪几个 deviceID」。
func watchAllocations(node, annKey, resource, sock string) {
	var last string
	for {
		alloc, err := listAllocations(sock, resource)
		if err != nil {
			log.Printf("pod-resources: %v", err)
		} else if body := encodeAlloc(alloc); body != last {
			if err := patchNodeAnnotation(node, annKey, body); err != nil {
				log.Printf("patch node %s annotation: %v", node, err)
			} else {
				last = body
				log.Printf("allocations -> node/%s %s=%s", node, annKey, body)
			}
		}
		time.Sleep(5 * time.Second)
	}
}

// listAllocations 返回 {"<ns>/<pod>": ["fake-gpu-03","fake-gpu-05"]}。
func listAllocations(sock, resource string) (map[string][]string, error) {
	conn, err := grpc.NewClient("unix://"+sock, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	resp, err := podresourcesapi.NewPodResourcesListerClient(conn).List(ctx, &podresourcesapi.ListPodResourcesRequest{})
	if err != nil {
		return nil, err
	}

	out := make(map[string][]string)
	for _, p := range resp.GetPodResources() {
		var ids []string
		for _, c := range p.GetContainers() {
			for _, d := range c.GetDevices() {
				if d.GetResourceName() != resource {
					continue
				}
				ids = append(ids, d.GetDeviceIds()...)
			}
		}
		if len(ids) == 0 {
			continue
		}
		sort.Strings(ids)
		out[p.GetNamespace()+"/"+p.GetName()] = ids
	}
	return out, nil
}

// encodeAlloc 输出稳定的 JSON（键排序），这样「没变化」能靠字符串比较判断，避免每 5s 空 patch 一次。
func encodeAlloc(alloc map[string][]string) string {
	keys := make([]string, 0, len(alloc))
	for k := range alloc {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteString("{")
	for i, k := range keys {
		if i > 0 {
			b.WriteString(",")
		}
		kb, _ := json.Marshal(k)
		vb, _ := json.Marshal(alloc[k])
		b.Write(kb)
		b.WriteString(":")
		b.Write(vb)
	}
	b.WriteString("}")
	return b.String()
}

// patchNodeAnnotation 用 merge patch 写节点注解。
// 不引 client-go：这里只要一个 PATCH，用 ServiceAccount token 直接打 apiserver 更轻，
// 少一层依赖也少一次「模块版本跟集群对不上」的风险。
func patchNodeAnnotation(node, key, value string) error {
	host, port := os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT")
	if host == "" || port == "" {
		return fmt.Errorf("不在集群内：KUBERNETES_SERVICE_HOST 为空")
	}
	token, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/token")
	if err != nil {
		return err
	}
	ca, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/ca.crt")
	if err != nil {
		return err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		return fmt.Errorf("serviceaccount ca 无法解析")
	}

	body, _ := json.Marshal(map[string]interface{}{
		"metadata": map[string]interface{}{
			"annotations": map[string]string{key: value},
		},
	})
	addr := fmt.Sprintf("https://%s/api/v1/nodes/%s", net.JoinHostPort(host, port), node)
	req, err := http.NewRequest(http.MethodPatch, addr, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/merge-patch+json")
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))

	client := &http.Client{
		Timeout:   10 * time.Second,
		Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool}},
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 400))
		return fmt.Errorf("patch node 返回 %s: %s", resp.Status, strings.TrimSpace(string(msg)))
	}
	return nil
}

// publishUnhealthy 把「本节点哪几张卡坏了」写到节点注解 gpu-pool.fake/unhealthy，
// 控制台据此把那一格标红。
//
// 注意这里**故意不改 ListAndWatch 报的健康态**：真把某张卡报成 Unhealthy，kubelet 会把它
// 从 allocatable 里摘掉，节点可用卡数从 8 变 7，卡位图当场少一格——演示要的是"8 格里哪一格坏"，
// 不是"节点少了一张卡"。所以健康信号走旁路注解，不影响容量。
func publishUnhealthy(node, annKey string, ids []string) {
	if node == "" {
		return
	}
	sort.Strings(ids)
	body := "[]"
	if len(ids) > 0 {
		b, err := json.Marshal(ids)
		if err != nil {
			log.Printf("marshal unhealthy: %v", err)
			return
		}
		body = string(b)
	}
	if err := patchNodeAnnotation(node, annKey, body); err != nil {
		log.Printf("patch node %s %s: %v", node, annKey, err)
		return
	}
	log.Printf("unhealthy -> node/%s %s=%s", node, annKey, body)
}

func main() {
	var (
		resource = flag.String("resource", "nvidia.com/gpu", "上报的扩展资源名")
		count    = flag.Int("count", 8, "每节点上报的卡数")
		dir      = flag.String("plugin-dir", pluginapi.DevicePluginPath, "kubelet device plugin 目录")
		watch    = flag.Bool("watch-alloc", true, "把 Pod → 设备 ID 的分配结果写回节点注解")
		annKey   = flag.String("alloc-annotation", "gpu-pool.fake/alloc", "承载分配结果的节点注解键")
		badKey   = flag.String("unhealthy-annotation", "gpu-pool.fake/unhealthy", "承载故障卡的节点注解键")
		badList  = flag.String("unhealthy", "", "本节点故障卡 deviceID，逗号分隔（如 fake-gpu-05）；留空则不动该注解")
		nodeName = flag.String("node-name", os.Getenv("NODE_NAME"), "本节点名（取不到注解就没法写）")
		podRes   = flag.String("pod-resources-socket", "/var/lib/kubelet/pod-resources/kubelet.sock", "kubelet PodResources socket")
	)
	flag.Parse()

	// 分配账本的旁观者：device plugin 协议的 Allocate() 里**没有 Pod 身份**，
	// plugin 拿到卡号却不知道给了谁；真正「哪个 Pod 拿到哪几个 deviceID」只记在
	// kubelet 自己那里，官方出口是 PodResources API。所以这里起一个只读循环，
	// 定期问 kubelet 要账本，再把结果 patch 到节点注解上，控制台据此画真实卡位。
	// 详见 docs/02（卡位语义）与 docs/03 模块 I。
	if *watch && *nodeName != "" {
		go watchAllocations(*nodeName, *annKey, *resource, *podRes)
	}
	// 故障卡也由这里发布：只有显式给了 --unhealthy 才写，留空就不碰这个注解，
	// 免得把运维手工 `kubectl annotate` 的结果每 5 秒覆盖成空。
	if *badList != "" && *nodeName != "" {
		ids := []string{}
		for _, s := range strings.Split(*badList, ",") {
			if s = strings.TrimSpace(s); s != "" {
				ids = append(ids, s)
			}
		}
		go publishUnhealthy(*nodeName, *badKey, ids)
	}

	p := &fakePlugin{
		resourceName: *resource,
		count:        *count,
		socket:       filepath.Join(*dir, "fake-gpu.sock"),
		stop:         make(chan struct{}),
	}

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	go func() { <-sig; close(p.stop); os.Exit(0) }()

	for {
		if err := p.start(); err != nil {
			log.Printf("start: %v, retry in 5s", err)
			time.Sleep(5 * time.Second)
			continue
		}
		if err := p.register(); err != nil {
			log.Printf("register: %v, retry in 5s", err)
			time.Sleep(5 * time.Second)
			continue
		}
		log.Printf("registered %s with %d devices per node", p.resourceName, p.count)
		<-p.stop
		return
	}
}
