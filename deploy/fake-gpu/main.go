package main

// 一个「假」加速卡 device plugin：向 kubelet 注册 nvidia.com/gpu，
// 每节点上报 N 个健康设备。集群里没有真 GPU，但调度器会把这块资源当成
// 一等公民参与 predicates / gang / 配额计算。
//
// 为什么不用「patch Node.status」的土办法：kubelet 会周期性全量上报
// node status，patch 出来的容量会被覆盖回去，表现为资源数量漂移。
// device plugin 是 kubelet 认可的合法来源，数量稳定。

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	pluginapi "k8s.io/kubelet/pkg/apis/deviceplugin/v1beta1"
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

func main() {
	var (
		resource = flag.String("resource", "nvidia.com/gpu", "上报的扩展资源名")
		count    = flag.Int("count", 8, "每节点上报的卡数")
		dir      = flag.String("plugin-dir", pluginapi.DevicePluginPath, "kubelet device plugin 目录")
	)
	flag.Parse()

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