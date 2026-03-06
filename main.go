package main

import (
    "context"
    "fmt"
    "log"
    "net"
    "os"
    "github.com/container-storage-interface/spec/lib/go/csi"
    "google.golang.org/grpc"
)

const (
    PluginName    = "csi-hello-world"
    PluginVersion = "1.0.0"
)

// HelloWorldDriver реализует CSI интерфейсы
type HelloWorldDriver struct {
    csi.UnimplementedIdentityServer
    csi.UnimplementedControllerServer
    csi.UnimplementedNodeServer
    nodeID string
}

// NewHelloWorldDriver создает новый экземпляр драйвера
func NewHelloWorldDriver(nodeID string) *HelloWorldDriver {
    return &HelloWorldDriver{
        nodeID: nodeID,
    }
}

// ============= Identity Service =============
func (d *HelloWorldDriver) GetPluginInfo(ctx context.Context, req *csi.GetPluginInfoRequest) (*csi.GetPluginInfoResponse, error) {
    log.Printf("GetPluginInfo called")
    return &csi.GetPluginInfoResponse{
        Name:          PluginName,
        VendorVersion: PluginVersion,
    }, nil
}

func (d *HelloWorldDriver) GetPluginCapabilities(ctx context.Context, req *csi.GetPluginCapabilitiesRequest) (*csi.GetPluginCapabilitiesResponse, error) {
    log.Printf("GetPluginCapabilities called")
    return &csi.GetPluginCapabilitiesResponse{
        Capabilities: []*csi.PluginCapability{
            {
                Type: &csi.PluginCapability_Service_{
                    Service: &csi.PluginCapability_Service{
                        Type: csi.PluginCapability_Service_CONTROLLER_SERVICE,
                    },
                },
            },
        },
    }, nil
}

func (d *HelloWorldDriver) Probe(ctx context.Context, req *csi.ProbeRequest) (*csi.ProbeResponse, error) {
    log.Printf("Probe called")
    return &csi.ProbeResponse{}, nil
}

// ============= Controller Service =============
func (d *HelloWorldDriver) CreateVolume(ctx context.Context, req *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, error) {
    log.Printf("CreateVolume called with name: %s, size: %d", req.Name, req.CapacityRange.RequiredBytes)

    return &csi.CreateVolumeResponse{
        Volume: &csi.Volume{
            VolumeId:      req.Name,
            CapacityBytes: req.CapacityRange.RequiredBytes,
            VolumeContext: req.GetParameters(),
        },
    }, nil
}

func (d *HelloWorldDriver) DeleteVolume(ctx context.Context, req *csi.DeleteVolumeRequest) (*csi.DeleteVolumeResponse, error) {
    log.Printf("DeleteVolume called for volume: %s", req.VolumeId)
    return &csi.DeleteVolumeResponse{}, nil
}

func (d *HelloWorldDriver) ControllerGetCapabilities(ctx context.Context, req *csi.ControllerGetCapabilitiesRequest) (*csi.ControllerGetCapabilitiesResponse, error) {
    log.Printf("ControllerGetCapabilities called")
    return &csi.ControllerGetCapabilitiesResponse{
        Capabilities: []*csi.ControllerServiceCapability{
            {
                Type: &csi.ControllerServiceCapability_Rpc{
                    Rpc: &csi.ControllerServiceCapability_RPC{
                        Type: csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME,
                    },
                },
            },
        },
    }, nil
}

func (d *HelloWorldDriver) ValidateVolumeCapabilities(ctx context.Context, req *csi.ValidateVolumeCapabilitiesRequest) (*csi.ValidateVolumeCapabilitiesResponse, error) {
    log.Printf("ValidateVolumeCapabilities called for volume: %s", req.VolumeId)
    return &csi.ValidateVolumeCapabilitiesResponse{
        Confirmed: &csi.ValidateVolumeCapabilitiesResponse_Confirmed{
            VolumeCapabilities: req.VolumeCapabilities,
        },
    }, nil
}

// ============= Node Service =============
func (d *HelloWorldDriver) NodeStageVolume(ctx context.Context, req *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error) {
    log.Printf("NodeStageVolume called for volume: %s", req.VolumeId)
    return &csi.NodeStageVolumeResponse{}, nil
}

func (d *HelloWorldDriver) NodeUnstageVolume(ctx context.Context, req *csi.NodeUnstageVolumeRequest) (*csi.NodeUnstageVolumeResponse, error) {
    log.Printf("NodeUnstageVolume called for volume: %s", req.VolumeId)
    return &csi.NodeUnstageVolumeResponse{}, nil
}

func (d *HelloWorldDriver) NodePublishVolume(ctx context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
    log.Printf("NodePublishVolume called for volume: %s at path: %s", req.VolumeId, req.TargetPath)

    // Создаем "приветственный" файл в смонтированной директории
    helloPath := req.TargetPath + "/hello.txt"
    err := os.WriteFile(helloPath, []byte("Hello from CSI driver!\n"), 0644)
    if err != nil {
        return nil, fmt.Errorf("failed to write hello file: %v", err)
    }

    return &csi.NodePublishVolumeResponse{}, nil
}

func (d *HelloWorldDriver) NodeUnpublishVolume(ctx context.Context, req *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error) {
    log.Printf("NodeUnpublishVolume called for volume: %s", req.VolumeId)
    return &csi.NodeUnpublishVolumeResponse{}, nil
}

func (d *HelloWorldDriver) NodeGetInfo(ctx context.Context, req *csi.NodeGetInfoRequest) (*csi.NodeGetInfoResponse, error) {
    log.Printf("NodeGetInfo called")
    return &csi.NodeGetInfoResponse{
        NodeId: d.nodeID,
    }, nil
}

func (d *HelloWorldDriver) NodeGetCapabilities(ctx context.Context, req *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
    log.Printf("NodeGetCapabilities called")
    return &csi.NodeGetCapabilitiesResponse{
        Capabilities: []*csi.NodeServiceCapability{
            {
                Type: &csi.NodeServiceCapability_Rpc{
                    Rpc: &csi.NodeServiceCapability_RPC{
                        Type: csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME,
                    },
                },
            },
        },
    }, nil
}

func (d *HelloWorldDriver) NodeGetVolumeStats(ctx context.Context, req *csi.NodeGetVolumeStatsRequest) (*csi.NodeGetVolumeStatsResponse, error) {
    log.Printf("NodeGetVolumeStats called for volume: %s", req.VolumeId)
    return &csi.NodeGetVolumeStatsResponse{}, nil
}

func (d *HelloWorldDriver) NodeExpandVolume(ctx context.Context, req *csi.NodeExpandVolumeRequest) (*csi.NodeExpandVolumeResponse, error) {
    log.Printf("NodeExpandVolume called for volume: %s", req.VolumeId)
    return &csi.NodeExpandVolumeResponse{}, nil
}

func main() {
    // Получаем endpoint из переменной окружения или используем значение по умолчанию
    endpoint := os.Getenv("CSI_ENDPOINT")
    if endpoint == "" {
        endpoint = "unix:///csi/csi.sock"
    }

    // Получаем node ID
    nodeID := os.Getenv("NODE_ID")
    if nodeID == "" {
        nodeID = "hello-world-node"
    }

    log.Printf("Starting CSI driver %s version %s on node %s", PluginName, PluginVersion, nodeID)
    log.Printf("Listening on endpoint: %s", endpoint)

    // Создаем gRPC сервер
    listener, err := net.Listen("unix", "/tmp/csi/csi.sock")
    if err != nil {
        log.Fatalf("Failed to listen: %v", err)
    }
    defer listener.Close()

    driver := NewHelloWorldDriver(nodeID)
    server := grpc.NewServer()

    csi.RegisterIdentityServer(server, driver)
    csi.RegisterControllerServer(server, driver)
    csi.RegisterNodeServer(server, driver)

    if err := server.Serve(listener); err != nil {
        log.Fatalf("Failed to serve: %v", err)
    }
}
