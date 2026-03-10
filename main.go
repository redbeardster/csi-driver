package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"net/http"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
    PluginName    = "csi-driver"
    PluginVersion = "1.0.0"
    MetricsPort   = ":8080"
)


// Метрики Prometheus
var (
    volumeOperations = promauto.NewCounterVec(
        prometheus.CounterOpts{
            Name: "csi_volume_operations_total",
            Help: "Total number of volume operations",
        },
        []string{"operation", "status"},
    )

    activeVolumes = promauto.NewGauge(
        prometheus.GaugeOpts{
            Name: "csi_active_volumes",
            Help: "Current number of active volumes",
        },
    )

    operationDuration = promauto.NewHistogramVec(
        prometheus.HistogramOpts{
            Name:    "csi_operation_duration_seconds",
            Help:    "Duration of CSI operations",
            Buckets: prometheus.DefBuckets,
        },
        []string{"operation"},
    )

    volumeSize = promauto.NewHistogram(
        prometheus.HistogramOpts{
            Name:    "csi_volume_size_bytes",
            Help:    "Size of created volumes",
            Buckets: prometheus.ExponentialBuckets(1024, 2, 10),
        },
    )
)

// Volume представляет том в памяти
type Volume struct {
    ID         string
    Size       int64
    CreatedAt  time.Time
    Parameters map[string]string
}

// Snapshot представляет снапшот тома
type Snapshot struct {
    ID         string
    SourceID   string
    CreatedAt  time.Time
    Size       int64
    Ready      bool
}

// HelloWorldDriver реализует CSI интерфейсы
type HelloWorldDriver struct {
    csi.UnimplementedIdentityServer
    csi.UnimplementedControllerServer
    csi.UnimplementedNodeServer

    nodeID      string
    volumes     map[string]*Volume
    snapshots   map[string]*Snapshot
    mu          sync.RWMutex
    ready       bool
    metrics     *prometheus.Registry
}

func NewHelloWorldDriver(nodeID string) *HelloWorldDriver {
    return &HelloWorldDriver{
        nodeID:    nodeID,
        volumes:   make(map[string]*Volume),
        snapshots: make(map[string]*Snapshot),
        ready:     true,
        metrics:   prometheus.NewRegistry(),
    }
}

func (d *HelloWorldDriver) GetPluginInfo(ctx context.Context, req *csi.GetPluginInfoRequest) (*csi.GetPluginInfoResponse, error) {
    log.Printf("GetPluginInfo called, returning name: csi-driver, version: %s", PluginVersion)
    return &csi.GetPluginInfoResponse{
        Name:          "csi-driver",  // Жестко задаем имя
        VendorVersion: PluginVersion,
        Manifest: map[string]string{
            "description": "Hello World CSI Driver with snapshots and metrics",
            "repository":  "https://github.com/redbeard/csi-hello-world",
        },
    }, nil
}

func (d *HelloWorldDriver) NodeStageVolume(ctx context.Context, req *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error) {
    log.Printf("NodeStageVolume called for volume: %s", req.VolumeId)
    // Для простого драйвера ничего не делаем
    return &csi.NodeStageVolumeResponse{}, nil
}

func (d *HelloWorldDriver) NodeUnstageVolume(ctx context.Context, req *csi.NodeUnstageVolumeRequest) (*csi.NodeUnstageVolumeResponse, error) {
    log.Printf("NodeUnstageVolume called for volume: %s", req.VolumeId)
    return &csi.NodeUnstageVolumeResponse{}, nil
}

func (d *HelloWorldDriver) GetPluginCapabilities(ctx context.Context, req *csi.GetPluginCapabilitiesRequest) (*csi.GetPluginCapabilitiesResponse, error) {
    log.Printf("GetPluginCapabilities called")
    caps := []*csi.PluginCapability{
        {
            Type: &csi.PluginCapability_Service_{
                Service: &csi.PluginCapability_Service{
                    Type: csi.PluginCapability_Service_CONTROLLER_SERVICE,
                },
            },
        },
        {
            Type: &csi.PluginCapability_VolumeExpansion_{
                VolumeExpansion: &csi.PluginCapability_VolumeExpansion{
                    Type: csi.PluginCapability_VolumeExpansion_ONLINE,
                },
            },
        },
    }

    return &csi.GetPluginCapabilitiesResponse{
        Capabilities: caps,
    }, nil
}

func (d *HelloWorldDriver) Probe(ctx context.Context, req *csi.ProbeRequest) (*csi.ProbeResponse, error) {
    log.Printf("Probe called, ready: %v", d.ready)
    if !d.ready {
        return nil, status.Error(codes.Unavailable, "driver not ready")
    }
    return &csi.ProbeResponse{}, nil
}

// ============= Controller Service =============
func (d *HelloWorldDriver) CreateVolume(ctx context.Context, req *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, error) {
    start := time.Now()
    defer func() {
        operationDuration.WithLabelValues("create_volume").Observe(time.Since(start).Seconds())
    }()

    log.Printf("CreateVolume called with name: %s", req.Name)

    // Валидация
    if req.Name == "" {
        volumeOperations.WithLabelValues("create_volume", "invalid_name").Inc()
        return nil, status.Error(codes.InvalidArgument, "volume name is required")
    }

    if req.VolumeCapabilities == nil || len(req.VolumeCapabilities) == 0 {
        volumeOperations.WithLabelValues("create_volume", "invalid_caps").Inc()
        return nil, status.Error(codes.InvalidArgument, "volume capabilities are required")
    }

    d.mu.Lock()
    defer d.mu.Unlock()

    // Проверяем, не существует ли уже том
    if _, exists := d.volumes[req.Name]; exists {
        volumeOperations.WithLabelValues("create_volume", "already_exists").Inc()
        return nil, status.Errorf(codes.AlreadyExists, "volume %s already exists", req.Name)
    }

    // Определяем размер
    requiredBytes := req.GetCapacityRange().GetRequiredBytes()
    if requiredBytes == 0 {
        requiredBytes = 1024 * 1024 // 1MB по умолчанию
    }

    // Создаём том
    volume := &Volume{
        ID:         req.Name,
        Size:       requiredBytes,
        CreatedAt:  time.Now(),
        Parameters: req.GetParameters(),
    }

    d.volumes[req.Name] = volume
    activeVolumes.Inc()
    volumeSize.Observe(float64(requiredBytes))
    volumeOperations.WithLabelValues("create_volume", "success").Inc()

    log.Printf("Volume %s created successfully with size %d", req.Name, requiredBytes)

    return &csi.CreateVolumeResponse{
        Volume: &csi.Volume{
            VolumeId:      req.Name,
            CapacityBytes: requiredBytes,
            VolumeContext: req.GetParameters(),
            ContentSource: req.GetVolumeContentSource(),
        },
    }, nil
}

func (d *HelloWorldDriver) DeleteVolume(ctx context.Context, req *csi.DeleteVolumeRequest) (*csi.DeleteVolumeResponse, error) {
    start := time.Now()
    defer func() {
        operationDuration.WithLabelValues("delete_volume").Observe(time.Since(start).Seconds())
    }()

    log.Printf("DeleteVolume called for volume: %s", req.VolumeId)

    if req.VolumeId == "" {
        volumeOperations.WithLabelValues("delete_volume", "invalid_id").Inc()
        return nil, status.Error(codes.InvalidArgument, "volume ID is required")
    }

    d.mu.Lock()
    defer d.mu.Unlock()

    if _, exists := d.volumes[req.VolumeId]; exists {
        delete(d.volumes, req.VolumeId)
        activeVolumes.Dec()
        volumeOperations.WithLabelValues("delete_volume", "success").Inc()
        log.Printf("Volume %s deleted successfully", req.VolumeId)
    } else {
        volumeOperations.WithLabelValues("delete_volume", "not_found").Inc()
        log.Printf("Volume %s not found, ignoring", req.VolumeId)
    }

    return &csi.DeleteVolumeResponse{}, nil
}

// ============= Snapshot Support =============
func (d *HelloWorldDriver) CreateSnapshot(ctx context.Context, req *csi.CreateSnapshotRequest) (*csi.CreateSnapshotResponse, error) {
    start := time.Now()
    defer func() {
        operationDuration.WithLabelValues("create_snapshot").Observe(time.Since(start).Seconds())
    }()

    log.Printf("CreateSnapshot called for source volume: %s", req.SourceVolumeId)

    // Валидация
    if req.Name == "" {
        return nil, status.Error(codes.InvalidArgument, "snapshot name is required")
    }
    if req.SourceVolumeId == "" {
        return nil, status.Error(codes.InvalidArgument, "source volume ID is required")
    }

    d.mu.Lock()
    defer d.mu.Unlock()

    // Проверяем существование исходного тома
    sourceVolume, exists := d.volumes[req.SourceVolumeId]
    if !exists {
        return nil, status.Errorf(codes.NotFound, "source volume %s not found", req.SourceVolumeId)
    }

    // Проверяем, не существует ли уже снапшот
    for _, snap := range d.snapshots {
        if snap.SourceID == req.SourceVolumeId && snap.ID == req.Name {
            // Снапшот уже существует, возвращаем его
            return &csi.CreateSnapshotResponse{
                Snapshot: &csi.Snapshot{
                    SnapshotId:     snap.ID,
                    SourceVolumeId: snap.SourceID,
                    CreationTime:   timestamppb.New(snap.CreatedAt),
                    ReadyToUse:     snap.Ready,
                    SizeBytes:      snap.Size,
                },
            }, nil
        }
    }

    // Создаём снапшот
    snapshot := &Snapshot{
        ID:         req.Name,
        SourceID:   req.SourceVolumeId,
        CreatedAt:  time.Now(),
        Size:       sourceVolume.Size,
        Ready:      true, // В нашем простом случае сразу готов
    }

    d.snapshots[req.Name] = snapshot
    volumeOperations.WithLabelValues("create_snapshot", "success").Inc()

    log.Printf("Snapshot %s created successfully for volume %s", req.Name, req.SourceVolumeId)

    return &csi.CreateSnapshotResponse{
        Snapshot: &csi.Snapshot{
            SnapshotId:     snapshot.ID,
            SourceVolumeId: snapshot.SourceID,
            CreationTime:   timestamppb.New(snapshot.CreatedAt),
            ReadyToUse:     snapshot.Ready,
            SizeBytes:      snapshot.Size,
        },
    }, nil
}

func (d *HelloWorldDriver) DeleteSnapshot(ctx context.Context, req *csi.DeleteSnapshotRequest) (*csi.DeleteSnapshotResponse, error) {
    log.Printf("DeleteSnapshot called for snapshot: %s", req.SnapshotId)

    if req.SnapshotId == "" {
        return nil, status.Error(codes.InvalidArgument, "snapshot ID is required")
    }

    d.mu.Lock()
    defer d.mu.Unlock()

    if _, exists := d.snapshots[req.SnapshotId]; exists {
        delete(d.snapshots, req.SnapshotId)
        volumeOperations.WithLabelValues("delete_snapshot", "success").Inc()
        log.Printf("Snapshot %s deleted successfully", req.SnapshotId)
    }

    return &csi.DeleteSnapshotResponse{}, nil
}

func (d *HelloWorldDriver) ListSnapshots(ctx context.Context, req *csi.ListSnapshotsRequest) (*csi.ListSnapshotsResponse, error) {
    log.Printf("ListSnapshots called")

    d.mu.RLock()
    defer d.mu.RUnlock()

    entries := []*csi.ListSnapshotsResponse_Entry{}

    for id, snap := range d.snapshots {
        // Фильтрация по snapshot_id, если указан
        if req.SnapshotId != "" && req.SnapshotId != id {
            continue
        }

        // Фильтрация по source_volume_id, если указан
        if req.SourceVolumeId != "" && req.SourceVolumeId != snap.SourceID {
            continue
        }

        entries = append(entries, &csi.ListSnapshotsResponse_Entry{
            Snapshot: &csi.Snapshot{
                SnapshotId:     id,
                SourceVolumeId: snap.SourceID,
                CreationTime:   timestamppb.New(snap.CreatedAt),
                ReadyToUse:     snap.Ready,
                SizeBytes:      snap.Size,
            },
        })
    }

    return &csi.ListSnapshotsResponse{
        Entries: entries,
    }, nil
}

// ============= Controller Service Capabilities =============
func (d *HelloWorldDriver) ControllerGetCapabilities(ctx context.Context, req *csi.ControllerGetCapabilitiesRequest) (*csi.ControllerGetCapabilitiesResponse, error) {
    caps := []*csi.ControllerServiceCapability{
        {
            Type: &csi.ControllerServiceCapability_Rpc{
                Rpc: &csi.ControllerServiceCapability_RPC{
                    Type: csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME,
                },
            },
        },
        {
            Type: &csi.ControllerServiceCapability_Rpc{
                Rpc: &csi.ControllerServiceCapability_RPC{
                    Type: csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT,
                },
            },
        },
        {
            Type: &csi.ControllerServiceCapability_Rpc{
                Rpc: &csi.ControllerServiceCapability_RPC{
                    Type: csi.ControllerServiceCapability_RPC_LIST_SNAPSHOTS,
                },
            },
        },
        {
            Type: &csi.ControllerServiceCapability_Rpc{
                Rpc: &csi.ControllerServiceCapability_RPC{
                    Type: csi.ControllerServiceCapability_RPC_CLONE_VOLUME,
                },
            },
        },
        {
            Type: &csi.ControllerServiceCapability_Rpc{
                Rpc: &csi.ControllerServiceCapability_RPC{
                    Type: csi.ControllerServiceCapability_RPC_VOLUME_CONDITION,
                },
            },
        },
        // УДАЛЕНО: GET_VOLUME
        {
            Type: &csi.ControllerServiceCapability_Rpc{
                Rpc: &csi.ControllerServiceCapability_RPC{
                    Type: csi.ControllerServiceCapability_RPC_LIST_VOLUMES,
                },
            },
        },
    }

    return &csi.ControllerGetCapabilitiesResponse{
        Capabilities: caps,
    }, nil
}

func (d *HelloWorldDriver) ListVolumes(ctx context.Context, req *csi.ListVolumesRequest) (*csi.ListVolumesResponse, error) {
    log.Printf("ListVolumes called")

    d.mu.RLock()
    defer d.mu.RUnlock()

    entries := []*csi.ListVolumesResponse_Entry{}
    for id, vol := range d.volumes {
        entries = append(entries, &csi.ListVolumesResponse_Entry{
            Volume: &csi.Volume{
                VolumeId:      id,
                CapacityBytes: vol.Size,
                VolumeContext: vol.Parameters,
            },
        })
    }

    return &csi.ListVolumesResponse{
        Entries: entries,
    }, nil
}

// func (d *HelloWorldDriver) GetVolume(ctx context.Context, req *csi.GetVolumeRequest) (*csi.GetVolumeResponse, error) {
//     log.Printf("GetVolume called for volume: %s", req.VolumeId)

//     d.mu.RLock()
//     defer d.mu.RUnlock()

//     vol, exists := d.volumes[req.VolumeId]
//     if !exists {
//         return nil, status.Errorf(codes.NotFound, "volume %s not found", req.VolumeId)
//     }

//     return &csi.GetVolumeResponse{
//         Volume: &csi.Volume{
//             VolumeId:      req.VolumeId,
//             CapacityBytes: vol.Size,
//             VolumeContext: vol.Parameters,
//         },
//     }, nil
// }

func (d *HelloWorldDriver) ValidateVolumeCapabilities(ctx context.Context, req *csi.ValidateVolumeCapabilitiesRequest) (*csi.ValidateVolumeCapabilitiesResponse, error) {
    log.Printf("ValidateVolumeCapabilities called for volume: %s", req.VolumeId)

    d.mu.RLock()
    _, exists := d.volumes[req.VolumeId]
    d.mu.RUnlock()

    if !exists {
        return nil, status.Errorf(codes.NotFound, "volume %s not found", req.VolumeId)
    }

    // В нашем простом драйвере поддерживаем все capabilities
    return &csi.ValidateVolumeCapabilitiesResponse{
        Confirmed: &csi.ValidateVolumeCapabilitiesResponse_Confirmed{
            VolumeCapabilities: req.VolumeCapabilities,
        },
    }, nil
}

// ============= Node Service =============
func (d *HelloWorldDriver) NodePublishVolume(ctx context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
    start := time.Now()
    defer func() {
        operationDuration.WithLabelValues("node_publish").Observe(time.Since(start).Seconds())
    }()

    log.Printf("NodePublishVolume called for volume: %s at path: %s", req.VolumeId, req.TargetPath)

    // Валидация
    if req.VolumeId == "" {
        return nil, status.Error(codes.InvalidArgument, "volume ID is required")
    }
    if req.TargetPath == "" {
        return nil, status.Error(codes.InvalidArgument, "target path is required")
    }

    // Проверяем существование тома
    d.mu.RLock()
    _, exists := d.volumes[req.VolumeId]
    d.mu.RUnlock()

    if !exists {
        return nil, status.Errorf(codes.NotFound, "volume %s not found", req.VolumeId)
    }

    // Создаём директорию
    if err := os.MkdirAll(req.TargetPath, 0755); err != nil {
        volumeOperations.WithLabelValues("node_publish", "mkdir_failed").Inc()
        return nil, status.Errorf(codes.Internal, "failed to create target directory: %v", err)
    }

    // Проверяем права на запись
    if err := unix.Access(req.TargetPath, unix.W_OK); err != nil {
        volumeOperations.WithLabelValues("node_publish", "permission_denied").Inc()
        return nil, status.Errorf(codes.PermissionDenied, "no write permission to %s", req.TargetPath)
    }

    // Создаём информационный файл
    helloPath := filepath.Join(req.TargetPath, "hello.txt")
    content := fmt.Sprintf(`Hello from CSI driver!

Volume Information:
  ID: %s
  Node: %s
  Mount Time: %s
  Target Path: %s

Driver Information:
  Name: %s
  Version: %s

This volume was successfully provisioned by the CSI Hello World driver.
All operations completed successfully with full error handling.
`,
        req.VolumeId,
        d.nodeID,
        time.Now().Format("2006-01-02 15:04:05"),
        req.TargetPath,
        PluginName,
        PluginVersion)

    if err := os.WriteFile(helloPath, []byte(content), 0644); err != nil {
        volumeOperations.WithLabelValues("node_publish", "write_failed").Inc()
        return nil, status.Errorf(codes.Internal, "failed to write hello file: %v", err)
    }

    volumeOperations.WithLabelValues("node_publish", "success").Inc()
    log.Printf("Successfully published volume %s at %s", req.VolumeId, req.TargetPath)

    return &csi.NodePublishVolumeResponse{}, nil
}

func (d *HelloWorldDriver) NodeUnpublishVolume(ctx context.Context, req *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error) {
    log.Printf("NodeUnpublishVolume called for volume: %s at path: %s", req.VolumeId, req.TargetPath)

    // Просто удаляем hello.txt
    helloPath := filepath.Join(req.TargetPath, "hello.txt")
    if err := os.Remove(helloPath); err != nil && !os.IsNotExist(err) {
        log.Printf("Warning: failed to remove hello.txt: %v", err)
    }

    volumeOperations.WithLabelValues("node_unpublish", "success").Inc()
    return &csi.NodeUnpublishVolumeResponse{}, nil
}

func (d *HelloWorldDriver) NodeGetInfo(ctx context.Context, req *csi.NodeGetInfoRequest) (*csi.NodeGetInfoResponse, error) {
    log.Printf("NodeGetInfo called")
    return &csi.NodeGetInfoResponse{
        NodeId: d.nodeID,
        // Максимальное количество томов на ноду (0 = неограничено)
        MaxVolumesPerNode: 100,
        // Топология (для зон доступности)
        AccessibleTopology: &csi.Topology{
            Segments: map[string]string{
                "driver": PluginName,
                "node":   d.nodeID,
            },
        },
    }, nil
}

func (d *HelloWorldDriver) NodeGetCapabilities(ctx context.Context, req *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
    caps := []*csi.NodeServiceCapability{
        {
            Type: &csi.NodeServiceCapability_Rpc{
                Rpc: &csi.NodeServiceCapability_RPC{
                    Type: csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME,
                },
            },
        },
        {
            Type: &csi.NodeServiceCapability_Rpc{
                Rpc: &csi.NodeServiceCapability_RPC{
                    Type: csi.NodeServiceCapability_RPC_GET_VOLUME_STATS,
                },
            },
        },
        {
            Type: &csi.NodeServiceCapability_Rpc{
                Rpc: &csi.NodeServiceCapability_RPC{
                    Type: csi.NodeServiceCapability_RPC_VOLUME_CONDITION,
                },
            },
        },
        {
            Type: &csi.NodeServiceCapability_Rpc{
                Rpc: &csi.NodeServiceCapability_RPC{
                    Type: csi.NodeServiceCapability_RPC_EXPAND_VOLUME,
                },
            },
        },
    }

    return &csi.NodeGetCapabilitiesResponse{
        Capabilities: caps,
    }, nil
}

func (d *HelloWorldDriver) NodeGetVolumeStats(ctx context.Context, req *csi.NodeGetVolumeStatsRequest) (*csi.NodeGetVolumeStatsResponse, error) {
    log.Printf("NodeGetVolumeStats called for volume: %s at path: %s", req.VolumeId, req.VolumePath)

    // Проверяем существование пути
    if _, err := os.Stat(req.VolumePath); os.IsNotExist(err) {
        return nil, status.Errorf(codes.NotFound, "volume path %s not found", req.VolumePath)
    }

    // Получаем статистику файловой системы
    var stat unix.Statfs_t
    if err := unix.Statfs(req.VolumePath, &stat); err != nil {
        return nil, status.Errorf(codes.Internal, "failed to get filesystem stats: %v", err)
    }

    // Рассчитываем метрики
    totalBytes := int64(stat.Blocks) * stat.Bsize
    freeBytes := int64(stat.Bfree) * stat.Bsize
    availableBytes := int64(stat.Bavail) * stat.Bsize
    usedBytes := totalBytes - freeBytes

    // Проверяем состояние тома
    volumeCondition := &csi.VolumeCondition{
        Abnormal: false,
        Message:  "Volume is healthy",
    }

    // Проверяем, можем ли мы прочитать hello.txt
    helloPath := filepath.Join(req.VolumePath, "hello.txt")
    if _, err := os.Stat(helloPath); os.IsNotExist(err) {
        volumeCondition = &csi.VolumeCondition{
            Abnormal: true,
            Message:  "hello.txt is missing",
        }
    }

    return &csi.NodeGetVolumeStatsResponse{
        Usage: []*csi.VolumeUsage{
            {
                Available: availableBytes,
                Total:     totalBytes,
                Used:      usedBytes,
                Unit:      csi.VolumeUsage_BYTES,
            },
            {
                Available: int64(stat.Ffree),
                Total:     int64(stat.Files),
                Used:      int64(stat.Files - stat.Ffree),
                Unit:      csi.VolumeUsage_INODES,
            },
        },
        VolumeCondition: volumeCondition,
    }, nil
}

func (d *HelloWorldDriver) NodeExpandVolume(ctx context.Context, req *csi.NodeExpandVolumeRequest) (*csi.NodeExpandVolumeResponse, error) {
    log.Printf("NodeExpandVolume called for volume: %s", req.VolumeId)

    // В нашем простом драйвере просто подтверждаем расширение
    return &csi.NodeExpandVolumeResponse{
        CapacityBytes: req.GetCapacityRange().GetRequiredBytes(),
    }, nil
}

// Graceful shutdown
func (d *HelloWorldDriver) Shutdown(ctx context.Context) error {
    log.Printf("Shutting down CSI driver...")

    // Помечаем драйвер как неготовый
    d.mu.Lock()
    d.ready = false
    d.mu.Unlock()

    // Ждём завершения текущих операций
    time.Sleep(2 * time.Second)

    log.Printf("CSI driver shutdown complete")
    return nil
}

// Metrics server with health endpoint
func startMetricsServer() {
    // Создаем новый мультиплексор для маршрутизации
    mux := http.NewServeMux()

    // Добавляем обработчик для метрик
    mux.Handle("/metrics", promhttp.Handler())

    // Добавляем обработчик для health checks
    mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
        w.Header().Set("Content-Type", "text/plain")
        w.WriteHeader(http.StatusOK)
        w.Write([]byte("OK"))
    })

    // Добавляем обработчик для корневого пути (опционально, для отладки)
    mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
        w.Header().Set("Content-Type", "text/plain")
        w.WriteHeader(http.StatusOK)
        w.Write([]byte("CSI Driver is running. Try /metrics or /healthz"))
    })

    // Создаем HTTP сервер
    server := &http.Server{
        Addr:    MetricsPort,
        Handler: mux,
    }

    log.Printf("Starting metrics and health server on %s", MetricsPort)
    log.Printf("Endpoints: %s/metrics and %s/healthz", MetricsPort, MetricsPort)

    // Запускаем сервер
    if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
        log.Printf("Metrics server error: %v", err)
    }
}
func main() {
	log.Printf("DEBUG: PluginName = %s", PluginName)
    // Настройка логирования
    log.SetFlags(log.Ldate | log.Ltime | log.Lmicroseconds | log.Lshortfile)

    // Получаем endpoint
    endpoint := os.Getenv("CSI_ENDPOINT")
    if endpoint == "" {
        endpoint = "unix:///tmp/csi-driver.sock"
    }

    // Получаем node ID
    nodeID := os.Getenv("NODE_ID")
    if nodeID == "" {
        nodeID = "hello-world-node"
    }

    log.Printf("Starting CSI driver %s version %s on node %s", PluginName, PluginVersion, nodeID)
    log.Printf("Listening on endpoint: %s", endpoint)

    // Запускаем metrics server
    go startMetricsServer()

    // Извлекаем путь из URI
    socketPath := endpoint
    if len(socketPath) > 7 && socketPath[:7] == "unix://" {
        socketPath = socketPath[7:]
    }

    // Удаляем старый сокет
    if err := os.Remove(socketPath); err != nil && !os.IsNotExist(err) {
        log.Printf("Warning: could not remove existing socket: %v", err)
    }

    // Создаём директорию для сокета
    socketDir := filepath.Dir(socketPath)
    if err := os.MkdirAll(socketDir, 0755); err != nil {
        log.Fatalf("Failed to create socket directory: %v", err)
    }

    // Создаём слушатель
    listener, err := net.Listen("unix", socketPath)
    if err != nil {
        log.Fatalf("Failed to listen: %v", err)
    }

    log.Printf("Successfully listening on %s", socketPath)

    // Создаём драйвер
    driver := NewHelloWorldDriver(nodeID)

    // Создаём gRPC сервер с перехватчиками для обработки ошибок и метрик
    server := grpc.NewServer(
        grpc.UnaryInterceptor(func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
            start := time.Now()
            resp, err := handler(ctx, req)
            duration := time.Since(start)

            // Логируем все вызовы
            log.Printf("%s - duration: %v, error: %v", info.FullMethod, duration, err)

            return resp, err
        }),
    )

    csi.RegisterIdentityServer(server, driver)
    csi.RegisterControllerServer(server, driver)
    csi.RegisterNodeServer(server, driver)

    // Graceful shutdown
    sigChan := make(chan os.Signal, 1)
    signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

    go func() {
        sig := <-sigChan
        log.Printf("Received signal: %s", sig)

        // Создаём контекст с таймаутом для graceful shutdown
        ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
        defer cancel()

        // Останавливаем драйвер
        if err := driver.Shutdown(ctx); err != nil {
            log.Printf("Error during shutdown: %v", err)
        }

        // Останавливаем gRPC сервер
        server.GracefulStop()

        log.Printf("Driver stopped")
        os.Exit(0)
    }()

    log.Printf("CSI driver ready to accept requests")
    if err := server.Serve(listener); err != nil {
        log.Fatalf("Failed to serve: %v", err)
    }
}
