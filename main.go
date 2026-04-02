package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io/ioutil"
	"log"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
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
	PluginName     = "csi-driver"
	PluginVersion  = "1.0.0"
	MetricsPort    = ":8080"
	StateFilePath  = "/var/lib/csi-driver/driver-state.json"
	VolumesDataDir = "/var/lib/csi-driver/volumes"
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

	// Метрики для saveState
	saveStateDuration = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "csi_savestate_duration_seconds",
			Help:    "Duration of saveState operations",
			Buckets: []float64{0.001, 0.01, 0.1, 0.5, 1, 2, 5},
		},
	)

	saveStateSize = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "csi_savestate_size_bytes",
			Help: "Size of state file in bytes",
		},
	)

	saveStateErrors = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "csi_savestate_errors_total",
			Help: "Total number of saveState errors",
		},
	)

	saveStateSkipped = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "csi_savestate_skipped_total",
			Help: "Number of skipped saves due to debouncing",
		},
	)

	saveStateBackups = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "csi_savestate_backups_count",
			Help: "Number of backup files",
		},
	)
)

// Volume представляет том в памяти
type Volume struct {
	ID         string            `json:"id"`
	Size       int64             `json:"size"`
	CreatedAt  time.Time         `json:"created_at"`
	Parameters map[string]string `json:"parameters"`
}

// Snapshot представляет снапшот тома
type Snapshot struct {
	ID        string    `json:"id"`
	SourceID  string    `json:"source_id"`
	CreatedAt time.Time `json:"created_at"`
	Size      int64     `json:"size"`
	Ready     bool      `json:"ready"`
}

// HelloWorldDriver реализует CSI интерфейсы
type HelloWorldDriver struct {
	csi.UnimplementedIdentityServer
	csi.UnimplementedControllerServer
	csi.UnimplementedNodeServer

	nodeID       string
	volumes      map[string]*Volume
	snapshots    map[string]*Snapshot
	mu           sync.RWMutex
	ready        bool
	metrics      *prometheus.Registry
	stateManager *StateManager
}

// StateManager управляет сохранением состояния с debouncing и метриками
type StateManager struct {
	driver        *HelloWorldDriver
	saveQueue     chan struct{}
	stopChan      chan struct{}
	stopOnce      sync.Once // Гарантия однократной остановки
	debounceTimer *time.Timer
	lastSaveTime  int64 // atomic - UnixNano для безопасного доступа
	mu            sync.Mutex
	wg            sync.WaitGroup // Для ожидания завершения worker
	running       int32          // atomic - флаг работы драйвера
}

// NewStateManager создает новый менеджер состояния
func NewStateManager(driver *HelloWorldDriver) *StateManager {
	return &StateManager{
		driver:       driver,
		saveQueue:    make(chan struct{}, 1), // Буфер 1 - дедупликация
		stopChan:     make(chan struct{}),
		lastSaveTime: time.Now().UnixNano(),
		running:      1, // Драйвер работает
	}
}

// Start запускает фоновый worker для сохранения состояния
func (sm *StateManager) Start() {
	sm.wg.Add(1)
	go sm.saveWorker()
}

// Stop останавливает worker и ждет его завершения
func (sm *StateManager) Stop() {
	sm.stopOnce.Do(func() {
		// Останавливаем таймер перед завершением
		sm.mu.Lock()
		if sm.debounceTimer != nil {
			sm.debounceTimer.Stop()
			sm.debounceTimer = nil
		}
		sm.mu.Unlock()

		// Устанавливаем флаг остановки
		atomic.StoreInt32(&sm.running, 0)

		close(sm.stopChan)
		sm.wg.Wait() // Ждем завершения saveWorker
		log.Printf("StateManager stopped successfully")
	})
}

// saveWorker - фоновый процесс сохранения
func (sm *StateManager) saveWorker() {
	defer sm.wg.Done() // Сигнализируем о завершении

	ticker := time.NewTicker(30 * time.Second) // Периодическое сохранение каждые 30 сек
	defer ticker.Stop()

	for {
		select {
		case <-sm.saveQueue:
			// Запрос на сохранение от операций
			if atomic.LoadInt32(&sm.running) == 0 {
				return
			}
			sm.debouncedSave()

		case <-ticker.C:
			// Периодическое сохранение
			if atomic.LoadInt32(&sm.running) == 0 {
				return
			}
			if time.Since(sm.getLastSaveTime()) > 30*time.Second {
				if err := sm.driver.saveState(); err != nil {
					log.Printf("Warning: periodic save failed: %v", err)
				}
				sm.updateLastSaveTime()
			}

		case <-sm.stopChan:
			// Graceful shutdown - финальное сохранение
			log.Printf("StateManager stopping, performing final save...")
			if err := sm.driver.saveState(); err != nil {
				log.Printf("ERROR: final save failed: %v", err)
			}
			return
		}
	}
}

// debouncedSave откладывает сохранение на 500ms для группировки изменений
func (sm *StateManager) debouncedSave() {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	// Проверяем, не сохраняли ли мы слишком недавно (защита от избыточных сохранений)
	if time.Since(sm.getLastSaveTime()) < 100*time.Millisecond {
		saveStateSkipped.Inc()
		log.Printf("Debounced save skipped: too frequent")
		return
	}

	// Если уже есть таймер - сбрасываем его
	if sm.debounceTimer != nil {
		sm.debounceTimer.Stop()
	}

	// Создаем новый таймер на 500ms
	sm.debounceTimer = time.AfterFunc(500*time.Millisecond, func() {
		// Проверяем, что драйвер всё еще работает
		if atomic.LoadInt32(&sm.running) == 0 {
			log.Printf("Debounced save skipped: driver not running")
			return
		}

		if err := sm.saveStateWithBackup(); err != nil {
			saveStateErrors.Inc()
			log.Printf("Warning: debounced save failed: %v", err)
		}
		sm.updateLastSaveTime()
	})
}

// saveStateWithBackup сохраняет состояние с созданием бэкапа
func (sm *StateManager) saveStateWithBackup() error {
	// Создаем бэкап существующего файла
	if _, err := os.Stat(StateFilePath); err == nil {
		backupPath := fmt.Sprintf("%s.backup.%d", StateFilePath, time.Now().Unix())
		if err := os.Rename(StateFilePath, backupPath); err != nil {
			log.Printf("Warning: failed to create backup: %v", err)
		} else {
			log.Printf("Created backup: %s", backupPath)
			// Ротация бэкапов
			sm.rotateBackups(5)
		}
	}

	return sm.driver.saveState()
}

// rotateBackups оставляет только последние N бэкапов
func (sm *StateManager) rotateBackups(keep int) {
	pattern := StateFilePath + ".backup.*"
	matches, err := filepath.Glob(pattern)
	if err != nil {
		return
	}

	saveStateBackups.Set(float64(len(matches)))

	if len(matches) > keep {
		// Сортируем по времени модификации (старые первыми)
		sort.Slice(matches, func(i, j int) bool {
			fi, errI := os.Stat(matches[i])
			fj, errJ := os.Stat(matches[j])
			if errI != nil || errJ != nil {
				// Если ошибка stat - сортируем по имени
				return matches[i] < matches[j]
			}
			return fi.ModTime().Before(fj.ModTime())
		})

		// Удаляем самые старые бэкапы
		for i := 0; i < len(matches)-keep; i++ {
			if err := os.Remove(matches[i]); err != nil {
				log.Printf("Warning: failed to remove old backup %s: %v", matches[i], err)
			} else {
				log.Printf("Removed old backup: %s", matches[i])
			}
		}
		saveStateBackups.Set(float64(keep))
	}
}

// RequestSave запрашивает асинхронное сохранение (неблокирующее)
func (sm *StateManager) RequestSave() {
	// Проверяем, что драйвер работает
	if atomic.LoadInt32(&sm.running) == 0 {
		log.Printf("RequestSave skipped: driver not running")
		return
	}

	select {
	case sm.saveQueue <- struct{}{}:
		// Запланировали сохранение
	default:
		// Канал полон - уже запланировано сохранение
		saveStateSkipped.Inc()
	}
}

// updateLastSaveTime обновляет время последнего сохранения (thread-safe)
func (sm *StateManager) updateLastSaveTime() {
	atomic.StoreInt64(&sm.lastSaveTime, time.Now().UnixNano())
}

// getLastSaveTime возвращает время последнего сохранения (thread-safe)
func (sm *StateManager) getLastSaveTime() time.Time {
	return time.Unix(0, atomic.LoadInt64(&sm.lastSaveTime))
}

// Функция для сохранения состояния драйвера
func (d *HelloWorldDriver) saveState() error {
	start := time.Now()
	defer func() {
		saveStateDuration.Observe(time.Since(start).Seconds())
	}()

	log.Printf("DEBUG: saveState started at %v", start)

	// Шаг 1: Быстро копируем данные под блокировкой
	d.mu.RLock()
	volumesCopy := make(map[string]*Volume, len(d.volumes))
	snapshotsCopy := make(map[string]*Snapshot, len(d.snapshots))

	for k, v := range d.volumes {
		volumesCopy[k] = &Volume{
			ID:         v.ID,
			Size:       v.Size,
			CreatedAt:  v.CreatedAt,
			Parameters: copyStringMap(v.Parameters),
		}
	}

	for k, v := range d.snapshots {
		snapshotsCopy[k] = &Snapshot{
			ID:        v.ID,
			SourceID:  v.SourceID,
			CreatedAt: v.CreatedAt,
			Size:      v.Size,
			Ready:     v.Ready,
		}
	}
	d.mu.RUnlock()
	log.Printf("DEBUG: saveState copied %d volumes and %d snapshots", len(volumesCopy), len(snapshotsCopy))

	// Шаг 2: Маршалинг БЕЗ блокировки (работаем с копией)
	state := struct {
		Volumes   map[string]*Volume   `json:"volumes"`
		Snapshots map[string]*Snapshot `json:"snapshots"`
	}{
		Volumes:   volumesCopy,
		Snapshots: snapshotsCopy,
	}

	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		log.Printf("ERROR: saveState marshal failed: %v", err)
		saveStateErrors.Inc()
		return fmt.Errorf("failed to marshal state: %w", err)
	}
	log.Printf("DEBUG: saveState marshaled %d bytes", len(data))
	saveStateSize.Set(float64(len(data)))

	// Шаг 3: Запись в файл с timeout
	done := make(chan error, 1)
	go func() {
		// Создаем директорию для state-файла, если её нет
		if err := os.MkdirAll(filepath.Dir(StateFilePath), 0755); err != nil {
			done <- fmt.Errorf("failed to create directory: %w", err)
			return
		}

		// Атомарная запись: сначала во временный файл, потом rename
		tempFile := StateFilePath + ".tmp"
		if err := ioutil.WriteFile(tempFile, data, 0644); err != nil {
			done <- fmt.Errorf("failed to write temp file: %w", err)
			return
		}

		if err := os.Rename(tempFile, StateFilePath); err != nil {
			os.Remove(tempFile) // Cleanup
			done <- fmt.Errorf("failed to rename file: %w", err)
			return
		}

		done <- nil
	}()

	// Ждем завершения с timeout
	select {
	case err := <-done:
		if err != nil {
			log.Printf("ERROR: saveState write failed: %v", err)
			saveStateErrors.Inc()
			return err
		}
		log.Printf("DEBUG: saveState completed successfully in %v", time.Since(start))
		return nil
	case <-time.After(5 * time.Second):
		log.Printf("ERROR: saveState timeout after 5 seconds")
		saveStateErrors.Inc()
		return fmt.Errorf("saveState timeout")
	}
}

// Вспомогательная функция для копирования map[string]string
func copyStringMap(src map[string]string) map[string]string {
	if src == nil {
		return nil
	}
	dst := make(map[string]string, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

// Функция для загрузки состояния драйвера
func (d *HelloWorldDriver) loadState() error {
	d.mu.Lock()
	defer d.mu.Unlock()

	data, err := ioutil.ReadFile(StateFilePath)
	if err != nil {
		if os.IsNotExist(err) {
			log.Printf("State file not found, starting with empty state")
			return nil // Файл не существует - это нормально для первого запуска
		}
		return err
	}

	state := struct {
		Volumes   map[string]*Volume   `json:"volumes"`
		Snapshots map[string]*Snapshot `json:"snapshots"`
	}{}

	if err := json.Unmarshal(data, &state); err != nil {
		return err
	}

	d.volumes = state.Volumes
	d.snapshots = state.Snapshots

	// Восстанавливаем метрики
	for _, vol := range d.volumes {
		activeVolumes.Inc()
		volumeSize.Observe(float64(vol.Size))
	}

	log.Printf("Loaded %d volumes and %d snapshots from state", len(d.volumes), len(d.snapshots))
	return nil
}

// Копирует данные из исходного тома в целевой
func copyVolumeData(srcPath, dstPath string) error {
	log.Printf("Copying data from %s to %s", srcPath, dstPath)

	// Создаем целевую директорию
	if err := os.MkdirAll(dstPath, 0755); err != nil {
		return fmt.Errorf("failed to create destination directory: %v", err)
	}

	// Используем команду cp -a для копирования всех атрибутов
	// В реальном production-драйвере лучше использовать rsync или свое копирование
	srcPathWithSlash := srcPath + string(os.PathSeparator) + "."
	dstPathWithSlash := dstPath + string(os.PathSeparator)

	cmd := exec.Command("cp", "-a", srcPathWithSlash, dstPathWithSlash)
	output, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("failed to copy data: %v, output: %s", err, string(output))
	}

	log.Printf("Successfully copied data from %s to %s", srcPath, dstPath)
	return nil
}

func NewHelloWorldDriver(nodeID string) *HelloWorldDriver {
	driver := &HelloWorldDriver{
		nodeID:    nodeID,
		volumes:   make(map[string]*Volume),
		snapshots: make(map[string]*Snapshot),
		ready:     true,
		metrics:   prometheus.NewRegistry(),
	}

	// Создаем и запускаем StateManager
	driver.stateManager = NewStateManager(driver)
	driver.stateManager.Start()

	return driver
}

// ============= Identity Service =============
func (d *HelloWorldDriver) GetPluginInfo(ctx context.Context, req *csi.GetPluginInfoRequest) (*csi.GetPluginInfoResponse, error) {
	log.Printf("GetPluginInfo called, returning name: csi-driver, version: %s", PluginVersion)
	return &csi.GetPluginInfoResponse{
		Name:          "csi-driver",
		VendorVersion: PluginVersion,
		Manifest: map[string]string{
			"description": "Production CSI Driver with cloning, snapshots and metrics",
			"repository":  "https://github.com/redbeard/csi-driver",
		},
	}, nil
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
	log.Printf("DEBUG: CreateVolume started for %s at %v", req.Name, start)

	defer func() {
		operationDuration.WithLabelValues("create_volume").Observe(time.Since(start).Seconds())
		log.Printf("DEBUG: CreateVolume total time for %s: %v", req.Name, time.Since(start))
	}()

	log.Printf("CreateVolume called with name: %s", req.Name)
	log.Printf("DEBUG: requiredBytes initial = %d", req.GetCapacityRange().GetRequiredBytes())
	log.Printf("DEBUG: parameters = %v", req.GetParameters())
	log.Printf("DEBUG: volume capabilities = %v", req.VolumeCapabilities)
	log.Printf("DEBUG: has content source = %v", req.GetVolumeContentSource() != nil)

	// Валидация
	if req.Name == "" {
		volumeOperations.WithLabelValues("create_volume", "invalid_name").Inc()
		log.Printf("DEBUG: validation failed - empty name")
		return nil, status.Error(codes.InvalidArgument, "volume name is required")
	}

	if len(req.VolumeCapabilities) == 0 {
		volumeOperations.WithLabelValues("create_volume", "invalid_caps").Inc()
		log.Printf("DEBUG: validation failed - no capabilities")
		return nil, status.Error(codes.InvalidArgument, "volume capabilities are required")
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	log.Printf("DEBUG: acquired lock at %v", time.Now())

	// Проверяем, не существует ли уже том
	if _, exists := d.volumes[req.Name]; exists {
		volumeOperations.WithLabelValues("create_volume", "already_exists").Inc()
		log.Printf("DEBUG: volume %s already exists", req.Name)
		return nil, status.Errorf(codes.AlreadyExists, "volume %s already exists", req.Name)
	}

	requiredBytes := req.GetCapacityRange().GetRequiredBytes()
	log.Printf("DEBUG: requiredBytes after check = %d", requiredBytes)

	var contentSource *csi.VolumeContentSource
	var sourceInfo string
	var sourceVol *Volume

	// Обработка клонирования из существующего тома или снапшота
	if req.GetVolumeContentSource() != nil {
		source := req.GetVolumeContentSource()
		log.Printf("DEBUG: processing content source of type %T", source.Type)

		switch source.Type.(type) {
		case *csi.VolumeContentSource_Volume:
			srcVolume := source.GetVolume()
			sourceInfo = fmt.Sprintf("clone of volume %s", srcVolume.GetVolumeId())
			log.Printf("PRODUCTION CLONE: Creating clone from source volume: %s", srcVolume.GetVolumeId())
			log.Printf("DEBUG: source volume ID = %s", srcVolume.GetVolumeId())

			// Проверяем существование исходного тома
			var exists bool
			sourceVol, exists = d.volumes[srcVolume.GetVolumeId()]
			if !exists {
				log.Printf("DEBUG: source volume %s not found in memory", srcVolume.GetVolumeId())
				return nil, status.Errorf(codes.NotFound, "source volume %s not found", srcVolume.GetVolumeId())
			}
			log.Printf("DEBUG: source volume found, size = %d", sourceVol.Size)

			// Используем размер исходного тома для клона
			if requiredBytes == 0 {
				requiredBytes = sourceVol.Size
				log.Printf("DEBUG: using source volume size = %d", requiredBytes)
			}

			contentSource = &csi.VolumeContentSource{
				Type: &csi.VolumeContentSource_Volume{
					Volume: &csi.VolumeContentSource_VolumeSource{
						VolumeId: srcVolume.GetVolumeId(),
					},
				},
			}

		case *csi.VolumeContentSource_Snapshot:
			srcSnapshot := source.GetSnapshot()
			sourceInfo = fmt.Sprintf("from snapshot %s", srcSnapshot.GetSnapshotId())
			log.Printf("PRODUCTION: Creating volume from snapshot: %s", srcSnapshot.GetSnapshotId())
			log.Printf("DEBUG: source snapshot ID = %s", srcSnapshot.GetSnapshotId())

			// Проверяем существование снапшота
			snap, exists := d.snapshots[srcSnapshot.GetSnapshotId()]
			if !exists {
				log.Printf("DEBUG: snapshot %s not found", srcSnapshot.GetSnapshotId())
				return nil, status.Errorf(codes.NotFound, "snapshot %s not found", srcSnapshot.GetSnapshotId())
			}
			log.Printf("DEBUG: snapshot found, size = %d", snap.Size)

			// Используем размер снапшота
			if requiredBytes == 0 {
				requiredBytes = snap.Size
				log.Printf("DEBUG: using snapshot size = %d", requiredBytes)
			}

			contentSource = &csi.VolumeContentSource{
				Type: &csi.VolumeContentSource_Snapshot{
					Snapshot: &csi.VolumeContentSource_SnapshotSource{
						SnapshotId: srcSnapshot.GetSnapshotId(),
					},
				},
			}
		}
	}

	// Если размер всё ещё не определен, используем значение по умолчанию
	if requiredBytes == 0 {
		requiredBytes = 1024 * 1024 * 1024 // 1GiB по умолчанию
		log.Printf("DEBUG: using default size = %d", requiredBytes)
	}

	// 👇 НОВОЕ ЛОГИРОВАНИЕ
	log.Printf("DEBUG: about to create directory at %v", time.Now())

	// Создаём директорию для нового тома
	volumePath := filepath.Join(VolumesDataDir, req.Name)
	log.Printf("DEBUG: creating volume directory at %s", volumePath)

	if err := os.MkdirAll(volumePath, 0755); err != nil {
		log.Printf("DEBUG: failed to create directory: %v", err)
		return nil, status.Errorf(codes.Internal, "failed to create volume directory: %v", err)
	}
	log.Printf("DEBUG: directory created at %v", time.Now())
	log.Printf("DEBUG: volume directory created at %v", time.Now())

	// 👇 НОВОЕ ЛОГИРОВАНИЕ
	log.Printf("DEBUG: about to create file at %v", time.Now())

	// Если это клон, копируем данные из исходного тома
	if sourceVol != nil {
		srcPath := filepath.Join(VolumesDataDir, sourceVol.ID)
		log.Printf("DEBUG: source path = %s", srcPath)
		log.Printf("DEBUG: target path = %s", volumePath)

		// Проверяем, что исходный том существует на диске
		if _, err := os.Stat(srcPath); os.IsNotExist(err) {
			log.Printf("DEBUG: source volume data not found at %s", srcPath)
			os.RemoveAll(volumePath)
			return nil, status.Errorf(codes.NotFound, "source volume data not found at %s", srcPath)
		}
		log.Printf("DEBUG: source path exists")

		// Копируем данные
		log.Printf("DEBUG: starting copy at %v", time.Now())
		if err := copyVolumeData(srcPath, volumePath); err != nil {
			log.Printf("DEBUG: copy failed: %v", err)
			os.RemoveAll(volumePath)
			return nil, status.Errorf(codes.Internal, "failed to copy volume data: %v", err)
		}
		log.Printf("DEBUG: copy completed at %v, duration: %v", time.Now(), time.Since(start))

		// Создаем информационный файл об источнике
		infoFile := filepath.Join(volumePath, ".source-info")
		os.WriteFile(infoFile, []byte(sourceInfo), 0644)
		log.Printf("DEBUG: source info file created")

	} else {
		// Для нового тома создаем тестовый файл
		testFile := filepath.Join(volumePath, ".provisioned")
		os.WriteFile(testFile, []byte(time.Now().String()), 0644)
		log.Printf("DEBUG: provisioned file created at %v", time.Now())
	}

	// 👇 НОВОЕ ЛОГИРОВАНИЕ
	log.Printf("DEBUG: about to add to map at %v", time.Now())

	// Создаём запись о томе в памяти
	volume := &Volume{
		ID:         req.Name,
		Size:       requiredBytes,
		CreatedAt:  time.Now(),
		Parameters: req.GetParameters(),
	}
	if sourceInfo != "" {
		if volume.Parameters == nil {
			volume.Parameters = make(map[string]string)
		}
		volume.Parameters["source"] = sourceInfo
	}

	d.volumes[req.Name] = volume
	log.Printf("DEBUG: volume added to map at %v", time.Now())

	activeVolumes.Inc()
	volumeSize.Observe(float64(requiredBytes))
	volumeOperations.WithLabelValues("create_volume", "success").Inc()

	// 👇 НОВОЕ ЛОГИРОВАНИЕ
	log.Printf("DEBUG: about to save state at %v", time.Now())

	// Сохраняем состояние после создания тома (async - не блокируем ответ)
	d.stateManager.RequestSave()

	log.Printf("PRODUCTION: Volume %s created successfully with size %d at %s", req.Name, requiredBytes, volumePath)
	log.Printf("DEBUG: CreateVolume completed at %v, total time: %v", time.Now(), time.Since(start))

	// 👇 УСИЛЕННОЕ ЛОГИРОВАНИЕ ПЕРЕД ВОЗВРАТОМ
	log.Printf("DEBUG: preparing to return response for volume %s at %v", req.Name, time.Now())
	log.Printf("DEBUG: response VolumeId = %s, CapacityBytes = %d, ContentSource = %v",
		req.Name, requiredBytes, contentSource != nil)

	if req.Name == "" {
		log.Printf("ERROR: VolumeId is empty!")
		return nil, status.Error(codes.Internal, "volume ID cannot be empty")
	}

	response := &csi.CreateVolumeResponse{
		Volume: &csi.Volume{
			VolumeId:      req.Name,
			CapacityBytes: requiredBytes,
			VolumeContext: req.GetParameters(),
			ContentSource: contentSource,
		},
	}

	log.Printf("DEBUG: response prepared successfully, returning at %v", time.Now())
	return response, nil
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

		// Удаляем данные тома с диска
		volumePath := filepath.Join(VolumesDataDir, req.VolumeId)
		if err := os.RemoveAll(volumePath); err != nil {
			log.Printf("Warning: failed to remove volume data at %s: %v", volumePath, err)
		}

		// Сохраняем состояние после удаления тома (async)
		d.stateManager.RequestSave()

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
		ID:        req.Name,
		SourceID:  req.SourceVolumeId,
		CreatedAt: time.Now(),
		Size:      sourceVolume.Size,
		Ready:     true,
	}

	d.snapshots[req.Name] = snapshot

	// Сохраняем состояние после создания снапшота (async)
	d.stateManager.RequestSave()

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

		// Сохраняем состояние после удаления снапшота (async)
		d.stateManager.RequestSave()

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
		if req.SnapshotId != "" && req.SnapshotId != id {
			continue
		}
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
					Type: csi.ControllerServiceCapability_RPC_EXPAND_VOLUME,
				},
			},
		},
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

func (d *HelloWorldDriver) ValidateVolumeCapabilities(ctx context.Context, req *csi.ValidateVolumeCapabilitiesRequest) (*csi.ValidateVolumeCapabilitiesResponse, error) {
	log.Printf("ValidateVolumeCapabilities called for volume: %s", req.VolumeId)

	d.mu.RLock()
	_, exists := d.volumes[req.VolumeId]
	d.mu.RUnlock()

	if !exists {
		return nil, status.Errorf(codes.NotFound, "volume %s not found", req.VolumeId)
	}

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

	// Проверяем существование тома в памяти
	d.mu.RLock()
	vol, exists := d.volumes[req.VolumeId]
	d.mu.RUnlock()

	if !exists {
		return nil, status.Errorf(codes.NotFound, "volume %s not found", req.VolumeId)
	}

	// Путь к данным тома на узле
	volumeDataPath := filepath.Join(VolumesDataDir, req.VolumeId)

	// Проверяем, что исходная директория существует
	if _, err := os.Stat(volumeDataPath); os.IsNotExist(err) {
		return nil, status.Errorf(codes.NotFound, "volume data not found at %s", volumeDataPath)
	}

	// Если целевая директория уже существует, удаляем её (остатки от предыдущих запусков)
	if _, err := os.Stat(req.TargetPath); err == nil {
		log.Printf("Target path %s already exists, removing it", req.TargetPath)
		if err := os.RemoveAll(req.TargetPath); err != nil {
			log.Printf("Warning: failed to remove existing directory: %v", err)
		}
	}

	// Создаем целевую директорию для монтирования
	if err := os.MkdirAll(req.TargetPath, 0755); err != nil {
		return nil, status.Errorf(codes.Internal, "failed to create target directory: %v", err)
	}

	// Выполняем bind mount
	err := unix.Mount(volumeDataPath, req.TargetPath, "", unix.MS_BIND|unix.MS_REC, "")
	if err != nil {
		// При ошибке монтирования удаляем созданную директорию
		os.RemoveAll(req.TargetPath)
		return nil, status.Errorf(codes.Internal, "failed to bind mount volume: %v", err)
	}

	// Если требуется readonly монтирование
	if req.GetReadonly() {
		err := unix.Mount("", req.TargetPath, "", unix.MS_REMOUNT|unix.MS_RDONLY|unix.MS_BIND, "")
		if err != nil {
			// Пытаемся отмонтировать и удалить при ошибке
			unix.Unmount(req.TargetPath, 0)
			os.RemoveAll(req.TargetPath)
			return nil, status.Errorf(codes.Internal, "failed to remount readonly: %v", err)
		}
	}

	// Проверяем, что монтирование успешно
	var stat unix.Statfs_t
	if err := unix.Statfs(req.TargetPath, &stat); err != nil {
		unix.Unmount(req.TargetPath, 0)
		os.RemoveAll(req.TargetPath)
		return nil, status.Errorf(codes.Internal, "failed to verify mount: %v", err)
	}

	// Создаем информационный файл
	helloPath := filepath.Join(req.TargetPath, "hello.txt")
	content := fmt.Sprintf(`Hello from PRODUCTION CSI driver!

Volume Information:
  ID: %s
  Node: %s
  Mount Time: %s
  Target Path: %s
  Data Path: %s
  Mount Flags: bind%s

Driver Information:
  Name: %s
  Version: %s

%s
`,
		req.VolumeId,
		d.nodeID,
		time.Now().Format("2006-01-02 15:04:05"),
		req.TargetPath,
		volumeDataPath,
		func() string {
			if req.GetReadonly() {
				return ",readonly"
			}
			return ""
		}(),
		PluginName,
		PluginVersion,
		func() string {
			if vol.Parameters != nil && vol.Parameters["source"] != "" {
				return fmt.Sprintf("This volume was created as %s", vol.Parameters["source"])
			}
			return "This is a new volume."
		}())

	if err := os.WriteFile(helloPath, []byte(content), 0644); err != nil {
		log.Printf("Warning: failed to write hello file (non-critical): %v", err)
		// Не удаляем том из-за ошибки записи файла - это не критично
	}

	volumeOperations.WithLabelValues("node_publish", "success").Inc()
	log.Printf("Volume %s successfully mounted at %s (bind mount from %s)", req.VolumeId, req.TargetPath, volumeDataPath)

	return &csi.NodePublishVolumeResponse{}, nil
}

func (d *HelloWorldDriver) NodeUnpublishVolume(ctx context.Context, req *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error) {
	log.Printf("NodeUnpublishVolume called for volume: %s at path: %s", req.VolumeId, req.TargetPath)

	// Сначала пробуем размонтировать
	if err := unix.Unmount(req.TargetPath, 0); err != nil && err != unix.EINVAL {
		log.Printf("Warning: failed to unmount %s: %v", req.TargetPath, err)
	}

	// Рекурсивно удаляем всё содержимое директории
	if err := os.RemoveAll(req.TargetPath); err != nil && !os.IsNotExist(err) {
		log.Printf("Warning: failed to remove directory %s: %v", req.TargetPath, err)
	} else {
		log.Printf("Successfully removed directory %s", req.TargetPath)
	}

	volumeOperations.WithLabelValues("node_unpublish", "success").Inc()
	return &csi.NodeUnpublishVolumeResponse{}, nil
}

func (d *HelloWorldDriver) NodeGetInfo(ctx context.Context, req *csi.NodeGetInfoRequest) (*csi.NodeGetInfoResponse, error) {
	log.Printf("NodeGetInfo called")
	return &csi.NodeGetInfoResponse{
		NodeId:            d.nodeID,
		MaxVolumesPerNode: 100,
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
		{
			Type: &csi.NodeServiceCapability_Rpc{
				Rpc: &csi.NodeServiceCapability_RPC{
					Type: csi.NodeServiceCapability_RPC_VOLUME_MOUNT_GROUP,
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

	if _, err := os.Stat(req.VolumePath); os.IsNotExist(err) {
		return nil, status.Errorf(codes.NotFound, "volume path %s not found", req.VolumePath)
	}

	var stat unix.Statfs_t
	if err := unix.Statfs(req.VolumePath, &stat); err != nil {
		return nil, status.Errorf(codes.Internal, "failed to get filesystem stats: %v", err)
	}

	totalBytes := int64(stat.Blocks) * stat.Bsize
	freeBytes := int64(stat.Bfree) * stat.Bsize
	availableBytes := int64(stat.Bavail) * stat.Bsize
	usedBytes := totalBytes - freeBytes

	volumeCondition := &csi.VolumeCondition{
		Abnormal: false,
		Message:  "Volume is healthy",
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
	return &csi.NodeExpandVolumeResponse{
		CapacityBytes: req.GetCapacityRange().GetRequiredBytes(),
	}, nil
}

func (d *HelloWorldDriver) ControllerExpandVolume(ctx context.Context, req *csi.ControllerExpandVolumeRequest) (*csi.ControllerExpandVolumeResponse, error) {
	log.Printf("ControllerExpandVolume called for volume: %s, new size: %d", req.VolumeId, req.GetCapacityRange().GetRequiredBytes())

	d.mu.Lock()
	defer d.mu.Unlock()

	vol, exists := d.volumes[req.VolumeId]
	if !exists {
		return nil, status.Errorf(codes.NotFound, "volume %s not found", req.VolumeId)
	}

	newSize := req.GetCapacityRange().GetRequiredBytes()
	if newSize == 0 {
		return nil, status.Error(codes.InvalidArgument, "new size is required")
	}

	if newSize <= vol.Size {
		return nil, status.Errorf(codes.InvalidArgument, "new size %d must be greater than current size %d", newSize, vol.Size)
	}

	oldSize := vol.Size
	vol.Size = newSize

	// Сохраняем состояние после расширения тома (async)
	d.stateManager.RequestSave()

	log.Printf("Volume %s expanded from %d to %d bytes", req.VolumeId, oldSize, newSize)
	volumeOperations.WithLabelValues("expand_volume", "success").Inc()

	return &csi.ControllerExpandVolumeResponse{
		CapacityBytes:         newSize,
		NodeExpansionRequired: true,
	}, nil
}

// Graceful shutdown
func (d *HelloWorldDriver) Shutdown(ctx context.Context) error {
	log.Printf("Shutting down CSI driver...")

	// Останавливаем StateManager и ждем завершения
	d.stateManager.Stop() // Теперь блокируется до завершения saveWorker

	d.mu.Lock()
	d.ready = false
	d.mu.Unlock()

	log.Printf("CSI driver shutdown complete")
	return nil
}

// Metrics server with health endpoint
func startMetricsServer() {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("CSI Driver is running. Try /metrics or /healthz"))
	})

	server := &http.Server{
		Addr:    MetricsPort,
		Handler: mux,
	}

	log.Printf("Starting metrics and health server on %s", MetricsPort)
	log.Printf("Endpoints: %s/metrics and %s/healthz", MetricsPort, MetricsPort)

	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Printf("Metrics server error: %v", err)
	}
}

func main() {
	log.Printf("DEBUG: PluginName = %s", PluginName)
	log.SetFlags(log.Ldate | log.Ltime | log.Lmicroseconds | log.Lshortfile)

	endpoint := os.Getenv("CSI_ENDPOINT")
	if endpoint == "" {
		endpoint = "unix:///tmp/csi-driver.sock"
	}

	nodeID := os.Getenv("NODE_ID")
	if nodeID == "" {
		nodeID = "hello-world-node"
	}

	log.Printf("Starting CSI driver %s version %s on node %s", PluginName, PluginVersion, nodeID)
	log.Printf("Listening on endpoint: %s", endpoint)

	// Запускаем metrics server
	go startMetricsServer()

	socketPath := endpoint
	if len(socketPath) > 7 && socketPath[:7] == "unix://" {
		socketPath = socketPath[7:]
	}

	if err := os.Remove(socketPath); err != nil && !os.IsNotExist(err) {
		log.Printf("Warning: could not remove existing socket: %v", err)
	}

	socketDir := filepath.Dir(socketPath)
	if err := os.MkdirAll(socketDir, 0755); err != nil {
		log.Fatalf("Failed to create socket directory: %v", err)
	}

	listener, err := net.Listen("unix", socketPath)
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}

	log.Printf("Successfully listening on %s", socketPath)

	// Создаём драйвер
	driver := NewHelloWorldDriver(nodeID)

	// Загружаем сохраненное состояние
	if err := driver.loadState(); err != nil {
		log.Printf("Warning: failed to load state: %v", err)
	}

	// Создаём директорию для данных томов
	if err := os.MkdirAll(VolumesDataDir, 0755); err != nil {
		log.Printf("Warning: failed to create data directory %s: %v", VolumesDataDir, err)
	}

	server := grpc.NewServer(
		grpc.UnaryInterceptor(func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
			start := time.Now()
			resp, err := handler(ctx, req)
			duration := time.Since(start)
			log.Printf("%s - duration: %v, error: %v", info.FullMethod, duration, err)
			return resp, err
		}),
	)

	csi.RegisterIdentityServer(server, driver)
	csi.RegisterControllerServer(server, driver)
	csi.RegisterNodeServer(server, driver)

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		sig := <-sigChan
		log.Printf("Received signal: %s", sig)

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		if err := driver.Shutdown(ctx); err != nil {
			log.Printf("Error during shutdown: %v", err)
		}

		server.GracefulStop()
		log.Printf("Driver stopped")
		os.Exit(0)
	}()

	log.Printf("CSI driver ready to accept requests")
	if err := server.Serve(listener); err != nil {
		log.Fatalf("Failed to serve: %v", err)
	}
}
