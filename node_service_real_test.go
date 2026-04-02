//go:build linux
// +build linux

package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// isRoot проверяет, запущен ли тест с root привилегиями
func isRoot() bool {
	return os.Geteuid() == 0
}

// TestNodePublishVolumeReal проверяет реальную публикацию тома (требует sudo)
func TestNodePublishVolumeReal(t *testing.T) {
	if !isRoot() {
		t.Skip("Skipping test: requires root privileges. Run with: sudo go test -v -run TestNodePublishVolumeReal")
	}

	driver := NewHelloWorldDriver("test-node")

	// Создаем том
	volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-real-publish-vol",
		VolumeCapabilities: []*csi.VolumeCapability{
			{
				AccessType: &csi.VolumeCapability_Mount{
					Mount: &csi.VolumeCapability_MountVolume{},
				},
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
				},
			},
		},
	})
	require.NoError(t, err)

	// Создаем временную директорию для mount point
	targetPath := filepath.Join(t.TempDir(), "mount")

	// Публикуем том
	_, err = driver.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{
		VolumeId:   volResp.Volume.VolumeId,
		TargetPath: targetPath,
		VolumeCapability: &csi.VolumeCapability{
			AccessType: &csi.VolumeCapability_Mount{
				Mount: &csi.VolumeCapability_MountVolume{},
			},
			AccessMode: &csi.VolumeCapability_AccessMode{
				Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
			},
		},
	})
	require.NoError(t, err)

	// Проверяем, что mount point создан
	_, err = os.Stat(targetPath)
	assert.NoError(t, err)

	// Проверяем, что hello.txt создан
	helloPath := filepath.Join(targetPath, "hello.txt")
	_, err = os.Stat(helloPath)
	assert.NoError(t, err)

	// Проверяем содержимое hello.txt
	content, err := os.ReadFile(helloPath)
	assert.NoError(t, err)
	assert.Contains(t, string(content), "Hello from PRODUCTION CSI driver")
	assert.Contains(t, string(content), volResp.Volume.VolumeId)

	// Cleanup
	driver.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{
		VolumeId:   volResp.Volume.VolumeId,
		TargetPath: targetPath,
	})
	driver.Shutdown(context.Background())
}

// TestNodePublishVolumeReadOnlyReal проверяет readonly mount (требует sudo)
func TestNodePublishVolumeReadOnlyReal(t *testing.T) {
	if !isRoot() {
		t.Skip("Skipping test: requires root privileges. Run with: sudo go test -v -run TestNodePublishVolumeReadOnlyReal")
	}

	driver := NewHelloWorldDriver("test-node")

	// Создаем том
	volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-real-readonly-vol",
		VolumeCapabilities: []*csi.VolumeCapability{
			{
				AccessType: &csi.VolumeCapability_Mount{
					Mount: &csi.VolumeCapability_MountVolume{},
				},
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
				},
			},
		},
	})
	require.NoError(t, err)

	// Создаем временную директорию для mount point
	targetPath := filepath.Join(t.TempDir(), "mount-ro")

	// Публикуем том в readonly режиме
	_, err = driver.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{
		VolumeId:   volResp.Volume.VolumeId,
		TargetPath: targetPath,
		Readonly:   true,
		VolumeCapability: &csi.VolumeCapability{
			AccessType: &csi.VolumeCapability_Mount{
				Mount: &csi.VolumeCapability_MountVolume{},
			},
			AccessMode: &csi.VolumeCapability_AccessMode{
				Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
			},
		},
	})
	require.NoError(t, err)

	// Проверяем, что mount point создан
	_, err = os.Stat(targetPath)
	assert.NoError(t, err)

	// Пытаемся записать файл (должно не получиться)
	testFile := filepath.Join(targetPath, "test-write.txt")
	err = os.WriteFile(testFile, []byte("test"), 0644)
	assert.Error(t, err, "Should not be able to write to readonly mount")

	// Cleanup
	driver.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{
		VolumeId:   volResp.Volume.VolumeId,
		TargetPath: targetPath,
	})
	driver.Shutdown(context.Background())
}

// TestNodeUnpublishVolumeReal проверяет реальный unpublish (требует sudo)
func TestNodeUnpublishVolumeReal(t *testing.T) {
	if !isRoot() {
		t.Skip("Skipping test: requires root privileges. Run with: sudo go test -v -run TestNodeUnpublishVolumeReal")
	}

	driver := NewHelloWorldDriver("test-node")

	// Создаем том
	volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-real-unpublish-vol",
		VolumeCapabilities: []*csi.VolumeCapability{
			{
				AccessType: &csi.VolumeCapability_Mount{
					Mount: &csi.VolumeCapability_MountVolume{},
				},
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
				},
			},
		},
	})
	require.NoError(t, err)

	// Создаем и публикуем том
	targetPath := filepath.Join(t.TempDir(), "mount-unpublish")
	_, err = driver.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{
		VolumeId:   volResp.Volume.VolumeId,
		TargetPath: targetPath,
		VolumeCapability: &csi.VolumeCapability{
			AccessType: &csi.VolumeCapability_Mount{
				Mount: &csi.VolumeCapability_MountVolume{},
			},
			AccessMode: &csi.VolumeCapability_AccessMode{
				Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
			},
		},
	})
	require.NoError(t, err)

	// Проверяем, что том смонтирован
	_, err = os.Stat(targetPath)
	require.NoError(t, err)

	// Unpublish том
	_, err = driver.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{
		VolumeId:   volResp.Volume.VolumeId,
		TargetPath: targetPath,
	})
	assert.NoError(t, err)

	// Проверяем, что директория удалена
	_, err = os.Stat(targetPath)
	assert.True(t, os.IsNotExist(err), "Target path should be removed")

	// Cleanup
	driver.Shutdown(context.Background())
}

// TestNodeGetVolumeStatsReal проверяет реальную статистику (требует sudo)
func TestNodeGetVolumeStatsReal(t *testing.T) {
	if !isRoot() {
		t.Skip("Skipping test: requires root privileges. Run with: sudo go test -v -run TestNodeGetVolumeStatsReal")
	}

	driver := NewHelloWorldDriver("test-node")

	// Создаем том
	volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-real-stats-vol",
		VolumeCapabilities: []*csi.VolumeCapability{
			{
				AccessType: &csi.VolumeCapability_Mount{
					Mount: &csi.VolumeCapability_MountVolume{},
				},
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
				},
			},
		},
	})
	require.NoError(t, err)

	// Публикуем том
	targetPath := filepath.Join(t.TempDir(), "mount-stats")
	_, err = driver.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{
		VolumeId:   volResp.Volume.VolumeId,
		TargetPath: targetPath,
		VolumeCapability: &csi.VolumeCapability{
			AccessType: &csi.VolumeCapability_Mount{
				Mount: &csi.VolumeCapability_MountVolume{},
			},
			AccessMode: &csi.VolumeCapability_AccessMode{
				Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
			},
		},
	})
	require.NoError(t, err)

	// Получаем статистику
	statsResp, err := driver.NodeGetVolumeStats(context.Background(), &csi.NodeGetVolumeStatsRequest{
		VolumeId:   volResp.Volume.VolumeId,
		VolumePath: targetPath,
	})
	require.NoError(t, err)
	require.NotNil(t, statsResp)

	// Проверяем usage
	usage := statsResp.GetUsage()
	require.NotEmpty(t, usage)

	// Проверяем bytes usage
	var bytesUsage *csi.VolumeUsage
	for _, u := range usage {
		if u.Unit == csi.VolumeUsage_BYTES {
			bytesUsage = u
			break
		}
	}
	require.NotNil(t, bytesUsage)
	assert.Greater(t, bytesUsage.Total, int64(0))
	assert.GreaterOrEqual(t, bytesUsage.Available, int64(0))
	assert.GreaterOrEqual(t, bytesUsage.Used, int64(0))

	// Cleanup
	driver.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{
		VolumeId:   volResp.Volume.VolumeId,
		TargetPath: targetPath,
	})
	driver.Shutdown(context.Background())
}

// TestNodeExpandVolumeReal проверяет реальное расширение (требует sudo)
func TestNodeExpandVolumeReal(t *testing.T) {
	if !isRoot() {
		t.Skip("Skipping test: requires root privileges. Run with: sudo go test -v -run TestNodeExpandVolumeReal")
	}

	driver := NewHelloWorldDriver("test-node")

	// Создаем том размером 1GB
	volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-real-expand-vol",
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: 1 * 1024 * 1024 * 1024, // 1GB
		},
		VolumeCapabilities: []*csi.VolumeCapability{
			{
				AccessType: &csi.VolumeCapability_Mount{
					Mount: &csi.VolumeCapability_MountVolume{},
				},
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
				},
			},
		},
	})
	require.NoError(t, err)
	assert.Equal(t, int64(1*1024*1024*1024), volResp.Volume.CapacityBytes)

	// Публикуем том
	targetPath := filepath.Join(t.TempDir(), "mount-expand")
	_, err = driver.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{
		VolumeId:   volResp.Volume.VolumeId,
		TargetPath: targetPath,
		VolumeCapability: &csi.VolumeCapability{
			AccessType: &csi.VolumeCapability_Mount{
				Mount: &csi.VolumeCapability_MountVolume{},
			},
			AccessMode: &csi.VolumeCapability_AccessMode{
				Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
			},
		},
	})
	require.NoError(t, err)

	// Расширяем том до 2GB
	expandResp, err := driver.NodeExpandVolume(context.Background(), &csi.NodeExpandVolumeRequest{
		VolumeId:   volResp.Volume.VolumeId,
		VolumePath: targetPath,
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: 2 * 1024 * 1024 * 1024, // 2GB
		},
	})
	require.NoError(t, err)
	assert.Equal(t, int64(2*1024*1024*1024), expandResp.CapacityBytes)

	// Проверяем, что размер обновился в state
	driver.mu.RLock()
	vol := driver.volumes[volResp.Volume.VolumeId]
	driver.mu.RUnlock()
	assert.Equal(t, int64(2*1024*1024*1024), vol.Size)

	// Cleanup
	driver.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{
		VolumeId:   volResp.Volume.VolumeId,
		TargetPath: targetPath,
	})
	driver.Shutdown(context.Background())
}

// TestNodePublishVolumeIdempotent проверяет идемпотентность publish (требует sudo)
func TestNodePublishVolumeIdempotent(t *testing.T) {
	if !isRoot() {
		t.Skip("Skipping test: requires root privileges. Run with: sudo go test -v -run TestNodePublishVolumeIdempotent")
	}

	driver := NewHelloWorldDriver("test-node")

	// Создаем том
	volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-idempotent-vol",
		VolumeCapabilities: []*csi.VolumeCapability{
			{
				AccessType: &csi.VolumeCapability_Mount{
					Mount: &csi.VolumeCapability_MountVolume{},
				},
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
				},
			},
		},
	})
	require.NoError(t, err)

	targetPath := filepath.Join(t.TempDir(), "mount-idempotent")

	req := &csi.NodePublishVolumeRequest{
		VolumeId:   volResp.Volume.VolumeId,
		TargetPath: targetPath,
		VolumeCapability: &csi.VolumeCapability{
			AccessType: &csi.VolumeCapability_Mount{
				Mount: &csi.VolumeCapability_MountVolume{},
			},
			AccessMode: &csi.VolumeCapability_AccessMode{
				Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
			},
		},
	}

	// Первый publish
	_, err = driver.NodePublishVolume(context.Background(), req)
	require.NoError(t, err)

	// Второй publish (должен быть идемпотентным)
	_, err = driver.NodePublishVolume(context.Background(), req)
	assert.NoError(t, err, "NodePublishVolume should be idempotent")

	// Cleanup
	driver.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{
		VolumeId:   volResp.Volume.VolumeId,
		TargetPath: targetPath,
	})
	driver.Shutdown(context.Background())
}

// TestNodeUnpublishVolumeIdempotent проверяет идемпотентность unpublish (требует sudo)
func TestNodeUnpublishVolumeIdempotent(t *testing.T) {
	if !isRoot() {
		t.Skip("Skipping test: requires root privileges. Run with: sudo go test -v -run TestNodeUnpublishVolumeIdempotent")
	}

	driver := NewHelloWorldDriver("test-node")

	// Создаем том
	volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-unpublish-idempotent-vol",
		VolumeCapabilities: []*csi.VolumeCapability{
			{
				AccessType: &csi.VolumeCapability_Mount{
					Mount: &csi.VolumeCapability_MountVolume{},
				},
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
				},
			},
		},
	})
	require.NoError(t, err)

	targetPath := filepath.Join(t.TempDir(), "mount-unpublish-idempotent")

	// Публикуем том
	_, err = driver.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{
		VolumeId:   volResp.Volume.VolumeId,
		TargetPath: targetPath,
		VolumeCapability: &csi.VolumeCapability{
			AccessType: &csi.VolumeCapability_Mount{
				Mount: &csi.VolumeCapability_MountVolume{},
			},
			AccessMode: &csi.VolumeCapability_AccessMode{
				Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
			},
		},
	})
	require.NoError(t, err)

	req := &csi.NodeUnpublishVolumeRequest{
		VolumeId:   volResp.Volume.VolumeId,
		TargetPath: targetPath,
	}

	// Первый unpublish
	_, err = driver.NodeUnpublishVolume(context.Background(), req)
	assert.NoError(t, err)

	// Второй unpublish (должен быть идемпотентным)
	_, err = driver.NodeUnpublishVolume(context.Background(), req)
	assert.NoError(t, err, "NodeUnpublishVolume should be idempotent")

	// Cleanup
	driver.Shutdown(context.Background())
}

// TestNodePublishVolumeWithTempFS проверяет mount с tmpfs (требует sudo)
func TestNodePublishVolumeWithTempFS(t *testing.T) {
	if !isRoot() {
		t.Skip("Skipping test: requires root privileges. Run with: sudo go test -v -run TestNodePublishVolumeWithTempFS")
	}

	// Создаем временную директорию
	tmpDir, err := os.MkdirTemp("", "test-tmpfs-*")
	require.NoError(t, err)
	defer os.RemoveAll(tmpDir)

	// Монтируем tmpfs
	err = unix.Mount("tmpfs", tmpDir, "tmpfs", 0, "size=10M")
	require.NoError(t, err)
	defer unix.Unmount(tmpDir, 0)

	// Проверяем, что tmpfs смонтирован
	var stat unix.Statfs_t
	err = unix.Statfs(tmpDir, &stat)
	require.NoError(t, err)

	// Создаем файл в tmpfs
	testFile := filepath.Join(tmpDir, "test.txt")
	err = os.WriteFile(testFile, []byte("test content"), 0644)
	require.NoError(t, err)

	// Проверяем, что файл существует
	content, err := os.ReadFile(testFile)
	require.NoError(t, err)
	assert.Equal(t, "test content", string(content))

	t.Log("✅ tmpfs mount test passed")
}

// TestNodeUnpublishVolumeForce проверяет принудительное размонтирование (требует sudo)
func TestNodeUnpublishVolumeForce(t *testing.T) {
	if !isRoot() {
		t.Skip("Skipping test: requires root privileges. Run with: sudo go test -v -run TestNodeUnpublishVolumeForce")
	}

	driver := NewHelloWorldDriver("test-node")

	// Создаем том
	volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-force-unpublish-vol",
		VolumeCapabilities: []*csi.VolumeCapability{
			{
				AccessType: &csi.VolumeCapability_Mount{
					Mount: &csi.VolumeCapability_MountVolume{},
				},
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
				},
			},
		},
	})
	require.NoError(t, err)

	// Публикуем том
	targetPath := filepath.Join(t.TempDir(), "mount-force")
	_, err = driver.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{
		VolumeId:   volResp.Volume.VolumeId,
		TargetPath: targetPath,
		VolumeCapability: &csi.VolumeCapability{
			AccessType: &csi.VolumeCapability_Mount{
				Mount: &csi.VolumeCapability_MountVolume{},
			},
			AccessMode: &csi.VolumeCapability_AccessMode{
				Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
			},
		},
	})
	require.NoError(t, err)

	// Открываем файл в смонтированном томе (создаем активный дескриптор)
	testFile := filepath.Join(targetPath, "test-open.txt")
	f, err := os.Create(testFile)
	require.NoError(t, err)
	defer f.Close()

	// Пишем данные
	_, err = f.WriteString("test data")
	require.NoError(t, err)

	// Unpublish том (должен размонтировать даже с открытым файлом)
	_, err = driver.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{
		VolumeId:   volResp.Volume.VolumeId,
		TargetPath: targetPath,
	})
	assert.NoError(t, err)

	// Проверяем, что директория удалена
	_, err = os.Stat(targetPath)
	assert.True(t, os.IsNotExist(err), "Target path should be removed after unpublish")

	// Cleanup
	driver.Shutdown(context.Background())
}

// TestNodeGetVolumeStatsDifferentFS проверяет статистику на разных FS (требует sudo)
func TestNodeGetVolumeStatsDifferentFS(t *testing.T) {
	if !isRoot() {
		t.Skip("Skipping test: requires root privileges. Run with: sudo go test -v -run TestNodeGetVolumeStatsDifferentFS")
	}

	driver := NewHelloWorldDriver("test-node")

	tests := []struct {
		name   string
		fstype string
		opts   string
	}{
		{"tmpfs", "tmpfs", "size=10M"},
		{"ext4", "ext4", ""}, // Требует создания loop device
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.fstype == "ext4" {
				t.Skip("Skipping ext4 test: requires loop device setup")
				return
			}

			// Создаем временную директорию
			tmpDir, err := os.MkdirTemp("", "test-fs-*")
			require.NoError(t, err)
			defer os.RemoveAll(tmpDir)

			// Монтируем файловую систему
			err = unix.Mount(tt.fstype, tmpDir, tt.fstype, 0, tt.opts)
			require.NoError(t, err)
			defer unix.Unmount(tmpDir, 0)

			// Получаем статистику
			var stat unix.Statfs_t
			err = unix.Statfs(tmpDir, &stat)
			require.NoError(t, err)

			// Проверяем базовые поля
			assert.Greater(t, stat.Blocks, uint64(0), "Blocks should be > 0")
			assert.Greater(t, stat.Bfree, uint64(0), "Bfree should be > 0")
			assert.Greater(t, stat.Bavail, uint64(0), "Bavail should be > 0")
			assert.Greater(t, stat.Files, uint64(0), "Files should be > 0")

			t.Logf("✅ %s stats: Blocks=%d, Bfree=%d, Bavail=%d", tt.fstype, stat.Blocks, stat.Bfree, stat.Bavail)
		})
	}

	// Cleanup
	driver.Shutdown(context.Background())
}

// TestNodeExpandVolumeWithData проверяет расширение с сохранением данных (требует sudo)
func TestNodeExpandVolumeWithData(t *testing.T) {
	if !isRoot() {
		t.Skip("Skipping test: requires root privileges. Run with: sudo go test -v -run TestNodeExpandVolumeWithData")
	}

	driver := NewHelloWorldDriver("test-node")

	// Создаем том 1GB
	volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-expand-data-vol",
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: 1 * 1024 * 1024 * 1024,
		},
		VolumeCapabilities: []*csi.VolumeCapability{
			{
				AccessType: &csi.VolumeCapability_Mount{
					Mount: &csi.VolumeCapability_MountVolume{},
				},
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
				},
			},
		},
	})
	require.NoError(t, err)

	// Публикуем том
	targetPath := filepath.Join(t.TempDir(), "mount-expand-data")
	_, err = driver.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{
		VolumeId:   volResp.Volume.VolumeId,
		TargetPath: targetPath,
		VolumeCapability: &csi.VolumeCapability{
			AccessType: &csi.VolumeCapability_Mount{
				Mount: &csi.VolumeCapability_MountVolume{},
			},
			AccessMode: &csi.VolumeCapability_AccessMode{
				Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
			},
		},
	})
	require.NoError(t, err)

	// Записываем тестовые данные
	testData := "Important data that should survive expansion"
	testFile := filepath.Join(targetPath, "important-data.txt")
	err = os.WriteFile(testFile, []byte(testData), 0644)
	require.NoError(t, err)

	// Читаем данные для проверки
	originalContent, err := os.ReadFile(testFile)
	require.NoError(t, err)
	assert.Equal(t, testData, string(originalContent))

	// Расширяем том до 2GB
	expandResp, err := driver.NodeExpandVolume(context.Background(), &csi.NodeExpandVolumeRequest{
		VolumeId:   volResp.Volume.VolumeId,
		VolumePath: targetPath,
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: 2 * 1024 * 1024 * 1024,
		},
	})
	require.NoError(t, err)
	assert.Equal(t, int64(2*1024*1024*1024), expandResp.CapacityBytes)

	// Проверяем целостность данных после расширения
	expandedContent, err := os.ReadFile(testFile)
	require.NoError(t, err)
	assert.Equal(t, testData, string(expandedContent), "Data should survive expansion")

	// Проверяем, что можем записать новые данные
	newData := "\nNew data after expansion"
	f, err := os.OpenFile(testFile, os.O_APPEND|os.O_WRONLY, 0644)
	require.NoError(t, err)
	_, err = f.WriteString(newData)
	require.NoError(t, err)
	f.Close()

	// Проверяем финальное содержимое
	finalContent, err := os.ReadFile(testFile)
	require.NoError(t, err)
	assert.Equal(t, testData+newData, string(finalContent))

	// Cleanup
	driver.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{
		VolumeId:   volResp.Volume.VolumeId,
		TargetPath: targetPath,
	})
	driver.Shutdown(context.Background())
}

// TestNodePublishVolumeStress проверяет стресс-тест mount/unmount (требует sudo)
func TestNodePublishVolumeStress(t *testing.T) {
	if !isRoot() {
		t.Skip("Skipping test: requires root privileges. Run with: sudo go test -v -run TestNodePublishVolumeStress")
	}

	driver := NewHelloWorldDriver("test-node")

	// Создаем том
	volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-stress-mount-vol",
		VolumeCapabilities: []*csi.VolumeCapability{
			{
				AccessType: &csi.VolumeCapability_Mount{
					Mount: &csi.VolumeCapability_MountVolume{},
				},
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
				},
			},
		},
	})
	require.NoError(t, err)

	// Выполняем 100 циклов mount/unmount
	baseDir := t.TempDir()
	for i := 0; i < 100; i++ {
		targetPath := filepath.Join(baseDir, "mount", string(rune('a'+i%26)), string(rune('0'+i%10)))

		// Publish
		_, err = driver.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{
			VolumeId:   volResp.Volume.VolumeId,
			TargetPath: targetPath,
			VolumeCapability: &csi.VolumeCapability{
				AccessType: &csi.VolumeCapability_Mount{
					Mount: &csi.VolumeCapability_MountVolume{},
				},
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
				},
			},
		})
		require.NoError(t, err, "Publish failed at iteration %d", i)

		// Проверяем mount
		_, err = os.Stat(targetPath)
		require.NoError(t, err, "Mount point should exist at iteration %d", i)

		// Unpublish
		_, err = driver.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{
			VolumeId:   volResp.Volume.VolumeId,
			TargetPath: targetPath,
		})
		require.NoError(t, err, "Unpublish failed at iteration %d", i)

		// Проверяем, что директория удалена
		_, err = os.Stat(targetPath)
		assert.True(t, os.IsNotExist(err), "Mount point should be removed at iteration %d", i)
	}

	t.Log("✅ Stress test passed: 100 mount/unmount cycles completed successfully")

	// Cleanup
	driver.Shutdown(context.Background())
}

// TestNodePublishVolumeConcurrent проверяет параллельные mount операции (требует sudo)
func TestNodePublishVolumeConcurrent(t *testing.T) {
	if !isRoot() {
		t.Skip("Skipping test: requires root privileges. Run with: sudo go test -v -run TestNodePublishVolumeConcurrent")
	}

	driver := NewHelloWorldDriver("test-node")

	// Создаем 10 томов
	volumes := make([]*csi.Volume, 10)
	for i := 0; i < 10; i++ {
		volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
			Name: fmt.Sprintf("test-concurrent-vol-%d", i),
			VolumeCapabilities: []*csi.VolumeCapability{
				{
					AccessType: &csi.VolumeCapability_Mount{
						Mount: &csi.VolumeCapability_MountVolume{},
					},
					AccessMode: &csi.VolumeCapability_AccessMode{
						Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
					},
				},
			},
		})
		require.NoError(t, err)
		volumes[i] = volResp.Volume
	}

	baseDir := t.TempDir()

	// Параллельно публикуем все тома
	done := make(chan error, 10)
	for i := 0; i < 10; i++ {
		i := i
		go func() {
			targetPath := filepath.Join(baseDir, fmt.Sprintf("mount-%d", i))
			_, err := driver.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{
				VolumeId:   volumes[i].VolumeId,
				TargetPath: targetPath,
				VolumeCapability: &csi.VolumeCapability{
					AccessType: &csi.VolumeCapability_Mount{
						Mount: &csi.VolumeCapability_MountVolume{},
					},
					AccessMode: &csi.VolumeCapability_AccessMode{
						Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
					},
				},
			})
			done <- err
		}()
	}

	// Ждем завершения всех publish операций
	for i := 0; i < 10; i++ {
		err := <-done
		assert.NoError(t, err, "Concurrent publish %d failed", i)
	}

	// Проверяем, что все тома смонтированы
	for i := 0; i < 10; i++ {
		targetPath := filepath.Join(baseDir, fmt.Sprintf("mount-%d", i))
		_, err := os.Stat(targetPath)
		assert.NoError(t, err, "Mount point %d should exist", i)
	}

	// Параллельно unpublish все тома
	for i := 0; i < 10; i++ {
		i := i
		go func() {
			targetPath := filepath.Join(baseDir, fmt.Sprintf("mount-%d", i))
			_, err := driver.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{
				VolumeId:   volumes[i].VolumeId,
				TargetPath: targetPath,
			})
			done <- err
		}()
	}

	// Ждем завершения всех unpublish операций
	for i := 0; i < 10; i++ {
		err := <-done
		assert.NoError(t, err, "Concurrent unpublish %d failed", i)
	}

	t.Log("✅ Concurrent mount/unmount test passed: 10 volumes")

	// Cleanup
	driver.Shutdown(context.Background())
}

// TestNodePublishVolumeWithSymlinks проверяет работу с symlinks (требует sudo)
func TestNodePublishVolumeWithSymlinks(t *testing.T) {
	if !isRoot() {
		t.Skip("Skipping test: requires root privileges. Run with: sudo go test -v -run TestNodePublishVolumeWithSymlinks")
	}

	driver := NewHelloWorldDriver("test-node")

	// Создаем том
	volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-symlink-vol",
		VolumeCapabilities: []*csi.VolumeCapability{
			{
				AccessType: &csi.VolumeCapability_Mount{
					Mount: &csi.VolumeCapability_MountVolume{},
				},
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
				},
			},
		},
	})
	require.NoError(t, err)

	// Создаем symlink в volume data
	volumeDataPath := filepath.Join(VolumesDataDir, volResp.Volume.VolumeId)
	symlinkPath := filepath.Join(volumeDataPath, "link-to-file")
	targetFile := filepath.Join(volumeDataPath, "target-file.txt")

	err = os.WriteFile(targetFile, []byte("target content"), 0644)
	require.NoError(t, err)

	err = os.Symlink(targetFile, symlinkPath)
	require.NoError(t, err)

	// Публикуем том
	mountPath := filepath.Join(t.TempDir(), "mount-symlink")
	_, err = driver.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{
		VolumeId:   volResp.Volume.VolumeId,
		TargetPath: mountPath,
		VolumeCapability: &csi.VolumeCapability{
			AccessType: &csi.VolumeCapability_Mount{
				Mount: &csi.VolumeCapability_MountVolume{},
			},
			AccessMode: &csi.VolumeCapability_AccessMode{
				Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
			},
		},
	})
	require.NoError(t, err)

	// Проверяем, что symlink работает в смонтированном томе
	mountedSymlink := filepath.Join(mountPath, "link-to-file")
	content, err := os.ReadFile(mountedSymlink)
	require.NoError(t, err)
	assert.Equal(t, "target content", string(content), "Symlink should work in mounted volume")

	// Cleanup
	driver.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{
		VolumeId:   volResp.Volume.VolumeId,
		TargetPath: mountPath,
	})
	driver.Shutdown(context.Background())
}

// TestNodePublishVolumePermissions проверяет права доступа (требует sudo)
func TestNodePublishVolumePermissions(t *testing.T) {
	if !isRoot() {
		t.Skip("Skipping test: requires root privileges. Run with: sudo go test -v -run TestNodePublishVolumePermissions")
	}

	driver := NewHelloWorldDriver("test-node")

	// Создаем том
	volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-perms-vol",
		VolumeCapabilities: []*csi.VolumeCapability{
			{
				AccessType: &csi.VolumeCapability_Mount{
					Mount: &csi.VolumeCapability_MountVolume{},
				},
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
				},
			},
		},
	})
	require.NoError(t, err)

	// Создаем файл с определенными правами в volume data
	volumeDataPath := filepath.Join(VolumesDataDir, volResp.Volume.VolumeId)
	testFile := filepath.Join(volumeDataPath, "perms-test.txt")
	err = os.WriteFile(testFile, []byte("test"), 0600) // rw-------
	require.NoError(t, err)

	// Публикуем том
	mountPath := filepath.Join(t.TempDir(), "mount-perms")
	_, err = driver.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{
		VolumeId:   volResp.Volume.VolumeId,
		TargetPath: mountPath,
		VolumeCapability: &csi.VolumeCapability{
			AccessType: &csi.VolumeCapability_Mount{
				Mount: &csi.VolumeCapability_MountVolume{},
			},
			AccessMode: &csi.VolumeCapability_AccessMode{
				Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
			},
		},
	})
	require.NoError(t, err)

	// Проверяем права доступа в смонтированном томе
	mountedFile := filepath.Join(mountPath, "perms-test.txt")
	info, err := os.Stat(mountedFile)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0600), info.Mode().Perm(), "Permissions should be preserved")

	// Cleanup
	driver.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{
		VolumeId:   volResp.Volume.VolumeId,
		TargetPath: mountPath,
	})
	driver.Shutdown(context.Background())
}

// TestNodeGetVolumeStatsAfterWrites проверяет статистику после записи данных (требует sudo)
func TestNodeGetVolumeStatsAfterWrites(t *testing.T) {
	if !isRoot() {
		t.Skip("Skipping test: requires root privileges. Run with: sudo go test -v -run TestNodeGetVolumeStatsAfterWrites")
	}

	driver := NewHelloWorldDriver("test-node")

	// Создаем том
	volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-stats-writes-vol",
		VolumeCapabilities: []*csi.VolumeCapability{
			{
				AccessType: &csi.VolumeCapability_Mount{
					Mount: &csi.VolumeCapability_MountVolume{},
				},
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
				},
			},
		},
	})
	require.NoError(t, err)

	// Публикуем том
	targetPath := filepath.Join(t.TempDir(), "mount-stats-writes")
	_, err = driver.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{
		VolumeId:   volResp.Volume.VolumeId,
		TargetPath: targetPath,
		VolumeCapability: &csi.VolumeCapability{
			AccessType: &csi.VolumeCapability_Mount{
				Mount: &csi.VolumeCapability_MountVolume{},
			},
			AccessMode: &csi.VolumeCapability_AccessMode{
				Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
			},
		},
	})
	require.NoError(t, err)

	// Получаем начальную статистику
	statsResp1, err := driver.NodeGetVolumeStats(context.Background(), &csi.NodeGetVolumeStatsRequest{
		VolumeId:   volResp.Volume.VolumeId,
		VolumePath: targetPath,
	})
	require.NoError(t, err)

	var initialUsed int64
	for _, u := range statsResp1.Usage {
		if u.Unit == csi.VolumeUsage_BYTES {
			initialUsed = u.Used
			break
		}
	}

	// Записываем 10MB данных
	testFile := filepath.Join(targetPath, "large-file.dat")
	data := make([]byte, 10*1024*1024) // 10MB
	err = os.WriteFile(testFile, data, 0644)
	require.NoError(t, err)

	// Получаем статистику после записи
	statsResp2, err := driver.NodeGetVolumeStats(context.Background(), &csi.NodeGetVolumeStatsRequest{
		VolumeId:   volResp.Volume.VolumeId,
		VolumePath: targetPath,
	})
	require.NoError(t, err)

	var finalUsed int64
	for _, u := range statsResp2.Usage {
		if u.Unit == csi.VolumeUsage_BYTES {
			finalUsed = u.Used
			break
		}
	}

	// Проверяем, что Used увеличился
	assert.Greater(t, finalUsed, initialUsed, "Used bytes should increase after writing data")

	// Разница должна быть примерно 10MB (с учетом метаданных)
	diff := finalUsed - initialUsed
	assert.GreaterOrEqual(t, diff, int64(10*1024*1024), "Difference should be at least 10MB")

	t.Logf("✅ Stats test passed: Used increased from %d to %d bytes (+%d)", initialUsed, finalUsed, diff)

	// Cleanup
	driver.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{
		VolumeId:   volResp.Volume.VolumeId,
		TargetPath: targetPath,
	})
	driver.Shutdown(context.Background())
}

// TestNodeUnpublishVolumeNotMounted проверяет unpublish несмонтированного тома (требует sudo)
func TestNodeUnpublishVolumeNotMounted(t *testing.T) {
	if !isRoot() {
		t.Skip("Skipping test: requires root privileges. Run with: sudo go test -v -run TestNodeUnpublishVolumeNotMounted")
	}

	driver := NewHelloWorldDriver("test-node")

	// Создаем том
	volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-not-mounted-vol",
		VolumeCapabilities: []*csi.VolumeCapability{
			{
				AccessType: &csi.VolumeCapability_Mount{
					Mount: &csi.VolumeCapability_MountVolume{},
				},
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
				},
			},
		},
	})
	require.NoError(t, err)

	// Пытаемся unpublish том, который не был смонтирован
	targetPath := filepath.Join(t.TempDir(), "not-mounted")
	_, err = driver.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{
		VolumeId:   volResp.Volume.VolumeId,
		TargetPath: targetPath,
	})

	// Должно быть успешно (идемпотентность)
	assert.NoError(t, err, "Unpublish of non-mounted volume should succeed (idempotent)")

	// Cleanup
	driver.Shutdown(context.Background())
}
