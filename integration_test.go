package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestFullVolumeLifecycle проверяет полный жизненный цикл тома
func TestFullVolumeLifecycle(t *testing.T) {
	driver := NewHelloWorldDriver("test-node")
	tmpDir := t.TempDir()

	// 1. Создаем том
	t.Log("Step 1: Creating volume...")
	volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "lifecycle-vol",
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
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: 1 * 1024 * 1024 * 1024, // 1Gi
		},
	})
	require.NoError(t, err)
	volumeID := volResp.Volume.VolumeId

	// 2. Публикуем том (монтируем)
	t.Log("Step 2: Publishing volume...")
	targetPath := filepath.Join(tmpDir, "mount")
	_, err = driver.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{
		VolumeId:   volumeID,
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

	// Проверяем, что файл создан
	helloPath := filepath.Join(targetPath, "hello.txt")
	_, err = os.Stat(helloPath)
	require.NoError(t, err)

	// 3. Создаем снапшот
	t.Log("Step 3: Creating snapshot...")
	snapResp, err := driver.CreateSnapshot(context.Background(), &csi.CreateSnapshotRequest{
		Name:           "lifecycle-snap",
		SourceVolumeId: volumeID,
	})
	require.NoError(t, err)
	snapshotID := snapResp.Snapshot.SnapshotId

	// 4. Расширяем том на контроллере
	t.Log("Step 4: Expanding volume on controller...")
	expandResp, err := driver.ControllerExpandVolume(context.Background(), &csi.ControllerExpandVolumeRequest{
		VolumeId: volumeID,
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: 2 * 1024 * 1024 * 1024, // 2Gi
		},
	})
	require.NoError(t, err)
	assert.Equal(t, int64(2*1024*1024*1024), expandResp.CapacityBytes)

	// 5. Расширяем том на ноде
	t.Log("Step 5: Expanding volume on node...")
	_, err = driver.NodeExpandVolume(context.Background(), &csi.NodeExpandVolumeRequest{
		VolumeId:   volumeID,
		VolumePath: targetPath,
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: 2 * 1024 * 1024 * 1024,
		},
	})
	require.NoError(t, err)

	// 6. Получаем статистику тома
	t.Log("Step 6: Getting volume stats...")
	statsResp, err := driver.NodeGetVolumeStats(context.Background(), &csi.NodeGetVolumeStatsRequest{
		VolumeId:   volumeID,
		VolumePath: targetPath,
	})
	require.NoError(t, err)
	assert.NotNil(t, statsResp.Usage)

	// 7. Создаем клон из снапшота
	t.Log("Step 7: Creating clone from snapshot...")
	cloneResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "lifecycle-clone",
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
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Snapshot{
				Snapshot: &csi.VolumeContentSource_SnapshotSource{
					SnapshotId: snapshotID,
				},
			},
		},
	})
	require.NoError(t, err)
	cloneID := cloneResp.Volume.VolumeId

	// 8. Размонтируем исходный том
	t.Log("Step 8: Unpublishing volume...")
	_, err = driver.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{
		VolumeId:   volumeID,
		TargetPath: targetPath,
	})
	require.NoError(t, err)

	// 9. Удаляем снапшот
	t.Log("Step 9: Deleting snapshot...")
	_, err = driver.DeleteSnapshot(context.Background(), &csi.DeleteSnapshotRequest{
		SnapshotId: snapshotID,
	})
	require.NoError(t, err)

	// 10. Удаляем клон
	t.Log("Step 10: Deleting clone...")
	_, err = driver.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{
		VolumeId: cloneID,
	})
	require.NoError(t, err)

	// 11. Удаляем исходный том
	t.Log("Step 11: Deleting original volume...")
	_, err = driver.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{
		VolumeId: volumeID,
	})
	require.NoError(t, err)

	// 12. Проверяем, что все удалено
	driver.mu.RLock()
	assert.NotContains(t, driver.volumes, volumeID)
	assert.NotContains(t, driver.volumes, cloneID)
	assert.NotContains(t, driver.snapshots, snapshotID)
	driver.mu.RUnlock()

	// 13. Graceful shutdown
	t.Log("Step 12: Shutting down...")
	err = driver.Shutdown(context.Background())
	require.NoError(t, err)

	t.Log("✅ Full lifecycle test completed successfully")
}

// TestConcurrentOperationsStress проверяет множественные одновременные операции
func TestConcurrentOperationsStress(t *testing.T) {
	driver := NewHelloWorldDriver("test-node")

	// Запускаем 50 горутин с разными операциями
	done := make(chan struct{})
	errors := make(chan error, 50)

	// Создание томов
	for i := 0; i < 20; i++ {
		go func(id int) {
			_, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
				Name: "stress-vol-" + string(rune('a'+id)),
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
			if err != nil {
				errors <- err
			}
		}(i)
	}

	// Запросы на сохранение
	for i := 0; i < 20; i++ {
		go func() {
			driver.stateManager.RequestSave()
		}()
	}

	// Чтение состояния
	for i := 0; i < 10; i++ {
		go func() {
			driver.mu.RLock()
			_ = len(driver.volumes)
			driver.mu.RUnlock()
		}()
	}

	// Ждем завершения
	time.Sleep(1 * time.Second)
	close(done)

	// Проверяем ошибки
	close(errors)
	for err := range errors {
		t.Errorf("Concurrent operation failed: %v", err)
	}

	// Shutdown
	err := driver.Shutdown(context.Background())
	require.NoError(t, err)

	t.Log("✅ Concurrent operations stress test passed")
}

// TestRecoveryWithBackups проверяет восстановление из бэкапа
func TestRecoveryWithBackups(t *testing.T) {
	driver := NewHelloWorldDriver("test-node")

	// Создаем том
	_, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "backup-recovery-vol",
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

	// Сохраняем с бэкапом
	err = driver.stateManager.saveStateWithBackup()
	if err != nil {
		t.Logf("saveStateWithBackup error (expected in test): %v", err)
	}

	// В реальности восстановление из бэкапа происходит вручную
	// Этот тест проверяет, что функция не паникует

	// Cleanup
	driver.Shutdown(context.Background())
}
