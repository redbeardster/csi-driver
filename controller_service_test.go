package main

import (
	"context"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestDeleteVolume проверяет удаление тома
func TestDeleteVolume(t *testing.T) {
	driver := NewHelloWorldDriver("test-node")

	// Создаем том
	volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-delete-vol",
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

	volumeID := volResp.Volume.VolumeId

	// Проверяем, что том существует
	driver.mu.RLock()
	_, exists := driver.volumes[volumeID]
	driver.mu.RUnlock()
	assert.True(t, exists, "Volume should exist before deletion")

	// Удаляем том
	_, err = driver.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{
		VolumeId: volumeID,
	})
	require.NoError(t, err)

	// Проверяем, что том удален
	driver.mu.RLock()
	_, exists = driver.volumes[volumeID]
	driver.mu.RUnlock()
	assert.False(t, exists, "Volume should be deleted")

	// Cleanup
	driver.Shutdown(context.Background())
}

// TestDeleteVolumeNotFound проверяет удаление несуществующего тома
func TestDeleteVolumeNotFound(t *testing.T) {
	driver := NewHelloWorldDriver("test-node")

	// Удаляем несуществующий том - не должно быть ошибки (идемпотентность)
	_, err := driver.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{
		VolumeId: "non-existent-vol-12345",
	})
	require.NoError(t, err, "Deleting non-existent volume should be idempotent")

	// Cleanup
	driver.Shutdown(context.Background())
}

// TestDeleteSnapshot проверяет удаление снапшота
func TestDeleteSnapshot(t *testing.T) {
	driver := NewHelloWorldDriver("test-node")

	// Создаем том
	volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-snap-source",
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

	// Создаем снапшот
	snapResp, err := driver.CreateSnapshot(context.Background(), &csi.CreateSnapshotRequest{
		Name:           "test-delete-snap",
		SourceVolumeId: volResp.Volume.VolumeId,
	})
	require.NoError(t, err)

	snapshotID := snapResp.Snapshot.SnapshotId

	// Проверяем, что снапшот существует
	driver.mu.RLock()
	_, exists := driver.snapshots[snapshotID]
	driver.mu.RUnlock()
	assert.True(t, exists, "Snapshot should exist before deletion")

	// Удаляем снапшот
	_, err = driver.DeleteSnapshot(context.Background(), &csi.DeleteSnapshotRequest{
		SnapshotId: snapshotID,
	})
	require.NoError(t, err)

	// Проверяем, что снапшот удален
	driver.mu.RLock()
	_, exists = driver.snapshots[snapshotID]
	driver.mu.RUnlock()
	assert.False(t, exists, "Snapshot should be deleted")

	// Cleanup
	driver.Shutdown(context.Background())
}

// TestListSnapshots проверяет получение списка снапшотов
func TestListSnapshots(t *testing.T) {
	driver := NewHelloWorldDriver("test-node")

	// Создаем том
	volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-list-vol",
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

	// Создаем несколько снапшотов
	snap1, err := driver.CreateSnapshot(context.Background(), &csi.CreateSnapshotRequest{
		Name:           "snap-list-1",
		SourceVolumeId: volResp.Volume.VolumeId,
	})
	require.NoError(t, err)

	snap2, err := driver.CreateSnapshot(context.Background(), &csi.CreateSnapshotRequest{
		Name:           "snap-list-2",
		SourceVolumeId: volResp.Volume.VolumeId,
	})
	require.NoError(t, err)

	// Получаем список всех снапшотов
	resp, err := driver.ListSnapshots(context.Background(), &csi.ListSnapshotsRequest{})
	require.NoError(t, err)
	assert.GreaterOrEqual(t, len(resp.Entries), 2, "Should have at least 2 snapshots")

	// Фильтрация по snapshot_id
	resp, err = driver.ListSnapshots(context.Background(), &csi.ListSnapshotsRequest{
		SnapshotId: snap1.Snapshot.SnapshotId,
	})
	require.NoError(t, err)
	assert.Len(t, resp.Entries, 1)
	assert.Equal(t, snap1.Snapshot.SnapshotId, resp.Entries[0].Snapshot.SnapshotId)

	// Фильтрация по source_volume_id
	resp, err = driver.ListSnapshots(context.Background(), &csi.ListSnapshotsRequest{
		SourceVolumeId: volResp.Volume.VolumeId,
	})
	require.NoError(t, err)
	assert.GreaterOrEqual(t, len(resp.Entries), 2)

	// Проверяем, что оба снапшота в списке
	snapIDs := make(map[string]bool)
	for _, entry := range resp.Entries {
		snapIDs[entry.Snapshot.SnapshotId] = true
	}
	assert.True(t, snapIDs[snap1.Snapshot.SnapshotId])
	assert.True(t, snapIDs[snap2.Snapshot.SnapshotId])

	// Cleanup
	driver.Shutdown(context.Background())
}

// TestListVolumes проверяет получение списка томов
func TestListVolumes(t *testing.T) {
	driver := NewHelloWorldDriver("test-node")

	// Создаем несколько томов
	vol1, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "list-vol-1",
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

	vol2, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "list-vol-2",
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

	// Получаем список томов
	resp, err := driver.ListVolumes(context.Background(), &csi.ListVolumesRequest{})
	require.NoError(t, err)
	assert.GreaterOrEqual(t, len(resp.Entries), 2)

	// Проверяем, что оба тома в списке
	volIDs := make(map[string]bool)
	for _, entry := range resp.Entries {
		volIDs[entry.Volume.VolumeId] = true
	}
	assert.True(t, volIDs[vol1.Volume.VolumeId])
	assert.True(t, volIDs[vol2.Volume.VolumeId])

	// Cleanup
	driver.Shutdown(context.Background())
}

// TestControllerExpandVolume проверяет расширение тома
func TestControllerExpandVolume(t *testing.T) {
	driver := NewHelloWorldDriver("test-node")

	// Создаем том с начальным размером 1Gi
	volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-expand-vol",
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

	// Расширяем том до 2Gi
	expandResp, err := driver.ControllerExpandVolume(context.Background(), &csi.ControllerExpandVolumeRequest{
		VolumeId: volResp.Volume.VolumeId,
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: 2 * 1024 * 1024 * 1024, // 2Gi
		},
	})
	require.NoError(t, err)

	assert.Equal(t, int64(2*1024*1024*1024), expandResp.CapacityBytes)
	assert.True(t, expandResp.NodeExpansionRequired)

	// Проверяем, что размер обновился в памяти
	driver.mu.RLock()
	vol := driver.volumes[volResp.Volume.VolumeId]
	driver.mu.RUnlock()
	assert.Equal(t, int64(2*1024*1024*1024), vol.Size)

	// Cleanup
	driver.Shutdown(context.Background())
}

// TestControllerExpandVolumeShrink проверяет, что нельзя уменьшить том
func TestControllerExpandVolumeShrink(t *testing.T) {
	driver := NewHelloWorldDriver("test-node")

	// Создаем том с размером 2Gi
	volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-shrink-vol",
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
			RequiredBytes: 2 * 1024 * 1024 * 1024, // 2Gi
		},
	})
	require.NoError(t, err)

	// Попытка уменьшить до 1Gi
	_, err = driver.ControllerExpandVolume(context.Background(), &csi.ControllerExpandVolumeRequest{
		VolumeId: volResp.Volume.VolumeId,
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: 1 * 1024 * 1024 * 1024, // 1Gi
		},
	})
	assert.Error(t, err, "Should not allow shrinking")
	assert.Contains(t, err.Error(), "must be greater than current size")

	// Cleanup
	driver.Shutdown(context.Background())
}

// TestValidateVolumeCapabilities проверяет валидацию capabilities
func TestValidateVolumeCapabilities(t *testing.T) {
	driver := NewHelloWorldDriver("test-node")

	// Создаем том
	volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-validate-vol",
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

	// Валидируем корректные capabilities
	resp, err := driver.ValidateVolumeCapabilities(context.Background(), &csi.ValidateVolumeCapabilitiesRequest{
		VolumeId: volResp.Volume.VolumeId,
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
	assert.NotNil(t, resp.Confirmed)

	// Cleanup
	driver.Shutdown(context.Background())
}

// TestCreateVolumeFromSnapshot проверяет создание тома из снапшота
func TestCreateVolumeFromSnapshot(t *testing.T) {
	driver := NewHelloWorldDriver("test-node")

	// Создаем исходный том
	volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "source-vol",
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

	// Создаем снапшот
	snapResp, err := driver.CreateSnapshot(context.Background(), &csi.CreateSnapshotRequest{
		Name:           "source-snap",
		SourceVolumeId: volResp.Volume.VolumeId,
	})
	require.NoError(t, err)

	// Создаем том из снапшота
	cloneResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "clone-from-snap",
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
					SnapshotId: snapResp.Snapshot.SnapshotId,
				},
			},
		},
	})
	require.NoError(t, err)

	// Проверяем, что клон создан
	driver.mu.RLock()
	clone := driver.volumes[cloneResp.Volume.VolumeId]
	driver.mu.RUnlock()
	assert.NotNil(t, clone)
	// Клон должен иметь тот же размер, что и снапшот
	assert.Equal(t, snapResp.Snapshot.SizeBytes, clone.Size)

	// Cleanup
	driver.Shutdown(context.Background())
}

// TestCreateVolumeFromVolume проверяет клонирование тома
func TestCreateVolumeFromVolume(t *testing.T) {
	driver := NewHelloWorldDriver("test-node")

	// Создаем исходный том
	volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "source-clone-vol",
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

	// Клонируем том
	cloneResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "cloned-vol",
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
			Type: &csi.VolumeContentSource_Volume{
				Volume: &csi.VolumeContentSource_VolumeSource{
					VolumeId: volResp.Volume.VolumeId,
				},
			},
		},
	})
	require.NoError(t, err)

	// Проверяем, что клон создан
	driver.mu.RLock()
	clone := driver.volumes[cloneResp.Volume.VolumeId]
	driver.mu.RUnlock()
	assert.NotNil(t, clone)
	// Клон должен иметь тот же размер, что и исходный том
	assert.Equal(t, volResp.Volume.CapacityBytes, clone.Size)

	// Cleanup
	driver.Shutdown(context.Background())
}

// TestCreateVolumeIdempotent проверяет идемпотентность создания тома
func TestCreateVolumeIdempotent(t *testing.T) {
	driver := NewHelloWorldDriver("test-node")

	// Создаем том первый раз
	vol1, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "idempotent-vol",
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

	// Создаем том второй раз с тем же именем
	vol2, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "idempotent-vol",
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

	// Должен вернуть тот же том
	assert.Equal(t, vol1.Volume.VolumeId, vol2.Volume.VolumeId)

	// Cleanup
	driver.Shutdown(context.Background())
}
