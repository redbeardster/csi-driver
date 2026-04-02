package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestNodePublishVolume проверяет монтирование тома
func TestNodePublishVolume(t *testing.T) {
	driver := NewHelloWorldDriver("test-node")

	// Создаем том
	volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-publish-vol",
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

	// Создаем целевую директорию
	tmpDir := t.TempDir()
	targetPath := filepath.Join(tmpDir, "mount")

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

	// Проверяем, что файл hello.txt создался
	helloPath := filepath.Join(targetPath, "hello.txt")
	_, err = os.Stat(helloPath)
	assert.NoError(t, err, "hello.txt should exist")

	// Проверяем содержимое
	data, err := os.ReadFile(helloPath)
	require.NoError(t, err)
	assert.Contains(t, string(data), "Hello from PRODUCTION CSI driver!")
	assert.Contains(t, string(data), volResp.Volume.VolumeId)

	// Cleanup
	driver.Shutdown(context.Background())
}

// TestNodePublishVolumeReadOnly проверяет монтирование в readonly режиме
func TestNodePublishVolumeReadOnly(t *testing.T) {
	driver := NewHelloWorldDriver("test-node")

	// Создаем том
	volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-readonly-vol",
		VolumeCapabilities: []*csi.VolumeCapability{
			{
				AccessType: &csi.VolumeCapability_Mount{
					Mount: &csi.VolumeCapability_MountVolume{},
				},
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY,
				},
			},
		},
	})
	require.NoError(t, err)

	// Создаем целевую директорию
	tmpDir := t.TempDir()
	targetPath := filepath.Join(tmpDir, "mount-readonly")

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
				Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY,
			},
		},
	})
	require.NoError(t, err)

	// Проверяем, что монтирование успешно
	helloPath := filepath.Join(targetPath, "hello.txt")
	_, err = os.Stat(helloPath)
	assert.NoError(t, err)

	// Cleanup
	driver.Shutdown(context.Background())
}

// TestNodeUnpublishVolume проверяет размонтирование тома
func TestNodeUnpublishVolume(t *testing.T) {
	driver := NewHelloWorldDriver("test-node")

	// Создаем том
	volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-unpublish-vol",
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
	tmpDir := t.TempDir()
	targetPath := filepath.Join(tmpDir, "mount-unpublish")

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

	// Размонтируем том
	_, err = driver.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{
		VolumeId:   volResp.Volume.VolumeId,
		TargetPath: targetPath,
	})
	require.NoError(t, err)

	// Проверяем, что директория удалена
	_, err = os.Stat(targetPath)
	assert.True(t, os.IsNotExist(err), "Target path should be removed")

	// Cleanup
	driver.Shutdown(context.Background())
}

// TestNodeGetInfo проверяет получение информации о ноде
func TestNodeGetInfo(t *testing.T) {
	driver := NewHelloWorldDriver("test-node-123")

	resp, err := driver.NodeGetInfo(context.Background(), &csi.NodeGetInfoRequest{})
	require.NoError(t, err)

	assert.Equal(t, "test-node-123", resp.NodeId)
	assert.Equal(t, int64(100), resp.MaxVolumesPerNode)
	assert.NotNil(t, resp.AccessibleTopology)
	assert.Equal(t, "csi-driver", resp.AccessibleTopology.Segments["driver"])
	assert.Equal(t, "test-node-123", resp.AccessibleTopology.Segments["node"])
}

// TestNodeGetCapabilities проверяет получение capabilities ноды
func TestNodeGetCapabilities(t *testing.T) {
	driver := NewHelloWorldDriver("test-node")

	resp, err := driver.NodeGetCapabilities(context.Background(), &csi.NodeGetCapabilitiesRequest{})
	require.NoError(t, err)

	expectedCapabilities := []csi.NodeServiceCapability_RPC_Type{
		csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME,
		csi.NodeServiceCapability_RPC_GET_VOLUME_STATS,
		csi.NodeServiceCapability_RPC_VOLUME_CONDITION,
		csi.NodeServiceCapability_RPC_EXPAND_VOLUME,
		csi.NodeServiceCapability_RPC_VOLUME_MOUNT_GROUP,
	}

	assert.Len(t, resp.Capabilities, len(expectedCapabilities))

	// Проверяем, что все ожидаемые capabilities присутствуют
	capMap := make(map[csi.NodeServiceCapability_RPC_Type]bool)
	for _, cap := range resp.Capabilities {
		if rpc := cap.GetRpc(); rpc != nil {
			capMap[rpc.Type] = true
		}
	}

	for _, expected := range expectedCapabilities {
		assert.True(t, capMap[expected], "Expected capability %v not found", expected)
	}
}

// TestNodeStageUnstageVolume проверяет staging/unstaging
func TestNodeStageUnstageVolume(t *testing.T) {
	driver := NewHelloWorldDriver("test-node")

	// Stage volume
	_, err := driver.NodeStageVolume(context.Background(), &csi.NodeStageVolumeRequest{
		VolumeId:          "test-stage-vol",
		StagingTargetPath: "/tmp/staging",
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

	// Unstage volume
	_, err = driver.NodeUnstageVolume(context.Background(), &csi.NodeUnstageVolumeRequest{
		VolumeId:          "test-stage-vol",
		StagingTargetPath: "/tmp/staging",
	})
	require.NoError(t, err)
}

// TestNodeGetVolumeStats проверяет получение статистики тома
func TestNodeGetVolumeStats(t *testing.T) {
	driver := NewHelloWorldDriver("test-node")

	// Создаем том
	volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-stats-vol",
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
	tmpDir := t.TempDir()
	targetPath := filepath.Join(tmpDir, "mount-stats")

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
	resp, err := driver.NodeGetVolumeStats(context.Background(), &csi.NodeGetVolumeStatsRequest{
		VolumeId:   volResp.Volume.VolumeId,
		VolumePath: targetPath,
	})
	require.NoError(t, err)

	// Проверяем, что статистика содержит данные
	assert.NotNil(t, resp.Usage)
	assert.Greater(t, len(resp.Usage), 0)

	// Cleanup
	driver.Shutdown(context.Background())
}

// TestNodeExpandVolume проверяет расширение тома на ноде
func TestNodeExpandVolume(t *testing.T) {
	driver := NewHelloWorldDriver("test-node")

	// Создаем том
	volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-expand-node-vol",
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

	// Публикуем том
	tmpDir := t.TempDir()
	targetPath := filepath.Join(tmpDir, "mount-expand")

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

	// Расширяем том на ноде
	_, err = driver.NodeExpandVolume(context.Background(), &csi.NodeExpandVolumeRequest{
		VolumeId:   volResp.Volume.VolumeId,
		VolumePath: targetPath,
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: 2 * 1024 * 1024 * 1024, // 2Gi
		},
	})
	require.NoError(t, err)

	// Cleanup
	driver.Shutdown(context.Background())
}
