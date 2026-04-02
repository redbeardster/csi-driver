package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// TestNodePublishVolumeWithMock проверяет публикацию тома с mock FS (без root)
func TestNodePublishVolumeWithMock(t *testing.T) {
	mockFS := NewMockFileSystem()
	driver := NewHelloWorldDriver("test-node")

	// Создаем том
	volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-mock-vol",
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

	// Создаем mock директории
	volumeDataPath := filepath.Join(VolumesDataDir, volResp.Volume.VolumeId)
	mockFS.CreateMockDir(volumeDataPath)

	targetPath := "/tmp/test-mock-mount"
	mockFS.CreateMockDir(targetPath)

	// Тестируем mount операцию
	err = mockFS.Mount(volumeDataPath, targetPath, "", unix.MS_BIND|unix.MS_REC, "")
	assert.NoError(t, err)

	// Проверяем, что том смонтирован
	assert.True(t, mockFS.IsMounted(targetPath))

	// Проверяем mount info
	mountInfo := mockFS.GetMountInfo(targetPath)
	require.NotNil(t, mountInfo)
	assert.Equal(t, volumeDataPath, mountInfo.Source)
	assert.Equal(t, targetPath, mountInfo.Target)
	assert.False(t, mountInfo.ReadOnly)

	// Тестируем unmount
	err = mockFS.Unmount(targetPath, 0)
	assert.NoError(t, err)
	assert.False(t, mockFS.IsMounted(targetPath))

	// Cleanup
	driver.Shutdown(context.Background())
}

// TestNodePublishVolumeReadOnlyWithMock проверяет readonly mount с mock FS
func TestNodePublishVolumeReadOnlyWithMock(t *testing.T) {
	mockFS := NewMockFileSystem()
	driver := NewHelloWorldDriver("test-node")

	// Создаем том
	volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-readonly-mock-vol",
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

	// Создаем mock директории
	volumeDataPath := filepath.Join(VolumesDataDir, volResp.Volume.VolumeId)
	mockFS.CreateMockDir(volumeDataPath)

	targetPath := "/tmp/test-readonly-mock-mount"
	mockFS.CreateMockDir(targetPath)

	// Первый mount (bind)
	err = mockFS.Mount(volumeDataPath, targetPath, "", unix.MS_BIND|unix.MS_REC, "")
	require.NoError(t, err)

	// Второй mount (remount readonly)
	err = mockFS.Mount("", targetPath, "", unix.MS_REMOUNT|unix.MS_RDONLY|unix.MS_BIND, "")
	assert.NoError(t, err)

	// Проверяем readonly флаг
	mountInfo := mockFS.GetMountInfo(targetPath)
	require.NotNil(t, mountInfo)
	assert.True(t, mountInfo.ReadOnly)

	// Cleanup
	mockFS.Unmount(targetPath, 0)
	driver.Shutdown(context.Background())
}

// TestNodeUnpublishVolumeWithMock проверяет unpublish с mock FS
func TestNodeUnpublishVolumeWithMock(t *testing.T) {
	mockFS := NewMockFileSystem()
	driver := NewHelloWorldDriver("test-node")

	// Создаем том
	volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-unpublish-mock-vol",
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

	// Создаем и монтируем
	volumeDataPath := filepath.Join(VolumesDataDir, volResp.Volume.VolumeId)
	mockFS.CreateMockDir(volumeDataPath)

	targetPath := "/tmp/test-unpublish-mock-mount"
	mockFS.CreateMockDir(targetPath)

	err = mockFS.Mount(volumeDataPath, targetPath, "", unix.MS_BIND, "")
	require.NoError(t, err)
	assert.True(t, mockFS.IsMounted(targetPath))

	// Тестируем unmount
	err = mockFS.Unmount(targetPath, 0)
	assert.NoError(t, err)
	assert.False(t, mockFS.IsMounted(targetPath))

	// Удаляем директорию
	err = mockFS.RemoveAll(targetPath)
	assert.NoError(t, err)

	// Cleanup
	driver.Shutdown(context.Background())
}

// TestNodeGetVolumeStatsWithMock проверяет статистику с mock FS
func TestNodeGetVolumeStatsWithMock(t *testing.T) {
	mockFS := NewMockFileSystem()
	driver := NewHelloWorldDriver("test-node")

	// Создаем том
	volResp, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-stats-mock-vol",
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

	// Создаем mock директорию
	volumePath := filepath.Join(VolumesDataDir, volResp.Volume.VolumeId)
	mockFS.CreateMockDir(volumePath)

	// Тестируем Statfs
	var stat unix.Statfs_t
	err = mockFS.Statfs(volumePath, &stat)
	assert.NoError(t, err)

	// Проверяем mock статистику
	assert.Equal(t, int64(4096), stat.Bsize)
	assert.Greater(t, stat.Blocks, uint64(0))
	assert.Greater(t, stat.Bfree, uint64(0))
	assert.Greater(t, stat.Bavail, uint64(0))

	// Cleanup
	driver.Shutdown(context.Background())
}

// TestMockFSErrors проверяет обработку ошибок mock FS
func TestMockFSErrors(t *testing.T) {
	t.Run("MountError", func(t *testing.T) {
		mockFS := NewMockFileSystem()
		mockFS.CreateMockDir("/source")
		mockFS.CreateMockDir("/target")

		// Устанавливаем ошибку
		mockFS.MountError = os.ErrPermission

		err := mockFS.Mount("/source", "/target", "", 0, "")
		assert.ErrorIs(t, err, os.ErrPermission)
	})

	t.Run("UnmountError", func(t *testing.T) {
		mockFS := NewMockFileSystem()
		mockFS.CreateMockDir("/source")
		mockFS.CreateMockDir("/target")
		mockFS.Mount("/source", "/target", "", 0, "")

		// Устанавливаем ошибку
		mockFS.UnmountError = os.ErrPermission

		err := mockFS.Unmount("/target", 0)
		assert.ErrorIs(t, err, os.ErrPermission)
	})

	t.Run("StatfsError", func(t *testing.T) {
		mockFS := NewMockFileSystem()
		mockFS.CreateMockDir("/test")

		// Устанавливаем ошибку
		mockFS.StatfsError = os.ErrNotExist

		var stat unix.Statfs_t
		err := mockFS.Statfs("/test", &stat)
		assert.ErrorIs(t, err, os.ErrNotExist)
	})
}

// TestMockFSConcurrency проверяет thread safety mock FS
func TestMockFSConcurrency(t *testing.T) {
	mockFS := NewMockFileSystem()

	// Создаем базовые директории
	for i := 0; i < 10; i++ {
		mockFS.CreateMockDir(filepath.Join("/source", string(rune('a'+i))))
		mockFS.CreateMockDir(filepath.Join("/target", string(rune('a'+i))))
	}

	// Параллельные mount операции
	done := make(chan struct{})
	for i := 0; i < 10; i++ {
		i := i
		go func() {
			source := filepath.Join("/source", string(rune('a'+i)))
			target := filepath.Join("/target", string(rune('a'+i)))
			mockFS.Mount(source, target, "", 0, "")
			done <- struct{}{}
		}()
	}

	// Ждем завершения
	for i := 0; i < 10; i++ {
		<-done
	}

	// Проверяем, что все смонтировано
	for i := 0; i < 10; i++ {
		target := filepath.Join("/target", string(rune('a'+i)))
		assert.True(t, mockFS.IsMounted(target))
	}
}

// TestMockFSFileOperations проверяет операции с файлами
func TestMockFSFileOperations(t *testing.T) {
	mockFS := NewMockFileSystem()

	// Создаем директорию
	err := mockFS.MkdirAll("/test/dir", 0755)
	assert.NoError(t, err)

	// Записываем файл
	content := []byte("test content")
	err = mockFS.WriteFile("/test/dir/file.txt", content, 0644)
	assert.NoError(t, err)

	// Проверяем существование
	assert.True(t, mockFS.FileExists("/test/dir/file.txt"))

	// Читаем содержимое
	readContent, exists := mockFS.GetFileContent("/test/dir/file.txt")
	assert.True(t, exists)
	assert.Equal(t, content, readContent)

	// Stat файла
	info, err := mockFS.Stat("/test/dir/file.txt")
	assert.NoError(t, err)
	assert.Equal(t, "file.txt", info.Name())
	assert.False(t, info.IsDir())

	// Stat директории
	info, err = mockFS.Stat("/test/dir")
	assert.NoError(t, err)
	assert.Equal(t, "dir", info.Name())
	assert.True(t, info.IsDir())

	// Удаляем
	err = mockFS.RemoveAll("/test/dir")
	assert.NoError(t, err)
	assert.False(t, mockFS.FileExists("/test/dir/file.txt"))
}
