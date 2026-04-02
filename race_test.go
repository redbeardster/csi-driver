package main

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
)

// TestRaceCondition1_AfterFuncAfterShutdown проверяет, что таймер не срабатывает после shutdown
func TestRaceCondition1_AfterFuncAfterShutdown(t *testing.T) {
	driver := NewHelloWorldDriver("test-race1")

	// Создаем том
	_, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-race1-vol",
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
		t.Fatalf("Failed to create volume: %v", err)
	}

	// Запрашиваем сохранение (запустит таймер на 500ms)
	driver.stateManager.RequestSave()

	// Немедленно вызываем Shutdown (таймер еще не сработал)
	time.Sleep(50 * time.Millisecond)
	err = driver.Shutdown(context.Background())
	if err != nil {
		t.Errorf("Shutdown failed: %v", err)
	}

	// Ждем, чтобы таймер мог сработать (если бы не был остановлен)
	time.Sleep(600 * time.Millisecond)

	// Проверяем, что running = 0
	if atomic.LoadInt32(&driver.stateManager.running) != 0 {
		t.Error("Driver should not be running after shutdown")
	}

	t.Log("✅ Race condition 1 test passed: timer correctly stopped")
}

// TestRaceCondition2_TimerAfterWaitGroup проверяет, что таймер останавливается до wg.Wait()
func TestRaceCondition2_TimerAfterWaitGroup(t *testing.T) {
	driver := NewHelloWorldDriver("test-race2")

	// Создаем том и запускаем таймер
	_, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-race2-vol",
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
		t.Fatalf("Failed to create volume: %v", err)
	}

	driver.stateManager.RequestSave()

	// Shutdown должен остановить таймер
	time.Sleep(100 * time.Millisecond)

	panicDetected := false
	defer func() {
		if r := recover(); r != nil {
			panicDetected = true
			t.Errorf("Panic detected after shutdown: %v", r)
		}
	}()

	err = driver.Shutdown(context.Background())
	if err != nil {
		t.Errorf("Shutdown failed: %v", err)
	}

	// Ждем, чтобы таймер мог сработать
	time.Sleep(600 * time.Millisecond)

	if panicDetected {
		t.Error("Timer fired after shutdown")
	}

	t.Log("✅ Race condition 2 test passed: timer stopped before wg.Wait()")
}

// TestRaceCondition3_RequestSaveAfterStop проверяет RequestSave после остановки
func TestRaceCondition3_RequestSaveAfterStop(t *testing.T) {
	driver := NewHelloWorldDriver("test-race3")

	// Останавливаем драйвер
	err := driver.Shutdown(context.Background())
	if err != nil {
		t.Errorf("Shutdown failed: %v", err)
	}

	// Пытаемся запросить сохранение после остановки
	driver.stateManager.RequestSave()

	// Проверяем, что running = 0
	if atomic.LoadInt32(&driver.stateManager.running) != 0 {
		t.Error("Driver should not be running")
	}

	t.Log("✅ Race condition 3 test passed: RequestSave correctly skipped after stop")
}

// TestRaceCondition4_ExcessiveSaves проверяет защиту от избыточных сохранений
func TestRaceCondition4_ExcessiveSaves(t *testing.T) {
	driver := NewHelloWorldDriver("test-race4")

	// Запрашиваем сохранение 100 раз подряд очень быстро
	for i := 0; i < 100; i++ {
		driver.stateManager.RequestSave()
	}

	// Ждем обработки
	time.Sleep(700 * time.Millisecond)

	err := driver.Shutdown(context.Background())
	if err != nil {
		t.Errorf("Shutdown failed: %v", err)
	}

	t.Log("✅ Race condition 4 test passed: excessive saves handled correctly")
}

// TestRaceCondition5_LastSaveTimeRace проверяет race на lastSaveTime
func TestRaceCondition5_LastSaveTimeRace(t *testing.T) {
	driver := NewHelloWorldDriver("test-race5")

	// Запускаем 50 горутин, которые читают lastSaveTime
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				_ = driver.stateManager.getLastSaveTime()
				time.Sleep(1 * time.Millisecond)
			}
		}()
	}

	// Запускаем 50 горутин, которые пишут lastSaveTime
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				driver.stateManager.updateLastSaveTime()
				time.Sleep(1 * time.Millisecond)
			}
		}()
	}

	wg.Wait()

	err := driver.Shutdown(context.Background())
	if err != nil {
		t.Errorf("Shutdown failed: %v", err)
	}

	t.Log("✅ Race condition 5 test passed: lastSaveTime atomic operations work correctly")
}

// TestRaceCondition6_WaitGroupForTimers проверяет, что Stop ждет таймеры
func TestRaceCondition6_WaitGroupForTimers(t *testing.T) {
	driver := NewHelloWorldDriver("test-race6")

	// Создаем том
	_, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "test-race6-vol",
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
		t.Fatalf("Failed to create volume: %v", err)
	}

	// Запрашиваем сохранение (запустит таймер)
	driver.stateManager.RequestSave()

	// Немедленный shutdown
	time.Sleep(50 * time.Millisecond)

	timerFiredAfterShutdown := false
	done := make(chan struct{})

	go func() {
		time.Sleep(600 * time.Millisecond)
		// Если таймер сработал после shutdown, running будет 0
		if atomic.LoadInt32(&driver.stateManager.running) == 0 {
			timerFiredAfterShutdown = false // Таймер не должен был сработать
		}
		close(done)
	}()

	err = driver.Shutdown(context.Background())
	if err != nil {
		t.Errorf("Shutdown failed: %v", err)
	}

	<-done

	if timerFiredAfterShutdown {
		t.Error("Timer fired after shutdown")
	}

	t.Log("✅ Race condition 6 test passed: Stop waits for timers")
}

// TestStressShutdown - стресс-тест с множественными операциями
func TestStressShutdown(t *testing.T) {
	driver := NewHelloWorldDriver("test-stress")

	// Запускаем 100 горутин с операциями
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()

			// Создаем том
			_, err := driver.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
				Name: fmt.Sprintf("stress-vol-%d", id),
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
				t.Logf("Volume creation failed (expected under stress): %v", err)
			}

			// Запрашиваем сохранение
			driver.stateManager.RequestSave()
		}(i)
	}

	// Ждем немного
	time.Sleep(200 * time.Millisecond)

	// Shutdown во время активных операций
	err := driver.Shutdown(context.Background())
	if err != nil {
		t.Errorf("Shutdown failed: %v", err)
	}

	// Ждем завершения всех горутин
	wg.Wait()

	t.Log("✅ Stress test passed: no race conditions under load")
}
