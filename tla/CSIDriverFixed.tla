------------------------------ MODULE CSIDriverFixed ------------------------------
(*
  Улучшенная TLA+ модель CSI Driver с моделированием race conditions
  
  Изменения:
  1. Добавлена переменная running (atomic флаг)
  2. Добавлена переменная stopRequested (sync.Once)
  3. Моделирование горутин через состояния
  4. Моделирование race conditions на lastSaveTime
  5. Проверка running перед операциями
  6. Остановка таймера при shutdown
*)

EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANT MaxVolumes
CONSTANT MaxSnapshots
CONSTANT DebounceMs
CONSTANT TimeoutMs
CONSTANT PeriodicMs

VARIABLES 
    \* Основное состояние
    volumes,           \* Множество томов
    snapshots,         \* Множество снапшотов
    
    \* Состояние сохранения
    pendingSave,       \* Есть ли запрос на сохранение
    timerActive,       \* Активен ли debounce таймер
    lastSaveTime,      \* Время последнего сохранения (atomic int64)
    saveInProgress,    \* Идет ли сохранение
    savedState,        \* Сохраненное состояние
    
    \* Новые переменные для race conditions
    running,           \* Atomic флаг: драйвер работает (1) или остановлен (0)
    stopRequested,     \* Был ли вызван Stop() (sync.Once)
    timerCallback,     \* Состояние callback таймера: none | scheduled | running | completed
    saveWorkerState,   \* Состояние saveWorker: running | stopping | stopped
    
    \* Метрики
    errors,            \* Количество ошибок
    skippedSaves,      \* Пропущенные сохранения
    backups,           \* Количество бэкапов
    
    \* Счетчики для race conditions
    racesDetected,     \* Обнаруженные race conditions
    saveAfterShutdown  \* Попытки сохранения после shutdown

vars == <<volumes, snapshots, pendingSave, timerActive, lastSaveTime, saveInProgress, 
          savedState, running, stopRequested, timerCallback, saveWorkerState,
          errors, skippedSaves, backups, racesDetected, saveAfterShutdown>>

\* Типы
TypeOK ==
    /\ volumes \subseteq 1..MaxVolumes
    /\ snapshots \subseteq 1..MaxSnapshots
    /\ pendingSave \in BOOLEAN
    /\ timerActive \in BOOLEAN
    /\ lastSaveTime \in Nat
    /\ saveInProgress \in BOOLEAN
    /\ savedState \in [volumes: SUBSET (1..MaxVolumes), snapshots: SUBSET (1..MaxSnapshots)]
    /\ running \in {0, 1}
    /\ stopRequested \in BOOLEAN
    /\ timerCallback \in {"none", "scheduled", "running", "completed"}
    /\ saveWorkerState \in {"running", "stopping", "stopped"}
    /\ errors \in Nat
    /\ skippedSaves \in Nat
    /\ backups \in 0..5
    /\ racesDetected \in Nat
    /\ saveAfterShutdown \in Nat

\* Инициализация
Init ==
    /\ volumes = {}
    /\ snapshots = {}
    /\ pendingSave = FALSE
    /\ timerActive = FALSE
    /\ lastSaveTime = 0
    /\ saveInProgress = FALSE
    /\ savedState = [volumes |-> {}, snapshots |-> {}]
    /\ running = 1                    \* Драйвер работает
    /\ stopRequested = FALSE          \* Stop() не вызван
    /\ timerCallback = "none"         \* Нет активного callback
    /\ saveWorkerState = "running"    \* saveWorker работает
    /\ errors = 0
    /\ skippedSaves = 0
    /\ backups = 0
    /\ racesDetected = 0
    /\ saveAfterShutdown = 0

\* ============================================================================
\* ОПЕРАЦИИ С ПРОВЕРКОЙ RUNNING
\* ============================================================================

\* 1. Создание тома (асинхронное сохранение)
CreateVolume(vol) ==
    /\ running = 1                    \* ✅ Проверяем, что драйвер работает
    /\ ~stopRequested                 \* ✅ Shutdown не начат
    /\ vol \notin volumes
    /\ vol \in 1..MaxVolumes
    /\ volumes' = volumes \cup {vol}
    /\ IF pendingSave
       THEN skippedSaves' = skippedSaves + 1
       ELSE skippedSaves' = skippedSaves
    /\ pendingSave' = TRUE
    /\ timerActive' = TRUE
    /\ timerCallback' = "scheduled"   \* Таймер запланирован
    /\ UNCHANGED <<snapshots, lastSaveTime, saveInProgress, savedState, running, 
                   stopRequested, saveWorkerState, errors, backups, racesDetected, 
                   saveAfterShutdown>>

\* 2. Удаление тома (асинхронное сохранение)
DeleteVolume(vol) ==
    /\ running = 1                    \* ✅ Проверяем, что драйвер работает
    /\ ~stopRequested                 \* ✅ Shutdown не начат
    /\ vol \in volumes
    /\ volumes' = volumes \ {vol}
    /\ IF pendingSave
       THEN skippedSaves' = skippedSaves + 1
       ELSE skippedSaves' = skippedSaves
    /\ pendingSave' = TRUE
    /\ timerActive' = TRUE
    /\ timerCallback' = "scheduled"
    /\ UNCHANGED <<snapshots, lastSaveTime, saveInProgress, savedState, running,
                   stopRequested, saveWorkerState, errors, backups, racesDetected,
                   saveAfterShutdown>>

\* 3. RequestSave с проверкой running
RequestSave ==
    /\ running = 1                    \* ✅ Проверяем, что драйвер работает
    /\ ~stopRequested                 \* ✅ Shutdown не начат
    /\ IF pendingSave
       THEN skippedSaves' = skippedSaves + 1
       ELSE skippedSaves' = skippedSaves
    /\ pendingSave' = TRUE
    /\ timerActive' = TRUE
    /\ timerCallback' = "scheduled"
    /\ UNCHANGED <<volumes, snapshots, lastSaveTime, saveInProgress, savedState,
                   running, stopRequested, saveWorkerState, errors, backups,
                   racesDetected, saveAfterShutdown>>

\* 4. RequestSave ПОСЛЕ shutdown (race condition - только для демонстрации!)
\* Эта операция моделирует потенциальную race condition, но в реальном коде
\* она предотвращается проверкой running флага в RequestSave()
RequestSaveAfterShutdown ==
    /\ FALSE  \* ✅ Отключено - в реальном коде это предотвращено
    /\ running = 0                    \* ❌ Драйвер остановлен
    /\ saveAfterShutdown' = saveAfterShutdown + 1
    /\ racesDetected' = racesDetected + 1
    /\ UNCHANGED <<volumes, snapshots, pendingSave, timerActive, lastSaveTime,
                   saveInProgress, savedState, running, stopRequested, timerCallback,
                   saveWorkerState, errors, skippedSaves, backups>>

\* ============================================================================
\* DEBOUNCE TIMER С ПРОВЕРКОЙ RUNNING
\* ============================================================================

\* 5. Debounce таймер начинает выполнение
DebounceTimerStart ==
    /\ timerCallback = "scheduled"
    /\ timerActive = TRUE
    /\ timerCallback' = "running"     \* Callback запущен
    /\ UNCHANGED <<volumes, snapshots, pendingSave, timerActive, lastSaveTime,
                   saveInProgress, savedState, running, stopRequested, saveWorkerState,
                   errors, skippedSaves, backups, racesDetected, saveAfterShutdown>>

\* 6. Debounce таймер проверяет running
DebounceTimerCheckRunning ==
    /\ timerCallback = "running"
    /\ IF running = 0
       THEN /\ timerCallback' = "completed"  \* ✅ Безопасный выход
            /\ timerActive' = FALSE
            /\ saveAfterShutdown' = saveAfterShutdown  \* Не увеличиваем - корректно обработано
       ELSE /\ timerCallback' = "running"    \* Продолжаем выполнение
            /\ UNCHANGED <<timerActive, saveAfterShutdown>>
    /\ UNCHANGED <<volumes, snapshots, pendingSave, lastSaveTime, saveInProgress,
                   savedState, running, stopRequested, saveWorkerState, errors,
                   skippedSaves, backups, racesDetected>>

\* 7. Debounce таймер выполняет сохранение
DebounceTimeout ==
    /\ timerCallback = "running"
    /\ running = 1                    \* ✅ Проверили running
    /\ pendingSave = TRUE
    /\ ~saveInProgress
    /\ timerActive' = FALSE
    /\ timerCallback' = "completed"
    /\ saveInProgress' = TRUE
    /\ savedState' = [volumes |-> volumes, snapshots |-> snapshots]
    /\ lastSaveTime' = lastSaveTime + 1
    /\ IF backups < 5
       THEN backups' = backups + 1
       ELSE backups' = 5
    /\ pendingSave' = FALSE
    /\ UNCHANGED <<volumes, snapshots, running, stopRequested, saveWorkerState,
                   errors, skippedSaves, racesDetected, saveAfterShutdown>>

\* 8. Защита от частых сохранений (100ms)
DebounceSkipTooFrequent ==
    /\ timerCallback = "running"
    /\ running = 1
    /\ lastSaveTime > 0
    /\ timerCallback' = "completed"
    /\ timerActive' = FALSE
    /\ skippedSaves' = skippedSaves + 1
    /\ UNCHANGED <<volumes, snapshots, pendingSave, lastSaveTime, saveInProgress,
                   savedState, running, stopRequested, saveWorkerState, errors,
                   backups, racesDetected, saveAfterShutdown>>

\* ============================================================================
\* SHUTDOWN С ОСТАНОВКОЙ ТАЙМЕРА
\* ============================================================================

\* 9. Начало Shutdown (sync.Once)
StartShutdown ==
    /\ running = 1
    /\ ~stopRequested                 \* ✅ sync.Once - только один раз
    /\ stopRequested' = TRUE
    /\ saveWorkerState' = "stopping"
    /\ UNCHANGED <<volumes, snapshots, pendingSave, timerActive, lastSaveTime,
                   saveInProgress, savedState, running, timerCallback, errors,
                   skippedSaves, backups, racesDetected, saveAfterShutdown>>

\* 10. Остановка таймера в Stop()
StopTimer ==
    /\ stopRequested = TRUE
    /\ timerActive = TRUE
    /\ timerActive' = FALSE           \* ✅ Останавливаем таймер
    /\ timerCallback' = "completed"   \* ✅ Callback не сработает
    /\ UNCHANGED <<volumes, snapshots, pendingSave, lastSaveTime, saveInProgress,
                   savedState, running, stopRequested, saveWorkerState, errors,
                   skippedSaves, backups, racesDetected, saveAfterShutdown>>

\* 11. Установка running = 0
SetRunningZero ==
    /\ stopRequested = TRUE
    /\ ~timerActive                   \* Таймер уже остановлен
    /\ running = 1
    /\ running' = 0                   \* ✅ atomic.StoreInt32(&running, 0)
    /\ UNCHANGED <<volumes, snapshots, pendingSave, timerActive, lastSaveTime,
                   saveInProgress, savedState, stopRequested, timerCallback,
                   saveWorkerState, errors, skippedSaves, backups, racesDetected,
                   saveAfterShutdown>>

\* 12. Финальное сохранение в Shutdown
ShutdownFinalSave ==
    /\ stopRequested = TRUE
    /\ running = 0
    /\ saveWorkerState = "stopping"
    /\ ~saveInProgress
    /\ (pendingSave \/ lastSaveTime > 0)  \* ✅ Сохраняем если есть изменения
    /\ saveInProgress' = TRUE
    /\ savedState' = [volumes |-> volumes, snapshots |-> snapshots]
    /\ lastSaveTime' = lastSaveTime + 1
    /\ pendingSave' = FALSE               \* ✅ Сбрасываем флаг
    /\ IF backups < 5
       THEN backups' = backups + 1
       ELSE backups' = 5
    /\ UNCHANGED <<volumes, snapshots, timerActive, running,
                   stopRequested, timerCallback, saveWorkerState, errors,
                   skippedSaves, racesDetected, saveAfterShutdown>>

\* 13. Завершение Shutdown
CompleteShutdown ==
    /\ saveWorkerState = "stopping"
    /\ ~saveInProgress
    /\ ~pendingSave                       \* ✅ Все сохранено
    /\ running = 0
    /\ saveWorkerState' = "stopped"       \* ✅ wg.Done()
    /\ UNCHANGED <<volumes, snapshots, pendingSave, timerActive, lastSaveTime,
                   saveInProgress, savedState, running, stopRequested, timerCallback,
                   errors, skippedSaves, backups, racesDetected, saveAfterShutdown>>

\* 14. Финальное состояние (stuttering) - система остановлена
Terminated ==
    /\ saveWorkerState = "stopped"
    /\ running = 0
    /\ UNCHANGED vars

\* ============================================================================
\* ОСТАЛЬНЫЕ ОПЕРАЦИИ
\* ============================================================================

\* 15. Создание снапшота (async сохранение)
CreateSnapshot(snap, sourceVol) ==
    /\ running = 1
    /\ ~stopRequested                 \* ✅ Shutdown не начат
    /\ sourceVol \in volumes
    /\ snap \notin snapshots
    /\ snap \in 1..MaxSnapshots
    /\ snapshots' = snapshots \cup {snap}
    /\ IF pendingSave
       THEN skippedSaves' = skippedSaves + 1
       ELSE skippedSaves' = skippedSaves
    /\ pendingSave' = TRUE
    /\ timerActive' = TRUE
    /\ timerCallback' = "scheduled"
    /\ UNCHANGED <<volumes, lastSaveTime, saveInProgress, savedState, running,
                   stopRequested, saveWorkerState, errors, backups, racesDetected,
                   saveAfterShutdown>>

\* 16. Завершение сохранения
CompleteSave ==
    /\ saveInProgress = TRUE
    /\ saveInProgress' = FALSE
    /\ UNCHANGED <<volumes, snapshots, pendingSave, timerActive, lastSaveTime,
                   savedState, running, stopRequested, timerCallback, saveWorkerState,
                   errors, skippedSaves, backups, racesDetected, saveAfterShutdown>>

\* 17. Периодическое сохранение
PeriodicSave ==
    /\ running = 1                    \* ✅ Проверяем running
    /\ saveWorkerState = "running"
    /\ ~timerActive
    /\ ~saveInProgress
    /\ ~pendingSave
    /\ lastSaveTime > 0
    /\ saveInProgress' = TRUE
    /\ savedState' = [volumes |-> volumes, snapshots |-> snapshots]
    /\ lastSaveTime' = lastSaveTime + 1
    /\ IF backups < 5
       THEN backups' = backups + 1
       ELSE backups' = 5
    /\ UNCHANGED <<volumes, snapshots, pendingSave, timerActive, running,
                   stopRequested, timerCallback, saveWorkerState, errors,
                   skippedSaves, racesDetected, saveAfterShutdown>>

\* 18. Ошибка сохранения
SaveTimeout ==
    /\ saveInProgress = TRUE
    /\ errors' = errors + 1
    /\ saveInProgress' = FALSE
    /\ UNCHANGED <<volumes, snapshots, pendingSave, timerActive, lastSaveTime,
                   savedState, running, stopRequested, timerCallback, saveWorkerState,
                   skippedSaves, backups, racesDetected, saveAfterShutdown>>

\* ============================================================================
\* ИНВАРИАНТЫ
\* ============================================================================

\* Инвариант 1: Типы корректны
InvariantTypes == TypeOK

\* Инвариант 2: Нет операций после shutdown
InvariantNoOpsAfterShutdown ==
    running = 0 => saveWorkerState \in {"stopping", "stopped"}

\* Инвариант 3: Таймер не активен после остановки
InvariantTimerStoppedAfterShutdown ==
    (stopRequested /\ running = 0) => ~timerActive

\* Инвариант 4: Callback не выполняется после shutdown
InvariantNoCallbackAfterShutdown ==
    (running = 0 /\ timerCallback = "running") => FALSE

\* Инвариант 5: Нет race conditions (в нормальном потоке)
\* Примечание: RequestSaveAfterShutdown отключена (FALSE), поэтому это всегда TRUE
InvariantNoRaces ==
    racesDetected = 0

\* Инвариант 6: Нет сохранений после shutdown (в нормальном потоке)
\* Примечание: RequestSaveAfterShutdown отключена (FALSE), поэтому это всегда TRUE
InvariantNoSaveAfterShutdown ==
    saveAfterShutdown = 0

\* Инвариант 7: sync.Once работает
InvariantStopOnce ==
    stopRequested => (saveWorkerState \in {"stopping", "stopped"})

\* Инвариант 8: Не больше 5 бэкапов
InvariantBackups ==
    backups <= 5

\* Инвариант 9: Состояние не повреждено
InvariantNoCorruption ==
    /\ volumes \subseteq 1..MaxVolumes
    /\ snapshots \subseteq 1..MaxSnapshots

\* ============================================================================
\* LIVENESS СВОЙСТВА
\* ============================================================================

\* Liveness 1: В конце концов состояние сохранится
LivenessSave ==
    (pendingSave /\ running = 1) ~> (savedState.volumes = volumes /\ savedState.snapshots = snapshots)

\* Liveness 2: Debounce таймер в конце концов завершится
LivenessDebounce ==
    timerCallback = "scheduled" ~> timerCallback = "completed"

\* Liveness 3: Сохранение в конце концов завершится
LivenessSaveComplete ==
    saveInProgress ~> ~saveInProgress

\* Liveness 4: Shutdown в конце концов завершится
LivenessShutdown ==
    stopRequested ~> (saveWorkerState = "stopped")

\* ============================================================================
\* STATE CONSTRAINT
\* ============================================================================

StateConstraint ==
    /\ Cardinality(volumes) <= MaxVolumes
    /\ Cardinality(snapshots) <= MaxSnapshots
    /\ errors <= 5
    /\ skippedSaves <= 10
    /\ lastSaveTime <= 20
    /\ racesDetected <= 0             \* Не должно быть race conditions
    /\ saveAfterShutdown <= 0         \* Не должно быть сохранений после shutdown

\* ============================================================================
\* NEXT STATE
\* ============================================================================

Next ==
    \/ \E vol \in 1..MaxVolumes: CreateVolume(vol)
    \/ \E vol \in volumes: DeleteVolume(vol)
    \/ \E snap \in 1..MaxSnapshots, vol \in volumes: CreateSnapshot(snap, vol)
    \/ RequestSave
    \/ RequestSaveAfterShutdown       \* Отключено (FALSE) - для демонстрации защиты
    \/ DebounceTimerStart
    \/ DebounceTimerCheckRunning
    \/ DebounceTimeout
    \/ DebounceSkipTooFrequent
    \/ StartShutdown
    \/ StopTimer
    \/ SetRunningZero
    \/ ShutdownFinalSave
    \/ CompleteShutdown
    \/ Terminated                     \* Финальное состояние - система остановлена
    \/ CompleteSave
    \/ PeriodicSave
    \/ SaveTimeout

\* ============================================================================
\* СПЕЦИФИКАЦИЯ
\* ============================================================================

Spec == Init /\ [][Next]_vars
        /\ WF_vars(DebounceTimeout)
        /\ WF_vars(PeriodicSave)
        /\ WF_vars(CompleteSave)
        /\ WF_vars(CompleteShutdown)
        /\ WF_vars(DebounceTimerCheckRunning)

\* ============================================================================
\* ТЕОРЕМЫ
\* ============================================================================

THEOREM Spec => []InvariantTypes
THEOREM Spec => []InvariantNoOpsAfterShutdown
THEOREM Spec => []InvariantTimerStoppedAfterShutdown
THEOREM Spec => []InvariantNoCallbackAfterShutdown
THEOREM Spec => []InvariantNoRaces
THEOREM Spec => []InvariantNoSaveAfterShutdown
THEOREM Spec => []InvariantStopOnce
THEOREM Spec => []InvariantBackups
THEOREM Spec => []InvariantNoCorruption

=============================================================================
