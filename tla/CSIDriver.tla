------------------------------ MODULE CSIDriver ------------------------------
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANT MaxVolumes
CONSTANT MaxSnapshots
CONSTANT DebounceMs
CONSTANT TimeoutMs
CONSTANT PeriodicMs

VARIABLES volumes, snapshots, pendingSave, timerActive, lastSaveTime, saveInProgress, savedState, errors, skippedSaves, backups

vars == <<volumes, snapshots, pendingSave, timerActive, lastSaveTime, saveInProgress, savedState, errors, skippedSaves, backups>>

\* Типы
TypeOK ==
    /\ volumes \subseteq 1..MaxVolumes
    /\ snapshots \subseteq 1..MaxSnapshots
    /\ pendingSave \in BOOLEAN
    /\ timerActive \in BOOLEAN
    /\ lastSaveTime \in Nat
    /\ saveInProgress \in BOOLEAN
    /\ savedState \in [volumes: SUBSET (1..MaxVolumes), snapshots: SUBSET (1..MaxSnapshots)]
    /\ errors \in Nat
    /\ skippedSaves \in Nat
    /\ backups \in 0..5

\* Вспомогательная функция для разницы во времени
TimeDiff(current, previous) == current - previous

\* Инициализация
Init ==
    /\ volumes = {}
    /\ snapshots = {}
    /\ pendingSave = FALSE
    /\ timerActive = FALSE
    /\ lastSaveTime = 0
    /\ saveInProgress = FALSE
    /\ savedState = [volumes |-> {}, snapshots |-> {}]
    /\ errors = 0
    /\ skippedSaves = 0
    /\ backups = 0

\* Операции

\* 1. Создание тома (асинхронное сохранение)
CreateVolume(vol) ==
    /\ vol \notin volumes
    /\ vol \in 1..MaxVolumes
    /\ volumes' = volumes \cup {vol}
    /\ IF pendingSave
       THEN skippedSaves' = skippedSaves + 1
       ELSE skippedSaves' = skippedSaves
    /\ pendingSave' = TRUE
    /\ timerActive' = TRUE
    /\ UNCHANGED <<snapshots, lastSaveTime, saveInProgress, savedState, errors, backups>>

\* 2. Удаление тома (асинхронное сохранение)
DeleteVolume(vol) ==
    /\ vol \in volumes
    /\ volumes' = volumes \ {vol}
    /\ IF pendingSave
       THEN skippedSaves' = skippedSaves + 1
       ELSE skippedSaves' = skippedSaves
    /\ pendingSave' = TRUE
    /\ timerActive' = TRUE
    /\ UNCHANGED <<snapshots, lastSaveTime, saveInProgress, savedState, errors, backups>>

\* 3. Создание снапшота (синхронное сохранение)
CreateSnapshot(snap, sourceVol) ==
    /\ sourceVol \in volumes
    /\ snap \notin snapshots
    /\ snap \in 1..MaxSnapshots
    /\ ~saveInProgress
    /\ snapshots' = snapshots \cup {snap}
    /\ saveInProgress' = TRUE
    /\ savedState' = [volumes |-> volumes, snapshots |-> snapshots']
    /\ lastSaveTime' = lastSaveTime + 1
    /\ IF backups < 5
       THEN backups' = backups + 1
       ELSE backups' = 5
    /\ pendingSave' = FALSE
    /\ timerActive' = FALSE
    /\ UNCHANGED <<volumes, errors, skippedSaves>>

\* 4. Завершение синхронного сохранения
CompleteSyncSave ==
    /\ saveInProgress = TRUE
    /\ saveInProgress' = FALSE
    /\ UNCHANGED <<volumes, snapshots, pendingSave, timerActive, lastSaveTime, savedState, errors, skippedSaves, backups>>

\* 5. Debounce таймер (500ms)
DebounceTimeout ==
    /\ timerActive = TRUE
    /\ pendingSave = TRUE
    /\ ~saveInProgress
    /\ timerActive' = FALSE
    /\ saveInProgress' = TRUE
    /\ savedState' = [volumes |-> volumes, snapshots |-> snapshots]
    /\ lastSaveTime' = lastSaveTime + 1
    /\ IF backups < 5
       THEN backups' = backups + 1
       ELSE backups' = 5
    /\ pendingSave' = FALSE
    /\ UNCHANGED <<volumes, snapshots, errors, skippedSaves>>

\* 6. Периодическое сохранение (30 sec)
PeriodicSave ==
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
    /\ UNCHANGED <<volumes, snapshots, pendingSave, timerActive, errors, skippedSaves>>

\* 7. Ошибка сохранения (timeout)
SaveTimeout ==
    /\ saveInProgress = TRUE
    /\ errors' = errors + 1
    /\ saveInProgress' = FALSE
    /\ pendingSave' = FALSE
    /\ timerActive' = FALSE
    /\ UNCHANGED <<volumes, snapshots, lastSaveTime, savedState, skippedSaves, backups>>

\* 8. Шатдаун (финальное сохранение)
Shutdown ==
    /\ ~saveInProgress
    /\ ~pendingSave
    /\ ~timerActive
    /\ saveInProgress' = TRUE
    /\ savedState' = [volumes |-> volumes, snapshots |-> snapshots]
    /\ lastSaveTime' = lastSaveTime + 1
    /\ IF backups < 5
       THEN backups' = backups + 1
       ELSE backups' = 5
    /\ pendingSave' = FALSE
    /\ timerActive' = FALSE
    /\ UNCHANGED <<volumes, snapshots, errors, skippedSaves>>

\* Invariants (свойства, которые должны всегда выполняться)

\* Инвариант 1: Сохраненное состояние всегда корректно
InvariantSavedState ==
    /\ savedState.volumes \subseteq 1..MaxVolumes
    /\ savedState.snapshots \subseteq 1..MaxSnapshots

\* Инвариант 2: Не может быть активного таймера без запроса на сохранение
InvariantNoConcurrentSaves ==
    timerActive => pendingSave

\* Инвариант 3: Debounce таймер активен только если есть отложенный запрос
InvariantDebounce ==
    timerActive => pendingSave

\* Инвариант 4: Не больше 5 бэкапов
InvariantBackups ==
    backups <= 5

\* Инвариант 5: Состояние не может быть повреждено
InvariantNoCorruption ==
    /\ volumes \subseteq 1..MaxVolumes
    /\ snapshots \subseteq 1..MaxSnapshots

\* Инвариант 6: Типы корректны
InvariantTypes ==
    TypeOK

\* Liveness (свойства, которые должны в конце концов выполниться)

\* Liveness 1: В конце концов состояние сохранится
LivenessSave ==
    pendingSave ~> (savedState.volumes = volumes /\ savedState.snapshots = snapshots)

\* Liveness 2: Debounce таймер в конце концов сработает
LivenessDebounce ==
    timerActive ~> ~timerActive

\* Liveness 3: Сохранение в конце концов завершится
LivenessSaveComplete ==
    saveInProgress ~> ~saveInProgress

\* State constraint для ограничения пространства состояний
StateConstraint ==
    /\ Cardinality(volumes) <= MaxVolumes
    /\ Cardinality(snapshots) <= MaxSnapshots
    /\ errors <= 5
    /\ skippedSaves <= 10
    /\ lastSaveTime <= 20

\* Атомарные шаги
Next ==
    \/ \E vol \in 1..MaxVolumes: CreateVolume(vol)
    \/ \E vol \in volumes: DeleteVolume(vol)
    \/ \E snap \in 1..MaxSnapshots, vol \in volumes: CreateSnapshot(snap, vol)
    \/ CompleteSyncSave
    \/ DebounceTimeout
    \/ PeriodicSave
    \/ SaveTimeout
    \/ Shutdown

\* Временная формула
Spec == Init /\ [][Next]_vars
        /\ WF_vars(DebounceTimeout)
        /\ WF_vars(PeriodicSave)
        /\ WF_vars(CompleteSyncSave)
        /\ WF_vars(CompleteSyncSave)

\* Свойства для проверки
THEOREM Spec => []TypeOK
THEOREM Spec => []InvariantNoConcurrentSaves
THEOREM Spec => []InvariantDebounce
THEOREM Spec => []InvariantBackups
THEOREM Spec => []InvariantNoCorruption

=============================================================================