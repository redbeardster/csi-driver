# Этап сборки
FROM golang:1.21-alpine AS builder
WORKDIR /build

# Копируем файлы зависимостей
COPY go.mod go.sum ./
RUN go mod download

# Копируем исходный код
COPY . .

# Собираем бинарный файл
RUN CGO_ENABLED=0 GOOS=linux go build -a -ldflags '-extldflags "-static"' -o csi-driver .

# Финальный образ
FROM alpine:latest

# Устанавливаем необходимые утилиты:
# - util-linux: для mount/umount
# - e2fsprogs: для mkfs.ext4
# - coreutils: для cp (копирование с сохранением атрибутов)
# - rsync: для эффективного копирования (опционально)
RUN apk add --no-cache \
    util-linux \
    e2fsprogs \
    coreutils \
    rsync \
    ca-certificates

# Создаём директории для данных и состояния
RUN mkdir -p /var/lib/csi-driver/volumes && \
    mkdir -p /var/lib/csi-driver/state && \
    chmod 755 /var/lib/csi-driver/volumes && \
    chmod 755 /var/lib/csi-driver/state

# Копируем бинарный файл из этапа сборки
COPY --from=builder /build/csi-driver /

# Объявляем volume для данных
VOLUME ["/var/lib/csi-driver"]

# Точка входа
ENTRYPOINT ["/csi-driver"]
